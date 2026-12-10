/*
 * Copyright 2026 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.features.sql.app;

import de.ii.xtraplatform.cql.domain.ImmutableInResultSet;
import de.ii.xtraplatform.cql.domain.ImmutableInResultSetByGeometry;
import de.ii.xtraplatform.cql.domain.InResultSetByGeometry;
import de.ii.xtraplatform.cql.domain.ResultSetReference;
import de.ii.xtraplatform.cql.domain.ScalarLiteral;
import de.ii.xtraplatform.features.sql.domain.SqlClient;
import de.ii.xtraplatform.features.sql.domain.SqlDialect;
import de.ii.xtraplatform.features.sql.domain.SqlQueryOptions;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

/**
 * The spatial part of the materialization of the result sets of one multi-query. A result set used
 * by an {@link InResultSetByGeometry} predicate is a set of feature identities and is materialized
 * like any other; once its ids are known, this class computes the extent of the member geometries
 * once and, where the dialect supports tables, materializes the prepared member geometries
 * (linearized, and with a tolerance also shrunk) into an indexed table, so that they are not
 * prepared again for every pair of a feature and a member.
 *
 * <p>The uses of a set with the same producer geometry share the extent; those with the same
 * tolerance also share the table.
 */
final class ResultSetGeometryMaterializer {

  private final Supplier<SqlClient> sqlClient;
  private final FilterEncoderSql filterEncoder;
  private final SqlDialect dialect;
  private final BooleanSupplier tablePermission;
  private final String tablePrefix;
  private final Map<GeometryKey, InResultSetByGeometry> uses = new LinkedHashMap<>();
  private final Map<GeometryKey, List<Double>> extents = new HashMap<>();
  private final Map<GeometryKey, String> tables = new HashMap<>();

  /** Identifies the prepared member geometries of a spatial result set. */
  private record GeometryKey(String setName, Optional<String> producerGeometry, double tolerance) {
    static GeometryKey of(InResultSetByGeometry node) {
      return new GeometryKey(node.getSetName(), node.getProducerGeometry(), node.getTolerance());
    }

    GeometryKey forExtent() {
      return new GeometryKey(setName, producerGeometry, 0.0);
    }
  }

  /**
   * @param tablePrefix the prefix of the names of the tables, unique to the multi-query
   * @param tablePermission whether the role may create a table now
   */
  ResultSetGeometryMaterializer(
      Supplier<SqlClient> sqlClient,
      FilterEncoderSql filterEncoder,
      SqlDialect dialect,
      BooleanSupplier tablePermission,
      String tablePrefix) {
    this.sqlClient = sqlClient;
    this.filterEncoder = filterEncoder;
    this.dialect = dialect;
    this.tablePermission = tablePermission;
    this.tablePrefix = tablePrefix;
  }

  /**
   * The result set as a set of feature identities: a spatial reference is replaced by the producing
   * query without the geometry test, every other reference is returned as it is.
   */
  static ResultSetReference asIdSet(ResultSetReference node) {
    if (!(node instanceof InResultSetByGeometry)) {
      return node;
    }
    InResultSetByGeometry geometry = (InResultSetByGeometry) node;
    return new ImmutableInResultSet.Builder()
        .args(List.of(geometry.getProperty(), ScalarLiteral.of(geometry.getSetName())))
        .producerType(geometry.getProducerType())
        .producerFilter(geometry.getProducerFilter())
        .build();
  }

  /** Records a result-set reference, if it is a spatial one. */
  void addUse(ResultSetReference node) {
    if (node instanceof InResultSetByGeometry) {
      uses.putIfAbsent(GeometryKey.of((InResultSetByGeometry) node), (InResultSetByGeometry) node);
    }
  }

  /**
   * Computes the extent and the prepared member geometries for every spatial use of a set whose ids
   * have been materialized, either as a list or into a table. A set without materialized ids is
   * left to the inline evaluation; an empty set needs neither.
   *
   * @param createdTables collects the names of the tables created, which the caller drops
   */
  void materialize(String setName, List<Object> ids, String idTable, List<String> createdTables) {
    if ((ids == null && idTable == null)
        || (ids != null && ids.isEmpty())
        || !filterEncoder.supportsResultSetGeometryTests()) {
      // without geometry tests, the filter encoder reports the predicate as not supported
      return;
    }
    uses.entrySet().stream()
        .filter(use -> use.getKey().setName().equals(setName))
        .forEach(
            use -> materialize(use.getKey(), withIds(use.getValue(), ids, idTable), createdTables));
  }

  private void materialize(
      GeometryKey key, InResultSetByGeometry withIds, List<String> createdTables) {
    List<Double> extent =
        extents.computeIfAbsent(
            key.forExtent(),
            ignore ->
                filterEncoder.parseResultSetExtent(
                    sqlClient
                        .get()
                        .run(filterEncoder.encodeResultSetExtent(withIds), SqlQueryOptions.single())
                        .join()
                        .stream()
                        .map(row -> row.getValues().get(0))
                        .filter(Objects::nonNull)
                        .map(String::valueOf)
                        .toList()));

    if (extent.isEmpty() || !dialect.supportsResultSetTables() || !tablePermission.getAsBoolean()) {
      return;
    }

    String suffix = withIds.getSetName().replaceAll("[^A-Za-z0-9_]", "_").toLowerCase(Locale.ROOT);
    String table =
        tablePrefix + suffix.substring(0, Math.min(suffix.length(), 20)) + "_g" + tables.size();
    SqlClient client = sqlClient.get();
    client
        .run(
            dialect.createResultSetTable(
                table, filterEncoder.encodeResultSetGeometryTableProducer(withIds)),
            SqlQueryOptions.ddl())
        .join();
    createdTables.add(table);
    client
        .run(
            dialect.createResultSetTableSpatialIndex(
                table, FilterEncoderSql.RESULT_SET_GEOMETRY_COLUMN),
            SqlQueryOptions.ddl())
        .join();
    tables.put(key, table);
  }

  /**
   * Attaches the materialized ids, the extent and the table of prepared member geometries to a
   * spatial reference. A reference whose set has no materialized ids is returned as it is.
   */
  InResultSetByGeometry apply(InResultSetByGeometry node, List<Object> ids, String idTable) {
    if (ids == null && idTable == null) {
      return node;
    }
    GeometryKey key = GeometryKey.of(node);
    return new ImmutableInResultSetByGeometry.Builder()
        .from(withIds(node, ids, idTable))
        .materializedExtent(Optional.ofNullable(extents.get(key.forExtent())))
        .materializedGeometryTable(Optional.ofNullable(tables.get(key)))
        .build();
  }

  private static InResultSetByGeometry withIds(
      InResultSetByGeometry node, List<Object> ids, String idTable) {
    ImmutableInResultSetByGeometry.Builder builder =
        new ImmutableInResultSetByGeometry.Builder().from(node).args(node.getArgs());
    if (ids != null) {
      builder.materializedValues(ids);
    } else {
      builder.materializedTable(idTable);
    }
    return builder.build();
  }
}
