/*
 * Copyright 2026 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.features.sql.app;

import de.ii.xtraplatform.cql.domain.InResultSetByGeometry;
import de.ii.xtraplatform.features.sql.domain.SqlDialect;
import de.ii.xtraplatform.features.sql.domain.SqlGeometryTests;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;

/**
 * Assembles the SQL of a spatial result-set predicate: a semi-join on the member geometries, {@code
 * EXISTS} a member whose geometry the geometry of the feature meets. The test is made per member,
 * so it cannot be rewritten as a test against the union of the members, and negation yields {@code
 * NOT EXISTS}. The extent of the members, when known, restricts the candidates of the consuming
 * feature type by its spatial index before any member is tested.
 *
 * @param consumerTable the main table of the consuming feature type
 * @param consumerColumn the geometry column of the consuming feature type
 * @param geometry the geometry column, qualified with the alias of the main table
 * @param spatialIndexes the key columns of the spatial indexes that need an index predicate, by
 *     {@code table.column}
 */
record ResultSetGeometryPredicate(
    SqlDialect dialect,
    SqlGeometryTests tests,
    int srid,
    Map<String, String> spatialIndexes,
    String consumerTable,
    String consumerColumn,
    String geometry) {

  static final String ALIAS = "_rsg";
  static final String GEOMETRY_COLUMN = "rs_geometry";
  static final String SHRUNK_COLUMN = "rs_shrunk";
  private static final String MEMBER_GEOMETRY = ALIAS + "." + GEOMETRY_COLUMN;

  /** The predicate against a table that holds the prepared member geometries. */
  String withPreparedMembers(InResultSetByGeometry node, String table) {
    return encode(
        node,
        String.format("%s %s", table, ALIAS),
        "",
        MEMBER_GEOMETRY,
        ALIAS + "." + SHRUNK_COLUMN);
  }

  /**
   * The predicate against the member geometries as selected from the producer table, which are
   * prepared per pair.
   *
   * @param select selects the member geometries as {@link #GEOMETRY_COLUMN}
   * @param with a WITH clause the select depends on, or an empty string
   */
  String withMembers(InResultSetByGeometry node, String select, String with) {
    String linearized = tests.linearized(MEMBER_GEOMETRY);
    return encode(
        node,
        String.format("(%s) %s", select, ALIAS),
        with,
        linearized,
        tests.shrunk(linearized, node.getTolerance()));
  }

  private String encode(
      InResultSetByGeometry node,
      String members,
      String with,
      String memberLinearized,
      String memberShrunk) {
    double tolerance = node.getTolerance();
    String linearized = tests.linearized(geometry);
    String test =
        tolerance > 0
            ? String.format(
                "CASE WHEN %s THEN %s ELSE %s END",
                tests.areaPredicate(geometry),
                tests.intersects(linearized, memberShrunk),
                tests.withinDistance(linearized, memberLinearized, tolerance))
            : tests.intersects(linearized, memberLinearized);
    String exists =
        String.format(
            "EXISTS (%sSELECT 1 FROM %s WHERE %s AND %s)",
            with, members, tests.bboxIntersects(MEMBER_GEOMETRY, geometry, tolerance), test);

    return node.getMaterializedExtent()
        .flatMap(extent -> extentPrefilter(extent, tolerance))
        .map(prefilter -> String.format("(%s AND %s)", prefilter, exists))
        .orElse(exists);
  }

  /**
   * Restricts the candidates of the consuming feature type to those whose bounding box intersects
   * the extent of the members expanded by the tolerance, with the spatial index of the geometry
   * column: with an index predicate where the dialect needs one to use the index, otherwise with
   * the bounding box test of the dialect.
   */
  private Optional<String> extentPrefilter(List<Double> extent, double tolerance) {
    double[] min = {extent.get(0) - tolerance, extent.get(1) - tolerance};
    double[] max = {extent.get(2) + tolerance, extent.get(3) + tolerance};

    return Optional.ofNullable(
            spatialIndexes.get((consumerTable + "." + consumerColumn).toLowerCase(Locale.ROOT)))
        .flatMap(
            keyColumn ->
                dialect.getSpatialIndexPredicate(
                    consumerTable, consumerColumn, "A", keyColumn, min, max))
        .or(() -> tests.bboxIntersectsEnvelope(geometry, min, max, srid));
  }
}
