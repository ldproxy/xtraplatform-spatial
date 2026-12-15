/*
 * Copyright 2022 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.features.sql.domain;

import de.ii.xtraplatform.features.domain.FeatureProviderConnector;
import de.ii.xtraplatform.features.domain.SchemaBase.Type;
import de.ii.xtraplatform.features.domain.SortKey;
import de.ii.xtraplatform.features.domain.SortKey.Direction;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.immutables.value.Value;

@Value.Immutable
public interface SqlQueryOptions extends FeatureProviderConnector.QueryOptions {

  /** The name of the sort key column with the rank of a feature in the requested sort order. */
  String RANK_SORT_KEY = "CSKEY_RANK";

  static SqlQueryOptions withColumnTypes(Class<?>... columnTypes) {
    return withColumnTypes(Arrays.asList(columnTypes));
  }

  static SqlQueryOptions single() {
    return withColumnTypes(String.class);
  }

  static SqlQueryOptions tuple() {
    return withColumnTypes(String.class, String.class);
  }

  static SqlQueryOptions ddl() {
    return withColumnTypes();
  }

  static SqlQueryOptions ignoreResults() {
    return withColumnTypes();
  }

  static SqlQueryOptions mutation() {
    return withColumnTypes();
  }

  static SqlQueryOptions withColumnTypes(List<Class<?>> columnTypes) {
    return new ImmutableSqlQueryOptions.Builder().customColumnTypes(columnTypes).build();
  }

  Optional<SqlQuerySchema> getTableSchema();

  Optional<String> getType();

  List<SortKey> getCustomSortKeys();

  List<Class<?>> getCustomColumnTypes();

  @Value.Default
  default boolean isHitsOnly() {
    return false;
  }

  @Value.Default
  default int getContainerPriority() {
    return 0;
  }

  /** Index of the query in a multi-query that this query belongs to. */
  @Value.Default
  default int getQueryIndex() {
    return 0;
  }

  @Value.Default
  default int getChunkSize() {
    return 1000;
  }

  /**
   * JDBC fetch size for the result set. When greater than 0, the query is executed inside a
   * transaction so the database driver can use a server-side cursor and stream rows instead of
   * buffering the whole result set in memory. Used for single-shot (unpaged) queries.
   */
  @Value.Default
  default int getFetchSize() {
    return 0;
  }

  /**
   * When enabled, the query is subscribed on a worker thread so that several such queries can
   * execute concurrently (the blocking JDBC connection provider otherwise runs every query on the
   * single subscribing thread). Used for the concurrent single-shot value phase.
   */
  @Value.Default
  default boolean isParallel() {
    return false;
  }

  @Value.Default
  default boolean isGeometryWkb() {
    return false;
  }

  /**
   * With custom sort keys, the value queries select the rank of the feature in the requested sort
   * order as a single sort key column, instead of the values of the custom sort keys.
   */
  @Value.Derived
  default int getNumberOfCustomSortKeyColumns() {
    return getCustomSortKeys().isEmpty() ? 0 : 1;
  }

  @Value.Derived
  default List<String> getSortKeys() {
    return Stream.concat(
            getCustomSortKeys().isEmpty() ? Stream.<String>empty() : Stream.of(RANK_SORT_KEY),
            getTableSchema()
                .map(attributesContainer -> attributesContainer.getSortKeys().stream())
                .orElse(Stream.empty()))
        .collect(Collectors.toList());
  }

  @Value.Derived
  default List<SortKey.Direction> getSortDirections() {
    return Stream.concat(
            getCustomSortKeys().isEmpty()
                ? Stream.<SortKey.Direction>empty()
                : Stream.of(Direction.ASCENDING),
            getTableSchema()
                .map(
                    attributesContainer ->
                        attributesContainer.getSortKeys().stream().map(s -> Direction.ASCENDING))
                .orElse(Stream.empty()))
        .collect(Collectors.toList());
  }

  @Value.Derived
  default List<Class<?>> getColumnTypes() {
    List<Class<?>> columnTypes = new ArrayList<>();

    // NOTE: use actual types?
    getTableSchema()
        .ifPresent(
            table ->
                table.getColumns().stream()
                    .forEach(
                        column ->
                            columnTypes.add(
                                (column.getType() == Type.GEOMETRY && isGeometryWkb())
                                        || column.getType() == Type.ENCRYPTED
                                    ? byte[].class
                                    : String.class)));

    columnTypes.addAll(getCustomColumnTypes());

    return columnTypes;
  }

  @Value.Derived
  default boolean isPlain() {
    return !getTableSchema().isPresent();
  }
}
