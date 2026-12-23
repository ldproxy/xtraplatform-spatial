/*
 * Copyright 2022 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.features.sql.domain;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import de.ii.xtraplatform.cql.domain.ArrayFunction;
import de.ii.xtraplatform.cql.domain.SpatialFunction;
import de.ii.xtraplatform.cql.domain.TemporalFunction;
import de.ii.xtraplatform.crs.domain.BoundingBox;
import de.ii.xtraplatform.crs.domain.EpsgCrs;
import de.ii.xtraplatform.features.domain.Tuple;
import de.ii.xtraplatform.features.sql.domain.SchemaSql.PropertyTypeInfo;
import java.time.ZoneId;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.BinaryOperator;
import org.threeten.extra.Interval;

@SuppressWarnings("PMD.TooManyMethods")
public interface SqlDialect {

  Map<SpatialFunction, String> SPATIAL_OPERATORS =
      new ImmutableMap.Builder<SpatialFunction, String>()
          .put(SpatialFunction.S_EQUALS, "ST_Equals")
          .put(SpatialFunction.S_DISJOINT, "ST_Disjoint")
          .put(SpatialFunction.S_TOUCHES, "ST_Touches")
          .put(SpatialFunction.S_WITHIN, "ST_Within")
          .put(SpatialFunction.S_OVERLAPS, "ST_Overlaps")
          .put(SpatialFunction.S_CROSSES, "ST_Crosses")
          .put(SpatialFunction.S_INTERSECTS, "ST_Intersects")
          .put(SpatialFunction.S_CONTAINS, "ST_Contains")
          .build();

  Map<SpatialFunction, String> SPATIAL_OPERATORS_3D =
      new ImmutableMap.Builder<SpatialFunction, String>().build();

  /**
   * The spatial operators for which a match implies that the bounding boxes of both operands
   * intersect. Only for these may a bounding box predicate from a spatial index be added as a
   * conjunct: the conjunct is then implied by the exact predicate, so it changes neither the result
   * nor the meaning of the predicate under negation.
   *
   * <p>{@code S_DISJOINT} is absent because two geometries can be disjoint while being arbitrarily
   * far apart, so a bounding box predicate would discard matching rows.
   */
  Set<SpatialFunction> SPATIAL_OPERATORS_IMPLYING_BBOX_INTERSECTION =
      ImmutableSet.of(
          SpatialFunction.S_EQUALS,
          SpatialFunction.S_TOUCHES,
          SpatialFunction.S_WITHIN,
          SpatialFunction.S_OVERLAPS,
          SpatialFunction.S_CROSSES,
          SpatialFunction.S_INTERSECTS,
          SpatialFunction.S_CONTAINS);

  String getId();

  String applyToWkt(String column, boolean forcePolygonCCW, boolean linearizeCurves);

  String applyToWkt(String wkt, int srid);

  String applyToWkb(String column, boolean forcePolygonCCW, boolean linearizeCurves);

  String applyToExtent(String column, boolean is3d);

  /**
   * The extents of groups of geometries. The groups are derived from the centers of the bounding
   * boxes of the geometries.
   *
   * @param column the geometry column
   * @param tables the tables with the geometries, everything after {@code FROM}
   * @param groupBy derives the expressions to group by from the expressions for the x and y
   *     coordinate of the center
   * @return the query with one extent per row, see {@link #parseExtent(String, EpsgCrs)}; empty, if
   *     extents of groups of geometries are not supported
   */
  default Optional<String> getExtentsByCenterQuery(
      String column, String tables, boolean is3d, BinaryOperator<String> groupBy) {
    return Optional.empty();
  }

  String applyToString(String string);

  String applyToDate(String column, Optional<String> format);

  String applyToDatetime(String column, Optional<String> format);

  /**
   * The datetime column as compared in a filter when the provider compares datetime values in the
   * type of the column. The default keeps the conversion of {@link #applyToDatetime}.
   */
  default String applyToDatetimeForNativeComparison(String column, Optional<String> format) {
    return applyToDatetime(column, format);
  }

  String applyToDateLiteral(String date);

  String applyToDatetimeLiteral(String datetime);

  String applyToInstantMin();

  String applyToInstantMax();

  String applyToDiameter(String geomExpression, boolean is3d);

  String applyToJsonValue(String alias, String column, String path, PropertyTypeInfo typeInfo);

  default String applyToJsonArrayOp(
      ArrayFunction op, boolean notInverse, String mainExpression, String jsonValueArray) {
    throw new IllegalArgumentException(
        "Arrays as queryables are not supported for this feature provider.");
  }

  /**
   * @param mainExpression the filter expression for the array in the JSON document, with the
   *     placeholders {@code %1$s} and {@code %2$s} around the array value
   * @param pattern the LIKE pattern
   * @return a predicate that is true, if one of the array items matches the pattern
   */
  default String applyToJsonArrayLike(String mainExpression, String pattern) {
    throw new IllegalArgumentException(
        "Arrays as queryables are not supported for this feature provider.");
  }

  default String applyToAsIds() {
    return " AS IDS";
  }

  default String applyToLimitAndOffset(long limit, long offset) {
    if (limit > 0 && offset > 0) {
      return String.format(" LIMIT %d OFFSET %d", limit, offset);
    } else if (limit > 0) {
      return applyToLimit(limit);
    } else if (offset > 0) {
      return applyToOffset(offset);
    }

    return "";
  }

  default String applyToLimit(long limit) {
    return String.format(" LIMIT %d", limit);
  }

  default String applyToOffset(long offset) {
    return String.format(" OFFSET %d", offset);
  }

  default String applyToNoTable(String select) {
    return select;
  }

  /**
   * Render a common table expression that is guaranteed to be evaluated only once. The default is a
   * plain {@code name AS (query)}; dialects that would otherwise inline a single-reference CTE
   * (PostgreSQL 12+) must force materialization.
   */
  default String materializedCte(String name, String query) {
    return name + " AS (" + query + ")";
  }

  /**
   * Whether result sets that exceed the materialization cap can be materialized into a (temporary)
   * table that consumers join, instead of being re-derived inline in every consumer. Dialects that
   * return {@code false} keep the inline re-evaluation fallback.
   */
  default boolean supportsResultSetTables() {
    return false;
  }

  /**
   * A query whose single row has two text columns: the schema in which a result-set table is
   * created (the first schema of the search path) and {@code true} if the role may create tables in
   * it. Empty if the dialect cannot tell; tables are then assumed to be possible.
   */
  default Optional<String> resultSetTablePrivilegeQuery() {
    return Optional.empty();
  }

  /** DDL to materialize a result-set producer into a session-independent table once. */
  default String createResultSetTable(String name, String producerSelect) {
    throw new UnsupportedOperationException();
  }

  /** DDL to index the value column of a materialized result-set table. */
  default String createResultSetTableIndex(String name, String valueColumn) {
    throw new UnsupportedOperationException();
  }

  /** DDL to drop a materialized result-set table if it exists. */
  default String dropResultSetTable(String name) {
    throw new UnsupportedOperationException();
  }

  /**
   * The geometry tests of a spatial selection against a result set ({@code inResultSetByGeometry}),
   * or an empty optional if the dialect does not implement them.
   */
  default Optional<SqlGeometryTests> getGeometryTests() {
    return Optional.empty();
  }

  /** DDL to add a spatial index on a geometry column of a materialized result-set table. */
  default String createResultSetTableSpatialIndex(String name, String geometryColumn) {
    throw new UnsupportedOperationException();
  }

  String castToBigInt(int value);

  Optional<BoundingBox> parseExtent(String extent, EpsgCrs crs);

  /**
   * @param start the earliest start, or null if the start is unbounded
   * @param end the latest end, or null if the end is unbounded
   * @param timeZone the time zone of values without an offset
   * @return the temporal extent
   */
  Optional<Interval> parseTemporalExtent(String start, String end, ZoneId timeZone);

  String escapeString(String value);

  /**
   * The clause that declares the escape character of a LIKE predicate. A wildcard that is preceded
   * by the escape character is matched literally. Without the clause the escape character differs
   * between backends, PostgreSQL uses the backslash, SQLite has no escape character at all.
   */
  default String getLikeEscapeClause() {
    return " ESCAPE '\\'";
  }

  default Tuple<String, Optional<String>> getSpatialOperator(
      SpatialFunction spatialFunction, boolean is3d) {
    return is3d && SPATIAL_OPERATORS_3D.containsKey(spatialFunction)
        ? Tuple.of(SPATIAL_OPERATORS_3D.get(spatialFunction), Optional.empty())
        : Tuple.of(SPATIAL_OPERATORS.get(spatialFunction), Optional.empty());
  }

  default String getSpatialOperatorMatch(SpatialFunction spatialFunction) {
    return "";
  }

  /**
   * Returns a predicate that restricts the rows to those whose geometry bounding box intersects the
   * bounding box given as {@code min}/{@code max}, evaluated with a spatial index on {@code
   * table}.{@code column}, or an empty optional if the dialect cannot use a spatial index that way.
   *
   * <p>The predicate is a conjunct that is added to the exact spatial predicate, never a
   * replacement for it. Dialects whose spatial operators already consult the spatial index by
   * themselves (such as PostGIS, where {@code ST_Intersects} includes the {@code &&} bounding box
   * operator) do not implement this.
   *
   * @param table the table holding the geometry column
   * @param column the geometry column
   * @param alias the alias the table is referenced by in the query
   * @param keyColumn the column of the table that the index entries are keyed on
   * @param min the lower corner of the bounding box, in the native CRS
   * @param max the upper corner of the bounding box, in the native CRS
   */
  @SuppressWarnings("PMD.UseVarargs")
  default Optional<String> getSpatialIndexPredicate(
      String table, String column, String alias, String keyColumn, double[] min, double[] max) {
    return Optional.empty();
  }

  default String getTemporalOperator(TemporalFunction temporalFunction) {
    // this is implementation specific
    return null;
  }

  default Set<TemporalFunction> getTemporalOperators() {
    return ImmutableSet.of();
  }

  /**
   * Renders a column that a sub-decoder produces from an expression: the {@code $T$} placeholders
   * of the expression are resolved to {@code table}, a geometry is wrapped for output, and the
   * result is aliased to {@code name}.
   *
   * @param geometryOperation {@link SqlQueryColumn.Operation#WKB} or {@link
   *     SqlQueryColumn.Operation#WKT} when the expression yields a geometry that has to be wrapped
   *     for output in that encoding, empty when it does not. The encoding is a per-provider setting
   *     ({@code queryGeneration.geometryEncoding}) and a dialect is shared by all providers of its
   *     DBMS, so it has to be passed in rather than held by the dialect.
   * @param forcePolygonCCW whether the geometry has to be returned with counter-clockwise polygons
   * @param linearizeCurves whether curves in the geometry have to be linearized
   */
  default String applyToExpression(
      String table,
      String name,
      Map<String, String> subDecoderPaths,
      Optional<SqlQueryColumn.Operation> geometryOperation,
      boolean forcePolygonCCW,
      boolean linearizeCurves) {
    if (subDecoderPaths.isEmpty()) {
      return name;
    }

    String expression =
        subDecoderPaths.values().iterator().next().replaceAll("\\$(?:t|T|table)\\$", table);

    if (geometryOperation.filter(SqlQueryColumn.Operation.WKB::equals).isPresent()) {
      expression = applyToWkb(expression, forcePolygonCCW, linearizeCurves);
    } else if (geometryOperation.filter(SqlQueryColumn.Operation.WKT::equals).isPresent()) {
      expression = applyToWkt(expression, forcePolygonCCW, linearizeCurves);
    }

    return String.format("(%s) AS %s", expression, name);
  }
}
