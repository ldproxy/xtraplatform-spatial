/*
 * Copyright 2022 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.features.sql.domain;

import static de.ii.xtraplatform.cql.domain.ArrayFunction.A_CONTAINEDBY;
import static de.ii.xtraplatform.cql.domain.ArrayFunction.A_CONTAINS;
import static de.ii.xtraplatform.cql.domain.ArrayFunction.A_EQUALS;
import static de.ii.xtraplatform.cql.domain.ArrayFunction.A_OVERLAPS;

import com.google.common.base.Splitter;
import com.google.common.collect.ImmutableMap;
import de.ii.xtraplatform.cql.domain.ArrayFunction;
import de.ii.xtraplatform.cql.domain.SpatialFunction;
import de.ii.xtraplatform.cql.domain.TemporalFunction;
import de.ii.xtraplatform.crs.domain.BoundingBox;
import de.ii.xtraplatform.crs.domain.EpsgCrs;
import de.ii.xtraplatform.features.domain.SchemaBase.Type;
import de.ii.xtraplatform.features.domain.Tuple;
import de.ii.xtraplatform.features.domain.transform.FeaturePropertyTransformerDateFormat;
import de.ii.xtraplatform.features.sql.domain.SchemaSql.PropertyTypeInfo;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.BinaryOperator;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.threeten.extra.Interval;

// CouplingBetweenObjects: the dialect is the hub that hands out the dialect-specific parts of the
// SQL generation (such as its geometry tests), so it refers to each of their types
@SuppressWarnings({
  "PMD.GodClass",
  "PMD.CyclomaticComplexity",
  "PMD.TooManyMethods",
  "PMD.CouplingBetweenObjects"
})
public class SqlDialectPgis implements SqlDialect {

  // the year of an ISO 8601 date, optionally signed, followed by the rest of the value
  private static final Pattern ISO_YEAR = Pattern.compile("^([+-]?\\d{4,})(-.*)$");
  private static final Splitter BBOX_SPLITTER =
      Splitter.onPattern("[(), ]").omitEmptyStrings().trimResults();
  private static final Map<SpatialFunction, String> SPATIAL_OPERATORS_3D =
      new ImmutableMap.Builder<SpatialFunction, String>()
          .put(SpatialFunction.S_INTERSECTS, "ST_3DIntersects")
          .build();
  public static final Map<TemporalFunction, String> TEMPORAL_OPERATORS =
      new ImmutableMap.Builder<TemporalFunction, String>()
          .put(
              TemporalFunction.T_INTERSECTS,
              "OVERLAPS") // "({start1},{end1}) OVERLAPS ({start2},{end2})"
          .build();

  @Override
  public String getId() {
    return SqlDbmsPgis.ID;
  }

  @Override
  public String materializedCte(String name, String query) {
    // PostgreSQL 12+ inlines a CTE that is referenced only once; MATERIALIZED forces a single
    // evaluation, which is what lets a result set be computed once instead of re-evaluated per
    // nesting level.
    return name + " AS MATERIALIZED (" + query + ")";
  }

  @Override
  public boolean supportsResultSetTables() {
    return true;
  }

  @Override
  public Optional<String> resultSetTablePrivilegeQuery() {
    return Optional.of(
        "SELECT current_schema(), coalesce(has_schema_privilege(current_schema(), 'CREATE'),"
            + " false)::text");
  }

  @Override
  public String createResultSetTable(String name, String producerSelect) {
    // UNLOGGED: no WAL, much faster to populate; the table is request-scoped scratch data. It is a
    // regular (not session-TEMP) table so it stays visible to the other pooled connections that run
    // the consuming sub-queries concurrently.
    return String.format("CREATE UNLOGGED TABLE %s AS (%s)", name, producerSelect);
  }

  @Override
  public String createResultSetTableIndex(String name, String valueColumn) {
    return String.format("CREATE INDEX ON %s (%s)", name, valueColumn);
  }

  @Override
  public String dropResultSetTable(String name) {
    return String.format("DROP TABLE IF EXISTS %s", name);
  }

  @Override
  public String createResultSetTableSpatialIndex(String name, String geometryColumn) {
    return String.format("CREATE INDEX ON %s USING GIST (%s)", name, geometryColumn);
  }

  @Override
  public Optional<SqlGeometryTests> getGeometryTests() {
    return Optional.of(SqlGeometryTestsPgis.INSTANCE);
  }

  @Override
  public String applyToWkt(String column, boolean forcePolygonCCW, boolean linearizeCurves) {
    StringBuilder queryBuilder = new StringBuilder(80).append("ST_AsText(");
    if (linearizeCurves) {
      queryBuilder.append("ST_CurveToLine(");
    }
    if (forcePolygonCCW) {
      queryBuilder.append("ST_ForcePolygonCCW(");
    }
    queryBuilder.append(column);
    if (forcePolygonCCW) {
      queryBuilder.append(')');
    }
    if (linearizeCurves) {
      queryBuilder.append(",32,0,1)");
    }
    return queryBuilder.append(')').toString();
  }

  @Override
  public String applyToWkt(String wkt, int srid) {
    return String.format("ST_GeomFromText('%s',%s)", wkt, srid);
  }

  @Override
  public String applyToWkb(String column, boolean forcePolygonCCW, boolean linearizeCurves) {
    StringBuilder binaryBuilder = new StringBuilder(80).append("ST_AsBinary(");
    if (linearizeCurves) {
      binaryBuilder.append("ST_CurveToLine(");
    }
    if (forcePolygonCCW) {
      binaryBuilder.append("ST_ForcePolygonCCW(");
    }
    binaryBuilder.append(column);
    if (forcePolygonCCW) {
      binaryBuilder.append(')');
    }
    if (linearizeCurves) {
      binaryBuilder.append(",32,0,1)");
    }
    return binaryBuilder.append(')').toString();
  }

  @Override
  public String applyToExtent(String column, boolean is3d) {
    return is3d ? String.format("ST_3DExtent(%s)", column) : String.format("ST_Extent(%s)", column);
  }

  @Override
  public Optional<String> getExtentsByCenterQuery(
      String column, String tables, boolean is3d, BinaryOperator<String> groupBy) {
    return Optional.of(
        String.format(
            "SELECT %s FROM %s GROUP BY %s",
            applyToExtent(column, is3d),
            tables,
            groupBy.apply(
                String.format("(ST_XMin(%1$s) + ST_XMax(%1$s)) / 2", column),
                String.format("(ST_YMin(%1$s) + ST_YMax(%1$s)) / 2", column))));
  }

  @Override
  public String castToBigInt(int value) {
    return String.format("%d::bigint", value);
  }

  @Override
  public Optional<BoundingBox> parseExtent(String extent, EpsgCrs crs) {
    if (Objects.isNull(extent) || Objects.isNull(crs)) {
      return Optional.empty();
    }

    List<String> bbox = BBOX_SPLITTER.splitToList(extent);

    if (bbox.size() > 6) {
      return Optional.of(
          BoundingBox.of(
              Double.parseDouble(bbox.get(1)),
              Double.parseDouble(bbox.get(2)),
              Double.parseDouble(bbox.get(3)),
              Double.parseDouble(bbox.get(4)),
              Double.parseDouble(bbox.get(5)),
              Double.parseDouble(bbox.get(6)),
              crs));
    } else if (bbox.size() > 4) {
      return Optional.of(
          BoundingBox.of(
              Double.parseDouble(bbox.get(1)),
              Double.parseDouble(bbox.get(2)),
              Double.parseDouble(bbox.get(3)),
              Double.parseDouble(bbox.get(4)),
              crs));
    }

    return Optional.empty();
  }

  @Override
  public Optional<Interval> parseTemporalExtent(String start, String end, ZoneId timeZone) {
    Instant parsedStart = Objects.isNull(start) ? Instant.MIN : parseInstant(start, timeZone);
    Instant parsedEnd = Objects.isNull(end) ? Instant.MAX : parseInstant(end, timeZone);
    return Optional.of(Interval.of(parsedStart, parsedEnd));
  }

  public static Instant parseInstant(String input, ZoneId timeZone) {
    ZonedDateTime zdt = FeaturePropertyTransformerDateFormat.parse(input, timeZone);

    return zdt.toInstant();
  }

  @Override
  public Tuple<String, Optional<String>> getSpatialOperator(
      SpatialFunction spatialFunction, boolean is3d) {
    return is3d && SPATIAL_OPERATORS_3D.containsKey(spatialFunction)
        ? Tuple.of(SPATIAL_OPERATORS_3D.get(spatialFunction), Optional.empty())
        : SqlDialect.super.getSpatialOperator(spatialFunction, is3d);
  }

  @Override
  public String getTemporalOperator(TemporalFunction temporalFunction) {
    return TEMPORAL_OPERATORS.get(temporalFunction);
  }

  @Override
  public Set<TemporalFunction> getTemporalOperators() {
    return TEMPORAL_OPERATORS.keySet();
  }

  @Override
  public String applyToString(String string) {
    return String.format("%s::varchar", string);
  }

  @Override
  public String applyToDate(String column, Optional<String> format) {
    return format
        .map(f -> String.format("to_date(%s, '%s')", column, f))
        .orElse(String.format("%s::date", column));
  }

  @Override
  public String applyToDatetime(String column, Optional<String> format) {
    return format
        .map(f -> String.format("to_timestamp_tz(%s, '%s')", column, f))
        .orElse(String.format("%s::timestamp(0)", column));
  }

  // without the cast, the column keeps its statistics and indexes; a column with a format holds
  // text and still needs the conversion
  @Override
  public String applyToDatetimeForNativeComparison(String column, Optional<String> format) {
    return format.isPresent() ? applyToDatetime(column, format) : column;
  }

  @Override
  public String applyToDateLiteral(String date) {
    return String.format("DATE '%s'", withEra(date));
  }

  @Override
  public String applyToDatetimeLiteral(String datetime) {
    return String.format("TIMESTAMP '%s'", withEra(datetime));
  }

  // PostgreSQL has no year 0 and no negative years: the ISO 8601 year 0 is 1 BC, -1 is 2 BC etc.
  private static String withEra(String value) {
    Matcher matcher = ISO_YEAR.matcher(value);
    if (!matcher.matches()) {
      return value;
    }
    long year = Long.parseLong(matcher.group(1));
    if (year > 0) {
      return value;
    }
    return String.format("%04d%s BC", 1 - year, matcher.group(2));
  }

  @Override
  public String applyToInstantMin() {
    return "-infinity";
  }

  @Override
  public String applyToInstantMax() {
    return "infinity";
  }

  @Override
  public String applyToDiameter(String geomExpression, boolean is3d) {
    // the bounding box is transformed to a CRS that uses meter for all axes
    if (is3d) {
      if (geomExpression.contains("%1$s") && geomExpression.contains("%2$s")) {
        return String.format(
            geomExpression,
            "%1$sST_3DLength(ST_BoundingDiagonal(Box3D(ST_Transform(ST_Force3DZ(",
            "),4978))))%2$s");
      }
      return String.format(
          "ST_3DLength(ST_BoundingDiagonal(Box3D(ST_Transform(ST_Force3DZ(%s),4978))))",
          geomExpression);
    }
    if (geomExpression.contains("%1$s") && geomExpression.contains("%2$s")) {
      return String.format(
          geomExpression, "%1$sST_Length(ST_BoundingDiagonal(Box2D(ST_Transform(", ",3857))))%2$s");
    }
    return String.format(
        "ST_Length(ST_BoundingDiagonal(Box2D(ST_Transform(%s,3857))))", geomExpression);
  }

  @Override
  @SuppressWarnings("PMD.CyclomaticComplexity")
  public String applyToJsonValue(
      String alias, String column, String path, PropertyTypeInfo typeInfo) {

    if (typeInfo.getInArray()) {
      return String.format("jsonb_path_query_array(%s.%s::jsonb,'$.%s')", alias, column, path);
    }

    String cast = "";
    if (Objects.nonNull(typeInfo.getType())) {
      switch (typeInfo.getType()) {
        case STRING:
        case FLOAT:
        case INTEGER:
        case BOOLEAN:
          cast = getCast(typeInfo.getType());
          break;
        case VALUE:
        case FEATURE_REF:
        case VALUE_ARRAY:
        case FEATURE_REF_ARRAY:
          cast = typeInfo.getValueType().map(this::getCast).orElse(getCast(Type.STRING));
          break;
        default:
          break;
      }
    }

    String finalAlias = alias.isEmpty() ? alias : String.format("%s.", alias);
    if (typeInfo.getType() == Type.VALUE_ARRAY || typeInfo.getType() == Type.FEATURE_REF_ARRAY) {
      if (Objects.isNull(path)) {
        return String.format("%s.%s::jsonb", alias, column);
      } else if (path.contains(".")) {
        return String.format("(%s%s #> '{%s}')", finalAlias, column, path.replaceAll("\\.", ","));
      }
      return String.format("(%s%s -> '%s')", finalAlias, column, path);
    }

    if (Objects.isNull(path)) {
      return String.format("%s%s%s", finalAlias, column, cast);
    } else if (path.contains(".")) {
      return String.format(
          "(%s%s #>> '{%s}')%s", finalAlias, column, path.replaceAll("\\.", ","), cast);
    }
    return String.format("(%s%s ->> '%s')%s", finalAlias, column, path, cast);
  }

  private String getCast(Type valueType) {
    switch (valueType) {
      case FLOAT:
        return "::double";
      case INTEGER:
        return "::integer";
      case BOOLEAN:
        return "::boolean";
      case STRING:
      default:
        return "::varchar";
    }
  }

  @Override
  @SuppressWarnings("PMD.CyclomaticComplexity")
  public String applyToJsonArrayOp(
      ArrayFunction op, boolean notInverse, String mainExpression, String jsonValueArray) {
    if (notInverse ? op == A_CONTAINS : op == A_CONTAINEDBY) {
      String arrayQuery = String.format(" @> '%s'", jsonValueArray);
      return String.format(mainExpression, "", arrayQuery);
    } else if (op == A_EQUALS) {
      String arrayQuery = String.format(" = '%s'", jsonValueArray);
      return String.format(mainExpression, "", arrayQuery);
    } else if (op == A_OVERLAPS) {
      throw new IllegalArgumentException("A_OVERLAPS is not supported in JSON columns.");
    } else if (notInverse ? op == A_CONTAINEDBY : op == A_CONTAINS) {
      String arrayQuery = String.format(" <@ '%s'", jsonValueArray);
      return String.format(mainExpression, "", arrayQuery);
    }
    throw new IllegalStateException("unexpected array operator: " + op);
  }

  @Override
  public String applyToJsonArrayLike(String mainExpression, String pattern) {
    return String.format(
        mainExpression,
        "EXISTS (SELECT 1 FROM jsonb_array_elements_text((",
        String.format(
            ")::jsonb) AS alike_item WHERE alike_item LIKE %s%s)", pattern, getLikeEscapeClause()));
  }

  @Override
  public String escapeString(String value) {
    return value.replaceAll("'", "''");
  }
}
