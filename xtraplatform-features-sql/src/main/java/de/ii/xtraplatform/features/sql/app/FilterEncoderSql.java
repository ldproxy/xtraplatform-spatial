/*
 * Copyright 2022 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.features.sql.app;

import static de.ii.xtraplatform.cql.domain.ArrayFunction.A_CONTAINEDBY;
import static de.ii.xtraplatform.cql.domain.ArrayFunction.A_CONTAINS;
import static de.ii.xtraplatform.cql.domain.ArrayFunction.A_EQUALS;
import static de.ii.xtraplatform.cql.domain.ArrayFunction.A_OVERLAPS;
import static de.ii.xtraplatform.cql.domain.In.ID_PLACEHOLDER;
import static de.ii.xtraplatform.features.domain.SchemaBase.Type.DATE;
import static de.ii.xtraplatform.features.domain.SchemaBase.Type.DATETIME;
import static de.ii.xtraplatform.features.domain.SchemaBase.Type.FEATURE_REF_ARRAY;
import static de.ii.xtraplatform.features.domain.SchemaBase.Type.VALUE_ARRAY;

import com.google.common.base.Splitter;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import de.ii.xtraplatform.cql.domain.And;
import de.ii.xtraplatform.cql.domain.ArrayFunction;
import de.ii.xtraplatform.cql.domain.ArrayLiteral;
import de.ii.xtraplatform.cql.domain.Bbox;
import de.ii.xtraplatform.cql.domain.Between;
import de.ii.xtraplatform.cql.domain.BinaryArrayOperation;
import de.ii.xtraplatform.cql.domain.BinaryScalarOperation;
import de.ii.xtraplatform.cql.domain.BinarySpatialOperation;
import de.ii.xtraplatform.cql.domain.BinaryTemporalOperation;
import de.ii.xtraplatform.cql.domain.BooleanValue2;
import de.ii.xtraplatform.cql.domain.Cql;
import de.ii.xtraplatform.cql.domain.Cql.Format;
import de.ii.xtraplatform.cql.domain.Cql2Expression;
import de.ii.xtraplatform.cql.domain.CqlBuiltInFunctions;
import de.ii.xtraplatform.cql.domain.CqlNode;
import de.ii.xtraplatform.cql.domain.CqlToText;
import de.ii.xtraplatform.cql.domain.CustomFunction;
import de.ii.xtraplatform.cql.domain.Function;
import de.ii.xtraplatform.cql.domain.GeometryNode;
import de.ii.xtraplatform.cql.domain.In;
import de.ii.xtraplatform.cql.domain.InResultSet;
import de.ii.xtraplatform.cql.domain.InResultSetByGeometry;
import de.ii.xtraplatform.cql.domain.InResultSetByKey;
import de.ii.xtraplatform.cql.domain.IsNull;
import de.ii.xtraplatform.cql.domain.Like;
import de.ii.xtraplatform.cql.domain.Not;
import de.ii.xtraplatform.cql.domain.Operand;
import de.ii.xtraplatform.cql.domain.Parameter;
import de.ii.xtraplatform.cql.domain.Property;
import de.ii.xtraplatform.cql.domain.ResultSetReference;
import de.ii.xtraplatform.cql.domain.Scalar;
import de.ii.xtraplatform.cql.domain.ScalarLiteral;
import de.ii.xtraplatform.cql.domain.SpatialFunction;
import de.ii.xtraplatform.cql.domain.SpatialOperation;
import de.ii.xtraplatform.cql.domain.Temporal;
import de.ii.xtraplatform.cql.domain.TemporalLiteral;
import de.ii.xtraplatform.cql.domain.TemporalOperation;
import de.ii.xtraplatform.crs.domain.BoundingBox;
import de.ii.xtraplatform.crs.domain.CrsInfo;
import de.ii.xtraplatform.crs.domain.CrsTransformer;
import de.ii.xtraplatform.crs.domain.CrsTransformerFactory;
import de.ii.xtraplatform.crs.domain.EpsgCrs;
import de.ii.xtraplatform.features.domain.FeatureSchema;
import de.ii.xtraplatform.features.domain.SchemaBase;
import de.ii.xtraplatform.features.domain.SchemaConstraints;
import de.ii.xtraplatform.features.domain.Tuple;
import de.ii.xtraplatform.features.sql.domain.SchemaSql;
import de.ii.xtraplatform.features.sql.domain.SchemaSql.PropertyTypeInfo;
import de.ii.xtraplatform.features.sql.domain.SqlDialect;
import de.ii.xtraplatform.features.sql.domain.SqlGeometryTests;
import de.ii.xtraplatform.features.sql.domain.SqlQueryColumn;
import de.ii.xtraplatform.features.sql.domain.SqlQueryColumn.Operation;
import de.ii.xtraplatform.features.sql.domain.SqlQueryJoin;
import de.ii.xtraplatform.features.sql.domain.SqlQueryMapping;
import de.ii.xtraplatform.features.sql.domain.SqlQuerySchema;
import de.ii.xtraplatform.features.sql.domain.SqlQueryTable;
import de.ii.xtraplatform.geometries.domain.Axes;
import de.ii.xtraplatform.geometries.domain.Geometry;
import de.ii.xtraplatform.geometries.domain.Polygon;
import de.ii.xtraplatform.geometries.domain.PositionList;
import de.ii.xtraplatform.geometries.domain.transform.CoordinatesTransformer;
import de.ii.xtraplatform.geometries.domain.transform.ImmutableCrsTransform;
import de.ii.xtraplatform.geometries.domain.transform.MinMaxDeriver;
import java.io.IOException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.threeten.extra.Interval;

@SuppressWarnings({
  "PMD.CouplingBetweenObjects",
  "PMD.TooManyStaticImports",
  "PMD.GodClass",
  "PMD.CyclomaticComplexity",
  "PMD.TooManyMethods",
  "PMD.NcssCount"
})
public class FilterEncoderSql {

  private static final Logger LOGGER = LoggerFactory.getLogger(FilterEncoderSql.class);

  static final String ROW_NUMBER = "row_number";
  static final Splitter ARRAY_SPLITTER = Splitter.on(",").trimResults().omitEmptyStrings();

  // output column alias of every result-set CTE; consumers reference it as `SELECT <col> FROM
  // <cte>`
  /** Stable name of the single value column projected by a result-set producer. */
  public static final String RESULT_SET_VALUE_COLUMN = "rs_value";

  private static final String CTE_VALUE_COL = RESULT_SET_VALUE_COLUMN;
  private static final String DYNAMIC_REF_TYPE = "DYNAMIC";

  private static final String PLACEHOLDER_1 = "%1$s";
  private static final String PLACEHOLDER_2 = "%2$s";
  private static final String PLACEHOLDER_PAIR = "%%1$s%1$s%%2$s";
  private static final String PLACEHOLDER_1_OPEN = "%1$s(";
  private static final String PLACEHOLDER_2_CLOSE = ")%2$s";
  // Expressions are assembled with String.format, so a percent sign in a value of the filter must
  // not be part of an expression before the SQL is complete. It is written as this noncharacter
  // until then, see maskPercent and toSql.
  private static final char MASKED_PERCENT = '\uFFFF';
  private static final String SQL_WHERE = " WHERE ";
  private static final String FORMAT_QUALIFIED_COLUMN = "%s.%s";
  private static final String FORMAT_COALESCE = "COALESCE(%s,%s)";
  private static final String FORMAT_COLLATE = "%s COLLATE \"%s\"";
  private static final String ERROR_UNKNOWN_PROPERTY = "Filter is invalid. Unknown property: %s";
  private static final String ERROR_UNBOUND_PARAMETER = "Filter is invalid. Unbound parameter: %s";
  private static final String ERROR_ACCENTI_UNSUPPORTED = "ACCENTI() is not supported by this API.";
  private static final String ROUTE_SEGMENT = "_route_";
  private static final String JSON_SUB_DECODER = "JSON";
  private static final String REGEX_STRIP_QUOTES = "^\"|\"$";
  private static final String HALF_BOUNDED_MIN = "'..'";
  private static final String FORMAT_OPERATOR_VALUE = " %s %s";
  private static final String DUMMY_PLACEHOLDER = "DUMMY";
  private static final String FORMAT_VALUE_OPERATOR_VALUE = "%s %s %s";
  private static final String FORMAT_LIKE_OPERATION = "%s %s %s%s";
  private static final String SQL_SELECT_START = "(SELECT";
  private static final String FORMAT_INTERVAL = "(%s,%s)";
  private static final String ERROR_ARRAY_BOTH_PROPERTIES =
      "Array predicates with property references on both sides are not supported.";
  private static final String REGEX_STRIP_BRACKETS = "\\[|\\]";
  private static final String SQL_TRUE = "1=1";
  private static final String SQL_FALSE = "1=0";
  private static final String FORMAT_IN = " IN %1$s";
  // Alias of the result set in the semi-join of a composite-key predicate.
  private static final String RESULT_SET_ALIAS = ResultSetKeyPredicate.ALIAS;
  // Alias of the member geometries in the semi-join of a spatial result-set predicate.
  private static final String RESULT_SET_GEOMETRY_ALIAS = ResultSetGeometryPredicate.ALIAS;

  /**
   * Column of the member geometries of a spatial result set, linearized in a materialized table.
   */
  public static final String RESULT_SET_GEOMETRY_COLUMN =
      ResultSetGeometryPredicate.GEOMETRY_COLUMN;

  /** Column of the shrunk member geometries in a materialized table of a spatial result set. */
  public static final String RESULT_SET_SHRUNK_COLUMN = ResultSetGeometryPredicate.SHRUNK_COLUMN;

  private static final String SQL_NEVER = "1 = 0";
  // the SQL types a key value is converted to when the key parts of producer and consumer differ
  private static final Map<SchemaBase.Type, String> KEY_CAST_TYPES =
      Map.of(
          SchemaBase.Type.INTEGER, "BIGINT",
          SchemaBase.Type.FLOAT, "DOUBLE PRECISION",
          SchemaBase.Type.STRING, "VARCHAR");
  private static final String SQL_AND = " AND ";
  private static final Pattern SEMI_JOIN =
      Pattern.compile("^A\\.(\\w+) IN \\((SELECT .*)\\)$", Pattern.DOTALL);

  private final EpsgCrs nativeCrs;
  private final SqlDialect sqlDialect;
  private final CrsTransformerFactory crsTransformerFactory;
  private final CrsInfo crsInfo;
  private final Cql cql;
  private final String accentiCollation;
  private final Map<String, CustomFunction> customFunctions;
  private final java.util.function.Function<String, Optional<SqlQueryMapping>> mappingResolver;
  // geometry columns with a spatial index that the query has to name explicitly, keyed by
  // "table.column" in lower case and mapped to the column the index is keyed on; see
  // SqlDbmsAdapter.getSpatialIndexes
  private final Map<String, String> spatialIndexes;
  private final boolean nativeDatetimeComparison;
  BiFunction<Geometry<?>, Optional<EpsgCrs>, Geometry<?>> coordinatesTransformer;

  public FilterEncoderSql(
      EpsgCrs nativeCrs,
      SqlDialect sqlDialect,
      CrsTransformerFactory crsTransformerFactory,
      CrsInfo crsInfo,
      Cql cql,
      String accentiCollation) {
    this(nativeCrs, sqlDialect, crsTransformerFactory, crsInfo, cql, List.of(), accentiCollation);
  }

  public FilterEncoderSql(
      EpsgCrs nativeCrs,
      SqlDialect sqlDialect,
      CrsTransformerFactory crsTransformerFactory,
      CrsInfo crsInfo,
      Cql cql,
      List<CustomFunction> customFunctions,
      String accentiCollation) {
    this(
        nativeCrs,
        sqlDialect,
        crsTransformerFactory,
        crsInfo,
        cql,
        customFunctions,
        accentiCollation,
        type -> Optional.empty());
  }

  public FilterEncoderSql(
      EpsgCrs nativeCrs,
      SqlDialect sqlDialect,
      CrsTransformerFactory crsTransformerFactory,
      CrsInfo crsInfo,
      Cql cql,
      List<CustomFunction> customFunctions,
      String accentiCollation,
      java.util.function.Function<String, Optional<SqlQueryMapping>> mappingResolver) {
    this(
        nativeCrs,
        sqlDialect,
        crsTransformerFactory,
        crsInfo,
        cql,
        customFunctions,
        accentiCollation,
        mappingResolver,
        Map.of());
  }

  public FilterEncoderSql(
      EpsgCrs nativeCrs,
      SqlDialect sqlDialect,
      CrsTransformerFactory crsTransformerFactory,
      CrsInfo crsInfo,
      Cql cql,
      List<CustomFunction> customFunctions,
      String accentiCollation,
      java.util.function.Function<String, Optional<SqlQueryMapping>> mappingResolver,
      Map<String, String> spatialIndexes) {
    this(
        nativeCrs,
        sqlDialect,
        crsTransformerFactory,
        crsInfo,
        cql,
        customFunctions,
        accentiCollation,
        mappingResolver,
        spatialIndexes,
        false);
  }

  public FilterEncoderSql(
      EpsgCrs nativeCrs,
      SqlDialect sqlDialect,
      CrsTransformerFactory crsTransformerFactory,
      CrsInfo crsInfo,
      Cql cql,
      List<CustomFunction> customFunctions,
      String accentiCollation,
      java.util.function.Function<String, Optional<SqlQueryMapping>> mappingResolver,
      Map<String, String> spatialIndexes,
      boolean nativeDatetimeComparison) {
    this.spatialIndexes = spatialIndexes;
    this.nativeDatetimeComparison = nativeDatetimeComparison;
    this.nativeCrs = nativeCrs;
    this.sqlDialect = sqlDialect;
    this.crsTransformerFactory = crsTransformerFactory;
    this.crsInfo = crsInfo;
    this.cql = cql;
    this.accentiCollation = accentiCollation;
    this.mappingResolver = mappingResolver;
    this.customFunctions =
        ImmutableMap.copyOf(
            CqlBuiltInFunctions.prependBuiltInFunctions(customFunctions).stream()
                .collect(
                    Collectors.toMap(
                        function -> function.getName().toUpperCase(Locale.ROOT),
                        function -> function,
                        (left, right) -> right)));
    this.coordinatesTransformer = this::transformCoordinatesIfNecessary;
  }

  /**
   * Adds the spatial index predicate of the dialect to an exact spatial predicate, as a conjunct.
   *
   * <p>The conjunct is only added where it is implied by the exact predicate, so that it can change
   * neither the result nor the meaning of the predicate under negation: the operator has to be one
   * whose match implies that the bounding boxes intersect, the geometry has to be a column of the
   * main table that a spatial index is known for, and the other operand has to be a geometry
   * literal whose bounding box is known.
   *
   * @param literalEnvelopes the bounding boxes of the geometry literals of the filter being
   *     encoded, keyed by the SQL they were encoded to
   * @param acceleratedPredicates records the added conjunct, so that {@link
   *     #withoutSpatialIndexPredicates} can drop it again under a negation
   * @param geometryTableAndColumn resolves the table and column of the geometry operand, evaluated
   *     only once everything else already matched
   */
  private String withSpatialIndexPredicate(
      SpatialFunction operator,
      List<String> children,
      String mainExpression,
      String predicate,
      Map<String, double[][]> literalEnvelopes,
      Map<String, String> acceleratedPredicates,
      Supplier<Optional<Tuple<String, String>>> geometryTableAndColumn) {
    if (spatialIndexes.isEmpty()
        || !SqlDialect.SPATIAL_OPERATORS_IMPLYING_BBOX_INTERSECTION.contains(operator)
        // Only the direct conjunct form of a property reference addresses the geometry as a column
        // of the main table (see visit(Property)). In the semi-join form the geometry belongs to a
        // joined table, where the predicate would have to go inside the subquery instead.
        || !(mainExpression.startsWith("%1$s") && mainExpression.endsWith("%2$s"))) {
      return predicate;
    }

    double[][] envelope =
        children.stream()
            .map(literalEnvelopes::get)
            .filter(Objects::nonNull)
            .findFirst()
            .orElse(null);

    if (Objects.isNull(envelope)) {
      return predicate;
    }

    return geometryTableAndColumn
        .get()
        .flatMap(
            tableColumn ->
                Optional.ofNullable(
                        spatialIndexes.get(
                            String.format("%s.%s", tableColumn.first(), tableColumn.second())
                                .toLowerCase(Locale.ROOT)))
                    .flatMap(
                        keyColumn ->
                            sqlDialect.getSpatialIndexPredicate(
                                tableColumn.first(),
                                tableColumn.second(),
                                "A",
                                keyColumn,
                                envelope[0],
                                envelope[1])))
        .map(
            indexPredicate -> {
              String accelerated = String.format("(%s AND %s)", indexPredicate, predicate);
              // remembered so that a negation can drop it again, see
              // withoutSpatialIndexPredicates
              acceleratedPredicates.put(accelerated, predicate);
              return accelerated;
            })
        .orElse(predicate);
  }

  /**
   * Removes the spatial index predicates that were added to the operand of a negation.
   *
   * <p>The conjunct is implied by the exact predicate for every row that has a geometry, so adding
   * it changes nothing there, negated or not. A row whose geometry is NULL is the exception: it has
   * no entry in the spatial index, so the conjunct is false for it, while the exact predicate is
   * NULL. Both keep the row out of a positive result, but negated the one yields true and the other
   * NULL. Dropping the conjunct under a negation keeps that case as it was.
   */
  private static String withoutSpatialIndexPredicates(
      String expression, Map<String, String> acceleratedPredicates) {
    String withoutIndexPredicates = expression;

    for (Entry<String, String> accelerated : acceleratedPredicates.entrySet()) {
      withoutIndexPredicates =
          withoutIndexPredicates.replace(accelerated.getKey(), accelerated.getValue());
    }

    return withoutIndexPredicates;
  }

  // a JSON value is text, temporal operators and literals need a date or timestamp
  private String temporalJsonValue(String jsonValue, PropertyTypeInfo typeInfo) {
    if (Objects.isNull(typeInfo) || typeInfo.getInArray()) {
      return jsonValue;
    }
    if (typeInfo.getType() == DATE) {
      return sqlDialect.applyToDate(jsonValue, Optional.empty());
    }
    if (typeInfo.getType() == DATETIME) {
      return sqlDialect.applyToDatetime(jsonValue, Optional.empty());
    }
    return jsonValue;
  }

  /**
   * The bounding box of a geometry literal, derived after the same transformation that {@link
   * de.ii.xtraplatform.cql.domain.CqlToText} applies before encoding it, so that the bounding box
   * is guaranteed to describe the geometry that ends up in the query. Null for an empty geometry.
   */
  private String datetimeColumn(String qualifiedColumn, Optional<String> format) {
    return nativeDatetimeComparison
        ? sqlDialect.applyToDatetimeForNativeComparison(qualifiedColumn, format)
        : sqlDialect.applyToDatetime(qualifiedColumn, format);
  }

  private double[][] envelopeOf(GeometryNode geometry) {
    return coordinatesTransformer
        .apply(geometry.getGeometry(), geometry.getCrs().or(() -> geometry.getGeometry().getCrs()))
        .accept(new MinMaxDeriver());
  }

  /**
   * The column of a plain {@code A.<column>} reference. Anything else — a sub-decoder expression, a
   * date function — is not a column that a spatial index could be looked up for.
   */
  private static Optional<String> plainColumnOfMainTable(String qualifiedColumn) {
    if (!qualifiedColumn.startsWith("A.")
        || qualifiedColumn.indexOf('(') >= 0
        || qualifiedColumn.indexOf(' ') >= 0) {
      return Optional.empty();
    }
    return Optional.of(qualifiedColumn.substring(2));
  }

  @SuppressWarnings({"PMD.CognitiveComplexity", "PMD.CyclomaticComplexity"})
  private Optional<String> renderCustomFunction(Function function, List<String> children) {
    CustomFunction customFunction =
        customFunctions.get(function.getName().toUpperCase(Locale.ROOT));
    if (Objects.isNull(customFunction)) {
      return Optional.empty();
    }

    Optional<String> resolvedExpression = resolveExpression(customFunction);
    if (resolvedExpression.isEmpty()) {
      return Optional.empty();
    }

    // a percent sign, so that no value of the filter can contain the marker
    final String marker = "%ARG%";
    int anchorIndex = -1;
    for (int i = 0; i < children.size(); i++) {
      if (operandHasSelectForTemplate(children.get(i))) {
        anchorIndex = i;
        break;
      }
    }

    Map<String, String> replacements = new LinkedHashMap<>();
    for (int i = 0; i < children.size(); i++) {
      String replacement =
          i == anchorIndex ? marker : reduceSelectToColumnForTemplate(children.get(i));
      // Positional substitution
      replacements.put("$arg" + (i + 1), replacement);
      // Named substitution (if argument has a name)
      if (i < customFunction.getArguments().size()) {
        String argName = customFunction.getArguments().get(i).getName();
        if (argName != null && !argName.isEmpty()) {
          replacements.put("$" + argName, replacement);
        }
      }
    }
    String expression = replaceArguments(resolvedExpression.get(), replacements);

    if (anchorIndex < 0) {
      return Optional.of(expression);
    }

    String anchorExpression = children.get(anchorIndex);
    int markerIndex = expression.indexOf(marker);
    if (markerIndex < 0 || !operandHasSelectForTemplate(anchorExpression)) {
      return Optional.of(
          expression.replace(marker, reduceSelectToColumnForTemplate(anchorExpression)));
    }

    String prefix = expression.substring(0, markerIndex);
    String suffix = expression.substring(markerIndex + marker.length());

    String result = String.format(anchorExpression, PLACEHOLDER_1 + prefix, suffix + PLACEHOLDER_2);

    // BOOLEAN-returning functions are top-level predicates — finalize the subquery template
    // by replacing the remaining %1$s/%2$s placeholders with empty strings.
    // Non-BOOLEAN functions are used as operands in an outer operation (e.g. Eq) which will
    // fill in the placeholders itself.
    if (!customFunction.getReturns().isEmpty()
        && "BOOLEAN".equalsIgnoreCase(customFunction.getReturns().get(0))) {
      result = result.replace(PLACEHOLDER_1, "").replace(PLACEHOLDER_2, "");
    }
    return Optional.of(result);
  }

  /**
   * A function that is not a custom function is passed on to the database. The function call takes
   * the place of the column in the operand, so that it is not lost when only the column is used.
   */
  private String renderDatabaseFunction(Function function, List<String> children) {
    SqlIdentifiers.checkFunctionName(function.getName());

    String functionCall =
        children.stream()
            .map(this::reduceSelectToColumnForTemplate)
            .collect(Collectors.joining(",", function.getName() + "(", ")"));

    return children.stream()
        .filter(this::operandHasSelectForTemplate)
        .findFirst()
        .map(operand -> replaceColumn(operand, functionCall))
        .orElse(functionCall);
  }

  private String replaceColumn(String operand, String replacement) {
    return operand.substring(0, operand.indexOf(PLACEHOLDER_1) + PLACEHOLDER_1.length())
        + replacement
        + operand.substring(operand.indexOf(PLACEHOLDER_2));
  }

  /**
   * Replaces all arguments in a single pass, the longest name first, so that an argument is never
   * replaced inside the value of another argument.
   */
  private static String replaceArguments(String template, Map<String, String> replacements) {
    if (replacements.isEmpty()) {
      return template;
    }
    return Pattern.compile(
            replacements.keySet().stream()
                .sorted(Comparator.comparingInt(String::length).reversed())
                .map(Pattern::quote)
                .collect(Collectors.joining("|")))
        .matcher(template)
        .replaceAll(match -> Matcher.quoteReplacement(replacements.get(match.group())));
  }

  private Optional<String> resolveExpression(CustomFunction customFunction) {
    if (Objects.nonNull(customFunction.getExpression())
        && !customFunction.getExpression().isBlank()) {
      return Optional.of(customFunction.getExpression());
    }

    String dialectKey = "SQL/" + sqlDialect.getId();
    if (customFunction.getExpressions().containsKey(dialectKey)) {
      return Optional.of(customFunction.getExpressions().get(dialectKey));
    }
    if (customFunction.getExpressions().containsKey("SQL")) {
      return Optional.of(customFunction.getExpressions().get("SQL"));
    }

    throw new IllegalArgumentException(
        String.format(
            "Custom function '%s' has no expression for dialect '%s'",
            customFunction.getName(), dialectKey));
  }

  private boolean operandHasSelectForTemplate(String expression) {
    return expression.contains(PLACEHOLDER_1) && expression.contains(PLACEHOLDER_2);
  }

  private String reduceSelectToColumnForTemplate(String expression) {
    if (operandHasSelectForTemplate(expression)) {
      return expression.substring(
          expression.indexOf(PLACEHOLDER_1) + PLACEHOLDER_1.length(),
          expression.indexOf(PLACEHOLDER_2));
    }
    return expression;
  }

  /**
   * Collects the result-set subqueries of one top-level {@code inResultSet} predicate as named,
   * materialized CTEs so that each result set is evaluated exactly once instead of being
   * re-embedded (and re-evaluated) at every nesting level. CTEs are stored in dependency order — a
   * nested set is registered while building the body of its parent, so it is inserted first and may
   * be referenced by the parent.
   */
  private static final class CteCollector {
    private final Map<String, String> ctes = new LinkedHashMap<>();
    private final Map<String, String> namesBySet = new java.util.HashMap<>();
    private int counter;

    String register(String setName, Supplier<String> bodySupplier) {
      String existing = namesBySet.get(setName);
      if (existing != null) {
        return existing;
      }
      String name = "_rs_" + counter + "_" + setName.replaceAll("[^A-Za-z0-9_]", "_");
      counter++;
      namesBySet.put(setName, name);
      // building the body registers any nested result sets first, preserving dependency order
      String body = bodySupplier.get();
      ctes.put(name, body);
      return name;
    }

    boolean isEmpty() {
      return ctes.isEmpty();
    }

    String renderWith(SqlDialect dialect) {
      return "WITH "
          + ctes.entrySet().stream()
              .map(e -> dialect.materializedCte(e.getKey(), e.getValue()))
              .collect(Collectors.joining(", "));
    }
  }

  private static String renderInlineLiteral(Object value) {
    if (value instanceof String) {
      return "'" + ((String) value).replace("'", "''") + "'";
    }
    return String.valueOf(value);
  }

  /**
   * Build the producer SELECT of a result set: {@code SELECT <value column> FROM <producer main>
   * <joins> WHERE <producer filter>}. With {@code withValueAlias} the value column is aliased as
   * the CTE value column (for use inside a CTE); without it the bare value column is selected (for
   * the materializer, which reads that single column). The optional collector lets nested result
   * sets in the producer filter hoist into the same WITH clause.
   */
  String resultSetProducerSelect(
      InResultSet inResultSet, boolean withValueAlias, CteCollector collector) {
    String setName = inResultSet.getSetName();
    String producerType =
        inResultSet
            .getProducerType()
            .orElseThrow(
                () ->
                    new IllegalArgumentException(
                        String.format("Filter is invalid. Unknown result set: '%s'.", setName)));
    SqlQueryMapping producerMapping =
        mappingResolver
            .apply(producerType)
            .orElseThrow(
                () ->
                    new IllegalArgumentException(
                        String.format(
                            "Filter is invalid. Result set '%s' cannot be resolved for feature type '%s'.",
                            setName, producerType)));
    de.ii.xtraplatform.base.domain.util.Tuple<SqlQuerySchema, SqlQueryColumn> setColumn =
        inResultSet.getProducerValues().isPresent()
            ? producerMapping
                .getColumnForValue(inResultSet.getProducerValues().get())
                .orElseThrow(
                    () ->
                        new IllegalArgumentException(
                            String.format(
                                "Filter is invalid. Result set '%s' projects the property '%s', which is unknown for feature type '%s'.",
                                setName, inResultSet.getProducerValues().get(), producerType)))
            : producerMapping
                .getColumnForId()
                .orElseThrow(
                    () ->
                        new IllegalArgumentException(
                            String.format(
                                "Filter is invalid. Feature type '%s' has no id property for result set '%s'.",
                                producerType, setName)));

    SqlQuerySchema valueTable = setColumn.first();
    List<String> aliases = AliasGenerator.getAliases(valueTable);
    SqlQueryTable producerMain =
        valueTable.getRelations().isEmpty() ? valueTable : valueTable.getRelations().get(0);
    String join = JoinGenerator.getJoins(valueTable, aliases, this);
    String valueColumn =
        String.format(
            FORMAT_QUALIFIED_COLUMN, aliases.get(aliases.size() - 1), setColumn.second().getName());

    Optional<Cql2Expression> tableFilter =
        producerMapping.getMainTable().getFilter().map(filter -> (Cql2Expression) filter);
    Optional<Cql2Expression> producerFilter = inResultSet.getProducerFilter();
    Optional<Cql2Expression> effectiveFilter =
        tableFilter.isPresent() && producerFilter.isPresent()
            ? Optional.of(And.of(tableFilter.get(), producerFilter.get()))
            : tableFilter.isPresent() ? tableFilter : producerFilter;
    String where =
        effectiveFilter
            .map(
                filter ->
                    SQL_WHERE
                        + toSql(
                            prepareExpression(filter), new CqlToSql2(producerMapping, collector)))
            .orElse("");

    String valueExpr =
        withValueAlias ? String.format("%s AS %s", valueColumn, CTE_VALUE_COL) : valueColumn;
    return String.format(
        "SELECT %2$s FROM %1$s %3$s%4$s%5$s%6$s",
        producerMain.getName(), valueExpr, aliases.get(0), join.isEmpty() ? "" : " ", join, where);
  }

  /**
   * Producer SELECT of a result set for up-front materialization: returns the bare value column so
   * the caller can run it once and collect the values. Any nested result sets referenced by the
   * producer filter that already carry materialized values are inlined as literals.
   */
  public String encodeResultSetProducer(InResultSet inResultSet) {
    return resultSetProducerSelect(inResultSet, false, null);
  }

  /**
   * Producer SELECT of a result set for materialization into a table: the value column is aliased
   * to {@link #RESULT_SET_VALUE_COLUMN} so the resulting table has a stable column name to index
   * and to reference from the consuming filters.
   */
  public String encodeResultSetProducerAliased(InResultSet inResultSet) {
    return resultSetProducerSelect(inResultSet, true, null);
  }

  /**
   * Type of the value column of a result set, used to coerce and render its materialized values.
   */
  public SchemaBase.Type resultSetValueType(InResultSet inResultSet) {
    String producerType = inResultSet.getProducerType().orElseThrow();
    SqlQueryMapping producerMapping = mappingResolver.apply(producerType).orElseThrow();
    return (inResultSet.getProducerValues().isPresent()
            ? producerMapping.getColumnForValue(inResultSet.getProducerValues().get())
            : producerMapping.getColumnForId())
        .map(column -> column.second().getType())
        .orElse(SchemaBase.Type.STRING);
  }

  /** Column names a composite-key result set projects, one per key part in canonical part order. */
  public static List<String> resultSetValueColumns(int keyParts) {
    List<String> columns = new ArrayList<>(keyParts);
    for (int i = 0; i < keyParts; i++) {
      columns.add(RESULT_SET_VALUE_COLUMN + "_" + i);
    }
    return columns;
  }

  /**
   * Build the producer SELECT of a composite-key result set: one column per key part, in the
   * canonical part order, so that consumer and producer agree on the order without the order in the
   * request mattering. DISTINCT because the members of the set are the distinct keys, not the rows
   * of the producing feature type — for a key with few distinct values that is the difference
   * between a handful of rows and one row per feature.
   */
  @SuppressWarnings("PMD.AvoidInstantiatingObjectsInLoops")
  String resultSetProducerSelectByKey(
      InResultSetByKey inResultSet, boolean withValueAlias, CteCollector collector) {
    String setName = inResultSet.getSetName();
    String producerType =
        inResultSet
            .getProducerType()
            .orElseThrow(
                () ->
                    new IllegalArgumentException(
                        String.format("Filter is invalid. Unknown result set: '%s'.", setName)));
    SqlQueryMapping producerMapping =
        mappingResolver
            .apply(producerType)
            .orElseThrow(
                () ->
                    new IllegalArgumentException(
                        String.format(
                            "Filter is invalid. Result set '%s' cannot be resolved for feature type '%s'.",
                            setName, producerType)));

    List<String> valueColumns = resultSetValueColumns(inResultSet.getKeyNames().size());
    List<String> projection = new ArrayList<>();
    SqlQuerySchema mainTable = null;
    List<String> aliases = null;

    for (int i = 0; i < inResultSet.getKeyNames().size(); i++) {
      String part = inResultSet.getKeyNames().get(i);
      String property = inResultSet.getProducerKey().get(part);

      if (Objects.isNull(property)) {
        throw new IllegalArgumentException(
            String.format(
                "Filter is invalid. Result set '%s' does not define the key part '%s'.",
                setName, part));
      }

      de.ii.xtraplatform.base.domain.util.Tuple<SqlQuerySchema, SqlQueryColumn> column =
          producerMapping
              .getColumnForValue(property)
              .orElseThrow(
                  () ->
                      new IllegalArgumentException(
                          String.format(
                              "Filter is invalid. The key part '%s' of result set '%s' is the property '%s', which is unknown for feature type '%s'.",
                              part, setName, property, producerType)));

      if (!column.first().getRelations().isEmpty()) {
        throw new IllegalArgumentException(
            String.format(
                "Filter is invalid. The key part '%s' of result set '%s' is the property '%s', which is not on the main table of feature type '%s'. The key parts of a result set must be properties of the main table.",
                part, setName, property, producerType));
      }

      if (Objects.isNull(mainTable)) {
        mainTable = column.first();
        aliases = AliasGenerator.getAliases(mainTable);
      }

      String expression =
          String.format("%s.%s", aliases.get(aliases.size() - 1), column.second().getName());
      projection.add(withValueAlias ? expression + " AS " + valueColumns.get(i) : expression);
    }

    Optional<Cql2Expression> tableFilter =
        producerMapping.getMainTable().getFilter().map(filter -> (Cql2Expression) filter);
    Optional<Cql2Expression> producerFilter = inResultSet.getProducerFilter();
    Optional<Cql2Expression> effectiveFilter =
        tableFilter.isPresent() && producerFilter.isPresent()
            ? Optional.of(And.of(tableFilter.get(), producerFilter.get()))
            : tableFilter.isPresent() ? tableFilter : producerFilter;
    String where =
        effectiveFilter
            .map(
                filter ->
                    " WHERE "
                        + toSql(
                            prepareExpression(filter), new CqlToSql2(producerMapping, collector)))
            .orElse("");

    return String.format(
        "SELECT DISTINCT %s FROM %s %s%s",
        String.join(", ", projection), mainTable.getName(), aliases.get(0), where);
  }

  /** Producer SELECT of a composite-key result set for up-front materialization. */
  public String encodeResultSetProducerByKey(InResultSetByKey inResultSet) {
    return resultSetProducerSelectByKey(inResultSet, false, null);
  }

  /** Producer SELECT of a composite-key result set for materialization into a table. */
  public String encodeResultSetProducerByKeyAliased(InResultSetByKey inResultSet) {
    return resultSetProducerSelectByKey(inResultSet, true, null);
  }

  /** Types of the key-part columns of a composite-key result set, in canonical part order. */
  public List<SchemaBase.Type> resultSetValueTypesByKey(InResultSetByKey inResultSet) {
    String producerType = inResultSet.getProducerType().orElseThrow();
    SqlQueryMapping producerMapping = mappingResolver.apply(producerType).orElseThrow();

    return inResultSet.getKeyNames().stream()
        .map(part -> inResultSet.getProducerKey().get(part))
        .map(
            property ->
                producerMapping
                    .getColumnForValue(property)
                    .map(column -> column.second().getType())
                    .orElse(SchemaBase.Type.STRING))
        .collect(Collectors.toList());
  }

  /**
   * The condition that selects the rows of the producer table that are members of a spatial result
   * set: the ids of the members, from the materialized table or the materialized list, and the
   * filter of the main table, because an id may occur in several rows (for example in several
   * versions) of which only those that pass the filter are features. Without materialized ids, the
   * filter of the producing query is used instead of the ids.
   */
  private String resultSetGeometryCondition(
      InResultSetByGeometry inResultSet, ResultSetGeometrySource source, CteCollector collector) {
    Optional<String> ids =
        inResultSet
            .getMaterializedTable()
            .map(table -> String.format("IN (SELECT %s FROM %s)", CTE_VALUE_COL, table))
            .or(
                () ->
                    inResultSet
                        .getMaterializedValues()
                        .map(
                            values ->
                                values.stream()
                                    .map(FilterEncoderSql::renderInlineLiteral)
                                    .collect(Collectors.joining(", ", "IN (", ")"))))
            .map(in -> source.idColumn() + " " + in);

    Optional<Cql2Expression> tableFilter =
        source.mapping().getMainTable().getFilter().map(filter -> (Cql2Expression) filter);
    Optional<Cql2Expression> producerFilter =
        ids.isPresent() ? Optional.empty() : inResultSet.getProducerFilter();
    Optional<String> filter =
        (tableFilter.isPresent() && producerFilter.isPresent()
                ? Optional.of((Cql2Expression) And.of(tableFilter.get(), producerFilter.get()))
                : tableFilter.or(() -> producerFilter))
            .map(
                expression ->
                    toSql(
                        prepareExpression(expression), new CqlToSql2(source.mapping(), collector)));

    return Stream.concat(ids.stream(), filter.stream())
        .collect(
            Collectors.collectingAndThen(
                Collectors.joining(SQL_AND), where -> where.isEmpty() ? "" : SQL_WHERE + where));
  }

  /**
   * Producer SELECT of the extent of the member geometries of a spatial result set whose ids have
   * been materialized. The single row has the extent in the encoding of the dialect, see {@link
   * #parseResultSetExtent(String)}.
   */
  public String encodeResultSetExtent(InResultSetByGeometry inResultSet) {
    ResultSetGeometrySource source = ResultSetGeometrySource.of(inResultSet, mappingResolver);

    return String.format(
        "SELECT %s FROM %s%s",
        sqlDialect.applyToExtent(source.geometryColumn(), false),
        source.from(),
        resultSetGeometryCondition(inResultSet, source, null));
  }

  /**
   * Parses the rows returned by {@link #encodeResultSetExtent(InResultSetByGeometry)} into the
   * minimum and maximum coordinates (minx, miny, maxx, maxy) of their union; an empty list if no
   * member has a geometry.
   */
  public List<Double> parseResultSetExtent(List<String> extents) {
    // where the extent of the dialect is not an aggregate, there is one row per member
    List<BoundingBox> boxes =
        extents.stream()
            .map(extent -> sqlDialect.parseExtent(extent, nativeCrs))
            .flatMap(Optional::stream)
            .toList();
    if (boxes.isEmpty()) {
      return List.of();
    }
    return List.of(
        boxes.stream().mapToDouble(BoundingBox::getXmin).min().getAsDouble(),
        boxes.stream().mapToDouble(BoundingBox::getYmin).min().getAsDouble(),
        boxes.stream().mapToDouble(BoundingBox::getXmax).max().getAsDouble(),
        boxes.stream().mapToDouble(BoundingBox::getYmax).max().getAsDouble());
  }

  /**
   * Producer SELECT of the prepared member geometries of a spatial result set whose ids have been
   * materialized, for materialization into a table: the linearized geometry ({@link
   * #RESULT_SET_GEOMETRY_COLUMN}, to be indexed) and, with a tolerance, the linearized geometry
   * shrunk by the tolerance ({@link #RESULT_SET_SHRUNK_COLUMN}), so that neither is computed per
   * pair.
   */
  public String encodeResultSetGeometryTableProducer(InResultSetByGeometry inResultSet) {
    SqlGeometryTests tests = geometryTests();
    ResultSetGeometrySource source = ResultSetGeometrySource.of(inResultSet, mappingResolver);
    String members =
        String.format(
            "SELECT %s AS %s FROM %s%s",
            tests.linearized(source.geometryColumn()),
            RESULT_SET_GEOMETRY_COLUMN,
            source.from(),
            resultSetGeometryCondition(inResultSet, source, null));

    if (inResultSet.getTolerance() <= 0) {
      return members;
    }

    String linearized = RESULT_SET_GEOMETRY_ALIAS + "." + RESULT_SET_GEOMETRY_COLUMN;

    return String.format(
        "SELECT %s, %s AS %s FROM (%s) %s",
        linearized,
        tests.shrunk(linearized, inResultSet.getTolerance()),
        RESULT_SET_SHRUNK_COLUMN,
        members,
        RESULT_SET_GEOMETRY_ALIAS);
  }

  /** Whether the dialect of this encoder implements spatial result-set predicates. */
  public boolean supportsResultSetGeometryTests() {
    return sqlDialect.getGeometryTests().isPresent();
  }

  private SqlGeometryTests geometryTests() {
    return sqlDialect
        .getGeometryTests()
        .orElseThrow(
            () ->
                new IllegalArgumentException(
                    String.format(
                        "Filter is invalid. %s is not supported by this feature provider.",
                        InResultSetByGeometry.TYPE)));
  }

  public String encode(Cql2Expression cqlFilter, SchemaSql schema) {
    return toSql(prepareExpression(cqlFilter), new CqlToSql(schema));
  }

  public String encode(Cql2Expression cqlFilter, SqlQueryMapping mapping) {
    return toSql(prepareExpression(cqlFilter, mapping), new CqlToSql2(mapping));
  }

  public String encode(String cqlFilter, SchemaSql schema) {
    return toSql(prepareExpression(cql.read(cqlFilter, Format.TEXT)), new CqlToSql(schema));
  }

  public String encodeNested(Cql2Expression cqlFilter, SchemaSql schema, boolean isUserFilter) {
    return toSql(prepareExpression(cqlFilter), new CqlToSqlNested(schema, isUserFilter));
  }

  public String encodeNested(
      Cql2Expression cqlFilter, SqlQueryMapping mapping, boolean isUserFilter) {
    return toSql(
        prepareExpression(cqlFilter, mapping),
        new CqlToSqlNested2(mapping, mapping.getMainTable().asTablePath(), isUserFilter));
  }

  private String encodeNested(
      SqlQueryMapping mapping,
      Cql2Expression cqlFilter,
      List<? extends SqlQueryTable> tablePath,
      boolean isUserFilter) {
    return toSql(
        prepareExpression(cqlFilter, mapping),
        new CqlToSqlNested2(mapping, tablePath, isUserFilter));
  }

  /** Encodes a filter. This is where the SQL is complete and percent signs can be put back. */
  private static String toSql(CqlNode filter, CqlToText encoder) {
    return filter.accept(encoder).replace(MASKED_PERCENT, '%');
  }

  private static String maskPercent(String sql) {
    return sql.replace('%', MASKED_PERCENT);
  }

  private CqlNode prepareExpression(Cql2Expression cqlFilter, SqlQueryMapping mapping) {
    return prepareExpression(
        cql.mapAbsentProperties(cqlFilter, getAbsentPrimaryTemporals(mapping)));
  }

  /**
   * In a type with multiple main tables, the primary instant or interval may be missing in some of
   * them. Filters treat it as null in those tables.
   */
  private static Set<String> getAbsentPrimaryTemporals(SqlQueryMapping mapping) {
    if (Objects.isNull(mapping)
        || Objects.isNull(mapping.getMainSchema())
        || mapping.getMainSchema().getConcat().isEmpty()) {
      return Set.of();
    }
    FeatureSchema type = mapping.getMainSchema();

    return Stream.of(
            absentProperty(
                mapping.getColumnForPrimaryInstant(), type.getPrimaryInstants().stream()),
            absentProperty(
                mapping.getColumnForPrimaryIntervalStart(),
                type.getPrimaryIntervals().stream().map(Tuple::first)),
            absentProperty(
                mapping.getColumnForPrimaryIntervalEnd(),
                type.getPrimaryIntervals().stream().map(Tuple::second)))
        .flatMap(Optional::stream)
        .collect(Collectors.toUnmodifiableSet());
  }

  private static Optional<String> absentProperty(
      Optional<?> column, Stream<FeatureSchema> propertiesInOtherTables) {
    if (column.isPresent()) {
      return Optional.empty();
    }

    return propertiesInOtherTables
        .filter(Objects::nonNull)
        .findFirst()
        .map(FeatureSchema::getFullPathAsString);
  }

  private CqlNode prepareExpression(Cql2Expression cqlFilter) {
    return cql.mapNots(
        cql.mapTemporalOperators(
            cql.mapEnvelopes(cqlFilter, crsInfo), sqlDialect.getTemporalOperators()));
  }

  private Geometry<?> transformCoordinatesIfNecessary(
      Geometry<?> geometry, Optional<EpsgCrs> sourceCrs) {

    if (sourceCrs.isEmpty() || Objects.equals(sourceCrs.get(), nativeCrs)) {
      return geometry;
    }

    Optional<CrsTransformer> transformer =
        crsTransformerFactory.getTransformer(sourceCrs.get(), nativeCrs, true);
    if (transformer.isEmpty()) {
      return geometry;
    }

    Geometry<?> transformed;
    try {
      transformed =
          geometry.accept(
              new CoordinatesTransformer(
                  ImmutableCrsTransform.of(Optional.empty(), transformer.get())));
    } catch (IllegalStateException e) {
      // coordinates outside the valid range of the filter CRS cannot be transformed, an error of
      // the request; the coordinates transformer reports it as an IOException
      if (e.getCause() instanceof IOException) {
        throw new IllegalArgumentException(
            String.format(
                "Filter is invalid. The coordinates of a geometry cannot be transformed from the"
                    + " filter CRS %s, they may be outside its valid range: %s",
                sourceCrs.get().toUriString(), geometry),
            e);
      }
      throw e;
    }
    if (Objects.isNull(transformed)) {
      throw new IllegalArgumentException(
          String.format("Filter is invalid. Geometry cannot be transformed: %s", geometry));
    }

    return transformed;
  }

  public Optional<String> encodeRelationFilter(
      Optional<SchemaSql> table, Optional<Cql2Expression> cqlFilter) {
    if (!table.isPresent() || table.get().getRelation().isEmpty()) {
      return Optional.empty();
    }

    List<Cql2Expression> targetFilters =
        table.get().getRelation().stream()
            .filter(rel -> rel.getTargetFilter().isPresent())
            .map(rel -> cql.read(rel.getTargetFilter().get(), Format.TEXT))
            .collect(Collectors.toList());

    Optional<Cql2Expression> targetFilter =
        targetFilters.isEmpty()
            ? Optional.empty()
            : targetFilters.size() == 1
                ? Optional.of(targetFilters.get(0))
                : Optional.of(And.of(targetFilters));

    if (targetFilter.isEmpty() && cqlFilter.isEmpty()) {
      return Optional.empty();
    }
    if (targetFilter.isPresent() && cqlFilter.isEmpty()) {
      return Optional.of(encodeNested(targetFilter.get(), table.get(), false));
    }
    if (targetFilters.isEmpty() && cqlFilter.isPresent()) {
      return Optional.of(encodeNested(cqlFilter.get(), table.get(), true));
    }

    // NOTE: add AND to encoded filters so that isUserFilter is unambiguous
    Cql2Expression mergedFilter = And.of(targetFilter.get(), cqlFilter.get());

    return Optional.of(encodeNested(mergedFilter, table.get(), true));
  }

  public Optional<String> encodeRelationFilter2(
      Optional<List<? extends SqlQueryTable>> table, Optional<Cql2Expression> cqlFilter) {
    return encodeRelationFilter2(table, cqlFilter, null);
  }

  /**
   * @param mapping the mapping of the queried type, used to resolve the properties of a nested user
   *     filter to the columns of the joined table; may be null if the filter only uses column names
   */
  private Optional<String> encodeRelationFilter2(
      Optional<List<? extends SqlQueryTable>> table,
      Optional<Cql2Expression> cqlFilter,
      SqlQueryMapping mapping) {
    if (table.isEmpty()) {
      return Optional.empty();
    }

    Optional<Cql2Expression> targetFilter =
        table.get().get(table.get().size() - 1).getFilter().map(f -> (Cql2Expression) f);
    /*table.get().get(table.get().size() - 1) instanceof SqlQueryJoin
    ? ((SqlQueryJoin) table.get().get(table.get().size() - 1))
        .getTargetFilter()
        .map(filter -> cql.read(filter, Format.TEXT))
    : Optional.empty();*/

    if (targetFilter.isEmpty() && cqlFilter.isEmpty()) {
      return Optional.empty();
    }
    if (targetFilter.isPresent() && cqlFilter.isEmpty()) {
      return Optional.of(encodeNested(mapping, targetFilter.get(), table.get(), false));
    }
    if (targetFilter.isEmpty() && cqlFilter.isPresent()) {
      return Optional.of(encodeNested(mapping, cqlFilter.get(), table.get(), true));
    }

    // NOTE: add AND to encoded filters so that isUserFilter is unambiguous
    Cql2Expression mergedFilter = And.of(targetFilter.get(), cqlFilter.get());

    return Optional.of(encodeNested(mapping, mergedFilter, table.get(), true));
  }

  /** The valid target types of a property in a mapping, or empty if they are not constrained. */
  private Optional<Set<String>> targetTypes(SqlQueryMapping mapping, String propertyName) {
    FeatureSchema schema =
        mapping
            .getSchemaForObject(propertyName)
            .or(() -> mapping.getSchemaForValue(propertyName))
            .orElse(null);
    return validTargetTypes(schema);
  }

  /**
   * The valid target types of a feature-reference property: from its {@code refType} (case 1), the
   * union over its {@code concat}/{@code coalesce} members (case 2), or a constant or enum on its
   * {@code type} sub-property (case 3). Empty when the target type is not constrained (case 4) or
   * any branch is open.
   */
  @SuppressWarnings({"PMD.CognitiveComplexity", "PMD.CyclomaticComplexity"})
  Optional<Set<String>> validTargetTypes(FeatureSchema schema) {
    if (Objects.isNull(schema)) {
      return Optional.empty();
    }

    List<FeatureSchema> members =
        schema.getConcat().isEmpty()
            ? (schema.getCoalesce().isEmpty() ? List.of() : schema.getCoalesce())
            : schema.getConcat();
    if (!members.isEmpty()) {
      Set<String> types = new LinkedHashSet<>();
      for (FeatureSchema member : members) {
        Optional<Set<String>> memberTypes = validTargetTypes(member);
        if (memberTypes.isEmpty()) {
          return Optional.empty(); // an open branch leaves the overall target type unconstrained
        }
        types.addAll(memberTypes.get());
      }
      return types.isEmpty() ? Optional.empty() : Optional.of(types);
    }

    if (schema.getRefType().filter(type -> !DYNAMIC_REF_TYPE.equals(type)).isPresent()) {
      return Optional.of(Set.of(schema.getRefType().get()));
    }

    Optional<FeatureSchema> typeProperty =
        schema.getProperties().stream().filter(FeatureSchema::isType).findFirst();
    if (typeProperty.isPresent()) {
      FeatureSchema type = typeProperty.get();
      if (type.getConstantValue().isPresent()) {
        return Optional.of(Set.of(type.getConstantValue().get()));
      }
      List<String> enumValues =
          type.getConstraints().map(SchemaConstraints::getEnumValues).orElse(List.of());
      if (!enumValues.isEmpty()) {
        return Optional.of(new LinkedHashSet<>(enumValues));
      }
    }

    return Optional.empty();
  }

  private static Predicate<SchemaSql> getPropertyNameMatcher(
      String propertyName, boolean includeObjects) {
    return property ->
        (property.isId() && Objects.equals(propertyName, ID_PLACEHOLDER))
            || ((property.isValue() || includeObjects)
                && property.getSourcePath().isPresent()
                && Objects.equals(propertyName, property.getSourcePath().get()));
  }

  private static boolean isEmptyArray(Operand operand) {
    return operand instanceof ArrayLiteral arrayLiteral
        && arrayLiteral.getValue() instanceof List<?> values
        && values.isEmpty();
  }

  // The negation of a predicate on a joined property, i.e. of a semi-join
  // `A.<key> IN (SELECT <alias>.<key> FROM ...)`. As `NOT (A.<key> IN (...))` the planner can only
  // evaluate the subquery as a SubPlan per candidate (or hash it, if it fits into work_mem), which
  // for frequent values takes minutes. `NOT EXISTS` over the unchanged subquery is the same
  // predicate (the outer key is never null), and the planner turns it into an anti-join that probes
  // the joined table per candidate. Anything but a single semi-join is wrapped in `NOT (...)`. The
  // derived table is aliased without AS, which Oracle does not accept there.
  static String negate(String predicate) {
    Matcher matcher = SEMI_JOIN.matcher(predicate);
    if (matcher.matches() && closesAtEnd(predicate, predicate.indexOf(" IN (") + 4)) {
      return String.format(
          "NOT EXISTS (SELECT 1 FROM (%2$s) NE_ WHERE NE_.%1$s = A.%1$s)",
          matcher.group(1), matcher.group(2));
    }
    return String.format("NOT (%s)", predicate);
  }

  // whether the parenthesis at openIndex is closed by the last character, ignoring parentheses in
  // string literals
  private static boolean closesAtEnd(String expression, int openIndex) {
    int depth = 0;
    boolean inLiteral = false;
    for (int i = openIndex; i < expression.length(); i++) {
      char c = expression.charAt(i);
      if (c == '\'') {
        inLiteral = !inLiteral;
      } else if (!inLiteral && c == '(') {
        depth++;
      } else if (!inLiteral && c == ')') {
        depth--;
        if (depth == 0) {
          return i == expression.length() - 1;
        }
      }
    }
    return false;
  }

  // As in the other array predicates, a property without values (no row in the joined table) does
  // not match. So only a property with values contains the empty array, and no property overlaps
  // with it, is contained by it or is equal to it. The SQL `IN ()` would be invalid.
  private static String encodeEmptyArray(
      ArrayFunction operator, boolean notInverse, String mainExpression) {
    if (notInverse ? operator == A_CONTAINS : operator == A_CONTAINEDBY) {
      return String.format(mainExpression, "", " IS NOT NULL");
    }
    return "1=0";
  }

  private static boolean hasNoValues(In in) {
    return in.getArgs().size() == 2
        && in.getArgs().get(1) instanceof ArrayLiteral
        && ((ArrayLiteral) in.getArgs().get(1)).getValue() instanceof List<?> values
        && values.isEmpty();
  }

  @SuppressWarnings({"PMD.GodClass", "PMD.CyclomaticComplexity", "PMD.TooManyMethods"})
  private class CqlToSql extends CqlToText {

    private final SchemaSql rootSchema;
    // bounding boxes of the geometry literals of the filter being encoded, keyed by the SQL they
    // were encoded to; a visitor encodes a single filter, so this neither leaks nor is shared
    private final Map<String, double[][]> literalEnvelopes = new LinkedHashMap<>();
    // spatial predicates that a spatial index predicate was added to, mapped to the predicate
    // without it
    private final Map<String, String> acceleratedPredicates = new LinkedHashMap<>();

    private CqlToSql(SchemaSql rootSchema) {
      super(coordinatesTransformer);
      this.rootSchema = rootSchema;
    }

    protected SchemaSql getTable(
        String propertyName, boolean isObject, boolean allowColumnFallback) {
      if (isObject) {
        return rootSchema.getAllObjects().stream()
            .filter(getPropertyNameMatcher(propertyName, true))
            .findFirst()
            .or(
                () ->
                    rootSchema.getAllObjects().stream()
                        .filter(table -> getPropertyFromSubDecoder(table, propertyName).isPresent())
                        .findFirst())
            .or(() -> allowColumnFallback ? Optional.of(rootSchema) : Optional.empty())
            .orElseThrow(
                () ->
                    new IllegalArgumentException(
                        String.format(ERROR_UNKNOWN_PROPERTY, propertyName)));
      }
      return rootSchema.getAllObjects().stream()
          .filter(
              obj ->
                  obj.getProperties().stream()
                      .anyMatch(getPropertyNameMatcher(propertyName, false)))
          .findFirst()
          .or(
              () ->
                  rootSchema.getAllObjects().stream()
                      .filter(table -> getPropertyFromSubDecoder(table, propertyName).isPresent())
                      .findFirst())
          .or(() -> allowColumnFallback ? Optional.of(rootSchema) : Optional.empty())
          .orElseThrow(
              () ->
                  new IllegalArgumentException(
                      String.format(ERROR_UNKNOWN_PROPERTY, propertyName)));
    }

    protected Tuple<String, Optional<String>> getQualifiedColumn(
        SchemaSql table, String propertyName, String alias, boolean allowColumnFallback) {
      // NOPMD - TODO: support nested mapping filters
      if (Objects.equals(table.getParentPath(), ImmutableList.of(ROUTE_SEGMENT))
          && "node".equals(propertyName)) {
        return Tuple.of(ROUTE_SEGMENT + propertyName, Optional.<String>empty());
      }
      if (Objects.equals(table.getParentPath(), ImmutableList.of(ROUTE_SEGMENT))
          && "source".equals(propertyName)) {
        return Tuple.of(
            String.format(FORMAT_QUALIFIED_COLUMN, alias, propertyName), Optional.<String>empty());
      }
      return table.getProperties().stream()
          .filter(getPropertyNameMatcher(propertyName, false))
          .findFirst()
          .map(
              column -> {
                if (column.getSubDecoder().isPresent()) {
                  return Tuple.of(
                      mapToSubDecoder(alias, column, propertyName), column.getSubDecoder());
                }
                String qualifiedColumn =
                    String.format(FORMAT_QUALIFIED_COLUMN, alias, column.getName());
                if (column.isTemporal()) {
                  if (column.getType() == DATE) {
                    return Tuple.of(
                        sqlDialect.applyToDate(qualifiedColumn, column.getFormat()),
                        Optional.<String>empty());
                  }
                  return Tuple.of(
                      datetimeColumn(qualifiedColumn, column.getFormat()),
                      Optional.<String>empty());
                }
                return Tuple.of(qualifiedColumn, Optional.<String>empty());
              })
          .or(
              () -> {
                Optional<SchemaSql> column = getPropertyFromSubDecoder(table, propertyName);
                return column.map(
                    c -> Tuple.of(mapToSubDecoder(alias, c, propertyName), c.getSubDecoder()));
              })
          .or(
              () ->
                  allowColumnFallback
                      ? Optional.of(
                          Tuple.of(
                              String.format(
                                  FORMAT_QUALIFIED_COLUMN,
                                  alias,
                                  SqlIdentifiers.toColumnName(propertyName)),
                              Optional.<String>empty()))
                      : Optional.empty())
          .orElseThrow(
              () ->
                  new IllegalArgumentException(
                      String.format(ERROR_UNKNOWN_PROPERTY, propertyName)));
    }

    private Optional<SchemaSql> getPropertyFromSubDecoder(SchemaSql schema, String propertyName) {
      return schema.getProperties().stream()
          .filter(p -> p.getSubDecoderPaths().containsKey(propertyName))
          .findFirst();
    }

    private String mapToSubDecoder(String alias, SchemaSql column, String propertyName) {
      if (column.getSubDecoder().filter(JSON_SUB_DECODER::equals).isPresent()) {
        PropertyTypeInfo typeInfo = column.getSubDecoderTypes().get(propertyName);
        return temporalJsonValue(
            sqlDialect.applyToJsonValue(
                alias, column.getName(), column.getSubDecoderPaths().get(propertyName), typeInfo),
            typeInfo);
      }

      throw new IllegalStateException(
          String.format(
              "Unknown Sub-Decoder '%s' in source path '%s' for property '%s'.",
              column.getSubDecoder(), column.getFullPathAsString(), propertyName));
    }

    @Override
    public String visit(Property property, List<String> children) {
      // strip double quotes from the property name
      String propertyName = property.getName().replaceAll(REGEX_STRIP_QUOTES, "");
      boolean allowColumnFallback = !propertyName.contains(".");
      SchemaSql table = getTable(propertyName, false, allowColumnFallback);

      // NOPMD - TODO: pass all parents
      List<SchemaSql> parents = ImmutableList.of(rootSchema);
      List<String> aliases = AliasGenerator.getAliases(parents, table, 1);
      String qualifiedColumn =
          getQualifiedColumn(
                  table, propertyName, aliases.get(aliases.size() - 1), allowColumnFallback)
              .first();

      if (LOGGER.isTraceEnabled()) {
        LOGGER.trace("PROP {} {}", table.getName(), qualifiedColumn);
      }

      boolean ignoreInstanceFilter = true;
      Optional<Cql2Expression> userFilter;
      Optional<SchemaSql> userFilterTable = Optional.empty();
      if (property.getNestedFilters().isEmpty()) {
        userFilter = Optional.empty();
      } else {
        Optional<Entry<String, Cql2Expression>> nestedFilter =
            property.getNestedFilters().entrySet().stream().findFirst();
        userFilter = nestedFilter.map(Entry::getValue);
        String userFilterPropertyName = getUserFilterPropertyName(userFilter.get());
        if (userFilterPropertyName.contains(ROW_NUMBER)) {
          userFilterTable = Optional.of(getTable(nestedFilter.get().getKey(), true, false));
          ignoreInstanceFilter = false;
        } else {
          userFilterTable = Optional.ofNullable(getTable(userFilterPropertyName, false, false));
        }
      }

      String join =
          JoinGenerator.getJoins(
              table,
              parents,
              aliases,
              userFilterTable,
              encodeRelationFilter(userFilterTable, userFilter),
              ignoreInstanceFilter,
              true,
              FilterEncoderSql.this);
      if (!join.isEmpty()) {
        join = maskPercent(join) + " ";
      }

      // When the predicate needs no sub-table join, its operand is a column reachable directly from
      // the main table (aliased A). Emit it as a direct conjunct instead of a redundant
      // self-semi-join (A.id IN (SELECT A.id FROM <main> WHERE ...)): that subquery scans the whole
      // main table and the planner does not flatten it, so it is O(table) per predicate regardless
      // of how few rows are selected. The semi-join form is kept whenever a join, junction, or
      // array
      // traversal is genuinely required (join non-empty) — there it is load-bearing for
      // cardinality.
      if (join.isEmpty()
          && !Objects.equals(table.getParentPath(), ImmutableList.of(ROUTE_SEGMENT))) {
        return String.format(
            PLACEHOLDER_PAIR,
            getQualifiedColumn(table, propertyName, "A", allowColumnFallback).first());
      }

      return String.format(
          "A.%3$s IN (SELECT %2$s.%3$s FROM %1$s %2$s %4$sWHERE %%1$s%5$s%%2$s)",
          rootSchema.getName(),
          aliases.get(0),
          rootSchema.getSortKey().get(),
          join,
          qualifiedColumn);
    }

    @SuppressWarnings("PMD.CyclomaticComplexity")
    private String getUserFilterPropertyName(Cql2Expression userFilter) {
      CqlNode nestedFilter = userFilter;
      Operand operand = null;
      if (nestedFilter instanceof BinaryScalarOperation) {
        operand = ((BinaryScalarOperation) nestedFilter).getArgs().get(0);
      } else if (nestedFilter instanceof TemporalOperation) {
        operand = ((TemporalOperation) nestedFilter).getOperands().get(0);
      } else if (nestedFilter instanceof SpatialOperation) {
        operand = ((SpatialOperation) nestedFilter).getOperands().get(0);
      } else if (nestedFilter instanceof Like) {
        operand = ((Like) nestedFilter).getArgs().get(0);
      } else if (nestedFilter instanceof In) {
        operand = ((In) nestedFilter).getArgs().get(0);
      } else if (nestedFilter instanceof Between) {
        operand = ((Between) nestedFilter).getValue().get();
      }
      if (operand instanceof Property) {
        return ((Property) operand).getName();
      } else if (operand instanceof Function) {
        return operand.accept(this);
      }
      throw new IllegalArgumentException("unsupported nested filter");
    }

    @Override
    public String visit(de.ii.xtraplatform.cql.domain.Interval interval, List<String> children) {
      String start = children.get(0);
      String end = children.get(1);

      // process special values for a half-bounded interval
      if (HALF_BOUNDED_MIN.equals(start)) {
        start = sqlDialect.applyToDatetimeLiteral(sqlDialect.applyToInstantMin());
      }
      if (HALF_BOUNDED_MIN.equals(end)) {
        end = sqlDialect.applyToDatetimeLiteral(sqlDialect.applyToInstantMax());
      }

      Operand arg1 = interval.getArgs().get(0);
      Operand arg2 = interval.getArgs().get(1);
      if (arg1 instanceof Property && arg2 instanceof Property) {
        String startColumn = reduceToColumn(start);
        String endColumn = reduceToColumn(end);
        if (startColumn.equals(endColumn)) {
          return String.format(start, PLACEHOLDER_1_OPEN, ", " + endColumn + PLACEHOLDER_2_CLOSE);
        }
        startColumn =
            String.format(
                FORMAT_COALESCE,
                startColumn,
                sqlDialect.applyToDatetimeLiteral(sqlDialect.applyToInstantMin()));
        endColumn =
            String.format(
                FORMAT_COALESCE,
                endColumn,
                sqlDialect.applyToDatetimeLiteral(sqlDialect.applyToInstantMax()));
        return start.substring(0, start.indexOf(PLACEHOLDER_1))
            + PLACEHOLDER_1_OPEN
            + startColumn
            + ", "
            + endColumn
            + PLACEHOLDER_2_CLOSE
            + start.substring(start.indexOf(PLACEHOLDER_2) + 4);
      } else if (arg1 instanceof Property && arg2 instanceof TemporalLiteral) {
        String startColumn = reduceToColumn(start);
        startColumn =
            String.format(
                FORMAT_COALESCE,
                startColumn,
                sqlDialect.applyToDatetimeLiteral(sqlDialect.applyToInstantMin()));
        return start.substring(0, start.indexOf(PLACEHOLDER_1))
            + PLACEHOLDER_1_OPEN
            + startColumn
            + ", "
            + end
            + PLACEHOLDER_2_CLOSE
            + start.substring(start.indexOf(PLACEHOLDER_2) + 4);
      } else if (arg1 instanceof TemporalLiteral && arg2 instanceof Property) {
        String endColumn = reduceToColumn(end);
        endColumn =
            String.format(
                FORMAT_COALESCE,
                endColumn,
                sqlDialect.applyToDatetimeLiteral(sqlDialect.applyToInstantMax()));
        return end.substring(0, end.indexOf(PLACEHOLDER_1))
            + PLACEHOLDER_1_OPEN
            + start
            + ", "
            + endColumn
            + PLACEHOLDER_2_CLOSE
            + end.substring(end.indexOf(PLACEHOLDER_2) + 4);
      }
      throw new IllegalStateException("unsupported interval: " + interval);
    }

    @Override
    public String visit(ScalarLiteral scalarLiteral, List<String> children) {
      return maskPercent(super.visit(scalarLiteral, children));
    }

    @Override
    public String visit(de.ii.xtraplatform.cql.domain.Casei casei, List<String> children) {
      if (casei.getValue() instanceof ScalarLiteral) {
        return children.get(0).toLowerCase(Locale.ROOT);
      }
      if (children.get(0).contains(PLACEHOLDER_1) && children.get(0).contains(PLACEHOLDER_2)) {
        return String.format(children.get(0), "%1$sLOWER(", PLACEHOLDER_2_CLOSE);
      }
      return String.format("LOWER(%s)", children.get(0));
    }

    @Override
    public String visit(de.ii.xtraplatform.cql.domain.Accenti accenti, List<String> children) {
      if (accenti.getValue() instanceof ScalarLiteral) {
        if (Objects.nonNull(accentiCollation)) {
          return String.format(FORMAT_COLLATE, children.get(0), accentiCollation);
        }
        throw new IllegalArgumentException(ERROR_ACCENTI_UNSUPPORTED);
      }
      if (Objects.nonNull(accentiCollation)) {
        if (children.get(0).contains(PLACEHOLDER_1) && children.get(0).contains(PLACEHOLDER_2)) {
          return children
              .get(0)
              .replace(PLACEHOLDER_2, " COLLATE \"" + accentiCollation + "\"" + PLACEHOLDER_2);
        }
        return String.format(FORMAT_COLLATE, children.get(0), accentiCollation);
      }
      throw new IllegalArgumentException(ERROR_ACCENTI_UNSUPPORTED);
    }

    @Override
    public String visit(Function function, List<String> children) {
      Optional<String> customExpression = renderCustomFunction(function, children);
      if (customExpression.isPresent()) {
        return customExpression.get();
      }

      return renderDatabaseFunction(function, children);
    }

    @Override
    public String visit(Parameter parameter, List<String> children) {
      throw new IllegalArgumentException(
          String.format(ERROR_UNBOUND_PARAMETER, parameter.getName()));
    }

    private String reduceToColumn(String expression) {
      return expression.substring(
          expression.indexOf(PLACEHOLDER_1) + 4, expression.indexOf(PLACEHOLDER_2));
    }

    private String reduceSelectToColumn(String expression) {
      if (expression.contains(PLACEHOLDER_1) && expression.contains(PLACEHOLDER_2)) {
        return expression.substring(
            expression.indexOf(PLACEHOLDER_1) + PLACEHOLDER_1.length(),
            expression.indexOf(PLACEHOLDER_2));
      }
      return expression;
    }

    private String replaceColumnWithLiteral(String expression, String column, String literal) {
      return expression.replace(
          String.format(PLACEHOLDER_PAIR, column), String.format(PLACEHOLDER_PAIR, literal));
    }

    private String replaceColumnWithInterval(String expression, String column) {
      return expression.replace(
          String.format(PLACEHOLDER_PAIR, column), String.format("%%1$s(%1$s,%1$s)%%2$s", column));
    }

    private boolean operandHasSelect(String expression) {
      return expression.contains(PLACEHOLDER_1);
    }

    private List<String> processBinary(List<String> children) {
      // The two operands may be either a property reference or a literal.
      // If there is at least one property reference, that fragment will
      // be used as the basis (mainExpression). If the other operand is
      // a property reference, too, it is in the same table and the second
      // fragment will be reduced to qualified column name (second expression).
      String mainExpression = children.get(0);
      String secondExpression = children.get(1);
      boolean op1hasSelect = operandHasSelect(mainExpression);
      boolean op2hasSelect = operandHasSelect(secondExpression);
      if (op1hasSelect) {
        if (op2hasSelect) {
          secondExpression = reduceSelectToColumn(children.get(1));
        }
      } else {
        // the unusual case that a literal is on the left side
        if (op2hasSelect) {
          secondExpression = reduceSelectToColumn(children.get(1));
          mainExpression =
              replaceColumnWithLiteral(children.get(1), secondExpression, children.get(0));
        } else {
          mainExpression = String.format(PLACEHOLDER_PAIR, children.get(0));
        }
      }

      return ImmutableList.of(mainExpression, secondExpression);
    }

    @SuppressWarnings("PMD.CognitiveComplexity")
    private List<String> processTernary(List<String> children) {
      // The three operands may be either a property reference or a literal.
      // If there is at least one property reference, that fragment will
      // be used as the basis (mainExpression). If another operand is
      // a property reference, too, it is in the same table and the
      // fragment will be reduced to qualified column name (second or third
      // expression).
      String mainExpression = children.get(0);
      String secondExpression = children.get(1);
      String thirdExpression = children.get(2);
      boolean op1hasSelect = operandHasSelect(mainExpression);
      boolean op2hasSelect = operandHasSelect(secondExpression);
      boolean op3hasSelect = operandHasSelect(thirdExpression);
      if (op1hasSelect) {
        if (op2hasSelect) {
          secondExpression = reduceSelectToColumn(children.get(1));
        }
        if (op3hasSelect) {
          thirdExpression = reduceSelectToColumn(children.get(2));
        }
      } else {
        // the unusual case that a literal is on the left side
        if (op2hasSelect && !op3hasSelect) {
          secondExpression = reduceSelectToColumn(children.get(1));
          mainExpression =
              replaceColumnWithLiteral(children.get(1), secondExpression, children.get(0));
        } else if (!op2hasSelect && op3hasSelect) {
          thirdExpression = reduceSelectToColumn(children.get(2));
          mainExpression =
              replaceColumnWithLiteral(children.get(2), thirdExpression, children.get(0));
        } else if (op2hasSelect && op3hasSelect) {
          secondExpression = reduceSelectToColumn(children.get(1));
          mainExpression =
              replaceColumnWithLiteral(children.get(1), secondExpression, children.get(0));
          thirdExpression = reduceSelectToColumn(children.get(2));
        } else if (!op2hasSelect && !op3hasSelect) {
          // special case of three literals, we need to build the SQL expression
          mainExpression = String.format(PLACEHOLDER_PAIR, children.get(0));
        }
      }

      return ImmutableList.of(mainExpression, secondExpression, thirdExpression);
    }

    private boolean has3dOperand(List<? extends Operand> operands) {
      for (Operand op : operands) {
        if (op instanceof Property) {
          String name = ((Property) op).getName();
          SchemaSql table = getTable(name, false, name.contains("."));
          Optional<SchemaSql> schema =
              table.getProperties().stream()
                  .filter(getPropertyNameMatcher(name, false))
                  .findFirst();

          if (schema.isPresent() && schema.get().is3dGeometry()) {
            return true;
          }
        }
      }

      return false;
    }

    @Override
    public String visit(BinaryScalarOperation scalarOperation, List<String> children) {
      if (scalarOperation instanceof ResultSetReference) {
        throw new IllegalArgumentException(
            String.format(
                "Filter is invalid. %s can only be used within a query expression.",
                scalarOperation.getOp()));
      }

      String operator = SCALAR_OPERATORS.get(scalarOperation.getClass());

      List<String> expressions = processBinary(children);

      String operation = String.format(FORMAT_OPERATOR_VALUE, operator, expressions.get(1));
      return String.format(expressions.get(0), "", operation);
    }

    @Override
    public String visit(Like like, List<String> children) {
      String operator = SCALAR_OPERATORS.get(like.getClass());

      List<String> expressions = processBinary(children);

      // we may need to change the second expression
      String secondExpression = expressions.get(1);

      String string = sqlDialect.applyToString(DUMMY_PLACEHOLDER);
      String functionStart = string.substring(0, string.indexOf(DUMMY_PLACEHOLDER));
      String functionEnd = string.substring(string.indexOf(DUMMY_PLACEHOLDER) + 5);

      String operation =
          String.format(
              FORMAT_LIKE_OPERATION,
              functionEnd,
              operator,
              secondExpression,
              sqlDialect.getLikeEscapeClause());
      return String.format(expressions.get(0), functionStart, operation);
    }

    @Override
    public String visit(In in, List<String> children) {
      if (hasNoValues(in)) {
        // a value is never in an empty list; "IN ()" is no valid SQL
        return SQL_NEVER;
      }
      String operator = SCALAR_OPERATORS.get(in.getClass());

      String mainExpression = children.get(0);
      if (!operandHasSelect(mainExpression)) {
        // special case of a literal, we need to build the SQL expression
        mainExpression = String.format(PLACEHOLDER_PAIR, mainExpression);
      }

      // mainExpression is either a literal value or a SELECT expression
      String operation =
          String.format(
              FORMAT_OPERATOR_VALUE,
              operator,
              String.join(", ", children.subList(1, children.size())));
      return String.format(mainExpression, "", operation);
    }

    @Override
    public String visit(IsNull isNull, List<String> children) {
      String operator = SCALAR_OPERATORS.get(isNull.getClass());

      String mainExpression = children.get(0);
      if (operandHasSelect(mainExpression)) {
        if (mainExpression.contains(SQL_SELECT_START)) {
          // The property needs a join, so the operand is an EXISTS-style semi-join
          // (A.id IN (SELECT ... WHERE <col> <op>)) built from INNER joins. Testing the joined
          // column for NULL inside that subquery can never match: a feature without related
          // rows contributes no subquery rows at all. "Property has no value" is the negation
          // of "property has some value" (NOT EXISTS); the outer operand (A.<sortKey>) is
          // never null, so the negation is exact.
          return negate(String.format(mainExpression, "", " IS NOT NULL"));
        }
      } else {
        // special case of a literal, we need to build the SQL expression
        mainExpression = String.format(PLACEHOLDER_PAIR, mainExpression);
      }

      // mainExpression is either a literal value or a SELECT expression
      String operation = String.format(" %s", operator);
      return String.format(mainExpression, "", operation);
    }

    @Override
    public String visit(Between between, List<String> children) {
      String operator = SCALAR_OPERATORS.get(between.getClass());

      List<String> expressions = processTernary(children);

      String operation =
          String.format(" %s %s AND %s", operator, expressions.get(1), expressions.get(2));
      return String.format(expressions.get(0), "", operation);
    }

    @Override
    public String visit(BinaryTemporalOperation temporalOperation, List<String> children) {
      String operator = sqlDialect.getTemporalOperator(temporalOperation.getTemporalOperator());
      if (Objects.isNull(operator)) {
        throw new IllegalStateException(
            String.format("unexpected temporal operator: %s", temporalOperation.getClass()));
      }

      Temporal op1 = temporalOperation.getArgs().get(0);
      Temporal op2 = temporalOperation.getArgs().get(1);

      List<String> resolvedChildren = children;

      // if op1 is a Function, nothing to do here, this was handled in the interval() function
      if (op1 instanceof Property) {
        // need to change "column" to "(column,column)"
        resolvedChildren =
            ImmutableList.of(
                replaceColumnWithInterval(
                    resolvedChildren.get(0), reduceSelectToColumn(resolvedChildren.get(0))),
                resolvedChildren.get(1));
      } else if (op1 instanceof TemporalLiteral) {
        // need to construct "(start, end)" where start and end are identical for an instant and end
        // is exclusive otherwise
        resolvedChildren =
            ImmutableList.of(
                String.format(
                    "(%s, %s)",
                    getStartAsString((TemporalLiteral) op1),
                    getEndExclusiveAsString((TemporalLiteral) op1)),
                resolvedChildren.get(1));
      }

      // if op2 is a Function, nothing to do here, this was handled in the interval() function
      if (op2 instanceof Property) {
        // need to change "column" to "(column,column)"
        resolvedChildren =
            ImmutableList.of(
                resolvedChildren.get(0),
                replaceColumnWithInterval(
                    resolvedChildren.get(1), reduceSelectToColumn(resolvedChildren.get(1))));
      } else if (op2 instanceof TemporalLiteral
          && ((TemporalLiteral) op2).getType() != Function.class) {
        // we have a Java interval and need to construct "(start, end)" where start and end are
        // identical for an instant and end is exclusive otherwise; if it is a Function, nothing to
        // do, this was handled in the temporal literal
        resolvedChildren =
            ImmutableList.of(resolvedChildren.get(0), getInterval((TemporalLiteral) op2));
      }

      List<String> expressions = processBinary(resolvedChildren);
      return String.format(
          expressions.get(0),
          "",
          String.format(FORMAT_OPERATOR_VALUE, operator, expressions.get(1)));
    }

    /**
     * ISO 8601 intervals include both the start and end instant PostgreSQL intervals are exclusive
     * of the end instant, so we add one second to each end instant
     *
     * @param literal temporal literal
     * @return PostgreSQL interval
     */
    private String getInterval(TemporalLiteral literal) {
      return String.format(
          FORMAT_INTERVAL, getStartAsString(literal), getEndExclusiveAsString(literal));
    }

    private Object getStart(TemporalLiteral literal) {
      if (literal.getType() == Interval.class) {
        return ((Interval) literal.getValue()).getStart();
      } else if (literal.getType() == Instant.class) {
        return literal.getValue();
      } else if (literal.getType() == TemporalLiteral.OPEN.class) {
        return Instant.MIN;
      } else if (literal.getType() == de.ii.xtraplatform.cql.domain.Interval.class) {
        de.ii.xtraplatform.cql.domain.Interval interval =
            (de.ii.xtraplatform.cql.domain.Interval) literal.getValue();
        assert interval.getArgs().get(0) instanceof TemporalLiteral;
        return getStart((TemporalLiteral) interval.getArgs().get(0));
      } else {
        // we have a local date
        return literal.getValue();
      }
    }

    private String getStartAsString(TemporalLiteral literal) {
      Object start = getStart(literal);
      if (start instanceof Instant && start == Instant.MIN) {
        return sqlDialect.applyToDatetimeLiteral(sqlDialect.applyToInstantMin());
      } else if (start instanceof LocalDate) {
        return sqlDialect.applyToDateLiteral(DateTimeFormatter.ISO_DATE.format((LocalDate) start));
      }
      return sqlDialect.applyToDatetimeLiteral(start.toString());
    }

    private Object getEndExclusive(TemporalLiteral literal) {
      if (literal.getType() == Interval.class) {
        // Interval values are always created half-open when parsing the filter
        return ((Interval) literal.getValue()).getEnd();
      } else if (literal.getType() == Instant.class) {
        return ((Instant) literal.getValue()).plusSeconds(1);
      } else if (literal.getType() == TemporalLiteral.OPEN.class) {
        return Instant.MAX;
      } else if (literal.getType() == de.ii.xtraplatform.cql.domain.Interval.class) {
        de.ii.xtraplatform.cql.domain.Interval interval =
            (de.ii.xtraplatform.cql.domain.Interval) literal.getValue();
        assert interval.getArgs().get(1) instanceof TemporalLiteral;
        return getEndExclusive((TemporalLiteral) interval.getArgs().get(1));
      } else {
        return ((LocalDate) literal.getValue()).plusDays(1);
      }
    }

    private String getEndExclusiveAsString(TemporalLiteral literal) {
      Object end = getEndExclusive(literal);
      if (end instanceof Instant && end == Instant.MAX) {
        return sqlDialect.applyToDatetimeLiteral(sqlDialect.applyToInstantMax());
      } else if (end instanceof LocalDate) {
        return sqlDialect.applyToDateLiteral(DateTimeFormatter.ISO_DATE.format((LocalDate) end));
      }
      return sqlDialect.applyToDatetimeLiteral(end.toString());
    }

    @Override
    public String visit(BinarySpatialOperation spatialOperation, List<String> children) {
      boolean is3d = has3dOperand(spatialOperation.getArgs());

      Tuple<String, Optional<String>> operator =
          sqlDialect.getSpatialOperator(spatialOperation.getSpatialOperator(), is3d);

      String match = sqlDialect.getSpatialOperatorMatch(spatialOperation.getSpatialOperator());

      List<String> expressions = processBinary(children);

      String predicate =
          String.format(
              expressions.get(0),
              String.format("%s(", operator.first()),
              operator
                  .second()
                  .map(mask -> String.format(", %s, 'mask=%s')%s", expressions.get(1), mask, match))
                  .orElse(String.format(", %s)%s", expressions.get(1), match)));

      return withSpatialIndexPredicate(
          spatialOperation.getSpatialOperator(),
          children,
          expressions.get(0),
          predicate,
          literalEnvelopes,
          acceleratedPredicates,
          () -> geometryTableAndColumn(spatialOperation));
    }

    /** The table and column of the geometry operand of a spatial predicate, if it is a column. */
    private Optional<Tuple<String, String>> geometryTableAndColumn(
        BinarySpatialOperation spatialOperation) {
      return spatialOperation.getArgs().stream()
          .filter(Property.class::isInstance)
          .map(Property.class::cast)
          .findFirst()
          .flatMap(
              property -> {
                String propertyName = property.getName().replaceAll(REGEX_STRIP_QUOTES, "");
                boolean allowColumnFallback = !propertyName.contains(".");
                SchemaSql table = getTable(propertyName, false, allowColumnFallback);
                return plainColumnOfMainTable(
                        getQualifiedColumn(table, propertyName, "A", allowColumnFallback).first())
                    .map(column -> Tuple.of(rootSchema.getName(), column));
              });
    }

    @Override
    public String visit(TemporalLiteral temporalLiteral, List<String> children) {
      if (temporalLiteral.getType() == Instant.class) {
        Instant instant = (Instant) temporalLiteral.getValue();
        String literal;
        if (instant == Instant.MIN) {
          literal = sqlDialect.applyToInstantMin();
        } else if (instant == Instant.MAX) {
          literal = sqlDialect.applyToInstantMax();
        } else {
          literal = instant.toString();
        }
        return sqlDialect.applyToDatetimeLiteral(literal);
      } else if (temporalLiteral.getType() == Interval.class) {
        // this can only occur in the T_INTERSECTS() operator
        return getInterval(temporalLiteral);
      } else if (temporalLiteral.getType() == de.ii.xtraplatform.cql.domain.Interval.class) {
        // this can only occur in the T_INTERSECTS() operator
        // an INTERVAL() with dates
        de.ii.xtraplatform.cql.domain.Interval interval =
            (de.ii.xtraplatform.cql.domain.Interval) temporalLiteral.getValue();
        Operand arg1 = interval.getArgs().get(0);
        assert arg1 instanceof TemporalLiteral;
        Operand arg2 = interval.getArgs().get(1);
        assert arg2 instanceof TemporalLiteral;
        return String.format(
            FORMAT_INTERVAL,
            getStartAsString((TemporalLiteral) arg1),
            getEndExclusiveAsString((TemporalLiteral) arg2));
      } else if (temporalLiteral.getType() == LocalDate.class) {
        return sqlDialect.applyToDateLiteral(((LocalDate) temporalLiteral.getValue()).toString());
      } else if (temporalLiteral.getType() == TemporalLiteral.OPEN.class) {
        // if we are here, we are an argument in an interval() function, but
        // here we do not know, if we are Instant.MIN (first argument) or
        // Instant.MAX (second argument); so, we use a placeholder that we
        // then process in the interval() function
        return HALF_BOUNDED_MIN;
      }
      throw new IllegalStateException("unsupported temporal SQL literal: " + temporalLiteral);
    }

    @Override
    public String visit(GeometryNode geometry, List<String> children) {
      String expression =
          sqlDialect.applyToWkt(super.visit(geometry, children), nativeCrs.getCode());
      literalEnvelopes.computeIfAbsent(expression, ignore -> envelopeOf(geometry));
      return expression;
    }

    @Override
    public String visit(Bbox bbox, List<String> children) {
      List<Double> c = bbox.getCoordinates();
      Polygon polygon =
          Polygon.of(
              List.of(
                  PositionList.of(
                      Axes.XY, c.get(0), c.get(1), c.get(2), c.get(1), c.get(2), c.get(3), c.get(0),
                      c.get(3), c.get(0), c.get(1))));
      return visit(GeometryNode.of(polygon), ImmutableList.of());
    }

    @Override
    @SuppressWarnings({
      "PMD.NcssCount",
      "PMD.CognitiveComplexity",
      "PMD.NPathComplexity",
      "PMD.AvoidDeeplyNestedIfStmts"
    })
    public String visit(BinaryArrayOperation arrayOperation, List<String> children) {
      // The two operands may be either a property reference or a literal.
      // If there is at least one property reference, that fragment will
      // be used as the basis (mainExpression). If the other operand is
      // a property reference, too, it is in the same table and the second
      // fragment will be reduced to qualified column name (second expression).
      String mainExpression = children.get(0);
      String secondExpression = children.get(1);
      boolean op1hasSelect = operandHasSelect(mainExpression);
      boolean op2hasSelect = operandHasSelect(secondExpression);
      boolean notInverse = true;
      if (op1hasSelect) {
        if (op2hasSelect) {
          // not yet supported; would need reduceSelectToColumn to combine both sides
          throw new IllegalArgumentException(ERROR_ARRAY_BOTH_PROPERTIES);
        }
      } else {
        // the unusual case that a literal is on the left side
        if (op2hasSelect) {
          mainExpression = children.get(1);
          secondExpression = children.get(0);
          notInverse = false;
          op1hasSelect = true;
          op2hasSelect = false;
        } else {
          // literal op literal, we can decide here
          List<String> firstOp =
              ARRAY_SPLITTER.splitToList(mainExpression.replaceAll(REGEX_STRIP_BRACKETS, ""));
          List<String> secondOp =
              ARRAY_SPLITTER.splitToList(secondExpression.replaceAll(REGEX_STRIP_BRACKETS, ""));
          switch (arrayOperation.getArrayOperator()) {
            case A_CONTAINS:
              // each item of the second array must be in the first array
              return secondOp.stream().allMatch(item -> firstOp.stream().anyMatch(item::equals))
                  ? SQL_TRUE
                  : SQL_FALSE;
            case A_EQUALS:
              // items must be identical
              if (firstOp.size() != secondOp.size()) {
                return SQL_FALSE;
              }
              return secondOp.stream().allMatch(item -> firstOp.stream().anyMatch(item::equals))
                  ? SQL_TRUE
                  : SQL_FALSE;
            case A_OVERLAPS:
              // at least one common element
              return secondOp.stream().anyMatch(item -> firstOp.stream().anyMatch(item::equals))
                  ? SQL_TRUE
                  : SQL_FALSE;
            case A_CONTAINEDBY:
              // each item of the first array must be in the second array
              return firstOp.stream().allMatch(item -> secondOp.stream().anyMatch(item::equals))
                  ? SQL_TRUE
                  : SQL_FALSE;
          }
          throw new IllegalArgumentException(
              "unsupported array operator: " + arrayOperation.getArrayOperator());
        }
      }

      if (op1hasSelect && op2hasSelect) {
        // property op property is not supported
        throw new IllegalArgumentException(ERROR_ARRAY_BOTH_PROPERTIES);
      }

      // property op literal

      int elementCount = secondExpression.split(",").length;

      String propertyName = ((Property) arrayOperation.getArgs().get(notInverse ? 0 : 1)).getName();
      SchemaSql table = getTable(propertyName, false, false);
      List<String> aliases = AliasGenerator.getAliases(List.of(rootSchema), table, 1);
      Tuple<String, Optional<String>> qualifiedColumn =
          getQualifiedColumn(table, propertyName, aliases.get(aliases.size() - 1), false);

      if (qualifiedColumn.second().isEmpty()) {
        if (isEmptyArray(arrayOperation.getArgs().get(notInverse ? 1 : 0))) {
          return encodeEmptyArray(arrayOperation.getArrayOperator(), notInverse, mainExpression);
        }
        if (notInverse
            ? arrayOperation.getArrayOperator() == A_CONTAINS
            : arrayOperation.getArrayOperator() == A_CONTAINEDBY) {
          if (elementCount > 1) {
            // "contains all values" is the conjunction of one semi-join per value; unlike a single
            // subquery with GROUP BY ... HAVING count(distinct ...) = n, each of them lets the
            // planner probe the joined table per candidate
            Optional<List<String>> elements =
                renderArrayElements(arrayOperation.getArgs().get(notInverse ? 1 : 0));
            if (elements.isPresent()) {
              String semiJoin = mainExpression;
              return elements.get().stream()
                  .map(element -> String.format(semiJoin, "", " IN (" + element + ")"))
                  .collect(Collectors.joining(SQL_AND, "(", ")"));
            }
          }
          // for a single required value the `HAVING count(distinct …) = 1` is tautological (every
          // group selected by `IN (<one value>)` trivially has one distinct value), and without a
          // HAVING the GROUP BY is redundant in the `IN` semi-join; dropping both keeps the result
          // identical but lets the planner turn the subquery into a semi-join that probes the
          // joined table per candidate instead of materializing every matching row
          String arrayQuery =
              elementCount == 1
                  ? String.format(FORMAT_IN, secondExpression)
                  : String.format(
                      " IN %1$s GROUP BY %2$s.%3$s HAVING count(distinct %4$s) = %5$s",
                      secondExpression,
                      aliases.get(0),
                      rootSchema.getSortKey().get(),
                      qualifiedColumn.first(),
                      elementCount);
          return String.format(mainExpression, "", arrayQuery);
        } else if (arrayOperation.getArrayOperator() == A_EQUALS) {
          String arrayQuery =
              String.format(
                  " IS NOT NULL GROUP BY %2$s.%3$s HAVING count(distinct %4$s) = %5$s AND count(case when %4$s not in %1$s then %4$s else null end) = 0",
                  secondExpression,
                  aliases.get(0),
                  rootSchema.getSortKey().get(),
                  qualifiedColumn.first(),
                  elementCount);
          return String.format(mainExpression, "", arrayQuery);
        } else if (arrayOperation.getArrayOperator() == A_OVERLAPS) {
          // no GROUP BY: in the `IN` semi-join it would only prevent the planner from probing the
          // joined table per candidate
          String arrayQuery = String.format(FORMAT_IN, secondExpression);
          return String.format(mainExpression, "", arrayQuery);
        } else if (notInverse
            ? arrayOperation.getArrayOperator() == A_CONTAINEDBY
            : arrayOperation.getArrayOperator() == A_CONTAINS) {
          String arrayQuery =
              String.format(
                  " IS NOT NULL GROUP BY %2$s.%3$s HAVING count(case when %4$s not in %1$s then %4$s else null end) = 0",
                  secondExpression,
                  aliases.get(0),
                  rootSchema.getSortKey().get(),
                  qualifiedColumn.first());
          return String.format(mainExpression, "", arrayQuery);
        }
      } else {
        if (qualifiedColumn.second().filter(JSON_SUB_DECODER::equals).isPresent()) {
          String jsonValueArray =
              secondExpression.replaceAll("'", "\"").replace('(', '[').replace(')', ']');
          if (notInverse
              ? arrayOperation.getArrayOperator() == A_CONTAINS
              : arrayOperation.getArrayOperator() == A_CONTAINEDBY) {
            String arrayQuery = String.format(" @> '%s'", jsonValueArray);
            return String.format(mainExpression, "", arrayQuery);
          } else if (arrayOperation.getArrayOperator() == A_EQUALS) {
            String arrayQuery = String.format(" = '%s'", jsonValueArray);
            return String.format(mainExpression, "", arrayQuery);
          } else if (arrayOperation.getArrayOperator() == A_OVERLAPS) {
            // NOTE: can we express a_overlaps
            throw new IllegalArgumentException("A_OVERLAPS is not supported in JSON columns.");
          } else if (notInverse
              ? arrayOperation.getArrayOperator() == A_CONTAINEDBY
              : arrayOperation.getArrayOperator() == A_CONTAINS) {
            String arrayQuery = String.format(" <@ '%s'", jsonValueArray);
            return String.format(mainExpression, "", arrayQuery);
          }
        } else {
          throw new IllegalStateException("unexpected connector: " + qualifiedColumn.second());
        }
      }
      throw new IllegalStateException("unexpected array operator: " + arrayOperation);
    }

    // the SQL literals of the elements of an array literal, if they are available individually
    private Optional<List<String>> renderArrayElements(Operand operand) {
      if (operand instanceof ArrayLiteral arrayLiteral
          && arrayLiteral.getValue() instanceof List<?> values
          && values.stream().allMatch(Scalar.class::isInstance)) {
        return Optional.of(values.stream().map(value -> ((Scalar) value).accept(this)).toList());
      }
      return Optional.empty();
    }

    @Override
    public String visit(ArrayLiteral arrayLiteral, List<String> children) {
      if (arrayLiteral.getValue() instanceof String) {
        return (String) arrayLiteral.getValue();
      } else {
        List<String> elements =
            ((List<Scalar>) arrayLiteral.getValue())
                .stream()
                    .map(e -> e.accept(this))
                    .map(e -> String.format("%s", e))
                    .collect(Collectors.toList());
        return String.format("(%s)", String.join(",", elements));
      }
    }

    @Override
    @SuppressWarnings("PMD.CognitiveComplexity")
    public String visit(Not not, List<String> children) {
      String operator = LOGICAL_OPERATORS.get(not.getClass());

      String operation = withoutSpatialIndexPredicates(children.get(0), acceleratedPredicates);
      if (operation.contains(SQL_SELECT_START) || SQL_NEVER.equals(operation)) {
        // The child predicate is (or contains) an EXISTS-style semi-join on a joined property
        // (A.id IN (SELECT ... WHERE <predicate>)). The string surgery below would push the
        // negation into the subquery, negating the inner predicate (exists a related row that
        // does NOT match) instead of the whole predicate (NO related row matches): features
        // without any related row are dropped by the INNER join and multi-valued properties get
        // any- instead of all-semantics. Wrap instead — the outer operand (A.<sortKey>) is never
        // null, so NOT (...) is the exact logical negation. An empty IN list is the constant
        // "never" without an IN to replace.
        return negate(operation);
      }
      int pos = -1;
      Cql2Expression arg = not.getArgs().get(0);
      if (arg instanceof In) {
        // replace last IN with NOT IN
        pos = operation.lastIndexOf(" IN ");
      } else if (arg instanceof Between) {
        // replace last BETWEEN with NOT BETWEEN
        pos = operation.lastIndexOf(" BETWEEN ");
      } else if (arg instanceof Like) {
        // replace last LIKE with NOT LIKE
        pos = operation.lastIndexOf(" LIKE ");
      } else if (arg instanceof IsNull) {
        // replace last IS NULL with IS NOT NULL
        pos = operation.lastIndexOf(" IS NULL");
        if (pos != -1) {
          pos += 3;
        }
      } else if (arg instanceof BinaryScalarOperation
          || arg instanceof BinaryArrayOperation
          || arg instanceof BinarySpatialOperation
          || arg instanceof BinaryTemporalOperation) {
        // replace last WHERE with WHERE NOT
        pos = operation.lastIndexOf(SQL_WHERE);
        if (pos != -1) {
          pos += 6;
        }
      }

      if (pos != -1) {
        int length = operation.length();
        return String.format(
            FORMAT_VALUE_OPERATOR_VALUE,
            operation.substring(0, pos),
            operator,
            operation.substring(pos + 1, length));
      }

      // operation, not children: Not is unary, and operation is the operand with any spatial index
      // predicate removed
      return super.visit(not, ImmutableList.of(operation));
    }

    @Override
    public String visit(BooleanValue2 booleanValue, List<String> children) {
      return Boolean.TRUE.equals(booleanValue.getValue()) ? SQL_TRUE : SQL_FALSE;
    }
  }

  private final class CqlToSqlNested extends CqlToSql {

    private final SchemaSql schema;
    private final boolean isUserFilter;
    private final List<String> allowedColumnPrefixes;

    private CqlToSqlNested(SchemaSql schema, boolean isUserFilter) {
      super(null);
      this.schema = schema;
      this.isUserFilter = isUserFilter;
      List<String> parentTables =
          schema.getParentPath().stream()
              .map(element -> element.replaceAll("\\{.*?\\}", "").replaceAll("\\[.*?\\]", ""))
              .collect(Collectors.toList());
      this.allowedColumnPrefixes = new ArrayList<>();
      StringBuilder current = new StringBuilder();
      for (String parentTable : parentTables) {
        current.append(parentTable).append('.');
        allowedColumnPrefixes.add(current.toString());
      }
    }

    @Override
    public String visit(Property property, List<String> children) {
      // strip double quotes from the property name
      String propertyName = property.getName().replaceAll(REGEX_STRIP_QUOTES, "");
      boolean hasPrefix = propertyName.contains(".");
      String prefix = hasPrefix ? propertyName.substring(0, propertyName.lastIndexOf('.') + 1) : "";
      boolean hasAllowedPrefix = hasPrefix && allowedColumnPrefixes.contains(prefix);
      boolean allowColumnFallback = !hasPrefix || hasAllowedPrefix;
      List<String> aliases = AliasGenerator.getAliases(schema, isUserFilter ? 1 : 0);
      String alias =
          hasAllowedPrefix
              ? aliases.get(allowedColumnPrefixes.indexOf(prefix))
              : aliases.get(aliases.size() - 1);
      String qualifiedColumn =
          getQualifiedColumn(schema, propertyName, alias, !isUserFilter && allowColumnFallback)
              .first();

      // NOPMD - TODO: support nested mapping filters
      if (qualifiedColumn.startsWith(ROUTE_SEGMENT)) {
        qualifiedColumn = "A." + qualifiedColumn.replace(ROUTE_SEGMENT, "");
      }

      return String.format(PLACEHOLDER_PAIR, qualifiedColumn);
    }
  }

  @SuppressWarnings("PMD.TooManyMethods")
  private class CqlToSql2 extends CqlToText {

    private final SqlQueryMapping mapping;
    // non-null while encoding the producer filter of an enclosing inResultSet, so that nested
    // result sets register their CTEs with the same collector instead of nesting inline
    private final CteCollector collector;
    // bounding boxes of the geometry literals of the filter being encoded, keyed by the SQL they
    // were encoded to; a visitor encodes a single filter, so this neither leaks nor is shared
    private final Map<String, double[][]> literalEnvelopes = new LinkedHashMap<>();
    // spatial predicates that a spatial index predicate was added to, mapped to the predicate
    // without it
    private final Map<String, String> acceleratedPredicates = new LinkedHashMap<>();

    private CqlToSql2(SqlQueryMapping mapping) {
      this(mapping, null);
    }

    private CqlToSql2(SqlQueryMapping mapping, CteCollector collector) {
      super(coordinatesTransformer);
      this.mapping = mapping;
      this.collector = collector;
    }

    protected FeatureSchema getSchema(
        String propertyName, boolean isObject, boolean allowColumnFallback) {
      if (isObject) {
        return mapping
            .getSchemaForObject(propertyName)
            .or(() -> allowColumnFallback ? Optional.of(mapping.getMainSchema()) : Optional.empty())
            .orElseThrow(
                () ->
                    new IllegalArgumentException(
                        String.format(ERROR_UNKNOWN_PROPERTY, propertyName)));
      }
      return mapping
          .getSchemaForValue(propertyName)
          .or(() -> allowColumnFallback ? Optional.of(mapping.getMainSchema()) : Optional.empty())
          .orElseThrow(
              () ->
                  new IllegalArgumentException(
                      String.format(ERROR_UNKNOWN_PROPERTY, propertyName)));
    }

    protected de.ii.xtraplatform.base.domain.util.Tuple<SqlQuerySchema, SqlQueryColumn>
        getTableColumn(String propertyName, boolean isObject, boolean allowColumnFallback) {
      if (isObject) {
        return mapping
            .getTableForObject(propertyName)
            .or(() -> allowColumnFallback ? Optional.of(mapping.getMainTable()) : Optional.empty())
            .map(
                table -> de.ii.xtraplatform.base.domain.util.Tuple.of(table, (SqlQueryColumn) null))
            .orElseThrow(
                () ->
                    new IllegalArgumentException(
                        String.format(ERROR_UNKNOWN_PROPERTY, propertyName)));
      }
      return mapping
          .getColumnForValue(propertyName)
          .or(
              () ->
                  allowColumnFallback
                      ? Optional.of(
                          de.ii.xtraplatform.base.domain.util.Tuple.of(
                              mapping.getMainTable(),
                              mapping.getMainTable().findColumn(propertyName).orElse(null)))
                      : Optional.empty())
          .orElseThrow(
              () ->
                  new IllegalArgumentException(
                      String.format(ERROR_UNKNOWN_PROPERTY, propertyName)));
    }

    // NOTE: move to SqlQueryMapping?
    protected Tuple<String, Optional<String>> getQualifiedColumn(
        SqlQuerySchema table,
        SqlQueryColumn column,
        String propertyName,
        String alias,
        boolean allowColumnFallback) {
      // NOTE: why is this needed? what would a clean solution look like? (original: support nested
      // mapping filters)
      if (Objects.equals(table.getParentPath(), ImmutableList.of(ROUTE_SEGMENT))
          && "node".equals(propertyName)) {
        return Tuple.of(ROUTE_SEGMENT + propertyName, Optional.<String>empty());
      }
      if (Objects.equals(table.getParentPath(), ImmutableList.of(ROUTE_SEGMENT))
          && "source".equals(propertyName)) {
        return Tuple.of(
            String.format(FORMAT_QUALIFIED_COLUMN, alias, propertyName), Optional.<String>empty());
      }
      return Optional.ofNullable(column)
          .map(
              col -> {
                if (col.hasOperation(Operation.CONNECTOR)) {
                  return Tuple.of(
                      mapToSubDecoder(alias, col, propertyName, table.getColumnPath(col)),
                      col.getOperationParameter(Operation.CONNECTOR));
                }
                String qualifiedColumn =
                    String.format(FORMAT_QUALIFIED_COLUMN, alias, col.getName());
                if (col.getType() == DATE) {
                  return Tuple.of(
                      sqlDialect.applyToDate(
                          qualifiedColumn, col.getOperationParameter(Operation.DATE)),
                      Optional.<String>empty());
                }
                if (col.getType() == DATETIME) {
                  return Tuple.of(
                      datetimeColumn(
                          qualifiedColumn, col.getOperationParameter(Operation.DATETIME)),
                      Optional.<String>empty());
                }
                return Tuple.of(qualifiedColumn, Optional.<String>empty());
              })
          .or(
              () ->
                  allowColumnFallback
                      ? Optional.of(
                          Tuple.of(
                              String.format(
                                  FORMAT_QUALIFIED_COLUMN,
                                  alias,
                                  SqlIdentifiers.toColumnName(propertyName)),
                              Optional.<String>empty()))
                      : Optional.empty())
          .orElseThrow(
              () ->
                  new IllegalArgumentException(
                      String.format(ERROR_UNKNOWN_PROPERTY, propertyName)));
    }

    private String mapToSubDecoder(
        String alias, SqlQueryColumn column, String propertyName, List<String> columnPath) {
      if (column
          .getOperationParameter(Operation.CONNECTOR)
          .filter(JSON_SUB_DECODER::equals)
          .isPresent()) {
        FeatureSchema schema = mapping.getSchemaForValue(propertyName).orElseThrow();
        String path = mapping.getPathInConnector(schema);
        boolean inArray = mapping.isInConnectedArray(schema);
        PropertyTypeInfo typeInfo =
            PropertyTypeInfo.of(schema.getType(), schema.getValueType(), inArray);

        return temporalJsonValue(
            sqlDialect.applyToJsonValue(alias, column.getName(), path, typeInfo), typeInfo);
      }
      if (column
          .getOperationParameter(Operation.CONNECTOR)
          .filter("EXPRESSION"::equals)
          .isPresent()) {
        String columnResolved =
            SqlQueryColumnOperations.getQualifiedColumnResolved(
                alias, column, sqlDialect, Set.of(Operation.WKB, Operation.WKT), false);

        return columnResolved.replace("AS " + column.getName(), "");
      }

      throw new IllegalStateException(
          String.format(
              "Unknown Sub-Decoder '%s' in source path '/%s' for property '%s'.",
              column.getOperationParameter(Operation.CONNECTOR, ""),
              String.join("/", columnPath),
              propertyName));
    }

    @Override
    public String visit(Property property, List<String> children) {
      // strip double quotes from the property name
      String propertyName = property.getName().replaceAll(REGEX_STRIP_QUOTES, "");
      boolean allowColumnFallback = !propertyName.contains(".");
      de.ii.xtraplatform.base.domain.util.Tuple<SqlQuerySchema, SqlQueryColumn> table =
          getTableColumn(propertyName, false, allowColumnFallback);

      List<String> aliases = AliasGenerator.getAliases(table.first(), 1);
      String qualifiedColumn =
          getQualifiedColumn(
                  table.first(),
                  table.second(),
                  propertyName,
                  aliases.get(aliases.size() - 1),
                  allowColumnFallback)
              .first();

      if (LOGGER.isTraceEnabled()) {
        LOGGER.trace("PROP {} {}", table.first().getName(), qualifiedColumn);
      }

      boolean ignoreInstanceFilter = true;
      Optional<Cql2Expression> userFilter;
      Optional<SqlQuerySchema> userFilterTable = Optional.empty();
      if (property.getNestedFilters().isEmpty()) {
        userFilter = Optional.empty();
      } else {
        Optional<Entry<String, Cql2Expression>> nestedFilter =
            property.getNestedFilters().entrySet().stream().findFirst();
        userFilter = nestedFilter.map(Entry::getValue);
        String userFilterPropertyName = getUserFilterPropertyName(userFilter.get());
        if (userFilterPropertyName.contains(ROW_NUMBER)) {
          userFilterTable =
              Optional.of(getTableColumn(nestedFilter.get().getKey(), true, false))
                  .map(de.ii.xtraplatform.base.domain.util.Tuple::first);
          ignoreInstanceFilter = false;
        } else {
          userFilterTable =
              Optional.ofNullable(getTableColumn(userFilterPropertyName, false, false))
                  .map(de.ii.xtraplatform.base.domain.util.Tuple::first);
        }
      }

      String join =
          JoinGenerator.getJoins(
              table.first(),
              aliases,
              userFilterTable,
              encodeRelationFilter2(
                  userFilterTable.map(SqlQuerySchema::getRelations), userFilter, mapping),
              ignoreInstanceFilter,
              false,
              FilterEncoderSql.this);
      if (!join.isEmpty()) {
        join = maskPercent(join) + " ";
      }

      // When the predicate needs no sub-table join, its operand is a column reachable directly from
      // the main table (aliased A). Emit it as a direct conjunct instead of a redundant
      // self-semi-join (A.id IN (SELECT A.id FROM <main> WHERE ...)): that subquery scans the whole
      // main table and the planner does not flatten it, so it is O(table) per predicate regardless
      // of how few rows are selected. The semi-join form is kept whenever a join, junction, or
      // array
      // traversal is genuinely required (join non-empty) — there it is load-bearing for
      // cardinality.
      if (join.isEmpty()
          && !Objects.equals(table.first().getParentPath(), ImmutableList.of(ROUTE_SEGMENT))) {
        return String.format(
            PLACEHOLDER_PAIR,
            getQualifiedColumn(
                    table.first(), table.second(), propertyName, "A", allowColumnFallback)
                .first());
      }

      return String.format(
          "A.%3$s IN (SELECT %2$s.%3$s FROM %1$s %2$s %4$sWHERE %%1$s%5$s%%2$s)",
          mapping.getMainTable().getName(),
          aliases.get(0),
          mapping.getMainTable().getSortKey(),
          join,
          qualifiedColumn);
    }

    private String getUserFilterPropertyName(Cql2Expression userFilter) {
      CqlNode nestedFilter = userFilter;
      Operand operand = null;
      if (nestedFilter instanceof BinaryScalarOperation) {
        operand = ((BinaryScalarOperation) nestedFilter).getArgs().get(0);
      } else if (nestedFilter instanceof TemporalOperation) {
        operand = ((TemporalOperation) nestedFilter).getOperands().get(0);
      } else if (nestedFilter instanceof SpatialOperation) {
        operand = ((SpatialOperation) nestedFilter).getOperands().get(0);
      } else if (nestedFilter instanceof Like) {
        operand = ((Like) nestedFilter).getArgs().get(0);
      } else if (nestedFilter instanceof In) {
        operand = ((In) nestedFilter).getArgs().get(0);
      } else if (nestedFilter instanceof Between) {
        operand = ((Between) nestedFilter).getValue().get();
      }
      if (operand instanceof Property) {
        return ((Property) operand).getName();
      } else if (operand instanceof Function) {
        return operand.accept(this);
      }
      throw new IllegalArgumentException("unsupported nested filter");
    }

    @Override
    public String visit(de.ii.xtraplatform.cql.domain.Interval interval, List<String> children) {
      String start = children.get(0);
      String end = children.get(1);

      // process special values for a half-bounded interval
      if (HALF_BOUNDED_MIN.equals(start)) {
        start = sqlDialect.applyToDatetimeLiteral(sqlDialect.applyToInstantMin());
      }
      if (HALF_BOUNDED_MIN.equals(end)) {
        end = sqlDialect.applyToDatetimeLiteral(sqlDialect.applyToInstantMax());
      }

      Operand arg1 = interval.getArgs().get(0);
      Operand arg2 = interval.getArgs().get(1);
      if (arg1 instanceof Property && arg2 instanceof Property) {
        String startColumn = reduceToColumn(start);
        String endColumn = reduceToColumn(end);
        if (startColumn.equals(endColumn)) {
          return String.format(start, PLACEHOLDER_1_OPEN, ", " + endColumn + PLACEHOLDER_2_CLOSE);
        }
        startColumn =
            String.format(
                FORMAT_COALESCE,
                startColumn,
                sqlDialect.applyToDatetimeLiteral(sqlDialect.applyToInstantMin()));
        endColumn =
            String.format(
                FORMAT_COALESCE,
                endColumn,
                sqlDialect.applyToDatetimeLiteral(sqlDialect.applyToInstantMax()));
        return start.substring(0, start.indexOf(PLACEHOLDER_1))
            + PLACEHOLDER_1_OPEN
            + startColumn
            + ", "
            + endColumn
            + PLACEHOLDER_2_CLOSE
            + start.substring(start.indexOf(PLACEHOLDER_2) + 4);
      } else if (arg1 instanceof Property && arg2 instanceof TemporalLiteral) {
        String startColumn = reduceToColumn(start);
        startColumn =
            String.format(
                FORMAT_COALESCE,
                startColumn,
                sqlDialect.applyToDatetimeLiteral(sqlDialect.applyToInstantMin()));
        return start.substring(0, start.indexOf(PLACEHOLDER_1))
            + PLACEHOLDER_1_OPEN
            + startColumn
            + ", "
            + end
            + PLACEHOLDER_2_CLOSE
            + start.substring(start.indexOf(PLACEHOLDER_2) + 4);
      } else if (arg1 instanceof TemporalLiteral && arg2 instanceof Property) {
        String endColumn = reduceToColumn(end);
        endColumn =
            String.format(
                FORMAT_COALESCE,
                endColumn,
                sqlDialect.applyToDatetimeLiteral(sqlDialect.applyToInstantMax()));
        return end.substring(0, end.indexOf(PLACEHOLDER_1))
            + PLACEHOLDER_1_OPEN
            + start
            + ", "
            + endColumn
            + PLACEHOLDER_2_CLOSE
            + end.substring(end.indexOf(PLACEHOLDER_2) + 4);
      }
      throw new IllegalStateException("unsupported interval: " + interval);
    }

    @Override
    public String visit(ScalarLiteral scalarLiteral, List<String> children) {
      return maskPercent(super.visit(scalarLiteral, children));
    }

    @Override
    public String visit(de.ii.xtraplatform.cql.domain.Casei casei, List<String> children) {
      if (casei.getValue() instanceof ScalarLiteral) {
        return children.get(0).toLowerCase(Locale.ROOT);
      }
      if (children.get(0).contains(PLACEHOLDER_1) && children.get(0).contains(PLACEHOLDER_2)) {
        return String.format(children.get(0), "%1$sLOWER(", PLACEHOLDER_2_CLOSE);
      }
      return String.format("LOWER(%s)", children.get(0));
    }

    @Override
    public String visit(de.ii.xtraplatform.cql.domain.Accenti accenti, List<String> children) {
      if (accenti.getValue() instanceof ScalarLiteral) {
        if (Objects.nonNull(accentiCollation)) {
          return String.format(FORMAT_COLLATE, children.get(0), accentiCollation);
        }
        throw new IllegalArgumentException(ERROR_ACCENTI_UNSUPPORTED);
      }
      if (Objects.nonNull(accentiCollation)) {
        if (children.get(0).contains(PLACEHOLDER_1) && children.get(0).contains(PLACEHOLDER_2)) {
          return children
              .get(0)
              .replace(PLACEHOLDER_2, " COLLATE \"" + accentiCollation + "\"" + PLACEHOLDER_2);
        }
        return String.format(FORMAT_COLLATE, children.get(0), accentiCollation);
      }
      throw new IllegalArgumentException(ERROR_ACCENTI_UNSUPPORTED);
    }

    @Override
    public String visit(Function function, List<String> children) {
      Optional<String> jsonArrayLike = encodeLikeInJsonArray(function, children);
      if (jsonArrayLike.isPresent()) {
        return jsonArrayLike.get();
      }

      Optional<String> customExpression = renderCustomFunction(function, children);
      if (customExpression.isPresent()) {
        return customExpression.get();
      }

      return renderDatabaseFunction(function, children);
    }

    @Override
    public String visit(Parameter parameter, List<String> children) {
      throw new IllegalArgumentException(
          String.format(ERROR_UNBOUND_PARAMETER, parameter.getName()));
    }

    // the ALIKE template matches the pattern against the column value, which for an array in a
    // JSON document is the JSON text of the whole array; match each array item instead
    private Optional<String> encodeLikeInJsonArray(Function function, List<String> children) {
      if (!"ALIKE".equalsIgnoreCase(function.getName())
          || children.size() != 2
          || !(function.getArgs().get(0) instanceof Property)
          || !operandHasSelect(children.get(0))) {
        return Optional.empty();
      }

      String propertyName =
          ((Property) function.getArgs().get(0)).getName().replaceAll(REGEX_STRIP_QUOTES, "");
      SqlQueryColumn column =
          getTableColumn(propertyName, false, !propertyName.contains(".")).second();
      if (Objects.isNull(column)
          || column.getOperationParameter(Operation.CONNECTOR).filter("JSON"::equals).isEmpty()) {
        return Optional.empty();
      }

      boolean isArray =
          mapping
              .getSchemaForValue(propertyName)
              .filter(
                  schema ->
                      schema.getType() == VALUE_ARRAY
                          || schema.getType() == FEATURE_REF_ARRAY
                          || mapping.isInConnectedArray(schema))
              .isPresent();
      if (!isArray) {
        return Optional.empty();
      }

      return Optional.of(
          sqlDialect.applyToJsonArrayLike(children.get(0), reduceSelectToColumn(children.get(1))));
    }

    private String reduceToColumn(String expression) {
      return expression.substring(
          expression.indexOf(PLACEHOLDER_1) + 4, expression.indexOf(PLACEHOLDER_2));
    }

    private String reduceSelectToColumn(String expression) {
      if (expression.contains(PLACEHOLDER_1) && expression.contains(PLACEHOLDER_2)) {
        return expression.substring(
            expression.indexOf(PLACEHOLDER_1) + PLACEHOLDER_1.length(),
            expression.indexOf(PLACEHOLDER_2));
      }
      return expression;
    }

    private String replaceColumnWithLiteral(String expression, String column, String literal) {
      return expression.replace(
          String.format(PLACEHOLDER_PAIR, column), String.format(PLACEHOLDER_PAIR, literal));
    }

    private String replaceColumnWithInterval(String expression, String column) {
      return expression.replace(
          String.format(PLACEHOLDER_PAIR, column), String.format("%%1$s(%1$s,%1$s)%%2$s", column));
    }

    private boolean operandHasSelect(String expression) {
      return expression.contains(PLACEHOLDER_1);
    }

    private List<String> processBinary(List<String> children) {
      // The two operands may be either a property reference or a literal.
      // If there is at least one property reference, that fragment will
      // be used as the basis (mainExpression). If the other operand is
      // a property reference, too, it is in the same table and the second
      // fragment will be reduced to qualified column name (second expression).
      String mainExpression = children.get(0);
      String secondExpression = children.get(1);
      boolean op1hasSelect = operandHasSelect(mainExpression);
      boolean op2hasSelect = operandHasSelect(secondExpression);
      if (op1hasSelect) {
        if (op2hasSelect) {
          secondExpression = reduceSelectToColumn(children.get(1));
        }
      } else {
        // the unusual case that a literal is on the left side
        if (op2hasSelect) {
          secondExpression = reduceSelectToColumn(children.get(1));
          mainExpression =
              replaceColumnWithLiteral(children.get(1), secondExpression, children.get(0));
        } else {
          mainExpression = String.format(PLACEHOLDER_PAIR, children.get(0));
        }
      }

      return ImmutableList.of(mainExpression, secondExpression);
    }

    @SuppressWarnings("PMD.CognitiveComplexity")
    private List<String> processTernary(List<String> children) {
      // The three operands may be either a property reference or a literal.
      // If there is at least one property reference, that fragment will
      // be used as the basis (mainExpression). If another operand is
      // a property reference, too, it is in the same table and the
      // fragment will be reduced to qualified column name (second or third
      // expression).
      String mainExpression = children.get(0);
      String secondExpression = children.get(1);
      String thirdExpression = children.get(2);
      boolean op1hasSelect = operandHasSelect(mainExpression);
      boolean op2hasSelect = operandHasSelect(secondExpression);
      boolean op3hasSelect = operandHasSelect(thirdExpression);
      if (op1hasSelect) {
        if (op2hasSelect) {
          secondExpression = reduceSelectToColumn(children.get(1));
        }
        if (op3hasSelect) {
          thirdExpression = reduceSelectToColumn(children.get(2));
        }
      } else {
        // the unusual case that a literal is on the left side
        if (op2hasSelect && !op3hasSelect) {
          secondExpression = reduceSelectToColumn(children.get(1));
          mainExpression =
              replaceColumnWithLiteral(children.get(1), secondExpression, children.get(0));
        } else if (!op2hasSelect && op3hasSelect) {
          thirdExpression = reduceSelectToColumn(children.get(2));
          mainExpression =
              replaceColumnWithLiteral(children.get(2), thirdExpression, children.get(0));
        } else if (op2hasSelect && op3hasSelect) {
          secondExpression = reduceSelectToColumn(children.get(1));
          mainExpression =
              replaceColumnWithLiteral(children.get(1), secondExpression, children.get(0));
          thirdExpression = reduceSelectToColumn(children.get(2));
        } else if (!op2hasSelect && !op3hasSelect) {
          // special case of three literals, we need to build the SQL expression
          mainExpression = String.format(PLACEHOLDER_PAIR, children.get(0));
        }
      }

      return ImmutableList.of(mainExpression, secondExpression, thirdExpression);
    }

    private boolean has3dOperand(List<? extends Operand> operands) {
      for (Operand op : operands) {
        if (op instanceof Property) {
          String name = ((Property) op).getName();
          FeatureSchema schema = getSchema(name, false, name.contains("."));

          if (schema.is3dGeometry()) {
            return true;
          }
        }
      }

      return false;
    }

    @Override
    public String visit(BinaryScalarOperation scalarOperation, List<String> children) {
      if (scalarOperation instanceof InResultSetByKey) {
        return encodeInResultSetByKey((InResultSetByKey) scalarOperation);
      }

      if (scalarOperation instanceof InResultSetByGeometry) {
        return encodeInResultSetByGeometry((InResultSetByGeometry) scalarOperation);
      }

      if (scalarOperation instanceof InResultSet) {
        return encodeInResultSet((InResultSet) scalarOperation, children.get(0));
      }

      String operator = SCALAR_OPERATORS.get(scalarOperation.getClass());

      List<String> expressions = processBinary(children);

      String operation = String.format(FORMAT_OPERATOR_VALUE, operator, expressions.get(1));
      return String.format(expressions.get(0), "", operation);
    }

    private String encodeInResultSet(InResultSet inResultSet, String mainExpression) {
      if (!operandHasSelect(mainExpression)) {
        throw new IllegalArgumentException(
            String.format(
                "Filter is invalid. The first argument of %s must be a queryable.",
                InResultSet.TYPE));
      }

      String setName = inResultSet.getSetName();
      String producerType =
          inResultSet
              .getProducerType()
              .orElseThrow(
                  () ->
                      new IllegalArgumentException(
                          String.format("Filter is invalid. Unknown result set: '%s'.", setName)));

      SqlQueryMapping producerMapping =
          mappingResolver
              .apply(producerType)
              .orElseThrow(
                  () ->
                      new IllegalArgumentException(
                          String.format(
                              "Filter is invalid. Result set '%s' cannot be resolved for feature type '%s'.",
                              setName, producerType)));

      // type compatibility: the value type of the result set must be a valid target type of the
      // consumed property. The target types of a property are known when it has a refType, a
      // concat/coalesce, or a type sub-property with a constant or enum; otherwise they are
      // unconstrained and the check is skipped (no false negatives).
      String consumerProperty =
          ((Property) inResultSet.getArgs().get(0)).getName().replaceAll(REGEX_STRIP_QUOTES, "");
      Optional<Set<String>> consumerTargets = targetTypes(mapping, consumerProperty);
      Optional<Set<String>> setTypes =
          inResultSet.getProducerValues().isPresent()
              ? targetTypes(producerMapping, inResultSet.getProducerValues().get())
              : Optional.of(Set.of(producerType));
      if (consumerTargets.isPresent()
          && setTypes.isPresent()
          && Collections.disjoint(consumerTargets.get(), setTypes.get())) {
        if (LOGGER.isWarnEnabled()) {
          LOGGER.warn(
              "inResultSet: the value type(s) {} of result set '{}' are not among the valid target"
                  + " types {} of property '{}'; the relation cannot match and the hop is skipped.",
              setTypes.get(),
              setName,
              consumerTargets.get(),
              consumerProperty);
        }
        return SQL_NEVER;
      }

      // if the result set has been materialized into a table, reference it directly so the producer
      // runs once and each consumer only scans the indexed table
      if (inResultSet.getMaterializedTable().isPresent()) {
        return String.format(
            mainExpression,
            "",
            String.format(
                " IN (SELECT %s FROM %s)",
                CTE_VALUE_COL, inResultSet.getMaterializedTable().get()));
      }

      // if the result set has been materialized up front, inline its values as a literal IN list
      if (inResultSet.getMaterializedValues().isPresent()) {
        List<Object> values = inResultSet.getMaterializedValues().get();
        if (values.isEmpty()) {
          return SQL_NEVER;
        }
        String list =
            values.stream()
                .map(FilterEncoderSql::renderInlineLiteral)
                .map(FilterEncoderSql::maskPercent)
                .collect(Collectors.joining(", "));
        return String.format(mainExpression, "", String.format(" IN (%s)", list));
      }

      // otherwise re-derive the result set inline; hoist it (and any nested result sets referenced
      // by its producer filter) into materialized CTEs so each is evaluated once within the
      // statement. CTEs are emitted in dependency order; the outermost predicate prepends the WITH.
      boolean outermost = collector == null;
      CteCollector coll = outermost ? new CteCollector() : collector;
      String cteName =
          coll.register(
              setName, () -> maskPercent(resultSetProducerSelect(inResultSet, true, coll)));

      String reference =
          outermost
              ? String.format(
                  " IN (%s SELECT %s FROM %s)", coll.renderWith(sqlDialect), CTE_VALUE_COL, cteName)
              : String.format(" IN (SELECT %s FROM %s)", CTE_VALUE_COL, cteName);

      return String.format(mainExpression, "", reference);
    }

    /**
     * A composite-key result set is a semi-join on several key parts at once, see {@link
     * ResultSetKeyPredicate}.
     */
    @SuppressWarnings("PMD.AvoidInstantiatingObjectsInLoops")
    private String encodeInResultSetByKey(InResultSetByKey inResultSet) {
      List<String> keyColumns = new ArrayList<>();
      List<SchemaBase.Type> keyTypes = new ArrayList<>();

      for (Property property : inResultSet.getProperties()) {
        String name = property.getName().replaceAll(REGEX_STRIP_QUOTES, "");

        // the same structural check the producer side makes: a key part has to resolve to a column
        // of the main table. A property in a child or junction table would encode as a semi-join
        // subquery, which cannot take part in a row-wise comparison.
        de.ii.xtraplatform.base.domain.util.Tuple<SqlQuerySchema, SqlQueryColumn> column =
            mapping
                .getColumnForValue(name)
                .orElseThrow(
                    () ->
                        new IllegalArgumentException(
                            String.format(
                                "Filter is invalid. The key part '%s' of %s is unknown for this feature type.",
                                name, InResultSetByKey.TYPE)));

        if (!column.first().getRelations().isEmpty()) {
          throw new IllegalArgumentException(
              String.format(
                  "Filter is invalid. The key part '%s' of %s is not on the main table of this feature type. The key parts of a result set must be properties of the main table.",
                  name, InResultSetByKey.TYPE));
        }

        String expression = property.accept(this);

        if (!operandHasSelect(expression) || expression.contains(SQL_SELECT_START)) {
          throw new IllegalArgumentException(
              String.format(
                  "Filter is invalid. The key part '%s' of %s cannot be encoded as a single column.",
                  name, InResultSetByKey.TYPE));
        }

        keyColumns.add(String.format(expression, "", ""));
        keyTypes.add(column.second().getType());
      }

      List<String> valueColumns = resultSetValueColumns(inResultSet.getKeyNames().size());
      List<String> keyValues = resultSetKeyValues(inResultSet, valueColumns, keyTypes);

      ResultSetKeyPredicate predicate = new ResultSetKeyPredicate(keyColumns);

      if (inResultSet.getMaterializedTable().isPresent()) {
        return predicate.withMemberTable(inResultSet.getMaterializedTable().get(), keyValues, "");
      }

      if (inResultSet.getMaterializedValues().isPresent()) {
        // a member with a null key part never matches, since null equals nothing
        List<List<String>> members =
            inResultSet.getMaterializedValues().get().stream()
                .filter(member -> member.stream().noneMatch(Objects::isNull))
                .map(
                    member ->
                        member.stream()
                            .map(FilterEncoderSql::renderInlineLiteral)
                            .map(FilterEncoderSql::maskPercent)
                            .toList())
                .toList();

        if (members.isEmpty()) {
          return SQL_NEVER;
        }

        return members.size() <= ResultSetKeyPredicate.MEMBER_TUPLES_MAX
            ? predicate.withMemberTuples(members, resultSetKeyCasts(inResultSet, keyTypes))
            : predicate.withMemberValues(members, valueColumns, keyValues);
      }

      boolean outermost = collector == null;
      CteCollector coll = outermost ? new CteCollector() : collector;
      String cteName =
          coll.register(
              inResultSet.getSetName(),
              () -> maskPercent(resultSetProducerSelectByKey(inResultSet, true, coll)));

      return predicate.withMemberTable(
          cteName, keyValues, outermost ? coll.renderWith(sqlDialect) + " " : "");
    }

    /**
     * The member geometries come from a materialized table that holds them prepared, or from the
     * producer table, joined by the materialized ids or selected by the producing query.
     */
    private String encodeInResultSetByGeometry(InResultSetByGeometry inResultSet) {
      Tuple<String, String> consumer = consumerGeometry(inResultSet);
      ResultSetGeometryPredicate predicate =
          new ResultSetGeometryPredicate(
              sqlDialect,
              geometryTests(),
              nativeCrs.getCode(),
              spatialIndexes,
              mapping.getMainTable().getName(),
              consumer.second(),
              consumer.first());

      if (inResultSet.getMaterializedValues().filter(List::isEmpty).isPresent()
          || inResultSet.getMaterializedExtent().filter(List::isEmpty).isPresent()) {
        return SQL_NEVER;
      }
      if (inResultSet.getMaterializedGeometryTable().isPresent()) {
        return predicate.withPreparedMembers(
            inResultSet, inResultSet.getMaterializedGeometryTable().get());
      }

      boolean outermost = collector == null;
      CteCollector coll = outermost ? new CteCollector() : collector;
      ResultSetGeometrySource source = ResultSetGeometrySource.of(inResultSet, mappingResolver);
      String select =
          String.format(
              "SELECT %s AS %s FROM %s%s",
              source.geometryColumn(),
              RESULT_SET_GEOMETRY_COLUMN,
              source.from(),
              maskPercent(resultSetGeometryCondition(inResultSet, source, coll)));

      return predicate.withMembers(
          inResultSet,
          select,
          outermost && !coll.isEmpty() ? coll.renderWith(sqlDialect) + " " : "");
    }

    /**
     * The geometry of the consuming feature type, which must be a column of the main table: the
     * qualified column and the name of the column.
     */
    private Tuple<String, String> consumerGeometry(InResultSetByGeometry inResultSet) {
      Property property = inResultSet.getProperty();
      String name = property.getName().replaceAll(REGEX_STRIP_QUOTES, "");

      de.ii.xtraplatform.base.domain.util.Tuple<SqlQuerySchema, SqlQueryColumn> column =
          mapping
              .getColumnForValue(name)
              .orElseThrow(
                  () ->
                      new IllegalArgumentException(
                          String.format(
                              "Filter is invalid. The property '%s' of %s is unknown for this feature type.",
                              name, InResultSetByGeometry.TYPE)));

      if (column.second().getType() != SchemaBase.Type.GEOMETRY) {
        throw new IllegalArgumentException(
            String.format(
                "Filter is invalid. The property '%s' of %s is not a geometry.",
                name, InResultSetByGeometry.TYPE));
      }
      if (!column.first().getRelations().isEmpty()) {
        throw new IllegalArgumentException(
            String.format(
                "Filter is invalid. The property '%s' of %s is not on the main table of this feature type. The geometry of %s must be on the main table.",
                name, InResultSetByGeometry.TYPE, InResultSetByGeometry.TYPE));
      }

      String expression = property.accept(this);

      if (!operandHasSelect(expression) || expression.contains(SQL_SELECT_START)) {
        throw new IllegalArgumentException(
            String.format(
                "Filter is invalid. The property '%s' of %s cannot be encoded as a single column.",
                name, InResultSetByGeometry.TYPE));
      }

      return Tuple.of(String.format(expression, "", ""), column.second().getName());
    }

    /**
     * The values of the key parts in the result set, converted to the type of the key part of this
     * feature type where the two differ, for example a number that the producing feature type holds
     * as a string ("001") and this feature type as an integer (1). The key columns of this feature
     * type stay unconverted, so that their indexes can be used.
     */
    private List<String> resultSetKeyValues(
        InResultSetByKey inResultSet, List<String> valueColumns, List<SchemaBase.Type> keyTypes) {
      List<Optional<String>> casts = resultSetKeyCasts(inResultSet, keyTypes);
      List<String> values = new ArrayList<>();
      for (int i = 0; i < valueColumns.size(); i++) {
        String value = RESULT_SET_ALIAS + "." + valueColumns.get(i);
        values.add(casts.get(i).map(type -> ResultSetKeyPredicate.cast(value, type)).orElse(value));
      }
      return values;
    }

    /**
     * Per key part, the SQL type to convert a result-set value to, where the result set holds the
     * key part in a different type than this feature type.
     */
    private List<Optional<String>> resultSetKeyCasts(
        InResultSetByKey inResultSet, List<SchemaBase.Type> keyTypes) {
      List<SchemaBase.Type> producerTypes =
          inResultSet.getProducerType().isPresent()
              ? resultSetValueTypesByKey(inResultSet)
              : keyTypes;
      List<Optional<String>> casts = new ArrayList<>();
      for (int i = 0; i < keyTypes.size(); i++) {
        casts.add(
            producerTypes.get(i) == keyTypes.get(i)
                ? Optional.empty()
                : Optional.ofNullable(KEY_CAST_TYPES.get(keyTypes.get(i))));
      }
      return casts;
    }

    @Override
    public String visit(Like like, List<String> children) {
      String operator = SCALAR_OPERATORS.get(like.getClass());

      List<String> expressions = processBinary(children);

      // we may need to change the second expression
      String secondExpression = expressions.get(1);

      String string = sqlDialect.applyToString(DUMMY_PLACEHOLDER);
      String functionStart = string.substring(0, string.indexOf(DUMMY_PLACEHOLDER));
      String functionEnd = string.substring(string.indexOf(DUMMY_PLACEHOLDER) + 5);

      String operation =
          String.format(
              FORMAT_LIKE_OPERATION,
              functionEnd,
              operator,
              secondExpression,
              sqlDialect.getLikeEscapeClause());
      return String.format(expressions.get(0), functionStart, operation);
    }

    @Override
    public String visit(In in, List<String> children) {
      if (hasNoValues(in)) {
        // a value is never in an empty list; "IN ()" is no valid SQL
        return SQL_NEVER;
      }
      String operator = SCALAR_OPERATORS.get(in.getClass());

      String mainExpression = children.get(0);
      if (!operandHasSelect(mainExpression)) {
        // special case of a literal, we need to build the SQL expression
        mainExpression = String.format(PLACEHOLDER_PAIR, mainExpression);
      }

      // mainExpression is either a literal value or a SELECT expression
      String operation =
          String.format(
              FORMAT_OPERATOR_VALUE,
              operator,
              String.join(", ", children.subList(1, children.size())));
      return String.format(mainExpression, "", operation);
    }

    @Override
    public String visit(IsNull isNull, List<String> children) {
      String operator = SCALAR_OPERATORS.get(isNull.getClass());

      String mainExpression = children.get(0);
      if (operandHasSelect(mainExpression)) {
        if (mainExpression.contains(SQL_SELECT_START)) {
          // The property needs a join, so the operand is an EXISTS-style semi-join
          // (A.id IN (SELECT ... WHERE <col> <op>)) built from INNER joins. Testing the joined
          // column for NULL inside that subquery can never match: a feature without related
          // rows contributes no subquery rows at all. "Property has no value" is the negation
          // of "property has some value" (NOT EXISTS); the outer operand (A.<sortKey>) is
          // never null, so the negation is exact.
          return negate(String.format(mainExpression, "", " IS NOT NULL"));
        }
      } else {
        // special case of a literal, we need to build the SQL expression
        mainExpression = String.format(PLACEHOLDER_PAIR, mainExpression);
      }

      // mainExpression is either a literal value or a SELECT expression
      String operation = String.format(" %s", operator);
      return String.format(mainExpression, "", operation);
    }

    @Override
    public String visit(Between between, List<String> children) {
      String operator = SCALAR_OPERATORS.get(between.getClass());

      List<String> expressions = processTernary(children);

      String operation =
          String.format(" %s %s AND %s", operator, expressions.get(1), expressions.get(2));
      return String.format(expressions.get(0), "", operation);
    }

    @Override
    public String visit(BinaryTemporalOperation temporalOperation, List<String> children) {
      String operator = sqlDialect.getTemporalOperator(temporalOperation.getTemporalOperator());
      if (Objects.isNull(operator)) {
        throw new IllegalStateException(
            String.format("unexpected temporal operator: %s", temporalOperation.getClass()));
      }

      Temporal op1 = temporalOperation.getArgs().get(0);
      Temporal op2 = temporalOperation.getArgs().get(1);

      List<String> resolvedChildren = children;

      // if op1 is a Function, nothing to do here, this was handled in the interval() function
      if (op1 instanceof Property) {
        // need to change "column" to "(column,column)"
        resolvedChildren =
            ImmutableList.of(
                replaceColumnWithInterval(
                    resolvedChildren.get(0), reduceSelectToColumn(resolvedChildren.get(0))),
                resolvedChildren.get(1));
      } else if (op1 instanceof TemporalLiteral) {
        // need to construct "(start, end)" where start and end are identical for an instant and end
        // is exclusive otherwise
        resolvedChildren =
            ImmutableList.of(
                String.format(
                    "(%s, %s)",
                    getStartAsString((TemporalLiteral) op1),
                    getEndExclusiveAsString((TemporalLiteral) op1)),
                resolvedChildren.get(1));
      }

      // if op2 is a Function, nothing to do here, this was handled in the interval() function
      if (op2 instanceof Property) {
        // need to change "column" to "(column,column)"
        resolvedChildren =
            ImmutableList.of(
                resolvedChildren.get(0),
                replaceColumnWithInterval(
                    resolvedChildren.get(1), reduceSelectToColumn(resolvedChildren.get(1))));
      } else if (op2 instanceof TemporalLiteral
          && ((TemporalLiteral) op2).getType() != Function.class) {
        // we have a Java interval and need to construct "(start, end)" where start and end are
        // identical for an instant and end is exclusive otherwise; if it is a Function, nothing to
        // do, this was handled in the temporal literal
        resolvedChildren =
            ImmutableList.of(resolvedChildren.get(0), getInterval((TemporalLiteral) op2));
      }

      List<String> expressions = processBinary(resolvedChildren);
      return String.format(
          expressions.get(0),
          "",
          String.format(FORMAT_OPERATOR_VALUE, operator, expressions.get(1)));
    }

    /**
     * ISO 8601 intervals include both the start and end instant PostgreSQL intervals are exclusive
     * of the end instant, so we add one second to each end instant
     *
     * @param literal temporal literal
     * @return PostgreSQL interval
     */
    private String getInterval(TemporalLiteral literal) {
      return String.format(
          FORMAT_INTERVAL, getStartAsString(literal), getEndExclusiveAsString(literal));
    }

    private Object getStart(TemporalLiteral literal) {
      if (literal.getType() == Interval.class) {
        return ((Interval) literal.getValue()).getStart();
      } else if (literal.getType() == Instant.class) {
        return literal.getValue();
      } else if (literal.getType() == TemporalLiteral.OPEN.class) {
        return Instant.MIN;
      } else if (literal.getType() == de.ii.xtraplatform.cql.domain.Interval.class) {
        de.ii.xtraplatform.cql.domain.Interval interval =
            (de.ii.xtraplatform.cql.domain.Interval) literal.getValue();
        assert interval.getArgs().get(0) instanceof TemporalLiteral;
        return getStart((TemporalLiteral) interval.getArgs().get(0));
      } else {
        // we have a local date
        return literal.getValue();
      }
    }

    private String getStartAsString(TemporalLiteral literal) {
      Object start = getStart(literal);
      if (start instanceof Instant && start == Instant.MIN) {
        return sqlDialect.applyToDatetimeLiteral(sqlDialect.applyToInstantMin());
      } else if (start instanceof LocalDate) {
        return sqlDialect.applyToDateLiteral(DateTimeFormatter.ISO_DATE.format((LocalDate) start));
      }
      return sqlDialect.applyToDatetimeLiteral(start.toString());
    }

    private Object getEndExclusive(TemporalLiteral literal) {
      if (literal.getType() == Interval.class) {
        // Interval values are always created half-open when parsing the filter
        return ((Interval) literal.getValue()).getEnd();
      } else if (literal.getType() == Instant.class) {
        return ((Instant) literal.getValue()).plusSeconds(1);
      } else if (literal.getType() == TemporalLiteral.OPEN.class) {
        return Instant.MAX;
      } else if (literal.getType() == de.ii.xtraplatform.cql.domain.Interval.class) {
        de.ii.xtraplatform.cql.domain.Interval interval =
            (de.ii.xtraplatform.cql.domain.Interval) literal.getValue();
        assert interval.getArgs().get(1) instanceof TemporalLiteral;
        return getEndExclusive((TemporalLiteral) interval.getArgs().get(1));
      } else {
        return ((LocalDate) literal.getValue()).plusDays(1);
      }
    }

    private String getEndExclusiveAsString(TemporalLiteral literal) {
      Object end = getEndExclusive(literal);
      if (end instanceof Instant && end == Instant.MAX) {
        return sqlDialect.applyToDatetimeLiteral(sqlDialect.applyToInstantMax());
      } else if (end instanceof LocalDate) {
        return sqlDialect.applyToDateLiteral(DateTimeFormatter.ISO_DATE.format((LocalDate) end));
      }
      return sqlDialect.applyToDatetimeLiteral(end.toString());
    }

    @Override
    public String visit(BinarySpatialOperation spatialOperation, List<String> children) {
      boolean is3d = has3dOperand(spatialOperation.getArgs());

      Tuple<String, Optional<String>> operator =
          sqlDialect.getSpatialOperator(spatialOperation.getSpatialOperator(), is3d);

      String match = sqlDialect.getSpatialOperatorMatch(spatialOperation.getSpatialOperator());

      List<String> expressions = processBinary(children);

      String predicate =
          String.format(
              expressions.get(0),
              String.format("%s(", operator.first()),
              operator
                  .second()
                  .map(mask -> String.format(", %s, 'mask=%s')%s", expressions.get(1), mask, match))
                  .orElse(String.format(", %s)%s", expressions.get(1), match)));

      return withSpatialIndexPredicate(
          spatialOperation.getSpatialOperator(),
          children,
          expressions.get(0),
          predicate,
          literalEnvelopes,
          acceleratedPredicates,
          () -> geometryTableAndColumn(spatialOperation));
    }

    /** The table and column of the geometry operand of a spatial predicate, if it is a column. */
    private Optional<Tuple<String, String>> geometryTableAndColumn(
        BinarySpatialOperation spatialOperation) {
      return spatialOperation.getArgs().stream()
          .filter(Property.class::isInstance)
          .map(Property.class::cast)
          .findFirst()
          .flatMap(
              property -> {
                String propertyName = property.getName().replaceAll(REGEX_STRIP_QUOTES, "");
                boolean allowColumnFallback = !propertyName.contains(".");
                de.ii.xtraplatform.base.domain.util.Tuple<SqlQuerySchema, SqlQueryColumn> table =
                    getTableColumn(propertyName, false, allowColumnFallback);
                return plainColumnOfMainTable(
                        getQualifiedColumn(
                                table.first(),
                                table.second(),
                                propertyName,
                                "A",
                                allowColumnFallback)
                            .first())
                    .map(column -> Tuple.of(mapping.getMainTable().getName(), column));
              });
    }

    @Override
    public String visit(TemporalLiteral temporalLiteral, List<String> children) {
      if (temporalLiteral.getType() == Instant.class) {
        Instant instant = (Instant) temporalLiteral.getValue();
        String literal;
        if (instant == Instant.MIN) {
          literal = sqlDialect.applyToInstantMin();
        } else if (instant == Instant.MAX) {
          literal = sqlDialect.applyToInstantMax();
        } else {
          literal = instant.toString();
        }
        return sqlDialect.applyToDatetimeLiteral(literal);
      } else if (temporalLiteral.getType() == Interval.class) {
        // this can only occur in the T_INTERSECTS() operator
        return getInterval(temporalLiteral);
      } else if (temporalLiteral.getType() == de.ii.xtraplatform.cql.domain.Interval.class) {
        // this can only occur in the T_INTERSECTS() operator
        // an INTERVAL() with dates
        de.ii.xtraplatform.cql.domain.Interval interval =
            (de.ii.xtraplatform.cql.domain.Interval) temporalLiteral.getValue();
        Operand arg1 = interval.getArgs().get(0);
        assert arg1 instanceof TemporalLiteral;
        Operand arg2 = interval.getArgs().get(1);
        assert arg2 instanceof TemporalLiteral;
        return String.format(
            FORMAT_INTERVAL,
            getStartAsString((TemporalLiteral) arg1),
            getEndExclusiveAsString((TemporalLiteral) arg2));
      } else if (temporalLiteral.getType() == LocalDate.class) {
        return sqlDialect.applyToDateLiteral(((LocalDate) temporalLiteral.getValue()).toString());
      } else if (temporalLiteral.getType() == TemporalLiteral.OPEN.class) {
        // if we are here, we are an argument in an interval() function, but
        // here we do not know, if we are Instant.MIN (first argument) or
        // Instant.MAX (second argument); so, we use a placeholder that we
        // then process in the interval() function
        return HALF_BOUNDED_MIN;
      }
      throw new IllegalStateException("unsupported temporal SQL literal: " + temporalLiteral);
    }

    @Override
    public String visit(GeometryNode geometry, List<String> children) {
      String expression =
          sqlDialect.applyToWkt(super.visit(geometry, children), nativeCrs.getCode());
      literalEnvelopes.computeIfAbsent(expression, ignore -> envelopeOf(geometry));
      return expression;
    }

    @Override
    public String visit(Bbox bbox, List<String> children) {
      List<Double> c = bbox.getCoordinates();
      Polygon polygon =
          Polygon.of(
              List.of(
                  PositionList.of(
                      Axes.XY, c.get(0), c.get(1), c.get(2), c.get(1), c.get(2), c.get(3), c.get(0),
                      c.get(3), c.get(0), c.get(1))));
      return visit(GeometryNode.of(polygon), ImmutableList.of());
    }

    @Override
    @SuppressWarnings({
      "PMD.NcssCount",
      "PMD.CognitiveComplexity",
      "PMD.NPathComplexity",
      "PMD.AvoidDeeplyNestedIfStmts"
    })
    public String visit(BinaryArrayOperation arrayOperation, List<String> children) {
      // The two operands may be either a property reference or a literal.
      // If there is at least one property reference, that fragment will
      // be used as the basis (mainExpression). If the other operand is
      // a property reference, too, it is in the same table and the second
      // fragment will be reduced to qualified column name (second expression).
      String mainExpression = children.get(0);
      String secondExpression = children.get(1);
      boolean op1hasSelect = operandHasSelect(mainExpression);
      boolean op2hasSelect = operandHasSelect(secondExpression);
      boolean notInverse = true;
      if (op1hasSelect) {
        if (op2hasSelect) {
          throw new IllegalArgumentException(ERROR_ARRAY_BOTH_PROPERTIES);
          // secondExpression = reduceSelectToColumn(children.get(1));
        }
      } else {
        // the unusual case that a literal is on the left side
        if (op2hasSelect) {
          mainExpression = children.get(1);
          secondExpression = children.get(0);
          notInverse = false;
          op1hasSelect = true;
          op2hasSelect = false;
        } else {
          // literal op literal, we can decide here
          List<String> firstOp =
              ARRAY_SPLITTER.splitToList(mainExpression.replaceAll(REGEX_STRIP_BRACKETS, ""));
          List<String> secondOp =
              ARRAY_SPLITTER.splitToList(secondExpression.replaceAll(REGEX_STRIP_BRACKETS, ""));
          switch (arrayOperation.getArrayOperator()) {
            case A_CONTAINS:
              // each item of the second array must be in the first array
              return secondOp.stream().allMatch(item -> firstOp.stream().anyMatch(item::equals))
                  ? SQL_TRUE
                  : SQL_FALSE;
            case A_EQUALS:
              // items must be identical
              if (firstOp.size() != secondOp.size()) {
                return SQL_FALSE;
              }
              return secondOp.stream().allMatch(item -> firstOp.stream().anyMatch(item::equals))
                  ? SQL_TRUE
                  : SQL_FALSE;
            case A_OVERLAPS:
              // at least one common element
              return secondOp.stream().anyMatch(item -> firstOp.stream().anyMatch(item::equals))
                  ? SQL_TRUE
                  : SQL_FALSE;
            case A_CONTAINEDBY:
              // each item of the first array must be in the second array
              return firstOp.stream().allMatch(item -> secondOp.stream().anyMatch(item::equals))
                  ? SQL_TRUE
                  : SQL_FALSE;
          }
          throw new IllegalArgumentException(
              "unsupported array operator: " + arrayOperation.getArrayOperator());
        }
      }

      if (op1hasSelect && op2hasSelect) {
        // NOPMD - TODO property op property
        throw new IllegalArgumentException(ERROR_ARRAY_BOTH_PROPERTIES);
      }

      // property op literal

      int elementCount = secondExpression.split(",").length;

      String propertyName = ((Property) arrayOperation.getArgs().get(notInverse ? 0 : 1)).getName();
      de.ii.xtraplatform.base.domain.util.Tuple<SqlQuerySchema, SqlQueryColumn> table =
          getTableColumn(propertyName, false, false);
      List<String> aliases = AliasGenerator.getAliases(table.first(), 1);
      Tuple<String, Optional<String>> qualifiedColumn =
          getQualifiedColumn(
              table.first(), table.second(), propertyName, aliases.get(aliases.size() - 1), false);

      if (qualifiedColumn.second().isEmpty()) {
        if (isEmptyArray(arrayOperation.getArgs().get(notInverse ? 1 : 0))) {
          return encodeEmptyArray(arrayOperation.getArrayOperator(), notInverse, mainExpression);
        }
        if (notInverse
            ? arrayOperation.getArrayOperator() == A_CONTAINS
            : arrayOperation.getArrayOperator() == A_CONTAINEDBY) {
          if (elementCount > 1) {
            // "contains all values" is the conjunction of one semi-join per value; unlike a single
            // subquery with GROUP BY ... HAVING count(distinct ...) = n, each of them lets the
            // planner probe the joined table per candidate
            Optional<List<String>> elements =
                renderArrayElements(arrayOperation.getArgs().get(notInverse ? 1 : 0));
            if (elements.isPresent()) {
              String semiJoin = mainExpression;
              return elements.get().stream()
                  .map(element -> String.format(semiJoin, "", " IN (" + element + ")"))
                  .collect(Collectors.joining(SQL_AND, "(", ")"));
            }
          }
          // for a single required value the `HAVING count(distinct …) = 1` is tautological (every
          // group selected by `IN (<one value>)` trivially has one distinct value), and without a
          // HAVING the GROUP BY is redundant in the `IN` semi-join; dropping both keeps the result
          // identical but lets the planner turn the subquery into a semi-join that probes the
          // joined table per candidate instead of materializing every matching row
          String arrayQuery =
              elementCount == 1
                  ? String.format(FORMAT_IN, secondExpression)
                  : String.format(
                      " IN %1$s GROUP BY %2$s.%3$s HAVING count(distinct %4$s) = %5$s",
                      secondExpression,
                      aliases.get(0),
                      mapping.getMainTable().getSortKey(),
                      qualifiedColumn.first(),
                      elementCount);
          return String.format(mainExpression, "", arrayQuery);
        } else if (arrayOperation.getArrayOperator() == A_EQUALS) {
          String arrayQuery =
              String.format(
                  " IS NOT NULL GROUP BY %2$s.%3$s HAVING count(distinct %4$s) = %5$s AND count(case when %4$s not in %1$s then %4$s else null end) = 0",
                  secondExpression,
                  aliases.get(0),
                  mapping.getMainTable().getSortKey(),
                  qualifiedColumn.first(),
                  elementCount);
          return String.format(mainExpression, "", arrayQuery);
        } else if (arrayOperation.getArrayOperator() == A_OVERLAPS) {
          // no GROUP BY: in the `IN` semi-join it would only prevent the planner from probing the
          // joined table per candidate
          String arrayQuery = String.format(FORMAT_IN, secondExpression);
          return String.format(mainExpression, "", arrayQuery);
        } else if (notInverse
            ? arrayOperation.getArrayOperator() == A_CONTAINEDBY
            : arrayOperation.getArrayOperator() == A_CONTAINS) {
          String arrayQuery =
              String.format(
                  " IS NOT NULL GROUP BY %2$s.%3$s HAVING count(case when %4$s not in %1$s then %4$s else null end) = 0",
                  secondExpression,
                  aliases.get(0),
                  mapping.getMainTable().getSortKey(),
                  qualifiedColumn.first());
          return String.format(mainExpression, "", arrayQuery);
        }
      } else {
        if (qualifiedColumn.second().filter(JSON_SUB_DECODER::equals).isPresent()) {
          String jsonValueArray =
              secondExpression.replaceAll("'", "\"").replace('(', '[').replace(')', ']');
          if (notInverse
              ? arrayOperation.getArrayOperator() == A_CONTAINS
              : arrayOperation.getArrayOperator() == A_CONTAINEDBY) {
            String arrayQuery = String.format(" @> '%s'", jsonValueArray);
            return String.format(mainExpression, "", arrayQuery);
          } else if (arrayOperation.getArrayOperator() == A_EQUALS) {
            String arrayQuery = String.format(" = '%s'", jsonValueArray);
            return String.format(mainExpression, "", arrayQuery);
          } else if (arrayOperation.getArrayOperator() == A_OVERLAPS) {
            // NOTE: can we express a_overlaps
            throw new IllegalArgumentException("A_OVERLAPS is not supported in JSON columns.");
          } else if (notInverse
              ? arrayOperation.getArrayOperator() == A_CONTAINEDBY
              : arrayOperation.getArrayOperator() == A_CONTAINS) {
            String arrayQuery = String.format(" <@ '%s'", jsonValueArray);
            return String.format(mainExpression, "", arrayQuery);
          }
        } else {
          throw new IllegalStateException("unexpected connector: " + qualifiedColumn.second());
        }
      }
      throw new IllegalStateException("unexpected array operator: " + arrayOperation);
    }

    // the SQL literals of the elements of an array literal, if they are available individually
    private Optional<List<String>> renderArrayElements(Operand operand) {
      if (operand instanceof ArrayLiteral arrayLiteral
          && arrayLiteral.getValue() instanceof List<?> values
          && values.stream().allMatch(Scalar.class::isInstance)) {
        return Optional.of(values.stream().map(value -> ((Scalar) value).accept(this)).toList());
      }
      return Optional.empty();
    }

    @Override
    public String visit(ArrayLiteral arrayLiteral, List<String> children) {
      if (arrayLiteral.getValue() instanceof String) {
        return (String) arrayLiteral.getValue();
      } else {
        List<String> elements =
            ((List<Scalar>) arrayLiteral.getValue())
                .stream()
                    .map(e -> e.accept(this))
                    .map(e -> String.format("%s", e))
                    .collect(Collectors.toList());
        return String.format("(%s)", String.join(",", elements));
      }
    }

    @Override
    @SuppressWarnings("PMD.CognitiveComplexity")
    public String visit(Not not, List<String> children) {
      String operator = LOGICAL_OPERATORS.get(not.getClass());

      String operation = withoutSpatialIndexPredicates(children.get(0), acceleratedPredicates);
      if (operation.contains(SQL_SELECT_START) || SQL_NEVER.equals(operation)) {
        // The child predicate is (or contains) an EXISTS-style semi-join on a joined property
        // (A.id IN (SELECT ... WHERE <predicate>)). The string surgery below would push the
        // negation into the subquery, negating the inner predicate (exists a related row that
        // does NOT match) instead of the whole predicate (NO related row matches): features
        // without any related row are dropped by the INNER join and multi-valued properties get
        // any- instead of all-semantics. Wrap instead — the outer operand (A.<sortKey>) is never
        // null, so NOT (...) is the exact logical negation. An empty IN list is the constant
        // "never" without an IN to replace.
        return negate(operation);
      }
      int pos = -1;
      Cql2Expression arg = not.getArgs().get(0);
      if (arg instanceof In) {
        // replace last IN with NOT IN
        pos = operation.lastIndexOf(" IN ");
      } else if (arg instanceof Between) {
        // replace last BETWEEN with NOT BETWEEN
        pos = operation.lastIndexOf(" BETWEEN ");
      } else if (arg instanceof Like) {
        // replace last LIKE with NOT LIKE
        pos = operation.lastIndexOf(" LIKE ");
      } else if (arg instanceof IsNull) {
        // replace last IS NULL with IS NOT NULL
        pos = operation.lastIndexOf(" IS NULL");
        if (pos != -1) {
          pos += 3;
        }
      } else if (arg instanceof BinaryScalarOperation
          || arg instanceof BinaryArrayOperation
          || arg instanceof BinarySpatialOperation
          || arg instanceof BinaryTemporalOperation) {
        // replace last WHERE with WHERE NOT
        pos = operation.lastIndexOf(SQL_WHERE);
        if (pos != -1) {
          pos += 6;
        }
      }

      if (pos != -1) {
        int length = operation.length();
        return String.format(
            FORMAT_VALUE_OPERATOR_VALUE,
            operation.substring(0, pos),
            operator,
            operation.substring(pos + 1, length));
      }

      // operation, not children: Not is unary, and operation is the operand with any spatial index
      // predicate removed
      return super.visit(not, ImmutableList.of(operation));
    }

    @Override
    public String visit(BooleanValue2 booleanValue, List<String> children) {
      return Boolean.TRUE.equals(booleanValue.getValue()) ? SQL_TRUE : SQL_FALSE;
    }
  }

  private final class CqlToSqlNested2 extends CqlToSql2 {

    private final List<? extends SqlQueryTable> tablePath;
    private final boolean isUserFilter;
    private final List<String> allowedColumnPrefixes;

    private CqlToSqlNested2(
        SqlQueryMapping mapping, List<? extends SqlQueryTable> tablePath, boolean isUserFilter) {
      super(mapping);
      this.tablePath = tablePath;
      this.isUserFilter = isUserFilter;
      List<String> parentTables =
          tablePath.subList(0, tablePath.size() - 1).stream().map(SqlQueryTable::getName).toList();
      this.allowedColumnPrefixes = new ArrayList<>();
      StringBuilder current = new StringBuilder();
      for (String parentTable : parentTables) {
        current.append(parentTable).append('.');
        allowedColumnPrefixes.add(current.toString());
      }
    }

    @Override
    public String visit(Property property, List<String> children) {
      // strip double quotes from the property name
      String propertyName = property.getName().replaceAll(REGEX_STRIP_QUOTES, "");
      // NOPMD - TODO: only column for specific tablePath
      /*boolean hasPrefix = propertyName.contains(".");
      String prefix = hasPrefix ? propertyName.substring(0, propertyName.lastIndexOf(".") + 1) : "";
      boolean hasAllowedPrefix = hasPrefix && allowedColumnPrefixes.contains(prefix);
      boolean allowColumnFallback = !hasPrefix || hasAllowedPrefix;
      List<String> aliases = AliasGenerator.getAliases(tablePath, isUserFilter ? 1 : 0);
      String alias =
          hasAllowedPrefix
              ? aliases.get(allowedColumnPrefixes.indexOf(prefix))
              : aliases.get(aliases.size() - 1);

      de.ii.xtraplatform.base.domain.util.Tuple<SqlQuerySchema, Integer> table =
          getTableColumn(propertyName, hasPrefix, prefix);
      // getTableColumn(propertyName, false, !isUserFilter && allowColumnFallback);

      String qualifiedColumn =
          getQualifiedColumn(
                  table.first(),
                  table.second(),
                  propertyName,
                  alias,
                  !isUserFilter && allowColumnFallback)
              .first();*/

      String qualifiedColumn =
          resolveUserFilterProperty(propertyName).orElseGet(() -> getQualifiedColumn(propertyName));

      // NOPMD - TODO: support nested mapping filters
      if (qualifiedColumn.startsWith(ROUTE_SEGMENT)) {
        qualifiedColumn = "A." + qualifiedColumn.replace(ROUTE_SEGMENT, "");
      }

      return String.format(PLACEHOLDER_PAIR, qualifiedColumn);
    }

    /**
     * The properties of a nested user filter like {@code a[b = 'x'].c} are feature schema paths
     * ({@code a.b}), not column names. Resolve them via the mapping to the column of the joined
     * table, which may have a different name than the property.
     */
    private Optional<String> resolveUserFilterProperty(String propertyName) {
      if (!isUserFilter || Objects.isNull(super.mapping) || tablePath.isEmpty()) {
        return Optional.empty();
      }

      return super.mapping
          .getColumnForValue(propertyName)
          .filter(
              tableColumn ->
                  Objects.equals(
                      tableColumn.first().getName(),
                      getTargetName(tablePath.get(tablePath.size() - 1))))
          .map(
              tableColumn -> {
                // alias of the joined table without the nesting prefix, JoinGenerator adds it
                List<String> aliases = AliasGenerator.getAliases(tableColumn.first());
                return getQualifiedColumn(
                        tableColumn.first(),
                        tableColumn.second(),
                        propertyName,
                        aliases.get(aliases.size() - 1),
                        false)
                    .first();
              });
    }

    private String getTargetName(SqlQueryTable table) {
      return table instanceof SqlQueryJoin ? ((SqlQueryJoin) table).getTarget() : table.getName();
    }

    private String getQualifiedColumn(String propertyName) {
      boolean hasPrefix = propertyName.contains(".");
      String prefix = hasPrefix ? propertyName.substring(0, propertyName.lastIndexOf('.') + 1) : "";

      if (hasPrefix && !allowedColumnPrefixes.contains(prefix)) {
        throw new IllegalStateException(
            "unknown table '" + propertyName + "' in table path: " + tablePath);
      }

      List<String> aliases = AliasGenerator.getAliases(tablePath, isUserFilter ? 1 : 0);
      String alias =
          hasPrefix
              ? aliases.get(allowedColumnPrefixes.indexOf(prefix))
              : aliases.get(aliases.size() - 1);

      return String.format(
          FORMAT_QUALIFIED_COLUMN, alias, SqlIdentifiers.toColumnName(propertyName));
    }
  }
}
