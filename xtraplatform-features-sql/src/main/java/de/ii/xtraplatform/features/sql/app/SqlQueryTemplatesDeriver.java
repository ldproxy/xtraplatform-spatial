/*
 * Copyright 2022 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.features.sql.app;

import com.google.common.collect.ImmutableList;
import de.ii.xtraplatform.cql.domain.And;
import de.ii.xtraplatform.cql.domain.Cql2Expression;
import de.ii.xtraplatform.features.domain.SortKey;
import de.ii.xtraplatform.features.domain.SortKey.Direction;
import de.ii.xtraplatform.features.domain.Tuple;
import de.ii.xtraplatform.features.sql.app.SqlQueryTemplates.MetaQueryTemplate;
import de.ii.xtraplatform.features.sql.app.SqlQueryTemplates.ValueQueryTemplate;
import de.ii.xtraplatform.features.sql.domain.FeatureProviderSqlData.QueryGeneratorSettings;
import de.ii.xtraplatform.features.sql.domain.FeatureProviderSqlData.QueryGeneratorSettings.NullOrder;
import de.ii.xtraplatform.features.sql.domain.ImmutableSqlQueryMapping;
import de.ii.xtraplatform.features.sql.domain.SqlDialect;
import de.ii.xtraplatform.features.sql.domain.SqlQueryJoin;
import de.ii.xtraplatform.features.sql.domain.SqlQueryMapping;
import de.ii.xtraplatform.features.sql.domain.SqlQueryOptions;
import de.ii.xtraplatform.features.sql.domain.SqlQuerySchema;
import de.ii.xtraplatform.features.sql.domain.SqlQueryTable;
import java.sql.Timestamp;
import java.util.List;
import java.util.ListIterator;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

@SuppressWarnings({"PMD.CouplingBetweenObjects", "PMD.GodClass"})
public class SqlQueryTemplatesDeriver {

  private static final String SKEY = "SKEY";
  private static final String CSKEY = "CSKEY";
  private static final String RANK = SqlQueryOptions.RANK_SORT_KEY;
  private static final String RANK_ALIAS = "RNK";
  private static final String TAB = "  ";

  private final SqlDialect sqlDialect;
  private final FilterEncoderSql filterEncoder;
  private final boolean computeNumberMatched;
  private final boolean computeNumberSkipped;
  private final String nullOrder;

  public SqlQueryTemplatesDeriver(
      FilterEncoderSql filterEncoder,
      SqlDialect sqlDialect,
      boolean computeNumberMatched,
      boolean computeNumberSkipped,
      Optional<NullOrder> nullOrder) {
    this.sqlDialect = sqlDialect;
    this.filterEncoder = filterEncoder;
    this.computeNumberMatched = computeNumberMatched;
    this.computeNumberSkipped = computeNumberSkipped;
    this.nullOrder =
        nullOrder
            .map(
                nulls ->
                    nulls == QueryGeneratorSettings.NullOrder.FIRST
                        ? " NULLS FIRST"
                        : " NULLS LAST")
            .orElse("");
  }

  public SqlQueryTemplates derive(SqlQueryMapping mapping) {
    return derive(
        mapping, mapping.getTables().stream().filter(SqlQuerySchema::hasReadableColumns).toList());
  }

  /**
   * @param mapping the mapping of the feature type, filters and sort keys can use all its
   *     properties
   * @param tables the tables to read with the columns to read, starting with the main table
   */
  SqlQueryTemplates derive(SqlQueryMapping mapping, List<SqlQuerySchema> tables) {
    SqlQueryMapping readableMapping =
        new ImmutableSqlQueryMapping.Builder().from(mapping).tables(tables).build();

    List<ValueQueryTemplate> valueQueryTemplates =
        readableMapping.getTables().stream()
            .map(schema -> createValueQueryTemplate(schema, mapping))
            .toList();

    return new ImmutableSqlQueryTemplates.Builder()
        .metaQueryTemplate(createMetaQueryTemplate(mapping.getMainTable(), mapping))
        .valueQueryTemplates(valueQueryTemplates)
        .mapping(readableMapping)
        .build();
  }

  @SuppressWarnings("PMD.CognitiveComplexity")
  MetaQueryTemplate createMetaQueryTemplate(SqlQuerySchema schema, SqlQueryMapping mapping) {
    return (limit,
        offset,
        skipOffset,
        additionalSortKeys,
        cqlFilter,
        virtualTables,
        withNumberSkipped,
        withNumberReturned,
        forceNumberMatched,
        withNumberMatched) -> {
      String limitAndOffsetSql = sqlDialect.applyToLimitAndOffset(limit, offset);
      String skipOffsetSql = skipOffset > 0 ? sqlDialect.applyToOffset(skipOffset) : "";
      String asIds = sqlDialect.applyToAsIds();
      Optional<String> filter = getFilter(schema, mapping, cqlFilter);
      String where = filter.isPresent() ? String.format(" WHERE %s", filter.get()) : "";

      String tableName =
          virtualTables.containsKey(schema.getName())
              ? virtualTables.get(schema.getName())
              : schema.getName();
      String table = String.format("%s A", tableName);
      StringBuilder columns = new StringBuilder();

      for (int i = 0; i < additionalSortKeys.size(); i++) {
        SortKey sortKey = additionalSortKeys.get(i);

        columns.append(getSortColumn("A", sortKey, i)).append(", ");
      }
      columns.append(getSkeyColumn("A", schema, "", false));
      String orderBy = getOrderBy(additionalSortKeys);
      String minMaxColumns = getMinMaxColumns(additionalSortKeys);

      String numberReturned =
          withNumberReturned
              ? String.format(
                  "SELECT %6$s, count(*) AS numberReturned FROM (SELECT %2$s FROM %1$s%5$s ORDER BY %3$s%4$s)%7$s",
                  table,
                  columns.toString(),
                  orderBy,
                  limitAndOffsetSql,
                  where,
                  minMaxColumns,
                  asIds)
              : sqlDialect.applyToNoTable(
                  String.format(
                      "SELECT NULL AS minKey, NULL AS maxKey, %s AS numberReturned",
                      sqlDialect.castToBigInt(0)));

      String numberMatched =
          (computeNumberMatched || forceNumberMatched) && withNumberMatched
              ? String.format(
                  "SELECT count(*) AS numberMatched FROM (SELECT A.%2$s AS %4$s FROM %1$s A%3$s ORDER BY 1)%5$s",
                  tableName, schema.getSortKey(), where, SKEY, asIds)
              : sqlDialect.applyToNoTable(
                  String.format("SELECT %s AS numberMatched", sqlDialect.castToBigInt(-1)));

      String numberSkipped =
          computeNumberSkipped && withNumberSkipped
              ? String.format(
                  "SELECT CASE WHEN numberReturned = 0 THEN (SELECT count(*) AS numberSkipped FROM (SELECT %2$s FROM %1$s%5$s ORDER BY %3$s%4$s)%7$s) ELSE %6$s END AS numberSkipped FROM NR",
                  table, columns, orderBy, skipOffsetSql, where, sqlDialect.castToBigInt(-1), asIds)
              : sqlDialect.applyToNoTable(
                  String.format("SELECT %s AS numberSkipped", sqlDialect.castToBigInt(-1)));

      return String.format(
          "WITH\n%4$s%4$sNR AS (%s),\n%4$s%4$sNM AS (%s),\n%4$s%4$sNS AS (%s)\n%4$sSELECT * FROM NR, NM, NS",
          numberReturned, numberMatched, numberSkipped, TAB);
    };
  }

  private static String qualified(String alias, String column) {
    return String.format("%s.%s", alias, column);
  }

  private static String getSortColumn(String alias, SortKey sortKey, int i) {
    return String.format("%s AS CSKEY_%d", getSortExpression(alias, sortKey), i);
  }

  private static String getSortExpression(String alias, SortKey sortKey) {
    return sortKey.getField().startsWith("(")
        ? String.format("(%s.%s", alias, sortKey.getField().substring(1))
        : qualified(alias, sortKey.getField());
  }

  ValueQueryTemplate createValueQueryTemplate(SqlQuerySchema schema, SqlQueryMapping mapping) {
    return (limit,
        offset,
        additionalSortKeys,
        filter,
        forceSimpleFeatures,
        minMaxKeys,
        virtualTables) -> {
      List<String> aliases = AliasGenerator.getAliases(schema);

      SqlQueryTable main = schema.getRelations().isEmpty() ? schema : schema.getRelations().get(0);

      Optional<String> sqlFilter = getFilter(main, mapping, filter);
      Optional<String> whereClause =
          toWhereClause(
              aliases.get(0), main.getSortKey(), additionalSortKeys, minMaxKeys, sqlFilter);
      boolean useRangePaging = additionalSortKeys.isEmpty() && minMaxKeys.isPresent();
      Optional<String> pagingClause =
          useRangePaging || (limit == 0 && offset == 0)
              ? Optional.empty()
              : Optional.of(sqlDialect.applyToLimitAndOffset(limit, offset));

      return getTableQuery(
          schema,
          whereClause,
          pagingClause,
          additionalSortKeys,
          virtualTables,
          forceSimpleFeatures);
    };
  }

  // With custom sort keys, the rows of the value queries of a feature type are merged by the rank
  // of the feature in the requested sort order, computed by the database. Comparing the values of
  // the sort keys in Java instead would require the collation of the database.
  private String getTableQuery(
      SqlQuerySchema schema,
      Optional<String> whereClause,
      Optional<String> pagingClause,
      List<SortKey> additionalSortKeys,
      Map<String, String> virtualTables,
      boolean forceSimpleFeatures) {
    SqlQueryTable main = schema.getRelations().isEmpty() ? schema : schema.getRelations().get(0);
    List<String> aliases = AliasGenerator.getAliases(schema);
    String attributeContainerAlias = aliases.get(aliases.size() - 1);

    String mainTableName = main.getName();
    if (virtualTables.containsKey(mainTableName)) {
      mainTableName = virtualTables.get(mainTableName);
    }
    String mainTableSortKey = main.getSortKey();
    String mainTable = String.format("%s %s", mainTableName, aliases.get(0));
    List<String> sortFields = getSortFields(schema, aliases, additionalSortKeys, mainTableSortKey);

    String columns =
        Stream.concat(
                sortFields.stream(),
                schema.getColumns().stream()
                    .map(
                        column ->
                            SqlQueryColumnOperations.getQualifiedColumnResolved(
                                attributeContainerAlias,
                                column,
                                sqlDialect,
                                Set.of(),
                                forceSimpleFeatures)))
            .collect(Collectors.joining(", "));

    String join = JoinGenerator.getJoins(schema, aliases, filterEncoder);

    String where = whereClause.map(w -> " WHERE " + w).orElse("");
    String paging = pagingClause.filter(p -> join.isEmpty()).orElse("");

    if (!join.isEmpty() && !additionalSortKeys.isEmpty()) {
      return getRankedJoinQuery(
          schema,
          mainTableName,
          where,
          pagingClause,
          additionalSortKeys,
          columns,
          sortFields.size(),
          join);
    }

    if (!join.isEmpty() && pagingClause.isPresent()) {
      where = getPagedJoinWhere(schema, mainTableName, where, pagingClause.get());
    }

    String orderBy =
        additionalSortKeys.isEmpty()
            ? IntStream.rangeClosed(1, sortFields.size())
                .mapToObj(index -> index + nullOrder)
                .collect(Collectors.joining(","))
            // the order of the rank, so that an index of the sort keys can be used
            : getRankOrder(aliases.get(0), additionalSortKeys, mainTableSortKey);

    return String.format(
        "SELECT %s FROM %s%s%s%s ORDER BY %s%s",
        columns, mainTable, join.isEmpty() ? "" : " ", join, where, orderBy, paging);
  }

  // the features of the page are selected in a sub-query, the filter applies there
  private String getPagedJoinWhere(
      SqlQuerySchema schema, String mainTableName, String where, String pagingClause) {
    String nestedAlias = AliasGenerator.getAliases(schema, where.isEmpty() ? 1 : 2).get(0);
    return String.format(
        " WHERE (A.%3$s IN (SELECT %2$s.%3$s FROM %1$s %2$s%4$s ORDER BY %2$s.%3$s%5$s%6$s))",
        mainTableName,
        nestedAlias,
        schema.getRelations().get(0).getSortKey(),
        toNestedWhere(where, nestedAlias),
        nullOrder,
        pagingClause);
  }

  // the features of the page with their rank are joined as a sub-query, the filter applies there
  private String getRankedJoinQuery(
      SqlQuerySchema schema,
      String mainTableName,
      String where,
      Optional<String> pagingClause,
      List<SortKey> additionalSortKeys,
      String columns,
      int numberOfSortFields,
      String join) {
    SqlQueryTable main = schema.getRelations().get(0);
    List<String> aliases = AliasGenerator.getAliases(schema);
    String nestedAlias = AliasGenerator.getAliases(schema, where.isEmpty() ? 1 : 2).get(0);
    String rankOrder = getRankOrder(nestedAlias, additionalSortKeys, main.getSortKey());
    String rankQuery =
        String.format(
            "SELECT %2$s.%3$s AS %4$s, ROW_NUMBER() OVER (ORDER BY %5$s) AS %6$s FROM %1$s %2$s%7$s%8$s",
            mainTableName,
            nestedAlias,
            main.getSortKey(),
            SKEY,
            rankOrder,
            RANK,
            toNestedWhere(where, nestedAlias),
            pagingClause.map(p -> " ORDER BY " + rankOrder + p).orElse(""));

    return String.format(
        "SELECT %1$s FROM %2$s %3$s JOIN (%4$s) %5$s ON (%3$s.%6$s=%5$s.%7$s) %8$s ORDER BY %9$s",
        columns,
        mainTableName,
        aliases.get(0),
        rankQuery,
        RANK_ALIAS,
        main.getSortKey(),
        SKEY,
        join,
        IntStream.rangeClosed(1, numberOfSortFields)
            .mapToObj(String::valueOf)
            .collect(Collectors.joining(",")));
  }

  private static String toNestedWhere(String where, String nestedAlias) {
    return where.replace("(A.", "(" + nestedAlias + ".").replace(" A.", " " + nestedAlias + ".");
  }

  private String getRankOrder(String alias, List<SortKey> sortKeys, String mainTableSortKey) {
    return Stream.concat(
            sortKeys.stream()
                .map(
                    sortKey ->
                        getSortExpression(alias, sortKey)
                            + (sortKey.getDirection() == Direction.DESCENDING ? " DESC" : "")
                            + nullOrder),
            Stream.of(qualified(alias, mainTableSortKey)))
        .collect(Collectors.joining(","));
  }

  private Optional<String> toWhereClause(
      String alias,
      String keyField,
      List<SortKey> additionalSortKeys,
      Optional<Tuple<Object, Object>> minMaxKeys,
      Optional<String> additionalFilter) {
    StringBuilder filter = new StringBuilder();

    if (minMaxKeys.isPresent() && additionalSortKeys.isEmpty()) {
      filter.append('(');
      addMinMaxFilter(filter, alias, keyField, minMaxKeys.get().first(), minMaxKeys.get().second());
      filter.append(')');
    }

    if (additionalFilter.isPresent()) {
      if (minMaxKeys.isPresent() && additionalSortKeys.isEmpty()) {
        filter.append(" AND ");
      }
      filter.append('(').append(additionalFilter.get()).append(')');
    }

    if (filter.length() == 0) {
      return Optional.empty();
    }

    return Optional.of(filter.toString());
  }

  private StringBuilder addMinMaxFilter(
      StringBuilder whereClause, String alias, String keyField, Object minKey, Object maxKey) {
    return whereClause
        .append(alias)
        .append('.')
        .append(keyField)
        .append(" >= ")
        .append(formatLiteral(minKey))
        .append(" AND ")
        .append(alias)
        .append('.')
        .append(keyField)
        .append(" <= ")
        .append(formatLiteral(maxKey));
  }

  private String formatLiteral(Object literal) {
    if (Objects.isNull(literal)) {
      return "NULL";
    }
    if (literal instanceof Number) {
      return String.valueOf(literal);
    }

    String literalString =
        literal instanceof Timestamp
            ? String.valueOf(((Timestamp) literal).toInstant())
            : String.valueOf(literal);

    return String.format("'%s'", sqlDialect.escapeString(literalString));
  }

  private String getSkeyExpression(
      String alias, SqlQueryTable table, boolean useRowNumberForNonUnique) {
    if (table.isSortKeyUnique()) {
      return qualified(alias, table.getSortKey());
    }

    if (!useRowNumberForNonUnique) {
      return qualified(alias, table.getSortKey());
    }

    return String.format("ROW_NUMBER() OVER (ORDER BY %s.%s)", alias, table.getSortKey());
  }

  private String getSkeyColumn(
      String alias, SqlQueryTable table, String suffix, boolean useRowNumberForNonUnique) {
    return String.format(
        "%s AS SKEY%s", getSkeyExpression(alias, table, useRowNumberForNonUnique), suffix);
  }

  private List<String> getSortFields(
      SqlQuerySchema schema,
      List<String> aliases,
      List<SortKey> additionalSortKeys,
      String mainTableSortKey) {

    // a single column with the rank of the feature in the requested sort order, see getTableQuery
    Stream<String> customSortKeys =
        additionalSortKeys.isEmpty()
            ? Stream.empty()
            : Stream.of(
                schema.getRelations().isEmpty()
                    ? String.format(
                        "ROW_NUMBER() OVER (ORDER BY %s) AS %s",
                        getRankOrder(aliases.get(0), additionalSortKeys, mainTableSortKey), RANK)
                    : qualified(RANK_ALIAS, RANK));

    if (schema.getRelations().isEmpty()) {
      return Stream.concat(
              customSortKeys, Stream.of(getSkeyColumn(aliases.get(0), schema, "", true)))
          .collect(Collectors.toList());
    }

    ListIterator<String> aliasesIterator = aliases.listIterator();

    List<String> parentSortKeys = List.of();

    return Stream.of(
            customSortKeys,
            parentSortKeys.stream(),
            getSortKeys(schema.asTablePath(), aliasesIterator, false, parentSortKeys.size())
                .stream())
        .flatMap(s -> s)
        .collect(Collectors.toList());
  }

  private Optional<String> getFilter(
      SqlQueryTable schema, SqlQueryMapping mapping, Optional<Cql2Expression> userFilter) {
    if (schema.getFilter().isEmpty() && userFilter.isEmpty()) {
      return Optional.empty();
    }

    if (schema.getFilter().isPresent() && userFilter.isEmpty()) {
      return Optional.of(filterEncoder.encode(schema.getFilter().get(), mapping));
    }
    if (schema.getFilter().isEmpty() && userFilter.isPresent()) {
      return Optional.of(filterEncoder.encode(userFilter.get(), mapping));
    }
    if (schema.getFilter().isPresent() && userFilter.isPresent()) {
      Cql2Expression mergedFilter = And.of(schema.getFilter().get(), userFilter.get());

      return Optional.of(filterEncoder.encode(mergedFilter, mapping));
    }

    return Optional.empty();
  }

  private String getOrderBy(List<SortKey> sortKeys) {
    StringBuilder orderBy = new StringBuilder(32);

    for (int i = 0; i < sortKeys.size(); i++) {
      SortKey sortKey = sortKeys.get(i);

      orderBy
          .append(CSKEY)
          .append('_')
          .append(i)
          .append(sortKey.getDirection() == Direction.DESCENDING ? " DESC" : "")
          .append(nullOrder)
          .append(", ");
    }

    orderBy.append(SKEY);

    return orderBy.toString();
  }

  private String getMinMaxColumns(List<SortKey> sortKeys) {
    StringBuilder minMaxKeys = new StringBuilder(48);

    if (sortKeys.isEmpty()) {
      minMaxKeys
          .append("MIN(")
          .append(SKEY)
          .append(") AS minKey, MAX(")
          .append(SKEY)
          .append(") AS maxKey");
    } else {
      minMaxKeys.append("NULL AS minKey, NULL AS maxKey");
    }

    return minMaxKeys.toString();
  }

  private List<String> getSortKeys(
      List<? extends SqlQueryTable> tables,
      ListIterator<String> aliasesIterator,
      boolean onlyRelations,
      int keyIndexStart) {
    ImmutableList.Builder<String> keys = ImmutableList.builder();

    int keyIndex = keyIndexStart;

    if (!onlyRelations) {
      // add key for value table
      keys.add(getSkeyColumn(aliasesIterator.next(), tables.get(0), "", true));
      keyIndex++;
    }

    for (int i = 1; i < tables.size(); i++) {
      SqlQueryTable relation = tables.get(i);
      String alias = aliasesIterator.next();

      if (!(relation instanceof SqlQueryJoin) || !((SqlQueryJoin) relation).isJunction()) {
        String suffix = keyIndex > 0 ? "_" + keyIndex : "";
        keys.add(getSkeyColumn(alias, relation, suffix, true));
        keyIndex++;
      }
    }

    return keys.build();
  }
}
