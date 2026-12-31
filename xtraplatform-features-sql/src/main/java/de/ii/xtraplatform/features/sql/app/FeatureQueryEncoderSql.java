/*
 * Copyright 2022 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.features.sql.app;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import de.ii.xtraplatform.features.domain.FeatureProviderCapabilities;
import de.ii.xtraplatform.features.domain.FeatureProviderCapabilities.Level;
import de.ii.xtraplatform.features.domain.FeatureQuery;
import de.ii.xtraplatform.features.domain.FeatureQueryEncoder;
import de.ii.xtraplatform.features.domain.ImmutableFeatureProviderCapabilities;
import de.ii.xtraplatform.features.domain.ImmutableSortKey;
import de.ii.xtraplatform.features.domain.MultiFeatureQuery;
import de.ii.xtraplatform.features.domain.Query;
import de.ii.xtraplatform.features.domain.SchemaBase;
import de.ii.xtraplatform.features.domain.SortKey;
import de.ii.xtraplatform.features.domain.Tuple;
import de.ii.xtraplatform.features.domain.TypeQuery;
import de.ii.xtraplatform.features.sql.domain.FeatureProviderSqlData.QueryGeneratorSettings;
import de.ii.xtraplatform.features.sql.domain.ImmutableSqlQueryBatch;
import de.ii.xtraplatform.features.sql.domain.ImmutableSqlQueryOptions;
import de.ii.xtraplatform.features.sql.domain.ImmutableSqlQuerySet;
import de.ii.xtraplatform.features.sql.domain.SqlQueryBatch;
import de.ii.xtraplatform.features.sql.domain.SqlQueryColumn;
import de.ii.xtraplatform.features.sql.domain.SqlQueryMapping;
import de.ii.xtraplatform.features.sql.domain.SqlQueryOptions;
import de.ii.xtraplatform.features.sql.domain.SqlQuerySchema;
import de.ii.xtraplatform.features.sql.domain.SqlQuerySet;
import de.ii.xtraplatform.features.sql.domain.SqlRowMeta;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.BiFunction;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.apache.commons.lang3.function.TriFunction;

public class FeatureQueryEncoderSql implements FeatureQueryEncoder<SqlQueryBatch, SqlQueryOptions> {

  private final Map<String, List<SqlQueryTemplates>> allQueryTemplates;
  private final Map<String, List<SqlQueryTemplates>> allQueryTemplatesMutations;
  private final SqlQueryTemplatesSelector queryTemplatesSelector;
  private final int chunkSize;
  private final boolean geometryAsWkb;
  private final boolean computeNumberMatched;

  public FeatureQueryEncoderSql(
      Map<String, List<SqlQueryTemplates>> allQueryTemplates,
      Map<String, List<SqlQueryTemplates>> allQueryTemplatesMutations,
      SqlQueryTemplatesSelector queryTemplatesSelector,
      QueryGeneratorSettings queryGeneratorSettings) {
    this.allQueryTemplates = allQueryTemplates;
    this.allQueryTemplatesMutations = allQueryTemplatesMutations;
    this.queryTemplatesSelector = queryTemplatesSelector;
    this.chunkSize = queryGeneratorSettings.getChunkSize();
    this.geometryAsWkb = queryGeneratorSettings.getGeometryAsWkb();
    this.computeNumberMatched = queryGeneratorSettings.getComputeNumberMatched();
  }

  // NOPMD - TODO: add cql2 classes
  @Override
  public FeatureProviderCapabilities getCapabilities() {
    return ImmutableFeatureProviderCapabilities.builder().level(Level.FULL).build();
  }

  // NOTE: cleanup options
  @Override
  public SqlQueryBatch encode(Query query, Map<String, String> additionalQueryParameters) {
    if (query instanceof FeatureQuery) {
      return encode((FeatureQuery) query, additionalQueryParameters);
    }

    if (query instanceof MultiFeatureQuery) {
      return encode((MultiFeatureQuery) query, additionalQueryParameters);
    }

    throw new IllegalArgumentException();
  }

  private SqlQueryBatch encode(FeatureQuery query, Map<String, String> additionalQueryParameters) {
    List<SqlQueryTemplates> queryTemplates =
        query.getSchemaScope() == SchemaBase.Scope.RETURNABLE
            ? queryTemplatesSelector.select(query)
            : allQueryTemplatesMutations.get(query.getType());
    int chunks =
        query.returnsSingleFeature()
            ? 1
            : (query.getLimit() / chunkSize) + (query.getLimit() % chunkSize > 0 ? 1 : 0);

    List<SqlQuerySet> querySets =
        IntStream.range(0, queryTemplates.size())
            .mapToObj(
                tableIndex ->
                    IntStream.range(0, chunks)
                        .mapToObj(
                            chunk ->
                                createQuerySet(
                                    queryTemplates.get(tableIndex),
                                    chunkSize,
                                    query.getOffset() + (chunk * chunkSize),
                                    chunk,
                                    query,
                                    query,
                                    additionalQueryParameters,
                                    query.returnsSingleFeature(),
                                    false,
                                    0)))
            .flatMap(s -> s)
            .collect(Collectors.toList());

    // reuse SqlQuerySet instances instead of copying them; this is expensive and unnecessary, since
    // they are immutable
    return new ImmutableSqlQueryBatch.Builder()
        .jobHook(query.getJobHook())
        .limit(query.getLimit())
        .offset(query.getOffset())
        .chunkSize(chunkSize)
        .isSingleFeature(query.returnsSingleFeature())
        // count every main table, not only those that fill the page, so numberMatched is the total
        .isComputeNumberMatched(computeNumberMatched && !query.returnsSingleFeature())
        .build()
        .withQuerySets(querySets);
  }

  private SqlQueryBatch encode(
      MultiFeatureQuery query, Map<String, String> additionalQueryParameters) {
    // A multi-query that does not support paging is executed single-shot: every matching row is
    // read in one pass per (sub-query, table), with no meta query, chunking or key-range window.
    // This drops numberReturned/numberMatched in exchange for far fewer statements and round-trips
    // at large sizes (an optional per-sub-query maximum may still cap each sub-query; for a type
    // with more than one main table, bounded counts distribute it across the main tables).
    boolean unpaged = !query.getSupportPaging() && !query.hitsOnly();
    int chunks =
        unpaged ? 1 : (query.getLimit() / chunkSize) + (query.getLimit() % chunkSize > 0 ? 1 : 0);

    // the decoder has one mapping per type, so queries with the same type read the same properties
    Map<String, List<SqlQueryTemplates>> queryTemplatesByType =
        query.queriesByType().entrySet().stream()
            .collect(
                ImmutableMap.toImmutableMap(
                    Map.Entry::getKey, entry -> queryTemplatesSelector.select(entry.getValue())));

    List<SqlQuerySet> querySets =
        IntStream.range(0, query.getQueries().size())
            .boxed()
            .flatMap(
                queryIndex -> {
                  TypeQuery typeQuery = query.getQueries().get(queryIndex);
                  List<SqlQueryTemplates> queryTemplates =
                      queryTemplatesByType.get(typeQuery.getType());

                  return IntStream.range(0, queryTemplates.size())
                      .mapToObj(
                          tableIndex ->
                              IntStream.range(0, chunks)
                                  .mapToObj(
                                      chunk ->
                                          createQuerySet(
                                              queryTemplates.get(tableIndex),
                                              chunkSize,
                                              query.getOffset() + (chunk * chunkSize),
                                              chunk,
                                              typeQuery,
                                              query,
                                              additionalQueryParameters,
                                              false,
                                              unpaged,
                                              queryIndex)))
                      .flatMap(s -> s);
                })
            .collect(Collectors.toList());

    // reuse SqlQuerySet instances instead of copying them; this is expensive and unnecessary, since
    // they are immutable
    return new ImmutableSqlQueryBatch.Builder()
        .jobHook(query.getJobHook())
        .limit(query.getLimit())
        .offset(query.getOffset())
        .chunkSize(chunkSize)
        .isUnpaged(unpaged)
        .maxFeaturesPerSubQuery(unpaged ? query.getMaxFeaturesPerSubQuery() : 0)
        // when paging, count every sub-query so numberMatched is the full invariant total
        .isComputeNumberMatched(query.getSupportPaging() && computeNumberMatched)
        .build()
        .withQuerySets(querySets);
  }

  @SuppressWarnings("PMD.CognitiveComplexity")
  private SqlQuerySet createQuerySet(
      SqlQueryTemplates queryTemplates,
      long limit,
      long offset,
      int chunk,
      TypeQuery typeQuery,
      Query query,
      Map<String, String> additionalQueryParameters,
      boolean skipMetaQuery,
      boolean unpaged,
      int queryIndex) {
    List<SortKey> sortKeys =
        transformSortKeys(typeQuery.getSortKeys(), queryTemplates.getMapping());
    boolean useMinMaxKeys = queryTemplates.getMapping().getMainTable().isSortKeyUnique();
    // a paged multi-query computes numberMatched; a single-shot one (no paging) does not
    boolean supportPaging =
        !(query instanceof MultiFeatureQuery) || ((MultiFeatureQuery) query).getSupportPaging();

    BiFunction<Long, Long, Optional<String>> metaQuery =
        (maxLimit, skipped) ->
            skipMetaQuery
                ? Optional.empty()
                : unpaged
                    // single-shot: only a count bounded by maxLimit, which distributes the
                    // per-sub-query maximum across the main tables of a type
                    ? Optional.of(
                        queryTemplates
                            .getMetaQueryTemplate()
                            .generateMetaQuery(
                                maxLimit,
                                0L,
                                0L,
                                sortKeys,
                                typeQuery.getFilter(),
                                additionalQueryParameters,
                                false,
                                true,
                                false,
                                false))
                    : Optional.of(
                        queryTemplates
                            .getMetaQueryTemplate()
                            .generateMetaQuery(
                                Math.min(limit, maxLimit),
                                Math.max(0L, offset - skipped),
                                chunk * limit,
                                sortKeys,
                                typeQuery.getFilter(),
                                additionalQueryParameters,
                                query.getOffset() > 0,
                                maxLimit > 0 && !query.hitsOnly(),
                                query.hitsOnly(),
                                // numberMatched is invariant across chunks, so compute it only
                                // on the first chunk of each collection; later chunks reuse that
                                // value
                                chunk == 0 && supportPaging));

    TriFunction<SqlRowMeta, Long, Long, Stream<String>> valueQueries =
        (metaResult, maxLimit, skipped) ->
            queryTemplates.getValueQueryTemplates().stream()
                .map(
                    valueQueryTemplate ->
                        // single-shot reads, and reads without a meta query (single feature),
                        // read matching rows in one pass: no offset and no key-range window
                        // (which would otherwise constrain the result set to the meta query's
                        // minKey/maxKey); maxLimit caps the main table (0 = no limit)
                        unpaged || skipMetaQuery
                            ? valueQueryTemplate.generateValueQuery(
                                maxLimit,
                                0L,
                                sortKeys,
                                typeQuery.getFilter(),
                                typeQuery.forceSimpleFeatureGeometry(),
                                Optional.empty(),
                                additionalQueryParameters)
                            : valueQueryTemplate.generateValueQuery(
                                Math.min(limit, maxLimit),
                                Math.max(0L, offset - skipped),
                                sortKeys,
                                typeQuery.getFilter(),
                                typeQuery.forceSimpleFeatureGeometry(),
                                (useMinMaxKeys
                                        && ((Objects.nonNull(metaResult.getMinKey())
                                                && Objects.nonNull(metaResult.getMaxKey()))
                                            || metaResult.getNumberReturned() == 0))
                                    ? Optional.of(
                                        Tuple.of(metaResult.getMinKey(), metaResult.getMaxKey()))
                                    : Optional.empty(),
                                additionalQueryParameters));

    // reuse SchemaSql instances instead of copying them; this is expensive and unnecessary, since
    // they are immutable
    return new ImmutableSqlQuerySet.Builder()
        .metaQuery(metaQuery)
        .valueQueries(valueQueries)
        .options(getOptions(typeQuery, query))
        .queryIndex(queryIndex)
        .build()
        .withTableSchemas(queryTemplates.getMapping().getTables());
  }

  @Override
  public SqlQueryOptions getOptions(TypeQuery typeQuery, Query query) {
    // NOTE: either pass as parameter, or check for null here
    SqlQueryTemplates queryTemplates = allQueryTemplates.get(typeQuery.getType()).get(0);

    List<SortKey> sortKeys =
        transformSortKeys(typeQuery.getSortKeys(), queryTemplates.getMapping());

    return new ImmutableSqlQueryOptions.Builder()
        .type(typeQuery.getType())
        .customSortKeys(sortKeys)
        .isHitsOnly(query.hitsOnly())
        .isGeometryWkb(geometryAsWkb)
        .build();
  }

  private List<SortKey> transformSortKeys(List<SortKey> sortKeys, SqlQueryMapping mapping) {
    return sortKeys.stream()
        .map(
            sortKey -> {
              Optional<de.ii.xtraplatform.base.domain.util.Tuple<SqlQuerySchema, SqlQueryColumn>>
                  column = mapping.getColumnForValue(sortKey.getField());

              // the sort keys are applied in the query of the main table
              if (column.isEmpty() || mapping.isInJoinedTable(sortKey.getField())) {
                throw new IllegalArgumentException(
                    String.format(
                        "Sort key is invalid, property '%s' is either unknown or inapplicable.",
                        sortKey.getField()));
              }

              String columnName = column.get().second().getName();

              return ImmutableSortKey.builder().from(sortKey).field(columnName).build();
            })
        .collect(ImmutableList.toImmutableList());
  }
}
