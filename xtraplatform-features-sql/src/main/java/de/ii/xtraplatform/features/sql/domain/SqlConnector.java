/*
 * Copyright 2022 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.features.sql.domain;

import com.google.common.collect.ImmutableList;
import de.ii.xtraplatform.base.domain.util.Tuple;
import de.ii.xtraplatform.features.domain.FeatureProviderConnector;
import de.ii.xtraplatform.features.domain.JobHook;
import de.ii.xtraplatform.features.sql.domain.ImmutableSqlRowMeta.Builder;
import de.ii.xtraplatform.streams.domain.Reactive;
import de.ii.xtraplatform.streams.domain.Reactive.Source;
import de.ii.xtraplatform.streams.domain.Reactive.Transformer;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.Semaphore;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.IntFunction;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.postgresql.util.PSQLException;
import org.postgresql.util.PSQLState;

public interface SqlConnector
    extends FeatureProviderConnector<SqlRow, SqlQueryBatch, SqlQueryOptions> {

  // Per-sub-query row buffer for the concurrent single-shot value phase (see getSourceStream).
  int UNPAGED_SUBQUERY_PREFETCH = 256;

  String NEWLINE_INDENT = "\n  ";

  /**
   * Adds the server error details to a failed query. A data exception (SQLSTATE class 22, e.g. a
   * request value that is not valid for the column type, such as a non-uuid literal compared with a
   * uuid column, or a number out of range) is caused by the request and becomes an {@link
   * IllegalArgumentException}, i.e. a client error.
   */
  Function<Throwable, Throwable> PSQL_CONTEXT =
      throwable -> {
        if (throwable instanceof SQLException sqlException && isDataException(sqlException)) {
          String primaryMessage =
              sqlException instanceof PSQLException psqlException
                      && Objects.nonNull(psqlException.getServerErrorMessage())
                      && Objects.nonNull(psqlException.getServerErrorMessage().getMessage())
                  ? psqlException.getServerErrorMessage().getMessage()
                  : sqlException.getMessage();

          return new IllegalArgumentException(
              "A value in the request is not valid for the queried data: " + primaryMessage,
              throwable);
        }
        if (throwable instanceof PSQLException) {
          PSQLException e = (PSQLException) throwable;
          String message =
              Optional.ofNullable(e.getServerErrorMessage())
                  .map(
                      serverErrorMessage -> {
                        StringBuilder totalMessage = new StringBuilder(NEWLINE_INDENT);
                        String msg = serverErrorMessage.getSeverity();
                        if (msg != null) {
                          totalMessage.append(msg).append(": ");
                        }
                        msg = serverErrorMessage.getMessage();
                        if (msg != null) {
                          totalMessage.append(msg);
                        }
                        msg = serverErrorMessage.getDetail();
                        if (msg != null) {
                          totalMessage.append(NEWLINE_INDENT + "Detail: ").append(msg);
                        }

                        msg = serverErrorMessage.getHint();
                        if (msg != null) {
                          totalMessage.append(NEWLINE_INDENT + "Hint: ").append(msg);
                        }
                        msg = String.valueOf(serverErrorMessage.getPosition());
                        if (!"0".equals(msg)) {
                          totalMessage.append(NEWLINE_INDENT + "Position: ").append(msg);
                        }
                        msg = serverErrorMessage.getWhere();
                        if (msg != null) {
                          totalMessage.append(NEWLINE_INDENT + "Where: ").append(msg);
                        }
                        return totalMessage.toString();
                      })
                  .orElseGet(e::getMessage);

          return new PSQLException(
              "Unexpected SQL query error: " + message, PSQLState.UNKNOWN_STATE, throwable);
        }
        return throwable;
      };

  /** SQLSTATE class 22, data exception. */
  static boolean isDataException(SQLException e) {
    return Objects.nonNull(e.getSQLState()) && e.getSQLState().startsWith("22");
  }

  int getMaxConnections();

  /**
   * Shared budget of connection permits (sized to the connection pool) that bounds how many
   * connections the concurrently running single-shot sub-queries hold at once, across all requests.
   */
  Semaphore getConnectionBudget();

  int getMinConnections();

  int getQueueSize();

  String getDialect();

  SqlClient getSqlClient();

  @Override
  default Reactive.Source<SqlRow> getSourceStream(SqlQueryBatch queryBatch) {
    return getSourceStream(queryBatch, SqlQueryOptions.single());
  }

  class Paging {
    private final long limit;
    private final long offset;
    private final long chunkSize;
    private long featureCountdown;
    private long numberSkipped;
    private String lastTable;
    private long lastNumberReturned;
    private long lastNumberSkipped;
    private boolean noOffset;
    private final boolean computeNumberMatched;

    public Paging(long limit, long offset, long chunkSize, boolean computeNumberMatched) {
      this.limit = limit;
      this.offset = offset;
      this.chunkSize = chunkSize;
      this.computeNumberMatched = computeNumberMatched;

      this.featureCountdown = limit;
      this.numberSkipped = 0L;
      this.lastTable = "";
      this.lastNumberReturned = 0L;
      this.lastNumberSkipped = 0L;
      this.noOffset = false;
    }

    @SuppressWarnings("PMD.CyclomaticComplexity")
    Optional<Tuple<Long, Long>> get(String currentTable) {
      long found = lastNumberReturned + lastNumberSkipped;

      // Once the limit is reached or the current collection is exhausted (its last chunk returned
      // fewer rows than the chunk size), no further rows need to be read. When numberMatched is
      // computed, a not-yet-counted sub-query is still given a count-only meta query (maxLimit 0)
      // so the reported total covers every sub-query, not only those contributing to the page; its
      // value query is skipped downstream because the meta reports numberReturned 0.
      if (featureCountdown <= 0 || (Objects.equals(lastTable, currentTable) && found < chunkSize)) {
        if (computeNumberMatched && !Objects.equals(lastTable, currentTable)) {
          return Optional.of(Tuple.of(0L, 0L));
        }
        return Optional.empty();
      }

      long ns = numberSkipped;
      // same table, nothing returned yet
      if (Objects.equals(lastTable, currentTable) && featureCountdown == limit) {
        ns = 0L;
      }
      // next table, something returned before, and every following round
      else if (noOffset || (!Objects.equals(lastTable, currentTable) && featureCountdown < limit)) {
        ns = offset;
        noOffset = true;
      }

      return Optional.of(Tuple.of(featureCountdown, ns));
    }

    void register(String currentTable, SqlRowMeta metaResult) {
      featureCountdown -= metaResult.getNumberReturned();
      numberSkipped += metaResult.getNumberSkipped().orElse(0);
      lastTable = currentTable;
      lastNumberReturned = metaResult.getNumberReturned();
      lastNumberSkipped = metaResult.getNumberSkipped().orElse(0);
    }
  }

  // NOTE: simplify, class SqlQueryRunner, remove options, singleFeature
  @Override
  @SuppressWarnings({"PMD.CognitiveComplexity", "PMD.NcssCount"})
  default Reactive.Source<SqlRow> getSourceStream(
      SqlQueryBatch queryBatch, SqlQueryOptions options) {
    Paging paging =
        new Paging(
            queryBatch.getLimit(),
            queryBatch.getOffset(),
            queryBatch.getChunkSize(),
            queryBatch.isComputeNumberMatched());

    Source<SqlRow> sqlRowSource1 =
        Source.iterable(queryBatch.getQuerySets())
            .via(
                Transformer.flatMap(
                    querySet -> {
                      // single-shot reads have no meta phase; the bounded counts that distribute a
                      // per-sub-query maximum across main tables run in the value phase
                      if (queryBatch.isUnpaged()) {
                        return Source.empty();
                      }

                      // multiple queries may use the same feature type, so the key includes the
                      // query index
                      String currentTable =
                          querySet.getQueryIndex()
                              + "_"
                              + querySet.getTableSchemas().get(0).getFullPathAsString();

                      Optional<Tuple<Long, Long>> maxLimitAndSkipped = paging.get(currentTable);

                      if (maxLimitAndSkipped.isEmpty()) {
                        return Source.empty();
                      }

                      return getMetaResult(
                              querySet
                                  .getMetaQuery()
                                  .apply(
                                      maxLimitAndSkipped.get().first(),
                                      maxLimitAndSkipped.get().second()),
                              options,
                              currentTable)
                          .via(
                              Transformer.map(
                                  metaResult -> {
                                    paging.register(currentTable, metaResult);

                                    return Tuple.of(querySet, metaResult);
                                  }));
                    }))
            .via(
                Transformer.reduce(
                    Tuple.of(new ArrayList<SqlQuerySet>(), new ArrayList<SqlRowMeta>()),
                    (reducedTuple, nextTuple) -> {
                      List<SqlQuerySet> querySets = reducedTuple.first();
                      List<SqlRowMeta> rows = reducedTuple.second();
                      SqlQuerySet nextQuerySet = nextTuple.first();
                      SqlRowMeta nextRow = nextTuple.second();

                      if (rows.isEmpty()) {
                        rows.add(new Builder().numberReturned(0).build());
                      }

                      long numberReturned =
                          rows.get(0).getNumberReturned() + nextRow.getNumberReturned();
                      OptionalLong numberMatched =
                          rows.get(0).getNumberMatched().isEmpty()
                                  && nextRow.getNumberMatched().isEmpty()
                              ? OptionalLong.empty()
                              : Objects.equals(rows.get(0).getName(), nextRow.getName())
                                  ? rows.get(0).getNumberMatched()
                                  : OptionalLong.of(
                                      rows.get(0).getNumberMatched().orElse(0)
                                          + nextRow.getNumberMatched().orElse(0));
                      OptionalLong numberSkipped3 =
                          rows.get(0).getNumberSkipped().isEmpty()
                                  && nextRow.getNumberSkipped().isEmpty()
                              ? OptionalLong.empty()
                              : Objects.equals(rows.get(0).getName(), nextRow.getName())
                                  ? rows.get(0).getNumberSkipped()
                                  : OptionalLong.of(
                                      rows.get(0).getNumberSkipped().orElse(0)
                                          + nextRow.getNumberSkipped().orElse(0));

                      rows.set(
                          0,
                          new Builder()
                              .name(nextRow.getName())
                              .numberReturned(numberReturned)
                              .numberMatched(numberMatched)
                              .numberSkipped(numberSkipped3)
                              .build());

                      querySets.add(nextQuerySet);
                      rows.add(nextRow);

                      return reducedTuple;
                    }))
            .via(
                Transformer.flatMap(
                    plan -> {
                      if (queryBatch.isSingleFeature() || queryBatch.isUnpaged()) {
                        boolean unpaged = queryBatch.isUnpaged();
                        List<SqlQuerySet> querySets = queryBatch.getQuerySets();
                        Optional<JobHook> jobHook = queryBatch.getJobHook();
                        // unpaged queries have no meta phase and therefore no numberReturned to
                        // count features against; report sub-queries instead (weak progress,
                        // completion order may differ from emission order)
                        if (unpaged) {
                          jobHook.ifPresent(hook -> hook.init(querySets.size()));
                        }
                        // a single-shot query computes neither count; -1 marks both as absent (the
                        // decoder leaves numberReturned unset and numberMatched stays empty)
                        // instead of reporting 0
                        ImmutableSqlRowMeta sqlRowMeta =
                            getMetaQueryResult(0L, 0L, unpaged ? -1L : 0L, unpaged ? -1L : 0L, -1L)
                                .build();
                        // a server-side cursor keeps memory bounded while streaming all rows
                        int fetchSize = unpaged ? (int) queryBatch.getChunkSize() : 0;
                        long maxFeatures = queryBatch.getMaxFeaturesPerSubQuery();
                        // the limit caps the main table of the query set (0 = no limit)
                        BiFunction<Integer, Long, Source<SqlRow>> valuePhase =
                            (index, limit) -> {
                              List<String> valueQueries =
                                  querySets
                                      .get(index)
                                      .getValueQueries()
                                      .apply(sqlRowMeta, limit, 0L)
                                      .collect(Collectors.toList());
                              Source<SqlRow>[] sqlRows =
                                  IntStream.range(0, valueQueries.size())
                                      .mapToObj(
                                          k ->
                                              getSqlClient()
                                                  .getSourceStream(
                                                      // the options of the sub-query, the sort keys
                                                      // differ between the queries
                                                      valueQueries.get(k),
                                                      // the options of the sub-query, the sort keys
                                                      // differ between the queries
                                                      new ImmutableSqlQueryOptions.Builder()
                                                          .from(querySets.get(index).getOptions())
                                                          .tableSchema(
                                                              querySets
                                                                  .get(index)
                                                                  .getTableSchemas()
                                                                  .get(k))
                                                          .type(
                                                              querySets
                                                                  .get(index)
                                                                  .getOptions()
                                                                  .getType())
                                                          .containerPriority(k)
                                                          .queryIndex(
                                                              querySets.get(index).getQueryIndex())
                                                          .fetchSize(fetchSize)
                                                          .isParallel(unpaged)
                                                          .build()))
                                      .toArray((IntFunction<Source<SqlRow>[]>) Source[]::new);

                              Source<SqlRow> merged = mergeAndSort(sqlRows);

                              if (!unpaged) {
                                return merged;
                              }

                              // Bound the connections held by concurrently running sub-queries: a
                              // sub-query needs all its table connections at once, so acquire them
                              // as
                              // a block before its rows are read and release them when it
                              // terminates.
                              // The semaphore is shared across requests, so concurrent searches can
                              // never deadlock by each grabbing part of the pool.
                              int tables = querySets.get(index).getTableSchemas().size();
                              return Reactive.Source.guarded(
                                  () -> getConnectionBudget().acquireUninterruptibly(tables),
                                  () -> {
                                    getConnectionBudget().release(tables);
                                    jobHook.ifPresent(hook -> hook.update(1));
                                  },
                                  merged);
                            };

                        // A per-sub-query maximum is shared by all main tables of the sub-query's
                        // type: bounded counts, one main table after the other, determine how many
                        // features each main table contributes. These main tables are read as one
                        // unit; all other query sets are a unit of their own.
                        Function<List<Integer>, Source<SqlRow>> unitPhase =
                            unit -> {
                              if (unit.size() == 1) {
                                return valuePhase.apply(unit.get(0), maxFeatures);
                              }

                              long[] limits = new long[unit.size()];
                              long[] remaining = {maxFeatures};
                              Source<SqlRowMeta> counts =
                                  Source.iterable(
                                          IntStream.range(0, unit.size() - 1)
                                              .boxed()
                                              .collect(Collectors.toList()))
                                      .via(
                                          Transformer.flatMap(
                                              k -> {
                                                if (remaining[0] <= 0) {
                                                  return Source.empty();
                                                }
                                                SqlQuerySet querySet = querySets.get(unit.get(k));
                                                return getMetaResult(
                                                        querySet
                                                            .getMetaQuery()
                                                            .apply(remaining[0], 0L),
                                                        options,
                                                        querySet.getQueryIndex()
                                                            + "_"
                                                            + querySet
                                                                .getTableSchemas()
                                                                .get(0)
                                                                .getFullPathAsString())
                                                    .via(
                                                        Transformer.map(
                                                            metaResult -> {
                                                              limits[k] =
                                                                  metaResult.getNumberReturned();
                                                              remaining[0] -= limits[k];
                                                              return metaResult;
                                                            }));
                                              }));

                              return Reactive.Source.guarded(
                                      () -> getConnectionBudget().acquireUninterruptibly(1),
                                      () -> getConnectionBudget().release(1),
                                      counts)
                                  .via(Transformer.reduce(0L, (n, metaResult) -> n + 1))
                                  .via(
                                      Transformer.flatMap(
                                          n -> {
                                            limits[unit.size() - 1] = Math.max(0L, remaining[0]);
                                            return Source.iterable(
                                                    IntStream.range(0, unit.size())
                                                        .boxed()
                                                        .collect(Collectors.toList()))
                                                .via(
                                                    Transformer.flatMap(
                                                        k -> {
                                                          // nothing left for this main table
                                                          if (limits[k] <= 0) {
                                                            jobHook.ifPresent(
                                                                hook -> hook.update(1));
                                                            return Source.empty();
                                                          }
                                                          return valuePhase.apply(
                                                              unit.get(k), limits[k]);
                                                        }));
                                          }));
                            };

                        List<List<Integer>> units = new ArrayList<>();
                        for (int index = 0; index < querySets.size(); index++) {
                          List<Integer> last = units.isEmpty() ? null : units.get(units.size() - 1);
                          if (unpaged
                              && maxFeatures > 0
                              && Objects.nonNull(last)
                              && querySets.get(last.get(0)).getQueryIndex()
                                  == querySets.get(index).getQueryIndex()) {
                            last.add(index);
                          } else {
                            units.add(new ArrayList<>(List.of(index)));
                          }
                        }

                        // Single-shot multi-queries read every sub-query in one pass with no
                        // cross-sub-query dependency (the result sets are already materialized), so
                        // the sub-queries can run concurrently. Their rows are still emitted
                        // strictly
                        // in sub-query order, which the decoder requires; only the JDBC reads
                        // overlap.
                        // Concurrency is bounded so the sub-queries in flight never request more
                        // than
                        // the connection pool can serve. Single-feature reads keep the serial path.
                        Transformer<List<Integer>, SqlRow> valueTransformer;
                        if (unpaged) {
                          int maxTables =
                              Math.max(
                                  1,
                                  querySets.stream()
                                      .mapToInt(qs -> qs.getTableSchemas().size())
                                      .max()
                                      .orElse(1));
                          int maxConcurrency =
                              Math.max(
                                  1, Math.min(units.size(), (getMaxConnections() - 1) / maxTables));
                          valueTransformer =
                              Transformer.flatMapConcurrent(
                                  unitPhase, maxConcurrency, UNPAGED_SUBQUERY_PREFETCH);
                        } else {
                          valueTransformer = Transformer.flatMap(unitPhase);
                        }

                        return Source.iterable(units)
                            .via(valueTransformer)
                            .prepend(Source.single(sqlRowMeta));
                      }

                      List<SqlQuerySet> querySets = plan.first();
                      SqlRowMeta aggregatedMetaResult = plan.second().get(0);
                      List<SqlRowMeta> metaResults = plan.second().subList(1, plan.second().size());
                      // the value phase only reads window sub-queries; count-only ones are skipped
                      // via the numberReturned<=0 guard below, so it needs no count-only handling
                      Paging paging2 =
                          new Paging(
                              queryBatch.getLimit(),
                              queryBatch.getOffset(),
                              queryBatch.getChunkSize(),
                              false);

                      if (options.isHitsOnly()) {
                        return Source.single(aggregatedMetaResult);
                      }

                      int[] i = {0};

                      return Source.iterable(
                              IntStream.range(0, querySets.size())
                                  .boxed()
                                  .collect(Collectors.toList()))
                          .via(
                              Transformer.flatMap(
                                  index -> {
                                    String currentTable =
                                        querySets.get(index).getQueryIndex()
                                            + "_"
                                            + querySets
                                                .get(index)
                                                .getTableSchemas()
                                                .get(0)
                                                .getFullPathAsString();

                                    if (metaResults.get(index).getNumberReturned() <= 0) {
                                      paging2.register(currentTable, metaResults.get(index));
                                      return Source.empty();
                                    }

                                    Optional<Tuple<Long, Long>> maxLimitAndSkipped =
                                        paging2.get(currentTable);

                                    int[] j = {0};
                                    Source<SqlRow>[] sqlRows =
                                        querySets
                                            .get(index)
                                            .getValueQueries()
                                            .apply(
                                                metaResults.get(index),
                                                maxLimitAndSkipped.get().first(),
                                                maxLimitAndSkipped.get().second())
                                            .map(
                                                valueQuery -> {
                                                  int tableIndex = j[0];
                                                  j[0]++;
                                                  int priority = i[0];
                                                  i[0]++;
                                                  return getSqlClient()
                                                      .getSourceStream(
                                                          valueQuery,
                                                          // the options of the sub-query, the sort
                                                          // keys
                                                          // differ between the queries
                                                          new ImmutableSqlQueryOptions.Builder()
                                                              .from(
                                                                  querySets.get(index).getOptions())
                                                              .tableSchema(
                                                                  querySets
                                                                      .get(index)
                                                                      .getTableSchemas()
                                                                      .get(tableIndex))
                                                              .type(
                                                                  querySets
                                                                      .get(index)
                                                                      .getOptions()
                                                                      .getType())
                                                              .containerPriority(priority)
                                                              .queryIndex(
                                                                  querySets
                                                                      .get(index)
                                                                      .getQueryIndex())
                                                              .build());
                                                })
                                            .toArray((IntFunction<Source<SqlRow>[]>) Source[]::new);

                                    paging2.register(currentTable, metaResults.get(index));

                                    return mergeAndSort(sqlRows);
                                  }))
                          .prepend(Source.single(aggregatedMetaResult));
                    }));

    return sqlRowSource1.mapError(PSQL_CONTEXT);
  }

  // NOTE: simplify
  default Reactive.Source<SqlRowMeta> getMetaResult(
      Optional<String> metaQuery, SqlQueryOptions options, String table) {
    if (!metaQuery.isPresent()) {
      return Reactive.Source.single(getMetaQueryResult(0L, 0L, 0L, 0L, -1L).build());
    }

    List<Class<?>> columnTypes =
        ImmutableList.of(Object.class, Object.class, Long.class, Long.class, Long.class);

    return getSqlClient()
        .getSourceStream(metaQuery.get(), SqlQueryOptions.withColumnTypes(columnTypes))
        .via(Reactive.Transformer.map(sqlRow -> getMetaQueryResult(sqlRow.getValues(), table)));
  }

  default Builder getMetaQueryResult(
      Object minKey, Object maxKey, Long numberReturned, Long numberMatched, Long numberSkipped) {
    return new ImmutableSqlRowMeta.Builder()
        .minKey(minKey)
        .maxKey(maxKey)
        .numberReturned(Objects.nonNull(numberReturned) ? numberReturned : 0L)
        .numberMatched(
            Objects.nonNull(numberMatched) && numberMatched > -1
                ? OptionalLong.of(numberMatched)
                : OptionalLong.empty())
        .numberSkipped(
            Objects.nonNull(numberSkipped) && numberSkipped > -1
                ? OptionalLong.of(numberSkipped)
                : OptionalLong.empty());
  }

  default SqlRowMeta getMetaQueryResult(List<Object> values, String table) {
    int size = values.size();
    Builder builder =
        getMetaQueryResult(
            values.get(size - 5),
            values.get(size - 4),
            (Long) values.get(size - 3),
            (Long) values.get(size - 2),
            (Long) values.get(size - 1));

    for (int i = 0; i < size - 5; i += 2) {
      builder.addCustomMinKeys(values.get(i)).addCustomMaxKeys(values.get(i + 1));
    }

    return builder.name(table).build();
  }

  static <T extends Comparable<T>> Reactive.Source<T> mergeAndSort(Reactive.Source<T>... sources) {
    if (sources.length == 1) {
      return sources[0];
    }

    return mergeAndSort(sources[0], sources[1], Arrays.asList(sources).subList(2, sources.length));
  }

  static <T extends Comparable<T>> Reactive.Source<T> mergeAndSort(
      Reactive.Source<T> source1, Reactive.Source<T> source2, Iterable<Reactive.Source<T>> rest) {
    Comparator<T> comparator = Comparator.naturalOrder();
    Reactive.Source<T> mergedAndSorted = source1.mergeSorted(source2, comparator);
    for (Reactive.Source<T> source3 : rest) {
      mergedAndSorted = mergedAndSorted.mergeSorted(source3, comparator);
    }
    return mergedAndSorted;
  }
}
