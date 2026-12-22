/*
 * Copyright 2022 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.features.sql.app;

import com.google.common.collect.ImmutableList;
import de.ii.xtraplatform.base.domain.util.Tuple;
import de.ii.xtraplatform.cql.domain.Cql2Expression;
import de.ii.xtraplatform.crs.domain.BoundingBox;
import de.ii.xtraplatform.crs.domain.EpsgCrs;
import de.ii.xtraplatform.features.domain.AggregateStatsReader;
import de.ii.xtraplatform.features.sql.domain.SqlClient;
import de.ii.xtraplatform.features.sql.domain.SqlDialect;
import de.ii.xtraplatform.features.sql.domain.SqlQueryColumn;
import de.ii.xtraplatform.features.sql.domain.SqlQueryMapping;
import de.ii.xtraplatform.features.sql.domain.SqlQueryOptions;
import de.ii.xtraplatform.features.sql.domain.SqlQuerySchema;
import de.ii.xtraplatform.streams.domain.Reactive;
import de.ii.xtraplatform.streams.domain.Reactive.Source;
import de.ii.xtraplatform.streams.domain.Reactive.Stream;
import de.ii.xtraplatform.streams.domain.Reactive.Transformer;
import java.time.ZoneId;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;
import org.threeten.extra.Interval;

public class AggregateStatsReaderSql implements AggregateStatsReader<SqlQueryMapping> {

  private final Supplier<SqlClient> sqlClient;
  private final AggregateStatsQueryGenerator queryGenerator;
  private final SqlDialect sqlDialect;
  private final EpsgCrs crs;
  private final ZoneId timeZone;

  public AggregateStatsReaderSql(
      Supplier<SqlClient> sqlClient,
      AggregateStatsQueryGenerator queryGenerator,
      SqlDialect sqlDialect,
      EpsgCrs crs,
      ZoneId timeZone) {
    this.sqlClient = sqlClient;
    this.queryGenerator = queryGenerator;
    this.sqlDialect = sqlDialect;
    this.crs = crs;
    this.timeZone = timeZone;
  }

  @Override
  public Stream<Long> getCount(List<SqlQueryMapping> sourceSchemas) {
    return getCount(sourceSchemas, List.of());
  }

  /** Like {@link #getCount(List)}, restricted to the features that match the filters. */
  public Stream<Long> getCount(List<SqlQueryMapping> sourceSchemas, List<Cql2Expression> filters) {
    return Reactive.Source.iterable(sourceSchemas)
        .via(
            Reactive.Transformer.flatMap(
                schemaSql ->
                    sqlClient
                        .get()
                        .getSourceStream(
                            queryGenerator.getCountQuery(schemaSql, filters),
                            SqlQueryOptions.single())))
        .via(Reactive.Transformer.map(sqlRow -> Long.parseLong((String) sqlRow.getValues().get(0))))
        .to(Reactive.Sink.reduce(0L, Long::sum));
  }

  @Override
  public Stream<Optional<BoundingBox>> getSpatialExtent(
      List<SqlQueryMapping> sourceSchemas, boolean is3d) {
    return Source.iterable(sourceSchemas)
        .via(
            Transformer.flatMap(
                mapping -> {
                  Optional<Tuple<SqlQuerySchema, SqlQueryColumn>> spatial =
                      mapping.getColumnForFilterGeometry();

                  if (spatial.isEmpty()) {
                    return Source.empty();
                  }

                  return sqlClient
                      .get()
                      .getSourceStream(
                          queryGenerator.getSpatialExtentQuery(
                              mapping, spatial.get().first(), spatial.get().second(), is3d),
                          SqlQueryOptions.single());
                }))
        .via(
            Transformer.map(
                sqlRow -> sqlDialect.parseExtent((String) sqlRow.getValues().get(0), crs)))
        .to(
            Reactive.Sink.reduce(
                Optional.empty(),
                (prev, next) -> {
                  if (next.isEmpty()) {
                    return prev;
                  }
                  if (prev.isEmpty()) {
                    return next;
                  }

                  return Optional.of(BoundingBox.merge(prev.get(), next.get()));
                }));
  }

  /**
   * Like {@link #getSpatialExtent(List, boolean)}, but separate for the cells of a coarse grid.
   *
   * @param extent the overall extent, the origin of the grid
   * @param cellSize the size of the cells, greater than 0
   * @return the extents of the cells with data, empty if it is not supported by the dialect
   */
  public Stream<List<BoundingBox>> getSpatialExtentCells(
      List<SqlQueryMapping> sourceSchemas, boolean is3d, BoundingBox extent, double cellSize) {
    return Source.iterable(sourceSchemas)
        .via(
            Transformer.flatMap(
                mapping ->
                    mapping
                        .getColumnForFilterGeometry()
                        .flatMap(
                            spatial ->
                                queryGenerator.getSpatialExtentCellsQuery(
                                    mapping,
                                    spatial.first(),
                                    spatial.second(),
                                    is3d,
                                    extent,
                                    cellSize))
                        .map(
                            query ->
                                sqlClient.get().getSourceStream(query, SqlQueryOptions.single()))
                        .orElseGet(Source::empty)))
        .via(
            Transformer.map(
                sqlRow -> sqlDialect.parseExtent((String) sqlRow.getValues().get(0), crs)))
        .to(
            Reactive.Sink.reduce(
                List.of(),
                (cells, next) ->
                    next.isEmpty()
                        ? cells
                        : ImmutableList.<BoundingBox>builderWithExpectedSize(cells.size() + 1)
                            .addAll(cells)
                            .add(next.get())
                            .build()));
  }

  @Override
  public Stream<Optional<Interval>> getTemporalExtent(List<SqlQueryMapping> sourceSchemas) {
    return Source.iterable(sourceSchemas)
        .via(
            Transformer.flatMap(
                mapping -> {
                  Optional<Tuple<SqlQuerySchema, SqlQueryColumn>> instant =
                      mapping.getColumnForPrimaryInstant();

                  if (instant.isPresent()) {
                    return sqlClient
                        .get()
                        .getSourceStream(
                            queryGenerator.getTemporalExtentQuery(
                                mapping, instant.get().first(), instant.get().second()),
                            SqlQueryOptions.tuple());
                  }
                  Optional<Tuple<SqlQuerySchema, SqlQueryColumn>> intervalStart =
                      mapping.getColumnForPrimaryIntervalStart();
                  Optional<Tuple<SqlQuerySchema, SqlQueryColumn>> intervalEnd =
                      mapping.getColumnForPrimaryIntervalEnd();

                  if (intervalStart.isPresent() && intervalEnd.isPresent()) {
                    return sqlClient
                        .get()
                        .getSourceStream(
                            queryGenerator.getTemporalExtentQuery(
                                mapping,
                                intervalStart.get().first(),
                                intervalStart.get().second(),
                                intervalEnd.get().first(),
                                intervalEnd.get().second()),
                            SqlQueryOptions.tuple());
                  }

                  // only a start or only an end, the other side is unbounded
                  Optional<Tuple<SqlQuerySchema, SqlQueryColumn>> bound =
                      intervalStart.or(() -> intervalEnd);
                  if (bound.isPresent()) {
                    return sqlClient
                        .get()
                        .getSourceStream(
                            queryGenerator.getTemporalExtentQuery(
                                mapping,
                                bound.get().first(),
                                bound.get().second(),
                                intervalStart.isPresent()),
                            SqlQueryOptions.tuple());
                  }

                  return Source.empty();
                }))
        .via(
            Transformer.map(
                sqlRow ->
                    sqlDialect.parseTemporalExtent(
                        (String) sqlRow.getValues().get(0),
                        (String) sqlRow.getValues().get(1),
                        timeZone)))
        .to(
            Reactive.Sink.reduce(
                Optional.empty(),
                (prev, next) -> {
                  if (next.isEmpty()) {
                    return prev;
                  }
                  if (prev.isEmpty()) {
                    return next;
                  }

                  return Optional.of(prev.get().span(next.get()));
                }));
  }
}
