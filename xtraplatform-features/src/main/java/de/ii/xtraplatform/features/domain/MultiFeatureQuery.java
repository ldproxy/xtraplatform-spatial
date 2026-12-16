/*
 * Copyright 2022 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.features.domain;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.immutables.value.Value;

@Value.Immutable
public interface MultiFeatureQuery extends Query {

  @Value.Immutable
  interface SubQuery extends TypeQuery {
    String getCollectionId();
  }

  List<SubQuery> getQueries();

  /**
   * Query extensions that apply to the whole multi-query, e.g. pre-format token transformers
   * contributed by profiles (see the equivalent {@link FeatureQuery#getExtensions()}).
   */
  List<FeatureQueryExtension> getExtensions();

  /**
   * If enabled, a feature that is selected by more than one query is only included in the response
   * once.
   */
  @Value.Default
  default boolean getDeduplicate() {
    return false;
  }

  /**
   * If enabled (the default), the query is executed with paging support: {@code numberReturned} and
   * {@code numberMatched} are computed and {@code limit}/{@code offset} select a page of the result
   * set. If disabled, the query is executed single-shot: all matching features are returned in one
   * pass, without meta queries and without {@code numberReturned}/{@code numberMatched}.
   */
  @Value.Default
  default boolean getSupportPaging() {
    return true;
  }

  /**
   * In single-shot mode (paging disabled), an optional maximum number of features read per
   * sub-query. {@code 0} means no limit.
   */
  @Value.Default
  default int getMaxFeaturesPerSubQuery() {
    return 0;
  }

  /**
   * Multiple queries may use the same feature type, but the features of a type are mapped in the
   * same way in all queries, so the projections of such queries are merged.
   *
   * @return for each feature type the first query with the merged projection
   */
  default Map<String, TypeQuery> queriesByType() {
    Map<String, TypeQuery> queriesByType = new LinkedHashMap<>();

    for (SubQuery subQuery : getQueries()) {
      queriesByType.merge(subQuery.getType(), subQuery, MultiFeatureQuery::mergeProjections);
    }

    return queriesByType;
  }

  private static TypeQuery mergeProjections(TypeQuery query1, TypeQuery query2) {
    List<String> fields =
        query1.getFields().contains("*") || query2.getFields().contains("*")
            ? List.of("*")
            : Stream.concat(query1.getFields().stream(), query2.getFields().stream())
                .distinct()
                .toList();

    return ImmutableSubQuery.builder()
        .from((SubQuery) query1)
        .fields(fields)
        .skipGeometry(query1.skipGeometry() && query2.skipGeometry())
        .build();
  }
}
