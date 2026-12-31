/*
 * Copyright 2026 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.features.sql.domain;

import de.ii.xtraplatform.cache.domain.Cache;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Stores statistics that are computed from the features of a type. The features may change while a
 * statistic is computed, the result is then already outdated and must not be stored, because it
 * would be used until the next change.
 */
class FeatureStatsCache {

  static final String KEY = "stats";
  static final String COUNT = "count";
  static final String SPATIAL = "spatial";
  static final String SPATIAL_CELLS = "spatial-cells";
  static final String TEMPORAL = "temporal";

  private static final List<String> ALL = List.of(COUNT, SPATIAL, SPATIAL_CELLS, TEMPORAL);

  private final Cache cache;
  private final Map<String, Long> revisions;
  private final ReentrantLock lock;

  FeatureStatsCache(Cache cache) {
    this.cache = cache;
    this.revisions = new HashMap<>();
    this.lock = new ReentrantLock();
  }

  /** The revision of the features of a type, to be determined before a statistic is computed. */
  long getRevision(String type) {
    lock.lock();
    try {
      return revisions.getOrDefault(type, 0L);
    } finally {
      lock.unlock();
    }
  }

  /** Store a statistic, unless the features of the type have changed since the revision. */
  void put(String type, long revision, String validator, Object value, String statistic) {
    lock.lock();
    try {
      if (revisions.getOrDefault(type, 0L) == revision) {
        cache.put(validator, value, type, KEY, statistic);
      }
    } finally {
      lock.unlock();
    }
  }

  /** The features of the type have changed. */
  void clear(String type) {
    lock.lock();
    try {
      revisions.merge(type, 1L, Long::sum);
      ALL.forEach(statistic -> cache.del(type, KEY, statistic));
    } finally {
      lock.unlock();
    }
  }
}
