/*
 * Copyright 2026 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.features.sql.domain

import de.ii.xtraplatform.cache.domain.Cache
import de.ii.xtraplatform.crs.domain.BoundingBox
import de.ii.xtraplatform.crs.domain.OgcCrs
import de.ii.xtraplatform.entities.domain.maptobuilder.BuildableMap
import de.ii.xtraplatform.features.sql.app.AggregateStatsReaderSql
import de.ii.xtraplatform.streams.domain.Reactive
import org.threeten.extra.Interval
import spock.lang.Specification

import java.time.Instant
import java.util.concurrent.CompletableFuture

class FeatureStatsCacheSpec extends Specification {

    static final BoundingBox BOX = BoundingBox.of(7, 50, 8, 51, OgcCrs.CRS84)

    Cache cache = Mock()

    def 'a statistic is stored, if only features of other types have changed'() {
        given:
        def stats = new FeatureStatsCache(cache)
        def revision = stats.getRevision("roads")

        when:
        stats.clear("water")
        stats.put("roads", revision, "hash", 5L, FeatureStatsCache.COUNT)

        then:
        1 * cache.put("hash", 5L, "roads", "stats", "count")
    }

    def 'all statistics of a type are deleted on a change'() {
        when:
        new FeatureStatsCache(cache).clear("roads")

        then:
        1 * cache.del("roads", "stats", "count")
        1 * cache.del("roads", "stats", "spatial")
        1 * cache.del("roads", "stats", "spatial-cells")
        1 * cache.del("roads", "stats", "temporal")
        0 * cache._
    }

    def 'the provider does not store the #statistic, if the features change while it is computed'() {
        given:
        int stored = 0
        Cache providerCache = Stub() {
            hasValid(*_) >> { String validator, String[] key -> statistic == "spatial-cells" && key.last() == "spatial" }
            get(*_) >> Optional.of(BOX)
            put(*_) >> { stored++ }
        }
        FeatureProviderSqlData providerData = Stub() { getStableHash() >> "hash"; getTypes() >> Stub(BuildableMap) { get(_) >> null } }
        FeatureProviderSql provider = Spy(FeatureProviderSql, useObjenesis: true) {
            getData() >> providerData
            getStreamRunner() >> Stub(Reactive.Runner)
            is3dSupported() >> false
        }
        def stats = new FeatureStatsCache(providerCache)
        def computation = { Object result ->
            def run = { if (change) stats.clear("roads"); CompletableFuture.completedFuture(result) } as Reactive.RunnableStream
            return { Reactive.Runner runner -> run } as Reactive.Stream
        }
        AggregateStatsReaderSql reader = Stub() {
            getCount(*_) >> { computation.call(5L) }
            getSpatialExtent(*_) >> { computation.call(Optional.of(BOX)) }
            getSpatialExtentCells(*_) >> { computation.call([BOX]) }
            getTemporalExtent(*_) >> { computation.call(Optional.of(Interval.of(Instant.EPOCH, Instant.EPOCH))) }
        }
        FeatureCountCacheSpec.setField(provider, "cache", providerCache)
        FeatureCountCacheSpec.setField(provider, "statsCache", stats)
        FeatureCountCacheSpec.setField(provider, "aggregateStatsReader", reader)
        FeatureCountCacheSpec.setField(provider, "queryMappings", [roads: []])

        when:
        def result = compute(provider)

        then:
        result == expected
        stored == (change ? 0 : 1)

        where:
        [statistic, compute, expected, change] << [
                ["count", { it.getFeatureCount("roads") }, 5L],
                ["spatial", { it.getSpatialExtent("roads") }, Optional.of(BOX)],
                ["spatial-cells", { it.getSpatialExtentCells("roads") }, [BOX]],
                ["temporal", { it.getTemporalExtent("roads") }, Optional.of(Interval.of(Instant.EPOCH, Instant.EPOCH))]
        ].collectMany { row -> [row + [true], row + [false]] }
    }
}
