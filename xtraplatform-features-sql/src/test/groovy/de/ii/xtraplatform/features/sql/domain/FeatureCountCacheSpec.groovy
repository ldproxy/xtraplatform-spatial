/*
 * Copyright 2026 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.features.sql.domain

import de.ii.xtraplatform.cache.domain.Cache
import spock.lang.Specification

class FeatureCountCacheSpec extends Specification {

    def 'a cached count of 0 is verified, other cached counts are used'() {
        given:
        Cache statsCache = Stub() {
            hasValid(*_) >> true
            get(*_) >> Optional.of(cached)
        }
        FeatureProviderSqlData providerData = Stub() { getStableHash() >> "hash" }
        FeatureProviderSql provider = Spy(FeatureProviderSql, useObjenesis: true) {
            getData() >> providerData
        }
        setField(provider, "cache", statsCache)
        setField(provider, "statsCache", new FeatureStatsCache(statsCache))
        setField(provider, "queryMappings", [roads: []])

        expect:
        // there is no database, so counting the features again results in -1 (unknown)
        provider.getFeatureCount("roads") == count

        where:
        cached || count
        5L     || 5L
        -1L    || -1L
        0L     || -1L
    }

    static void setField(Object target, String name, Object value) {
        def field = FeatureProviderSql.getDeclaredField(name)
        field.setAccessible(true)
        field.set(target, value)
    }
}
