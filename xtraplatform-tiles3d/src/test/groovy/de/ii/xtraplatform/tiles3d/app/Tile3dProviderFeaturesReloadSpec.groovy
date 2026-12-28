/*
 * Copyright 2026 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.tiles3d.app

import de.ii.xtraplatform.base.domain.AppConfiguration
import de.ii.xtraplatform.base.domain.AppContext
import de.ii.xtraplatform.base.domain.ModulesConfiguration
import de.ii.xtraplatform.base.domain.resiliency.OptionalVolatileCapability
import de.ii.xtraplatform.base.domain.resiliency.Volatile2
import de.ii.xtraplatform.base.domain.resiliency.VolatileRegistry
import de.ii.xtraplatform.blobs.domain.ResourceStore
import de.ii.xtraplatform.cql.domain.Cql
import de.ii.xtraplatform.crs.domain.BoundingBox
import de.ii.xtraplatform.crs.domain.CrsTransformerFactory
import de.ii.xtraplatform.crs.domain.OgcCrs
import de.ii.xtraplatform.entities.domain.EntityRegistry
import de.ii.xtraplatform.entities.domain.EntityState
import de.ii.xtraplatform.features.domain.FeatureExtents
import de.ii.xtraplatform.features.domain.FeatureProviderEntity
import de.ii.xtraplatform.tiles.domain.ImmutableMinMax
import de.ii.xtraplatform.tiles3d.domain.ImmutableCache3d
import de.ii.xtraplatform.tiles3d.domain.ImmutableTile3dProviderFeaturesData
import de.ii.xtraplatform.tiles3d.domain.ImmutableTileset3dFeatures
import de.ii.xtraplatform.tiles3d.domain.ImmutableTileset3dFeaturesDefaults
import de.ii.xtraplatform.tiles3d.domain.Tile3dProviderFeaturesData
import spock.lang.Specification
import spock.util.concurrent.PollingConditions

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CopyOnWriteArrayList
import java.util.function.Consumer

class Tile3dProviderFeaturesReloadSpec extends Specification {

    static final BoundingBox EXTENT = BoundingBox.of(9.9d, 53.4d, 0d, 10.1d, 53.6d, 100d, OgcCrs.CRS84h)

    def conditions = new PollingConditions(timeout: 5)
    def registry = new TestRegistry()
    Map<String, FeatureProviderEntity> featureProviders = [:]
    List<Consumer<FeatureProviderEntity>> listeners = []

    def "a changed configuration is applied on a reload, async startup: #async"() {
        given: 'a provider with one tileset'
        addFeatureProvider("features")
        def provider = start(data([building: 3]), async)

        expect:
        levels(provider, "building") == 4
        cachedLevels(provider) == [building: 3]

        when: 'the levels are changed and a tileset is added'
        reload(provider, data([building: 5, bridge: 2]))

        then:
        conditions.eventually {
            assert levels(provider, "building") == 6
            assert levels(provider, "bridge") == 3
            assert cachedLevels(provider) == [building: 5, bridge: 2]
        }

        when: 'a tileset is removed'
        reload(provider, data([bridge: 2]))

        then:
        conditions.eventually {
            assert provider.getMetadata("building").isEmpty()
            assert levels(provider, "bridge") == 3
            assert cachedLevels(provider) == [bridge: 2]
        }

        where:
        async << [true, false]
    }

    def "a changed configuration is applied, when the feature provider becomes available"() {
        given:
        addFeatureProvider("features")
        def provider = start(data([building: 3]), true)

        when: 'the tileset is changed to a feature provider that is not available yet'
        reload(provider, data([building: 5], "other"))

        then: 'the previous state is used'
        levels(provider, "building") == 4

        when: 'the feature provider is started'
        addFeatureProvider("other")

        then:
        conditions.eventually {
            assert levels(provider, "building") == 6
            assert cachedLevels(provider) == [building: 5]
        }
    }

    def "a changed configuration is applied, when the provider is enabled again, async startup: #async"() {
        given:
        addFeatureProvider("features")
        def provider = start(data([building: 3]), async)

        when:
        provider.setData(data([building: 3], "features", false), false)

        then:
        provider.getEntityState() == EntityState.STATE.DISABLED

        when:
        reload(provider, data([bridge: 2]))

        then:
        conditions.eventually {
            assert provider.isAvailable() || !async
            assert provider.getMetadata("building").isEmpty()
            assert levels(provider, "bridge") == 3
            assert cachedLevels(provider) == [bridge: 2]
        }

        where:
        async << [true, false]
    }

    def "a provider that cannot be started is registered, so that it is included in the health checks"() {
        when: 'the feature provider does not exist'
        def provider = create(data([building: 3], "missing"), false)

        then:
        provider.getEntityState() == EntityState.STATE.DEFECTIVE
        registry.registered.contains(provider.getUniqueKey())
    }

    static int levels(Tile3dProviderFeatures provider, String tileset) {
        provider.getMetadata(tileset).get().getRoot().getImplicitTiling().get().getAvailableLevels()
    }

    static Map<String, Integer> cachedLevels(Tile3dProviderFeatures provider) {
        assert provider.generatorCaches.size() == 1
        provider.generatorCaches[0].getTmsRanges().collectEntries { [it.key, it.value["default"].upperEndpoint()] }
    }

    Tile3dProviderFeatures start(Tile3dProviderFeaturesData data, boolean async) {
        def provider = create(data, async)
        assert provider.getEntityState() == EntityState.STATE.ACTIVE
        return provider
    }

    Tile3dProviderFeatures create(Tile3dProviderFeaturesData data, boolean async) {
        // the tile walker is only needed for seeding
        def provider = new Tile3dProviderFeatures(store(), appContext(async), entityRegistry(),
                registry, Stub(Cql), Stub(CrsTransformerFactory), null, [] as Set, data)
        provider.onValidate()
        provider.onPostRegistration()
        return provider
    }

    void reload(Tile3dProviderFeatures provider, Tile3dProviderFeaturesData data) {
        provider.setData(data, false)
        conditions.eventually { assert provider.getEntityState() == EntityState.STATE.ACTIVE }
    }

    static Tile3dProviderFeaturesData data(Map<String, Integer> tilesets, String featureProvider = "features", boolean enabled = true) {
        def builder = new ImmutableTile3dProviderFeaturesData.Builder()
                .id("tiles")
                .enabled(enabled)
                .providerType("3DTILE")
                .providerSubType("FEATURES")
                .tilesetDefaults(new ImmutableTileset3dFeaturesDefaults.Builder().build())
                .addCaches(new ImmutableCache3d.Builder()
                        .levels(new ImmutableMinMax.Builder().min(0).max(10).build())
                        .build())
        tilesets.each { id, maxLevel ->
            builder.putTilesets(id, new ImmutableTileset3dFeatures.Builder()
                    .id(id)
                    .featureProvider(featureProvider)
                    .geometricErrorRoot(1000f)
                    .subtreeLevels(2)
                    .contentLevels(new ImmutableMinMax.Builder().min(0).max(maxLevel).build()))
        }
        return builder.build()
    }

    AppContext appContext(boolean async) {
        ModulesConfiguration modules = Stub()
        modules.isStartupAsync() >> async
        AppConfiguration configuration = Stub()
        configuration.getModules() >> modules
        AppContext appContext = Stub()
        appContext.getConfiguration() >> configuration
        return appContext
    }

    ResourceStore store() {
        ResourceStore store = Stub()
        store.with(*_) >> store
        store.getUniqueKey() >> "store"
        store.getState() >> Volatile2.State.AVAILABLE
        store.isAvailable() >> true
        return store
    }

    void addFeatureProvider(String id) {
        FeatureExtents extents = Stub()
        extents.getSpatialExtent(*_) >> Optional.of(EXTENT)
        OptionalVolatileCapability<FeatureExtents> capability = Stub()
        capability.isAvailable() >> true
        capability.get() >> extents

        FeatureProviderEntity features = Stub()
        features.getId() >> id
        features.getUniqueKey() >> id
        features.getState() >> Volatile2.State.AVAILABLE
        features.isAvailable() >> true
        features.extents() >> capability

        featureProviders[id] = features
        listeners.each { it.accept(features) }
    }

    EntityRegistry entityRegistry() {
        EntityRegistry registry = Stub()
        registry.getEntity(_, _) >> { Class type, String id -> Optional.ofNullable(featureProviders[id]) }
        registry.addEntityListener(_, _, _) >> { Class type, Consumer listener, boolean existing ->
            listeners << listener
            featureProviders.values().each { listener.accept(it) }
        }
        return registry
    }

    /** Notifies the watchers in the same thread. */
    static class TestRegistry implements VolatileRegistry {

        final List<String> registered = new CopyOnWriteArrayList<>()
        private final Map<String, List<VolatileRegistry.ChangeHandler>> watchers = new ConcurrentHashMap<>()

        @Override
        void register(Volatile2 dependency) { registered << dependency.getUniqueKey() }

        @Override
        void unregister(Volatile2 dependency) {}

        @Override
        void change(Volatile2 dependency, Volatile2.State from, Volatile2.State to) {
            watchers.getOrDefault(dependency.getUniqueKey(), []).each { it.change(from, to) }
        }

        @Override
        Runnable watch(Volatile2 dependency, VolatileRegistry.ChangeHandler handler) {
            watchers.computeIfAbsent(dependency.getUniqueKey(), { new CopyOnWriteArrayList<>() }).add(handler)
            return {}
        }

        @Override
        java.util.concurrent.CompletionStage<Void> onAvailable(Volatile2... volatiles) {
            throw new UnsupportedOperationException()
        }

        @Override
        java.util.concurrent.CompletionStage<Void> onAvailable(Iterable<Volatile2> volatiles) {
            throw new UnsupportedOperationException()
        }

        @Override
        void listen(java.util.function.BiConsumer<String, Volatile2> onRegister, Consumer<String> onUnRegister) {}
    }
}
