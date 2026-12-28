/*
 * Copyright 2026 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.tiles.app

import de.ii.xtraplatform.base.domain.AppConfiguration
import de.ii.xtraplatform.base.domain.AppContext
import de.ii.xtraplatform.base.domain.ModulesConfiguration
import de.ii.xtraplatform.base.domain.resiliency.OptionalVolatileCapability
import de.ii.xtraplatform.base.domain.resiliency.Volatile2
import de.ii.xtraplatform.base.domain.resiliency.VolatileRegistry
import de.ii.xtraplatform.blobs.domain.Blob
import de.ii.xtraplatform.blobs.domain.BlobReader
import de.ii.xtraplatform.blobs.domain.BlobWriterReader
import de.ii.xtraplatform.blobs.domain.ResourceStore
import de.ii.xtraplatform.crs.domain.BoundingBox
import de.ii.xtraplatform.crs.domain.CrsInfo
import de.ii.xtraplatform.crs.domain.CrsTransformerFactory
import de.ii.xtraplatform.crs.domain.OgcCrs
import de.ii.xtraplatform.entities.domain.EntityRegistry
import de.ii.xtraplatform.entities.domain.EntityState
import de.ii.xtraplatform.features.app.FeatureChangeHandlerImpl
import de.ii.xtraplatform.features.domain.FeatureExtents
import de.ii.xtraplatform.features.domain.FeatureInfo
import de.ii.xtraplatform.features.domain.FeatureProviderEntity
import de.ii.xtraplatform.features.domain.FeatureQueries
import de.ii.xtraplatform.features.domain.ImmutableFeatureSchema
import de.ii.xtraplatform.features.domain.SchemaBase
import de.ii.xtraplatform.tiles.domain.Cache
import de.ii.xtraplatform.tiles.domain.ImmutableCache
import de.ii.xtraplatform.tiles.domain.ImmutableMinMax
import de.ii.xtraplatform.tiles.domain.ImmutableTileProviderFeaturesData
import de.ii.xtraplatform.tiles.domain.ImmutableTileQuery
import de.ii.xtraplatform.tiles.domain.ImmutableTilesetFeatures
import de.ii.xtraplatform.tiles.domain.ImmutableTilesetFeaturesDefaults
import de.ii.xtraplatform.tiles.domain.TileBuilder
import de.ii.xtraplatform.tiles.domain.TileMatrixSetBase
import de.ii.xtraplatform.tiles.domain.TileMatrixSetRepository
import de.ii.xtraplatform.tiles.domain.TileProviderFeaturesData
import de.ii.xtraplatform.tiles.domain.TileQuery
import de.ii.xtraplatform.tiles.domain.TileStore
import de.ii.xtraplatform.tiles.domain.TileWalker
import de.ii.xtraplatform.values.domain.ValueStore
import spock.lang.Specification
import spock.lang.TempDir
import spock.util.concurrent.PollingConditions

import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletionStage
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CopyOnWriteArrayList
import java.util.function.BiConsumer
import java.util.function.BiPredicate
import java.util.function.Consumer
import java.util.stream.Stream

class TileProviderFeaturesReloadSpec extends Specification {

    static final String TMS = "WebMercatorQuad"
    static final BoundingBox EXTENT = BoundingBox.of(9.9d, 53.4d, 10.1d, 53.6d, OgcCrs.CRS84)

    @TempDir
    Path directory

    def conditions = new PollingConditions(timeout: 5)
    def registry = new TestRegistry()
    Map<String, FeatureProviderEntity> featureProviders = [:]
    List<Consumer<FeatureProviderEntity>> listeners = []
    Cache.Type cacheType = Cache.Type.DYNAMIC
    Cache.Storage storage = Cache.Storage.PER_TILE

    def "a changed configuration is applied on a reload, async startup: #async"() {
        given: 'a provider with one tileset'
        addFeatureProvider("features")
        def provider = start(data([roads: 3]), async)

        expect:
        levels(provider, "roads") == 3
        cachedLevels(provider) == [roads: 3]

        when: 'the levels are changed, a tileset and a combined tileset are added'
        reload(provider, data([roads: 5, lakes: 2, all: 4]))

        then:
        conditions.eventually {
            assert levels(provider, "roads") == 5
            assert levels(provider, "lakes") == 2
            assert layers(provider, "all") == ["roads", "lakes"]
            assert cachedLevels(provider) == [roads: 5, lakes: 2, all: 4]
        }

        when: 'a tileset is removed'
        reload(provider, data([lakes: 2]))

        then:
        conditions.eventually {
            assert provider.getMetadata("roads").isEmpty()
            assert provider.getMetadata("all").isEmpty()
            assert levels(provider, "lakes") == 2
            assert cachedLevels(provider) == [lakes: 2]
        }

        where:
        async << [true, false]
    }

    def "a changed configuration is applied, when the feature provider becomes available"() {
        given:
        addFeatureProvider("features")
        def provider = start(data([roads: 3]), true)

        when: 'the tileset is changed to a feature provider that is not available yet'
        reload(provider, data([roads: 5], "other"))

        then: 'the previous state is used'
        levels(provider, "roads") == 3

        when: 'the feature provider is started'
        addFeatureProvider("other")

        then:
        conditions.eventually {
            assert levels(provider, "roads") == 5
            assert cachedLevels(provider) == [roads: 5]
        }
    }

    def "a changed configuration is applied, when the provider is enabled again, async startup: #async"() {
        given:
        addFeatureProvider("features")
        def provider = start(data([roads: 3]), async)

        when:
        provider.setData(data([roads: 3], "features", false), false)

        then:
        provider.getEntityState() == EntityState.STATE.DISABLED

        when:
        reload(provider, data([lakes: 2]))

        then:
        conditions.eventually {
            assert provider.getMetadata("roads").isEmpty()
            assert levels(provider, "lakes") == 2
            assert cachedLevels(provider) == [lakes: 2]
        }

        where:
        async << [true, false]
    }

    def "changes are handled once and only for the current feature providers, async startup: #async"() {
        given:
        addFeatureProvider("features")
        addFeatureProvider("other")
        def provider = start(data([roads: 3]), async)

        when:
        reload(provider, data([roads: 4]))
        reload(provider, data([roads: 5]))

        then:
        conditions.eventually {
            assert levels(provider, "roads") == 5
            assert observers("features") == [provider]
        }

        when:
        reload(provider, data([roads: 5], "other"))

        then:
        conditions.eventually {
            assert observers("features") == []
            assert observers("other") == [provider]
        }

        where:
        async << [true, false]
    }

    def "a seeding in progress is continued after a reload, storage: #cacheStorage"() {
        given: 'a seeding is in progress and a tile has been stored'
        cacheType = Cache.Type.IMMUTABLE
        storage = cacheStorage
        addFeatureProvider("features")
        def provider = start(data([roads: 3]), false)
        def before = store(provider)
        before.staging().init()
        before.put(tile("roads", 1), content("before"))

        when: 'a tileset is added'
        reload(provider, data([roads: 3, lakes: 3]))
        def after = store(provider)

        then:
        !after.is(before)
        after.staging().inProgress()

        when: 'the seeding is continued and finished'
        before.put(tile("roads", 2), content("running"))
        after.put(tile("roads", 3), content("after"))
        after.put(tile("lakes", 3), content("new"))
        after.staging().promote()
        after.staging().cleanup()

        then:
        text(after, tile("roads", 1)) == "before"
        text(after, tile("roads", 2)) == "running"
        text(after, tile("roads", 3)) == "after"
        text(after, tile("lakes", 3)) == "new"

        where:
        cacheStorage << [Cache.Storage.PER_TILE, Cache.Storage.PER_TILESET, Cache.Storage.PER_JOB]
    }

    def "the access to MBTiles files is still synchronized after a reload"() {
        given:
        storage = Cache.Storage.PER_TILESET
        addFeatureProvider("features")
        def provider = start(data([roads: 3, all: 3]), false)
        def before = new LinkedHashMap(store(provider).tileSets)

        when:
        reload(provider, data([roads: 5, lakes: 3, all: 3]))
        def after = store(provider).tileSets

        then: 'the tilesets are the same, unless their layers have changed'
        after.keySet() == ["roads/$TMS", "lakes/$TMS", "all/$TMS"].collect { it.toString() } as Set
        after["roads/$TMS".toString()].is(before["roads/$TMS".toString()])
        !after["all/$TMS".toString()].is(before["all/$TMS".toString()])
    }

    def "a provider that cannot be started is registered, so that it is included in the health checks"() {
        when: 'the feature provider does not exist'
        def provider = create(data([roads: 3], "missing"), false)

        then:
        provider.getEntityState() == EntityState.STATE.DEFECTIVE
        registry.registered.contains(provider.getUniqueKey())
    }

    static int levels(TileProviderFeatures provider, String tileset) {
        provider.getMetadata(tileset).get().getLevels()[TMS].getMax()
    }

    static List<String> layers(TileProviderFeatures provider, String tileset) {
        provider.getMetadata(tileset).get().getVectorSchemas().collect { it.getName() }
    }

    static Map<String, Integer> cachedLevels(TileProviderFeatures provider) {
        assert provider.generatorCaches.size() == 1
        assert provider.combinerCaches.size() == 1
        assert provider.generatorCaches[0].getTmsRanges() == provider.combinerCaches[0].getTmsRanges()
        provider.generatorCaches[0].getTmsRanges().collectEntries { [it.key, it.value[TMS].upperEndpoint()] }
    }

    List<TileProviderFeatures> observers(String featureProvider) {
        def changes = featureProviders[featureProvider].changes()
        assert changes.datasetListeners == changes.featureListeners
        return new ArrayList(changes.featureListeners)
    }

    TileStore store(TileProviderFeatures provider) {
        provider.tileStores[cacheType][storage]
    }

    TileQuery tile(String tileset, int level) {
        TileMatrixSetBase tileMatrixSet = Stub()
        tileMatrixSet.getId() >> TMS
        tileMatrixSet.getTmsRow(_, _) >> { int tileLevel, int row -> (1 << tileLevel) - 1 - row }
        new ImmutableTileQuery.Builder()
                .tileset(tileset)
                .tileMatrixSet(tileMatrixSet)
                .mediaType(FeatureEncoderMVT.FORMAT)
                .level(level)
                .row(0)
                .col(0)
                .build()
    }

    static InputStream content(String text) {
        new ByteArrayInputStream(text.bytes)
    }

    static String text(TileStore store, TileQuery tile) {
        new String(store.get(tile).getContent().get())
    }

    TileProviderFeatures start(TileProviderFeaturesData data, boolean async) {
        def provider = create(data, async)
        assert provider.getEntityState() == EntityState.STATE.ACTIVE
        return provider
    }

    TileProviderFeatures create(TileProviderFeaturesData data, boolean async) {
        TileBuilder tileBuilder = Stub()
        tileBuilder.isApplicable(_) >> true
        TileWalker tileWalker = Stub()
        tileWalker.getUniqueKey() >> "walker"
        tileWalker.getState() >> Volatile2.State.AVAILABLE
        tileWalker.isAvailable() >> true
        def provider = new TileProviderFeatures(Stub(CrsInfo), Stub(CrsTransformerFactory), entityRegistry(),
                appContext(async), [tileBuilder] as Set, new TestStore(directory, registry), Stub(ValueStore), tileWalker,
                registry, Stub(TileMatrixSetRepository) { get(_) >> Optional.empty() }, data)
        provider.onValidate()
        provider.onPostRegistration()
        return provider
    }

    void reload(TileProviderFeatures provider, TileProviderFeaturesData data) {
        provider.setData(data, false)
        conditions.eventually { assert provider.getEntityState() == EntityState.STATE.ACTIVE }
    }

    /** The tileset "all" combines all other tilesets. */
    TileProviderFeaturesData data(Map<String, Integer> tilesets, String featureProvider = "features", boolean enabled = true) {
        def builder = new ImmutableTileProviderFeaturesData.Builder()
                .id("tiles")
                .enabled(enabled)
                .providerType("TILE")
                .providerSubType("FEATURES")
                .tilesetDefaults(new ImmutableTilesetFeaturesDefaults.Builder().featureProvider(featureProvider).build())
                .addCaches(new ImmutableCache.Builder()
                        .type(cacheType)
                        .storage(storage)
                        .putLevels(TMS, new ImmutableMinMax.Builder().min(0).max(10).build())
                        .build())
        tilesets.each { id, maxLevel ->
            def tileset = new ImmutableTilesetFeatures.Builder()
                    .id(id)
                    .putLevels(TMS, new ImmutableMinMax.Builder().min(0).max(maxLevel).build())
            if (id == "all") {
                tileset.addCombine("*")
            }
            builder.putTilesets(id, tileset.build())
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
        appContext.getDataDir() >> directory
        return appContext
    }

    void addFeatureProvider(String id) {
        FeatureExtents extents = Stub()
        extents.getSpatialExtent(*_) >> Optional.of(EXTENT)
        FeatureInfo info = Stub()
        info.getSchema(_) >> { String type -> Optional.of(schema(type)) }

        FeatureProviderEntity features = Stub()
        features.getId() >> id
        features.getUniqueKey() >> id
        features.getState() >> Volatile2.State.AVAILABLE
        features.isAvailable() >> true
        features.extents() >> capability(extents)
        features.queries() >> capability(Stub(FeatureQueries))
        features.info() >> info
        features.changes() >> new FeatureChangeHandlerImpl()

        featureProviders[id] = features
        listeners.each { it.accept(features) }
    }

    static schema(String type) {
        new ImmutableFeatureSchema.Builder()
                .name(type)
                .sourcePath("/" + type)
                .type(SchemaBase.Type.OBJECT)
                .putProperties2("name", new ImmutableFeatureSchema.Builder().sourcePath("name").type(SchemaBase.Type.STRING))
                .build()
    }

    static <T> OptionalVolatileCapability<T> capability(T value) {
        [isSupported: { true }, isAvailable: { true }, get: { value }] as OptionalVolatileCapability<T>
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
        CompletionStage<Void> onAvailable(Volatile2... volatiles) {
            throw new UnsupportedOperationException()
        }

        @Override
        CompletionStage<Void> onAvailable(Iterable<Volatile2> volatiles) {
            throw new UnsupportedOperationException()
        }

        @Override
        void listen(BiConsumer<String, Volatile2> onRegister, Consumer<String> onUnRegister) {}
    }

    /** A store in a local directory. */
    static class TestStore implements ResourceStore, BlobWriterReader {

        private final Path root
        private final VolatileRegistry registry

        TestStore(Path root, VolatileRegistry registry) {
            this.root = root
            this.registry = registry
        }

        @Override
        CompletableFuture<Void> onReady() { CompletableFuture.completedFuture(null) }

        @Override
        Path getPrefix() { Path.of("") }

        @Override
        VolatileRegistry getVolatileRegistry() { registry }

        @Override
        String getUniqueKey() { "store" }

        @Override
        Volatile2.State getState() { Volatile2.State.AVAILABLE }

        @Override
        Optional<String> getMessage() { Optional.empty() }

        @Override
        Runnable onStateChange(VolatileRegistry.ChangeHandler handler, boolean initialCall) { return {} }

        @Override
        boolean canHandle(Path path) { true }

        @Override
        boolean has(Path path) { Files.exists(root.resolve(path)) }

        @Override
        boolean has(Path path, boolean writable) { has(path) }

        @Override
        Optional<InputStream> content(Path path) {
            has(path) ? Optional.of(Files.newInputStream(root.resolve(path))) : Optional.empty()
        }

        @Override
        Optional<InputStream> content(Path path, boolean writable) { content(path) }

        @Override
        Optional<InputStream> contentEncrypted(Path path) { throw new UnsupportedOperationException() }

        @Override
        Optional<Blob> get(Path path) { throw new UnsupportedOperationException() }

        @Override
        Optional<Blob> get(Path path, boolean writable) { throw new UnsupportedOperationException() }

        @Override
        Optional<Blob> getEncrypted(Path path) { throw new UnsupportedOperationException() }

        @Override
        long size(Path path) { Files.size(root.resolve(path)) }

        @Override
        long size(Path path, boolean writable) { size(path) }

        @Override
        long lastModified(Path path) { Files.getLastModifiedTime(root.resolve(path)).toMillis() }

        @Override
        long lastModified(Path path, boolean writable) { lastModified(path) }

        @Override
        Stream<Path> walk(Path path, int maxDepth, BiPredicate<Path, BlobReader.PathAttributes> matcher) {
            Path start = root.resolve(path)
            if (!Files.exists(start)) {
                return Stream.empty()
            }
            return Files.walk(start, maxDepth)
                    .filter { matcher.test(start.relativize(it), attributes(it)) }
                    .map { start.relativize(it) }
        }

        @Override
        Stream<Path> walk(Path path, int maxDepth, BiPredicate<Path, BlobReader.PathAttributes> matcher, boolean writable) {
            walk(path, maxDepth, matcher)
        }

        private static BlobReader.PathAttributes attributes(Path path) {
            [isValue: { Files.isRegularFile(path) }, isHidden: { false }] as BlobReader.PathAttributes
        }

        @Override
        void put(Path path, InputStream content) {
            Files.createDirectories(root.resolve(path).getParent())
            Files.write(root.resolve(path), content.readAllBytes())
        }

        @Override
        void putEncrypted(Path path, InputStream content) { throw new UnsupportedOperationException() }

        @Override
        void append(Path path, InputStream content) { throw new UnsupportedOperationException() }

        @Override
        void delete(Path path) { Files.deleteIfExists(root.resolve(path)) }

        @Override
        Optional<Path> asLocalPath(Path path, boolean writable) { Optional.of(root.resolve(path)) }
    }
}
