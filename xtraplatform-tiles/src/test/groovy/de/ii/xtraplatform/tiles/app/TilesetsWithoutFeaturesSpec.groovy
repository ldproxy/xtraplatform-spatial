/*
 * Copyright 2026 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.tiles.app

import de.ii.xtraplatform.base.domain.resiliency.OptionalVolatileCapability
import de.ii.xtraplatform.base.domain.resiliency.VolatileRegistry
import de.ii.xtraplatform.crs.domain.BoundingBox
import de.ii.xtraplatform.crs.domain.CrsInfo
import de.ii.xtraplatform.crs.domain.CrsTransformerFactory
import de.ii.xtraplatform.crs.domain.OgcCrs
import de.ii.xtraplatform.entities.domain.EntityRegistry
import de.ii.xtraplatform.features.domain.FeatureCrs
import de.ii.xtraplatform.features.domain.FeatureExtents
import de.ii.xtraplatform.features.domain.FeatureInfo
import de.ii.xtraplatform.features.domain.FeatureProviderEntity
import de.ii.xtraplatform.features.domain.FeatureQueries
import de.ii.xtraplatform.tiles.domain.ChainedTileProvider
import de.ii.xtraplatform.tiles.domain.ImmutableMinMax
import de.ii.xtraplatform.tiles.domain.ImmutableTileProviderFeaturesData
import de.ii.xtraplatform.tiles.domain.ImmutableTileQuery
import de.ii.xtraplatform.tiles.domain.ImmutableTilesetFeatures
import de.ii.xtraplatform.tiles.domain.ImmutableTilesetFeaturesDefaults
import de.ii.xtraplatform.tiles.domain.TileBuilder
import de.ii.xtraplatform.tiles.domain.TileMatrixSetBase
import de.ii.xtraplatform.tiles.domain.TileProviderFeaturesData
import de.ii.xtraplatform.tiles.domain.TileQuery
import de.ii.xtraplatform.tiles.domain.TileResult
import spock.lang.Specification

import java.util.concurrent.CompletableFuture
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException

class TilesetsWithoutFeaturesSpec extends Specification {

    static final BoundingBox BOUNDS = BoundingBox.of(7, 50, 8, 51, OgcCrs.CRS84)
    static final BoundingBox TILE = BoundingBox.of(7.4, 50.4, 7.5, 50.5, OgcCrs.CRS84)

    Map<String, Long> counts = [:]
    Map<String, BoundingBox> knownExtents = [:]
    List<String> counted = []
    Map<String, List<BoundingBox>> knownCells = [:]
    List<String> requestedCells = []
    Closure<?> whileComputingCells = {}
    TileBuilder tileBuilder = Mock()

    TileProviderFeaturesData data(boolean sparse) {
        def builder = new ImmutableTileProviderFeaturesData.Builder()
                .id("tiles")
                .providerType("TILE")
                .providerSubType("FEATURES")
                .tilesetDefaults(new ImmutableTilesetFeaturesDefaults.Builder()
                        .featureProvider("features")
                        .sparse(sparse)
                        .putLevels("WebMercatorQuad", new ImmutableMinMax.Builder().min(0).max(15).build())
                        .build())
        builder.putTilesets("roads", new ImmutableTilesetFeatures.Builder().id("roads").build())
        builder.putTilesets("lakes", new ImmutableTilesetFeatures.Builder().id("lakes").featureType("water").build())
        builder.putTilesets("__all__", new ImmutableTilesetFeatures.Builder().id("__all__").addCombine("*").build())
        builder.build()
    }

    static <T> OptionalVolatileCapability<T> capability(T value) {
        [isSupported: { true }, isAvailable: { true }, get: { value }] as OptionalVolatileCapability<T>
    }

    TileGeneratorFeatures generator(boolean sparse = true) {
        FeatureQueries featureQueries = Stub() {
            getFeatureCount(_) >> { String type -> counted << type; counts.getOrDefault(type, -1L) }
        }
        FeatureExtents featureExtents = Stub() {
            getSpatialExtent(_) >> { String type -> Optional.ofNullable(knownExtents[type]) }
            getSpatialExtent(_, _) >> { String type, crs -> Optional.ofNullable(knownExtents[type]) }
            getSpatialExtentCells(_) >> { String type -> requestedCells << type; def cells = knownCells.getOrDefault(type, []); whileComputingCells(); cells }
        }
        FeatureCrs featureCrs = Stub() { getNativeCrs() >> OgcCrs.CRS84 }
        FeatureInfo featureInfo = Stub() {
            getSchemas() >> ([] as Set)
            getSchema(_) >> Optional.empty()
        }
        FeatureProviderEntity provider = Stub() {
            queries() >> capability(featureQueries)
            extents() >> capability(featureExtents)
            crs() >> capability(featureCrs)
            info() >> featureInfo
        }
        EntityRegistry registry = Stub() {
            getEntity(FeatureProviderEntity, "features") >> Optional.of(provider)
        }
        tileBuilder.isApplicable(_) >> true
        new TileGeneratorFeatures(data(sparse), Stub(CrsInfo), Stub(CrsTransformerFactory), registry,
                [tileBuilder] as Set, Stub(VolatileRegistry), false)
    }

    TileQuery tile(String tileset) {
        TileMatrixSetBase tms = Stub() { getTileExtent() >> 4096; getId() >> "WebMercatorQuad" }
        TileQuery query = Stub() {
            getTileset() >> tileset
            getMediaType() >> FeatureEncoderMVT.FORMAT
            getTileMatrixSet() >> tms
            getBoundingBox() >> TILE
            getBoundingBox(_, _) >> TILE
        }
        query
    }

    def 'only a count of 0 proves that a tileset has no features'() {
        given:
        counts = [roads: count]
        def generator = generator()

        when:
        generator.refreshHasNoFeatures()

        then:
        generator.hasNoFeatures("roads") == expected

        where:
        count || expected
        0L    || true
        1L    || false
        -1L   || false // unknown, e.g. a failed query or a provider that cannot count
    }

    def 'features are not counted, if there is an extent'() {
        given:
        knownExtents = [roads: BOUNDS]
        counts = [roads: 0L, water: 0L]
        def generator = generator()

        when:
        generator.refreshHasNoFeatures()

        then:
        counted == ["water"]
        !generator.hasNoFeatures("roads")
        generator.hasNoFeatures("lakes")
        !generator.hasNoFeatures("__all__")
    }

    def 'nothing is assumed before the features were counted'() {
        given:
        counts = [roads: 0L]

        expect:
        !generator().hasNoFeatures("roads")
    }

    def 'a feature change ends the state, for tilesets of the changed type only'() {
        given:
        counts = [roads: 0L, water: 0L]
        def generator = generator()
        generator.refreshHasNoFeatures()

        when:
        generator.resetHasNoFeatures("water")

        then:
        !generator.hasNoFeatures("lakes")
        generator.hasNoFeatures("roads")
    }

    def 'a refresh follows the data in both directions'() {
        given:
        counts = [roads: 0L, water: 5L]
        def generator = generator()
        generator.refreshHasNoFeatures()

        when:
        counts = [roads: 5L, water: 0L]
        generator.refreshHasNoFeatures()

        then:
        !generator.hasNoFeatures("roads")
        generator.hasNoFeatures("lakes")
    }

    def 'a tile of a sparse tileset without features is empty without a query'() {
        given:
        counts = [roads: 0L]
        def generator = generator()
        generator.refreshHasNoFeatures()

        expect:
        generator.generateTile(tile("roads")) == FeatureEncoderMVT.EMPTY_TILE
    }

    def 'a tile is generated, if the tileset is not sparse or may have features'() {
        given:
        counts = [roads: count]
        def generator = generator(sparse)
        generator.refreshHasNoFeatures()

        when:
        generator.generateTile(tile("roads"))

        then:
        // the regular generation starts with the lookup of the schema, which the stub does not have
        def e = thrown(IllegalArgumentException)
        e.message.contains("Unknown feature type 'roads'")

        where:
        sparse | count
        false  | 0L
        true   | -1L
        true   | 1L
    }

    def 'a tile of a sparse tileset between the areas with features is empty without a query'() {
        given:
        knownExtents = [roads: BOUNDS]
        knownCells = [roads: [BoundingBox.of(7, 50, 7.1, 50.1, OgcCrs.CRS84), BoundingBox.of(7.9, 50.9, 8, 51, OgcCrs.CRS84)]]
        def generator = generator()

        expect:
        generator.generateTile(tile("roads")) == FeatureEncoderMVT.EMPTY_TILE
        generator.generateTile(tile("roads")) == FeatureEncoderMVT.EMPTY_TILE

        and: "the areas are determined once"
        requestedCells == ["roads"]
    }

    def 'a tile is generated, if it may have features'() {
        given:
        knownExtents = [roads: BOUNDS]
        knownCells = [roads: cells]
        def generator = generator(sparse)

        when:
        generator.generateTile(tile("roads"))

        then:
        def e = thrown(IllegalArgumentException)
        e.message.contains("Unknown feature type 'roads'")

        where:
        sparse | cells
        true   | [BoundingBox.of(7.45, 50.45, 7.46, 50.46, OgcCrs.CRS84)]
        // just outside, the edges of the tile may be curved
        true   | [BoundingBox.of(7.501, 50.45, 7.6, 50.46, OgcCrs.CRS84)]
        // not known where the features are
        true   | []
        false  | [BoundingBox.of(7, 50, 7.1, 50.1, OgcCrs.CRS84)]
    }

    def 'the areas with features are determined again after a change'() {
        given:
        knownExtents = [roads: BOUNDS, water: BOUNDS]
        knownCells = [roads: [BoundingBox.of(7, 50, 7.1, 50.1, OgcCrs.CRS84)], water: [BoundingBox.of(7, 50, 7.1, 50.1, OgcCrs.CRS84)]]
        def generator = generator()
        generator.generateTile(tile("roads"))
        generator.generateTile(tile("lakes"))

        when:
        change(generator)
        generator.generateTile(tile("roads"))
        generator.generateTile(tile("lakes"))

        then:
        requestedCells == requested

        where:
        change                                  || requested
        ({ it.resetHasNoFeatures("water") })    || ["roads", "water", "water"]
        ({ it.refreshHasNoFeatures() })         || ["roads", "water", "roads", "water"]
    }

    def 'areas that are determined during a change are not used after the change'() {
        given:
        knownExtents = [roads: BOUNDS]
        knownCells = [roads: [BoundingBox.of(7, 50, 7.1, 50.1, OgcCrs.CRS84)]]
        def computing = new CountDownLatch(1)
        def finish = new CountDownLatch(1)
        whileComputingCells = { computing.countDown(); finish.await(10, TimeUnit.SECONDS) }
        def generator = generator()

        when:
        def seeding = CompletableFuture.supplyAsync { generator.hasNoFeatures("roads", tile("roads")) }
        computing.await(10, TimeUnit.SECONDS)
        knownCells = [roads: [BoundingBox.of(7.45, 50.45, 7.46, 50.46, OgcCrs.CRS84)]]
        def changed = CompletableFuture.runAsync { change(generator) }
        // the change is either processed immediately or waits
        try { changed.get(200, TimeUnit.MILLISECONDS) } catch (TimeoutException ignore) { }
        finish.countDown()
        seeding.get(10, TimeUnit.SECONDS)
        changed.get(10, TimeUnit.SECONDS)

        then:
        !generator.hasNoFeatures("roads", tile("roads"))

        where:
        change << [{ it.resetHasNoFeatures("roads") }, { it.refreshHasNoFeatures() }]
    }

    def 'it is known for each layer of a combined tile, if there are features in the area of the tile'() {
        given:
        knownExtents = [roads: BOUNDS, water: BOUNDS]
        knownCells = [roads: [BoundingBox.of(7, 50, 7.1, 50.1, OgcCrs.CRS84)], water: [BoundingBox.of(7.45, 50.45, 7.46, 50.46, OgcCrs.CRS84)]]

        expect:
        generator(sparse).hasNoFeatures("roads", tile("__all__")) == expected
        !generator(sparse).hasNoFeatures("lakes", tile("__all__"))

        where:
        sparse || expected
        true   || true
        false  || false
    }

    def 'layers without features are not requested for a combined tile'() {
        given:
        List<String> requested = []
        ChainedTileProvider layers = Stub() {
            get(_) >> { TileQuery query -> requested << query.getTileset(); TileResult.found(FeatureEncoderMVT.EMPTY_TILE) }
        }
        // no bounds are known for both layers
        def encoder = new TileEncoderMvt({ Optional.empty() }, { tileset, tile -> tileset == "roads" }, Stub(CrsTransformerFactory))
        TileMatrixSetBase tms = Stub() { getTileExtent() >> 4096; getId() >> "WebMercatorQuad" }
        TileQuery query = combinedTile(tms)

        when:
        encoder.combine(query, data(true), layers)

        then:
        requested == ["lakes"]
    }

    TileQuery combinedTile(TileMatrixSetBase tms) {
        ImmutableTileQuery.builder()
                .tileset("__all__")
                .mediaType(FeatureEncoderMVT.FORMAT)
                .tileMatrixSet(tms)
                .level(1).row(0).col(0)
                .build()
    }
}
