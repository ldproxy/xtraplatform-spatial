/*
 * Copyright 2026 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.tiles.app

import com.google.common.collect.Range
import de.ii.xtraplatform.base.domain.AppContext
import de.ii.xtraplatform.base.domain.resiliency.VolatileRegistry
import de.ii.xtraplatform.blobs.domain.ResourceStore
import de.ii.xtraplatform.crs.domain.BoundingBox
import de.ii.xtraplatform.crs.domain.CrsInfo
import de.ii.xtraplatform.crs.domain.CrsTransformerFactory
import de.ii.xtraplatform.crs.domain.OgcCrs
import de.ii.xtraplatform.entities.domain.EntityRegistry
import de.ii.xtraplatform.geometries.domain.GeometryType
import de.ii.xtraplatform.tiles.domain.Cache.Storage
import de.ii.xtraplatform.tiles.domain.Cache.Type
import de.ii.xtraplatform.tiles.domain.ImmutableCache
import de.ii.xtraplatform.tiles.domain.ImmutableMinMax
import de.ii.xtraplatform.tiles.domain.ImmutableTileProviderFeaturesData
import de.ii.xtraplatform.tiles.domain.ImmutableTileQuery
import de.ii.xtraplatform.tiles.domain.ImmutableTilesetFeatures
import de.ii.xtraplatform.tiles.domain.ImmutableTilesetFeaturesDefaults
import de.ii.xtraplatform.tiles.domain.MbtilesMetadata
import de.ii.xtraplatform.tiles.domain.MbtilesTileset
import de.ii.xtraplatform.tiles.domain.TileBuilder
import de.ii.xtraplatform.tiles.domain.TileGenerationSchema
import de.ii.xtraplatform.tiles.domain.TileMatrixPartitions
import de.ii.xtraplatform.tiles.domain.TileMatrixSet
import de.ii.xtraplatform.tiles.domain.TileMatrixSetRepository
import de.ii.xtraplatform.tiles.domain.TileStore
import de.ii.xtraplatform.tiles.domain.TileWalker
import de.ii.xtraplatform.values.domain.ValueStore
import spock.lang.Specification
import spock.lang.TempDir

import java.nio.file.Files
import java.nio.file.Path

class MbtilesMetadataSpec extends Specification {

    static final String TMS = "WebMercatorQuad"
    static final BoundingBox BOUNDS = BoundingBox.of(7.5, 50.25, 8.0, 51.0, OgcCrs.CRS84)

    @TempDir
    Path dir

    Optional<BoundingBox> bounds = Optional.of(BOUNDS)

    TileStore store(Map<String, Map<String, Range<Integer>>> levels, Optional<TileMatrixPartitions> partitions = Optional.empty()) {
        ResourceStore resources = Stub() {
            asLocalPath(_, _) >> { Path path, boolean writable -> Optional.of(dir.resolve(path)) }
            has(_) >> { Path path -> Files.exists(dir.resolve(path)) }
        }
        TileGenerationSchema schema = Stub() {
            getProperties() >> [:]
            getGeometryType() >> GeometryType.POLYGON
        }
        TileStoreMbTiles.readWrite(resources, "tiles", [roads: [roads: schema]], levels, { bounds },
                [roads: [TMS] as Set], Optional.empty(), partitions, false)
    }

    void write(TileStore store, int level, int row, int col) {
        TileMatrixSet tms = Stub() {
            getId() >> TMS
            getTmsRow(_, _) >> { int l, int r -> (1 << l) - r - 1 }
        }
        def tile = ImmutableTileQuery.builder()
                .tileset("roads").tileMatrixSet(tms).level(level).row(row).col(col)
                .mediaType(FeatureEncoderMVT.FORMAT)
                .build()
        store.put(tile, new ByteArrayInputStream([1, 2, 3] as byte[]))
    }

    static MbtilesMetadata metadata(Path file) {
        new MbtilesTileset(file, false).getMetadata()
    }

    def "a new file has the zoom levels and the bounds of the tileset"() {
        given:
        def store = store([roads: [(TMS): Range.closed(12, 15)]])

        when:
        write(store, 15, 10900, 17000)

        then:
        def metadata = metadata(dir.resolve("roads/${TMS}.mbtiles"))
        metadata.getMinzoom() == Optional.of(12)
        metadata.getMaxzoom() == Optional.of(15)
        metadata.getBounds() == [7.5d, 50.25d, 8.0d, 51.0d]
    }

    def "the bounds are those at the time the file is created"() {
        given:
        bounds = Optional.empty()
        def store = store([roads: [(TMS): Range.closed(15, 15)]])

        when:
        bounds = Optional.of(BOUNDS)
        write(store, 15, 10900, 17000)

        then:
        metadata(dir.resolve("roads/${TMS}.mbtiles")).getBounds() == [7.5d, 50.25d, 8.0d, 51.0d]
    }

    def "unknown zoom levels and bounds are omitted"() {
        given:
        bounds = Optional.empty()
        def store = store([:])

        when:
        write(store, 15, 10900, 17000)

        then:
        def metadata = metadata(dir.resolve("roads/${TMS}.mbtiles"))
        metadata.getMinzoom().isEmpty()
        metadata.getMaxzoom().isEmpty()
        metadata.getBounds().isEmpty()
    }

    def "a file with the tiles of a job has the level of the job"() {
        given:
        def store = store([roads: [(TMS): Range.closed(5, 15)]], Optional.of(new TileMatrixPartitions(65536)))

        when:
        write(store, 5, 10, 16)
        write(store, 15, 10900, 17000)

        then:
        def low = metadata(dir.resolve("roads/${TMS}/5.mbtiles"))
        low.getMinzoom() == Optional.of(5)
        low.getMaxzoom() == Optional.of(5)

        and:
        def high = metadata(dir.resolve("roads/${TMS}/15_10752-11007_16896-17151.mbtiles"))
        high.getMinzoom() == Optional.of(15)
        high.getMaxzoom() == Optional.of(15)
        high.getBounds() == [7.5d, 50.25d, 8.0d, 51.0d]
    }

    def "the stored levels cover all caches that share a file"() {
        given:
        def minMax = { int min, int max -> new ImmutableMinMax.Builder().min(min).max(max).build() }
        def cache = { Type type, Storage storage, int min, int max ->
            new ImmutableCache.Builder().type(type).storage(storage).putLevels(TMS, minMax(min, max)).build()
        }
        def seeded = cache(Type.DYNAMIC, Storage.PER_TILESET, 0, 8)
        def dynamic = cache(Type.DYNAMIC, Storage.PER_TILESET, 9, 20)
        def immutable = cache(Type.IMMUTABLE, Storage.PER_TILESET, 0, 10)
        def data = new ImmutableTileProviderFeaturesData.Builder()
                .id("tiles")
                .providerType("TILE")
                .providerSubType("FEATURES")
                .tilesetDefaults(new ImmutableTilesetFeaturesDefaults.Builder().putLevels(TMS, minMax(5, 15)).build())
                .putTilesets("roads", new ImmutableTilesetFeatures.Builder().id("roads").build())
                .addCaches(seeded, dynamic, immutable)
                .build()
        TileBuilder tileBuilder = Stub() {
            isApplicable(_) >> true
        }
        def provider = new TileProviderFeatures(Stub(CrsInfo), Stub(CrsTransformerFactory), Stub(EntityRegistry),
                Stub(AppContext), [tileBuilder] as Set, Stub(ResourceStore), Stub(ValueStore), Stub(TileWalker),
                Stub(VolatileRegistry), Stub(TileMatrixSetRepository), data)

        expect:
        provider.getStoredRanges(dynamic) == [roads: [(TMS): Range.closed(5, 15)]]
        provider.getStoredRanges(immutable) == [roads: [(TMS): Range.closed(5, 10)]]
    }
}
