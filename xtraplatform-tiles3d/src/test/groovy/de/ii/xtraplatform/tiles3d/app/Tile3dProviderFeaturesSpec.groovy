/*
 * Copyright 2026 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.tiles3d.app

import de.ii.xtraplatform.base.domain.AppContext
import de.ii.xtraplatform.base.domain.resiliency.OptionalVolatileCapability
import de.ii.xtraplatform.base.domain.resiliency.VolatileRegistry
import de.ii.xtraplatform.blobs.domain.ImmutableBlob
import de.ii.xtraplatform.blobs.domain.ResourceStore
import de.ii.xtraplatform.cql.domain.Cql
import de.ii.xtraplatform.crs.domain.BoundingBox
import de.ii.xtraplatform.crs.domain.CrsTransformerFactory
import de.ii.xtraplatform.crs.domain.OgcCrs
import de.ii.xtraplatform.entities.domain.EntityRegistry
import de.ii.xtraplatform.features.domain.CollectionMetadata
import de.ii.xtraplatform.features.domain.FeatureExtents
import de.ii.xtraplatform.features.domain.FeatureInfo
import de.ii.xtraplatform.features.domain.FeatureProviderEntity
import de.ii.xtraplatform.features.domain.FeatureQueries
import de.ii.xtraplatform.features.domain.FeatureSchema
import de.ii.xtraplatform.features.domain.FeatureStream
import de.ii.xtraplatform.features.domain.ImmutableFeatureSchema
import de.ii.xtraplatform.features.domain.SchemaBase
import de.ii.xtraplatform.geometries.domain.GeometryType
import de.ii.xtraplatform.tiles.domain.ImmutableMinMax
import de.ii.xtraplatform.tiles3d.domain.ImmutableCache3d
import de.ii.xtraplatform.tiles3d.domain.ImmutableTile3dGenerationParameters
import de.ii.xtraplatform.tiles3d.domain.ImmutableTile3dProviderFeaturesData
import de.ii.xtraplatform.tiles3d.domain.ImmutableTile3dQuery
import de.ii.xtraplatform.tiles3d.domain.ImmutableTileset3dFeatures
import de.ii.xtraplatform.tiles3d.domain.ImmutableTileset3dFeaturesDefaults
import spock.lang.Specification

import java.nio.file.Path
import java.util.concurrent.CompletableFuture

class Tile3dProviderFeaturesSpec extends Specification {

    static final BoundingBox EXTENT = BoundingBox.of(9.9d, 53.4d, 0d, 10.1d, 53.6d, 100d, OgcCrs.CRS84h)

    static final FeatureSchema SCHEMA = new ImmutableFeatureSchema.Builder()
            .name("building")
            .type(SchemaBase.Type.OBJECT)
            .sourcePath("/building")
            .putProperties2("geom", new ImmutableFeatureSchema.Builder()
                    .sourcePath("geom")
                    .type(SchemaBase.Type.GEOMETRY)
                    .geometryType(GeometryType.POLYHEDRAL_SURFACE)
                    .role(SchemaBase.Role.PRIMARY_GEOMETRY))
            .build()

    Map<String, byte[]> files = [:]

    def "subtrees are available on all levels, if the content starts at level #minLevel"() {
        given: 'a tileset with two levels of subtrees, all tiles have features'
        def provider = provider(minLevel, 3)

        when: 'the root subtree is requested'
        def root = provider.getFile(query("0_0_0.subtree"))

        then: 'it is returned and stored'
        root.isPresent()
        files.containsKey("0_0_0.subtree")

        when: 'a child subtree is requested'
        def child = provider.getFile(query("2_1_3.subtree"))

        then: 'it is returned, too'
        child.isPresent()

        where:
        minLevel << [0, 1, 2, 3]
    }

    static query(String fileName) {
        ImmutableTile3dQuery.builder()
                .tileset("building")
                .fileName(fileName)
                .level(0).col(0).row(0)
                .generationParameters(new ImmutableTile3dGenerationParameters.Builder()
                        .apiId("api").collectionId("building").build())
                .build()
    }

    Tile3dProviderFeatures provider(int minLevel, int maxLevel) {
        def data = new ImmutableTile3dProviderFeaturesData.Builder()
                .id("tiles")
                .providerType("3DTILE")
                .providerSubType("FEATURES")
                .tilesetDefaults(new ImmutableTileset3dFeaturesDefaults.Builder().build())
                .putTilesets("building", new ImmutableTileset3dFeatures.Builder()
                        .id("building")
                        .featureProvider("features")
                        .geometricErrorRoot(1000f)
                        .clampToEllipsoid(true)
                        .subtreeLevels(2)
                        .contentLevels(new ImmutableMinMax.Builder().min(minLevel).max(maxLevel).build()))
                .addCaches(new ImmutableCache3d.Builder()
                        .levels(new ImmutableMinMax.Builder().min(0).max(maxLevel).build())
                        .build())
                .build()
        // the tile walker is only needed for seeding
        def provider = new Tile3dProviderFeatures(store(), Stub(AppContext), entityRegistry(),
                Stub(VolatileRegistry), Stub(Cql), Stub(CrsTransformerFactory), null, [] as Set, data)
        provider.init()
        return provider
    }

    ResourceStore store() {
        ResourceStore store = Stub()
        store.with(*_) >> store
        store.has(_) >> { Path path -> files.containsKey(path.toString()) }
        store.put(_, _) >> { Path path, InputStream content -> files.put(path.toString(), content.bytes) }
        store.get(_) >> { Path path ->
            Optional.ofNullable(files.get(path.toString())).map { bytes ->
                ImmutableBlob.builder().path(path).size(bytes.length).lastModified(0)
                        .contentSupplier { new ByteArrayInputStream(bytes) }.build()
            }
        }
        return store
    }

    OptionalVolatileCapability capability(Object value) {
        OptionalVolatileCapability capability = Stub()
        capability.isAvailable() >> true
        capability.get() >> value
        return capability
    }

    EntityRegistry entityRegistry() {
        FeatureExtents extents = Stub()
        extents.getSpatialExtent(*_) >> Optional.of(EXTENT)

        CollectionMetadata metadata = Stub()
        metadata.getNumberMatched() >> OptionalLong.of(1)
        FeatureStream stream = Stub()
        stream.runWith(*_) >> { args ->
            (args[2] as CompletableFuture).complete(metadata)
            CompletableFuture.completedFuture(null)
        }
        FeatureQueries queries = Stub()
        queries.getFeatureStream(_) >> stream

        FeatureInfo info = Stub()
        info.getSchema(_) >> Optional.of(SCHEMA)

        FeatureProviderEntity features = Stub()
        features.extents() >> capability(extents)
        features.queries() >> capability(queries)
        features.info() >> info

        EntityRegistry registry = Stub()
        registry.getEntity(_, _) >> Optional.of(features)
        return registry
    }
}
