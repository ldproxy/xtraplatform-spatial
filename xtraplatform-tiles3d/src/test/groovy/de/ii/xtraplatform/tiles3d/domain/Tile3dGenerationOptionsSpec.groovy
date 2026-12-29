/*
 * Copyright 2026 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.tiles3d.domain

import de.ii.xtraplatform.tiles.domain.ImmutableMinMax
import de.ii.xtraplatform.tiles3d.domain.Tile3dGenerationOptions.Refinement
import spock.lang.Specification

class Tile3dGenerationOptionsSpec extends Specification {

    static final def LEVELS = new ImmutableMinMax.Builder().min(2).max(4).build()

    def "by default tiles are additive"() {
        when:
        def tileset = tileset().build().mergeDefaults(new ImmutableTileset3dFeaturesDefaults.Builder().build())

        then:
        tileset.getRefineOrDefault() == Refinement.ADD
    }

    def "the defaults are used, if a tileset has no value"() {
        given:
        def defaults = new ImmutableTileset3dFeaturesDefaults.Builder()
                .contentLevels(LEVELS)
                .refine(Refinement.REPLACE)
                .build()

        when:
        def inherited = tileset().build().mergeDefaults(defaults)
        def own = tileset().refine(Refinement.ADD).build().mergeDefaults(defaults)

        then:
        inherited.getRefineOrDefault() == Refinement.REPLACE
        own.getRefineOrDefault() == Refinement.ADD
    }

    def "the size of the textures depends on the level"() {
        when:
        def tileset = tileset().contentTextureSizes(sizes).build()

        then:
        (2..4).collect { tileset.getContentTextureSize(it) } == expected

        where:
        sizes            || expected
        []               || [4096, 4096, 4096]
        [0, 512, 2048]   || [0, 512, 2048]
    }

    def "invalid texture sizes are rejected: #sizes"() {
        when:
        tileset().contentTextureSizes(sizes).build()

        then:
        def e = thrown(IllegalStateException)
        e.message.contains(message)

        where:
        sizes            || message
        [512]            || "Found: 1 sizes and 3 levels with content"
        [0, 512, 8193]   || "must be between 0 and 8192"
        [0, 512, -1]     || "must be between 0 and 8192"
    }

    def "the default texture sizes are used, if a tileset has no value"() {
        given:
        def defaults = new ImmutableTileset3dFeaturesDefaults.Builder()
                .contentLevels(LEVELS)
                .contentTextureSizes([0, 512, 1024])
                .build()

        expect:
        tileset().build().mergeDefaults(defaults).getContentTextureSizes() == [0, 512, 1024]
        tileset().contentTextureSizes([1, 2, 3]).build().mergeDefaults(defaults).getContentTextureSizes() == [1, 2, 3]
    }

    static ImmutableTileset3dFeatures.Builder tileset() {
        new ImmutableTileset3dFeatures.Builder().id("building").contentLevels(LEVELS)
    }
}
