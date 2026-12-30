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

    static ImmutableTileset3dFeatures.Builder tileset() {
        new ImmutableTileset3dFeatures.Builder().id("building").contentLevels(LEVELS)
    }
}
