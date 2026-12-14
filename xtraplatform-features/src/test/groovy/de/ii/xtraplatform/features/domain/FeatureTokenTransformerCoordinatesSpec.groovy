/*
 * Copyright 2026 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.features.domain

import de.ii.xtraplatform.crs.domain.CrsTransformer
import spock.lang.Specification

class FeatureTokenTransformerCoordinatesSpec extends Specification {

    static final double DEGREE = Math.PI / 180 * 6_378_137

    CrsTransformer transformer(double sourceUnit, double targetUnit) {
        CrsTransformer transformer = Stub(CrsTransformer)
        transformer.getSourceUnitEquivalentInMeters() >> sourceUnit
        transformer.getTargetUnitEquivalentInMeters() >> targetUnit
        return transformer
    }

    def 'the tolerance of the secondary geometry is converted to the unit of WGS84'() {
        given:
        Optional<CrsTransformer> toTarget = target == null ? Optional.empty() : Optional.of(transformer(target[0], target[1]))
        Optional<CrsTransformer> toWgs84 = wgs84 == null ? Optional.empty() : Optional.of(transformer(wgs84[0], wgs84[1]))

        when:
        double offset = FeatureTokenTransformerCoordinates.wgs84MaxAllowableOffset(10.0, toTarget, toWgs84)

        then:
        Math.abs(offset - expected) < 1e-12

        where:
        target              | wgs84            || expected
        // native metres, target metres
        [1.0, 1.0]          | [1.0, DEGREE]    || 10.0 / DEGREE
        // native metres, target is the native CRS
        null                | [1.0, DEGREE]    || 10.0 / DEGREE
        // native metres, target in feet
        [1.0, 0.3048]       | [1.0, DEGREE]    || 10.0 * 0.3048 / DEGREE
        // native metres, target in degrees
        [1.0, DEGREE]       | [1.0, DEGREE]    || 10.0
        // native WGS84, target metres
        [DEGREE, 1.0]       | null             || 10.0 / DEGREE
        // native WGS84, target WGS84
        null                | null             || 10.0
    }
}
