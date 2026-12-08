/*
 * Copyright 2026 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.features.geoparquet.app

import de.ii.xtraplatform.features.sql.domain.SqlGeometryTests
import spock.lang.Specification

class SqlGeometryTestsDuckdbSpec extends Specification {

    SqlGeometryTests tests = new SqlDialectDuckdb().getGeometryTests().get()

    def 'GeoParquet has no curves, so nothing is linearized'() {

        expect:
        tests.linearized("A.geometry") == "A.geometry"
    }

    def 'a shrunk geometry that is empty is replaced by the geometry'() {

        expect:
        tests.shrunk("_rsg.rs_geometry", 0.02d) == "CASE WHEN ST_IsEmpty(ST_Buffer(_rsg.rs_geometry, -0.02))" +
                " THEN _rsg.rs_geometry ELSE ST_Buffer(_rsg.rs_geometry, -0.02) END"
    }

    def 'the predicates are the Simple Features functions'() {

        expect:
        tests.intersects("A.geometry", "_rsg.rs_geometry") == "ST_Intersects(A.geometry, _rsg.rs_geometry)"
        tests.withinDistance("A.geometry", "_rsg.rs_geometry", 0.02d) == "ST_DWithin(A.geometry, _rsg.rs_geometry, 0.02)"
        tests.areaPredicate("A.geometry") == "ST_Dimension(A.geometry) = 2"
    }

    def 'the bounding box tests compare extents'() {

        expect:
        tests.bboxIntersects("_rsg.rs_geometry", "A.geometry", 0.0d) == "ST_Intersects_Extent(_rsg.rs_geometry, A.geometry)"
        tests.bboxIntersects("_rsg.rs_geometry", "A.geometry", 0.5d) ==
                "ST_Intersects_Extent(_rsg.rs_geometry, ST_MakeEnvelope(ST_XMin(A.geometry) - 0.5, ST_YMin(A.geometry) - 0.5," +
                " ST_XMax(A.geometry) + 0.5, ST_YMax(A.geometry) + 0.5))"
        tests.bboxIntersectsEnvelope("A.geometry", [1d, 2d] as double[], [3d, 4d] as double[], 4326) ==
                Optional.of("ST_Intersects_Extent(A.geometry, ST_MakeEnvelope(1, 2, 3, 4))")
    }
}
