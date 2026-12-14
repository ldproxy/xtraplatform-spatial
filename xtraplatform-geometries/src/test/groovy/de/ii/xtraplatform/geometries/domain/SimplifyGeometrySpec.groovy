/*
 * Copyright 2026 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.geometries.domain

import de.ii.xtraplatform.geometries.domain.transform.SimplifyGeometry
import spock.lang.Specification

class SimplifyGeometrySpec extends Specification {

    static final double[] SQUARE = [0, 0, 10, 0, 10, 10, 0, 10, 0, 0]
    static final double[] OCTAGON = [21, 0, 22, 0, 23, 1, 23, 2, 22, 3, 21, 3, 20, 2, 20, 1, 21, 0]

    def 'a ring is reduced to the minimum number of positions'() {
        given: 'a ring of 9 positions with an extent of about 4'
        def polygon = Polygon.of(OCTAGON)

        when: 'the ring is simplified with a tolerance larger than the ring'
        def simplified = (Polygon) polygon.accept(new SimplifyGeometry(5))

        then: 'the ring keeps 4 positions and stays closed'
        def coordinates = simplified.getValue().get(0).getValue().getCoordinates()
        coordinates.length == 8
        coordinates[0] == coordinates[6]
        coordinates[1] == coordinates[7]
    }

    def 'small polygons of a multi-polygon are omitted'() {
        given: 'a multi-polygon with a large and a small polygon'
        def multiPolygon = MultiPolygon.of([Polygon.of(SQUARE), Polygon.of(OCTAGON)])

        when: 'it is simplified with a tolerance larger than the small polygon'
        def simplified = (MultiPolygon) multiPolygon.accept(new SimplifyGeometry(5))

        then: 'only the large polygon is kept'
        simplified.getValue().size() == 1
        simplified.getValue().get(0).getValue().get(0).getValue().getCoordinates() == SQUARE
    }

    def 'the largest polygon of a multi-polygon is always kept'() {
        given: 'a multi-polygon with two polygons'
        def multiPolygon = MultiPolygon.of([Polygon.of(OCTAGON), Polygon.of(SQUARE)])

        when: 'it is simplified with a tolerance larger than both polygons'
        def simplified = (MultiPolygon) multiPolygon.accept(new SimplifyGeometry(20))

        then: 'the larger polygon is kept, reduced to the minimum number of positions'
        simplified.getValue().size() == 1
        def coordinates = simplified.getValue().get(0).getValue().get(0).getValue().getCoordinates()
        coordinates.length == 8
        coordinates[0] == 0 && coordinates[1] == 0
    }

    def 'small line strings of a multi-line string are omitted'() {
        given: 'a multi-line string with a long and a short line string'
        def multiLineString = MultiLineString.of([LineString.of([0, 0, 10, 0] as double[]), LineString.of([20, 0, 21, 0] as double[])])

        when: 'it is simplified with a tolerance larger than the short line string'
        def simplified = (MultiLineString) multiLineString.accept(new SimplifyGeometry(2))

        then: 'only the long line string is kept'
        simplified.getValue().size() == 1
        simplified.getValue().get(0).getValue().getCoordinates() == [0, 0, 10, 0] as double[]
    }

    def 'small interior rings are omitted'() {
        given: 'a polygon with a small hole'
        def polygon = Polygon.of([
                PositionList.of(Axes.XY, SQUARE),
                PositionList.of(Axes.XY, [4, 4, 4, 5, 5, 5, 5, 4, 4, 4] as double[])])

        when: 'it is simplified with a tolerance larger than the hole'
        def simplified = (Polygon) polygon.accept(new SimplifyGeometry(2))

        then: 'the hole is omitted'
        simplified.getValue().size() == 1
    }

    def 'a polygon that would become invalid is simplified with a smaller tolerance'() {
        given: 'a polygon with a bump of 0.5 in the exterior ring and a hole inside the bump'
        def polygon = Polygon.of([
                PositionList.of(Axes.XY, [0, 0, 10, 0, 10, 10, 6, 10, 5, 10.5, 4, 10, 0, 10, 0, 0] as double[]),
                PositionList.of(Axes.XY, [4.4, 10.1, 5.6, 10.1, 5, 10.3, 4.4, 10.1] as double[])])

        when: 'it is simplified with a tolerance that would remove the bump'
        def simplified = (Polygon) polygon.accept(new SimplifyGeometry(0.9))

        then: 'the hole is kept'
        simplified.getValue().size() == 2

        and: 'the bump is kept, so that the hole stays inside the exterior ring'
        def exterior = simplified.getValue().get(0).getValue().getCoordinates()
        (0..<exterior.length / 2).any { exterior[it * 2] == 5 && exterior[it * 2 + 1] == 10.5 }

        and: 'the exterior ring is still simplified'
        exterior.length < 16
    }
}
