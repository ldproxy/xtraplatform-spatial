/*
 * Copyright 2026 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.features.domain

import de.ii.xtraplatform.crs.domain.BoundingBox
import de.ii.xtraplatform.crs.domain.EpsgCrs
import de.ii.xtraplatform.crs.domain.OgcCrs
import spock.lang.Specification

class ExtentClustersSpec extends Specification {

    static final EpsgCrs CRS = EpsgCrs.of(25832)

    static BoundingBox box(double xmin, double ymin, double xmax, double ymax) {
        BoundingBox.of(xmin, ymin, xmax, ymax, CRS)
    }

    def 'no boxes, no clusters'() {
        expect:
        ExtentClusters.of([], 10) == []
    }

    def 'a single box is the only cluster, also if it is a point'() {
        expect:
        ExtentClusters.of([bbox], 10) == [bbox]

        where:
        bbox << [box(1, 2, 3, 4), box(1, 2, 1, 2)]
    }

    def 'boxes that are connected by small gaps are one cluster, distant boxes are not'() {
        given: 'an extent of 320 x 320, i.e. cells of 10 x 10'
        def boxes = [box(0, 0, 8, 8), box(12, 0, 20, 8), box(25, 12, 30, 20), box(300, 300, 320, 320)]

        when:
        def clusters = ExtentClusters.of(boxes, 10)

        then:
        clusters as Set == [box(0, 0, 30, 20), box(300, 300, 320, 320)] as Set
    }

    def 'a gap of a cell or more separates clusters'() {
        expect:
        ExtentClusters.of([box(0, 0, 10, 320), box(10 + gap, 0, 320, 320)], 10).size() == count

        where:
        gap | count
        9.9 | 1
        10  | 2
    }

    def 'boxes inside the bounding box of another cluster are merged with it'() {
        given: 'a cluster in the shape of an L and a separate box in its corner'
        def boxes = [box(0, 0, 10, 320), box(10, 0, 320, 10), box(200, 200, 210, 210)]

        expect:
        ExtentClusters.of(boxes, 10) == [box(0, 0, 320, 320)]
    }

    def 'the clusters that add the least area are merged first if there are too many'() {
        given:
        def boxes = [box(0, 0, 10, 10), box(40, 0, 50, 10), box(310, 310, 320, 320)]

        expect:
        ExtentClusters.of(boxes, 3) as Set == boxes as Set
        ExtentClusters.of(boxes, 2) as Set == [box(0, 0, 50, 10), box(310, 310, 320, 320)] as Set
        ExtentClusters.of(boxes, 1) == [box(0, 0, 320, 320)]
    }

    def 'every box is completely inside one of the clusters'() {
        given:
        def random = new Random(42)
        def boxes = (1..500).collect {
            double x = random.nextInt(5) * 1000 + random.nextInt(300)
            double y = random.nextInt(5) * 1000 + random.nextInt(300)
            box(x, y, x + random.nextInt(50), y + random.nextInt(50))
        }

        when:
        def clusters = ExtentClusters.of(boxes, max)

        then:
        clusters.size() <= max
        boxes.every { b ->
            clusters.any { it.xmin <= b.xmin && it.ymin <= b.ymin && it.xmax >= b.xmax && it.ymax >= b.ymax }
        }
        ExtentClusters.union(clusters) == ExtentClusters.union(boxes)

        where:
        max << [1, 2, 10, 25, 100]
    }

    def 'the result does not depend on the order of the boxes'() {
        given:
        def boxes = (0..5).collectMany { i -> (0..5).collect { j -> box(i * 100, j * 100, i * 100 + 10, j * 100 + 10) } }

        expect:
        (1..5).every { ExtentClusters.of(boxes.shuffled(new Random(it)), 7) == ExtentClusters.of(boxes, 7) }
    }

    def 'heights are merged, too'() {
        given:
        def boxes = [BoundingBox.of(5, 50, 10, 6, 51, 20, OgcCrs.CRS84h), BoundingBox.of(6, 50, 0, 7, 51, 15, OgcCrs.CRS84h)]

        expect:
        ExtentClusters.of(boxes, 10) == [BoundingBox.of(5, 50, 0, 7, 51, 20, OgcCrs.CRS84h)]
    }

    def 'boxes in different CRS and a maximum of less than 1 are rejected'() {
        when:
        ExtentClusters.of(boxes, max)

        then:
        thrown(IllegalArgumentException)

        where:
        boxes                                                         | max
        [box(1, 2, 3, 4), BoundingBox.of(1, 2, 3, 4, OgcCrs.CRS84)] | 10
        [box(1, 2, 3, 4)]                                             | 0
    }
}
