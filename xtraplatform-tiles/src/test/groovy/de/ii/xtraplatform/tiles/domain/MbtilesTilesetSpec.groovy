/*
 * Copyright 2026 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.tiles.domain

import de.ii.xtraplatform.tiles.app.SqlHelper
import spock.lang.Specification
import spock.lang.TempDir

import java.nio.file.Path

class MbtilesTilesetSpec extends Specification {

    @TempDir
    Path dir

    def "the zoom levels of a vector layer are read from the metadata"() {
        given:
        def file = dir.resolve("roads.mbtiles")
        SqlHelper.getConnection(file, false).withCloseable { connection ->
            SqlHelper.execute(connection, "CREATE TABLE metadata (name text, value text)")
            SqlHelper.addMetadata(connection, "name", "roads")
            SqlHelper.addMetadata(connection, "format", "pbf")
            SqlHelper.addMetadata(connection, "json",
                    '{"vector_layers":[{"id":"roads","fields":{},"minzoom":5,"maxzoom":15}]}')
        }

        when:
        def layer = new MbtilesTileset(file, false).getMetadata().getVectorLayers().first()

        then:
        layer.getMinzoom().get() == 5.0d
        layer.getMaxzoom().get() == 15.0d
    }
}
