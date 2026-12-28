/*
 * Copyright 2026 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.tiles3d.domain.spec

import com.fasterxml.jackson.annotation.JsonInclude
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.datatype.guava.GuavaModule
import com.fasterxml.jackson.datatype.jdk8.Jdk8Module
import com.google.common.hash.Hashing
import spock.lang.Shared
import spock.lang.Specification

class BufferSpec extends Specification {

    @Shared
    ObjectMapper mapper = new ObjectMapper()
            .registerModule(new Jdk8Module())
            .registerModule(new GuavaModule())
            .setSerializationInclusion(JsonInclude.Include.NON_EMPTY)

    static final Map<String, Object> EXTENSIONS = [EXT_test: [mode: "ATTRIBUTES", count: 5]]

    def "extensions of buffers and buffer views are written and read"() {
        when:
        def json = mapper.writeValueAsString(object)

        then:
        mapper.readTree(json).at("/extensions/EXT_test/count").asInt() == 5
        mapper.readValue(json, type) == object

        where:
        type       | object
        Buffer     | ImmutableBuffer.builder().byteLength(8).extensions(EXTENSIONS).build()
        BufferView | ImmutableBufferView.builder().buffer(0).byteOffset(0).byteLength(8).extensions(EXTENSIONS).build()
    }

    def "extensions are omitted, if there are none"() {
        expect:
        mapper.writeValueAsString(ImmutableBuffer.builder().byteLength(8).build()) == '{"byteLength":8}'
    }

    def "extensions are part of the hash"() {
        given:
        def view = ImmutableBufferView.builder().buffer(0).byteOffset(0).byteLength(8)
        def plain = view.build()
        def extended = view.extensions(EXTENSIONS).build()

        expect:
        Hashing.sha256().hashObject(plain, BufferView.FUNNEL) != Hashing.sha256().hashObject(extended, BufferView.FUNNEL)
    }
}
