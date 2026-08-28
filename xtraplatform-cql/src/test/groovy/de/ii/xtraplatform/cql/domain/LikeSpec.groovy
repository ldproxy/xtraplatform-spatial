/*
 * Copyright 2026 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.cql.domain

import spock.lang.Specification

class LikeSpec extends Specification {

    // a single backslash, spelled out to keep the expectations below readable
    static final String BS = "\\"

    def 'escapePattern(): a value without special characters is unchanged'() {
        expect:
        Like.escapePattern("DEXX123456789012") == "DEXX123456789012"
    }

    def 'escapePattern(): the wildcards and the escape character are escaped'() {
        expect:
        Like.escapePattern(value) == pattern

        where:
        value          || pattern
        "50%"          || "50" + BS + "%"
        "a_b"          || "a" + BS + "_b"
        "a" + BS + "b" || "a" + BS + BS + "b"
        "a*b"          || "a*b"
    }

    def 'escapePattern(): the escape character is escaped before the wildcards'() {
        given:
        // the backslash that the value already contains must not combine with the percent sign
        // that follows it into an escaped percent sign
        def value = "a" + BS + "%b"

        when:
        def pattern = Like.escapePattern(value)

        then:
        pattern == "a" + BS + BS + BS + "%b"
    }
}
