/*
 * Copyright 2026 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.cql.app

import de.ii.xtraplatform.cql.domain.And
import de.ii.xtraplatform.cql.domain.Cql
import de.ii.xtraplatform.cql.domain.Cql2Expression
import de.ii.xtraplatform.cql.domain.CqlVisitorCopy
import de.ii.xtraplatform.cql.domain.Eq
import de.ii.xtraplatform.cql.domain.ImmutableInResultSetByGeometry
import de.ii.xtraplatform.cql.domain.InResultSetByGeometry
import de.ii.xtraplatform.cql.domain.Not
import de.ii.xtraplatform.cql.domain.Property
import de.ii.xtraplatform.cql.domain.ScalarLiteral
import org.skyscreamer.jsonassert.JSONAssert
import spock.lang.Shared
import spock.lang.Specification

class InResultSetByGeometrySpec extends Specification {

    @Shared
    Cql cql

    def setupSpec() {
        cql = new CqlImpl()
    }

    def 'cql2-json round-trip with options'() {

        given:
        String cqlJson = """
            {
                "op": "inResultSetByGeometry",
                "args": [ { "property": "position" }, "fs", { "tolerance": 0.02, "geometry": "flaeche" } ]
            }
        """

        when: 'reading json'
        Cql2Expression actual = cql.read(cqlJson, Cql.Format.JSON)

        then:
        actual == InResultSetByGeometry.of(Property.of("position"), "fs", 0.02, Optional.of("flaeche"))
        ((InResultSetByGeometry) actual).getSetName() == "fs"
        ((InResultSetByGeometry) actual).getProperty() == Property.of("position")
        ((InResultSetByGeometry) actual).getTolerance() == 0.02d
        ((InResultSetByGeometry) actual).getProducerGeometry() == Optional.of("flaeche")

        when: 'writing json'
        String actual2 = cql.write(actual, Cql.Format.JSON)

        then:
        JSONAssert.assertEquals(cqlJson, actual2, true)
    }

    def 'without options, the tolerance is 0 and the producer geometry is the primary geometry'() {

        given:
        String cqlJson = """
            { "op": "inResultSetByGeometry", "args": [ { "property": "position" }, "fs" ] }
        """

        when:
        Cql2Expression actual = cql.read(cqlJson, Cql.Format.JSON)

        then:
        actual == InResultSetByGeometry.of("position", "fs")
        ((InResultSetByGeometry) actual).getTolerance() == 0.0d
        ((InResultSetByGeometry) actual).getProducerGeometry().isEmpty()

        and: 'the default options are not written'
        JSONAssert.assertEquals(cqlJson, cql.write(actual, Cql.Format.JSON), true)
    }

    def 'an empty options object is the same as no options'() {

        expect:
        cql.read("""{ "op": "inResultSetByGeometry", "args": [ { "property": "position" }, "fs", {} ] }""",
                Cql.Format.JSON) == InResultSetByGeometry.of("position", "fs")
    }

    def 'cql2-json in a negated conjunction'() {

        given:
        String cqlJson = """
            {
                "op": "and",
                "args": [
                    { "op": "not", "args": [ { "op": "inResultSetByGeometry", "args": [ { "property": "position" }, "fs", { "tolerance": 0.5 } ] } ] },
                    { "op": "=", "args": [ { "property": "bez" }, "foo" ] }
                ]
            }
        """

        when:
        Cql2Expression actual = cql.read(cqlJson, Cql.Format.JSON)

        then:
        actual == And.of(
                Not.of(InResultSetByGeometry.of(Property.of("position"), "fs", 0.5, Optional.empty())),
                Eq.of(Property.of("bez"), ScalarLiteral.of("foo")))
    }

    def 'there is no cql2-text encoding'() {

        when:
        cql.write(InResultSetByGeometry.of("position", "fs"), Cql.Format.TEXT)

        then:
        thrown IllegalArgumentException
    }

    def 'resolved and materialized context is not part of the json encoding, but survives a copy'() {

        given:
        InResultSetByGeometry plain = InResultSetByGeometry.of(Property.of("position"), "fs", 0.02, Optional.empty())
        InResultSetByGeometry resolved = new ImmutableInResultSetByGeometry.Builder()
                .from(plain)
                .args(plain.getArgs())
                .producerType("flurstueck")
                .producerFilter(Eq.of(Property.of("bez"), ScalarLiteral.of("foo")))
                .materializedValues(["a", "b"])
                .materializedExtent([1.0d, 2.0d, 3.0d, 4.0d])
                .materializedGeometryTable("_rs_geo_1")
                .build()

        when:
        String json = cql.write(resolved, Cql.Format.JSON)

        then:
        JSONAssert.assertEquals(cql.write(plain, Cql.Format.JSON), json, true)

        when:
        def copy = resolved.accept(new CqlVisitorCopy())

        then:
        copy == resolved
    }

    def 'invalid arguments are rejected'() {

        when: 'the first argument is not a property'
        cql.read("""{ "op": "inResultSetByGeometry", "args": [ "position", "fs" ] }""", Cql.Format.JSON)

        then:
        thrown Exception

        when: 'the result set is not a string'
        cql.read("""{ "op": "inResultSetByGeometry", "args": [ { "property": "position" }, 5 ] }""", Cql.Format.JSON)

        then:
        thrown Exception

        when: 'the options are not an object'
        cql.read("""{ "op": "inResultSetByGeometry", "args": [ { "property": "position" }, "fs", 0.02 ] }""", Cql.Format.JSON)

        then:
        thrown Exception

        when: 'the tolerance is negative'
        cql.read("""{ "op": "inResultSetByGeometry", "args": [ { "property": "position" }, "fs", { "tolerance": -1 } ] }""", Cql.Format.JSON)

        then:
        thrown Exception

        when: 'the tolerance is not a number'
        cql.read("""{ "op": "inResultSetByGeometry", "args": [ { "property": "position" }, "fs", { "tolerance": "0.02" } ] }""", Cql.Format.JSON)

        then:
        thrown Exception

        when: 'an option is unknown'
        cql.read("""{ "op": "inResultSetByGeometry", "args": [ { "property": "position" }, "fs", { "rule": "interior" } ] }""", Cql.Format.JSON)

        then:
        thrown Exception

        when: 'there are too many arguments'
        cql.read("""{ "op": "inResultSetByGeometry", "args": [ { "property": "position" }, "fs", {}, {} ] }""", Cql.Format.JSON)

        then:
        thrown Exception
    }
}
