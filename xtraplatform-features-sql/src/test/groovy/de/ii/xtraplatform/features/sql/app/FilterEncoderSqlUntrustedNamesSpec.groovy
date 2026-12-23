/*
 * Copyright 2026 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.features.sql.app

import de.ii.xtraplatform.cql.app.CqlImpl
import de.ii.xtraplatform.cql.domain.Cql
import de.ii.xtraplatform.crs.domain.OgcCrs
import de.ii.xtraplatform.features.sql.domain.SqlDialectPgis
import spock.lang.Shared
import spock.lang.Specification

/**
 * Names in a filter become part of the SQL. The encoder does not rely on the caller to have checked
 * them.
 */
class FilterEncoderSqlUntrustedNamesSpec extends Specification {

    @Shared
    Cql cql = new CqlImpl()

    @Shared
    FilterEncoderSql filterEncoder = new FilterEncoderSql(OgcCrs.CRS84, new SqlDialectPgis(), null, null, cql, null)

    @Shared
    def mapping = FeatureIdLiteralsSpec.mapping(de.ii.xtraplatform.features.domain.SchemaBase.Type.STRING)

    def 'an unsafe name is rejected: #filter'() {
        when:
        filterEncoder.encode(cql.read(filter, Cql.Format.JSON, OgcCrs.CRS84, true), mapping)

        then:
        IllegalArgumentException e = thrown()
        e.message.startsWith(message)

        where:
        filter                                                                                     || message
        '{"op":"=","args":[{"property":"x) OR 1=1 --"},"a"]}'                                      || "Filter is invalid. Unknown property: "
        '{"op":"=","args":[{"casei":{"property":"x) OR 1=1 --"}},"a"]}'                            || "Filter is invalid. Unknown property: "
        '{"op":"isNull","args":[{"property":"a-b"}]}'                                              || "Filter is invalid. Unknown property: "
        '{"op":"=","args":[{"function":{"name":"1=1 OR f","args":[]}},"a"]}'                       || "Filter is invalid. Unknown function: "
        '{"op":"in","args":[{"property":"label"},[{"function":{"name":"f(1) OR f","args":[1]}}]]}' || "Filter is invalid. Unknown function: "
        '{"op":"=","args":[{"function":{"name":"$$","args":["x $$ IS NULL OR 1=1 --"]}},"a"]}'     || "Filter is invalid. Unknown function: "
        '{"op":"=","args":[{"function":{"name":"$a$","args":["x $a$ IS NULL OR 1=1 --"]}},"a"]}'   || "Filter is invalid. Unknown function: "
        '{"op":"=","args":[{"function":{"name":"f.$$","args":["x $$ IS NULL OR 1=1 --"]}},"a"]}'   || "Filter is invalid. Unknown function: "
        '{"op":"=","args":[{"function":{"name":"1f","args":[]}},"a"]}'                             || "Filter is invalid. Unknown function: "
        '{"op":"=","args":[{"property":"$$"},"x $$ OR 1=1 --"]}'                                   || "Filter is invalid. Unknown property: "
        '{"op":"=","args":[{"property":"a:$$"},"x $$ OR 1=1 --"]}'                                 || "Filter is invalid. Unknown property: "
        '{"op":"=","args":[{"property":"secret::int"},1]}'                                         || "Filter is invalid. Unknown property: "
        '{"op":"=","args":[{"property":"label"},{"$parameter":{"1 OR 1=1":{"type":"string"}}}]}'   || "Filter is invalid. Unbound parameter: "
    }

    def 'a column that is not in the mapping can still be used: #name'() {
        expect:
        filterEncoder.encode(cql.read('{"op":"=","args":[{"property":"' + name + '"},"a"]}', Cql.Format.JSON), mapping) == "A." + name + " = 'a'"

        where:
        name << ["other_column", "straße", "gkz__lan", "_id", 'col$1', "ns:name"]
    }

    def 'a function that is not a custom function is passed on: #name'() {
        expect:
        filterEncoder.encode(cql.read('{"op":"=","args":[{"function":{"name":"' + name + '","args":["x"]}},"a"]}', Cql.Format.JSON, OgcCrs.CRS84, true), mapping) == name + "('x') = 'a'"

        where:
        name << ["year", "_f", "my_schema.f1", 'f$1']
    }
}
