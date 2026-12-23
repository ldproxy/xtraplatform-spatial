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
import de.ii.xtraplatform.cql.domain.CustomFunction
import de.ii.xtraplatform.cql.domain.ImmutableCql2FunctionArgument
import de.ii.xtraplatform.crs.domain.OgcCrs
import de.ii.xtraplatform.features.domain.FeatureSchema
import de.ii.xtraplatform.features.domain.ImmutableFeatureSchema
import de.ii.xtraplatform.features.domain.MappingRulesDeriver
import de.ii.xtraplatform.features.domain.SchemaBase
import de.ii.xtraplatform.features.sql.domain.ImmutableQueryGeneratorSettings
import de.ii.xtraplatform.features.sql.domain.ImmutableSqlPathDefaults
import de.ii.xtraplatform.features.sql.domain.SqlDialectPgis
import de.ii.xtraplatform.features.sql.domain.SqlPathParser
import de.ii.xtraplatform.features.sql.domain.SqlQueryMapping
import spock.lang.Shared
import spock.lang.Specification

/**
 * The value of a literal is always part of the SQL as it is in the filter. In particular, it is
 * never read as one of the placeholders that are used to assemble the SQL expression.
 */
class FilterEncoderSqlLiteralsSpec extends Specification {

    @Shared
    Cql cql

    @Shared
    FilterEncoderSql filterEncoder

    @Shared
    SqlQueryMapping mapping

    def setupSpec() {
        cql = new CqlImpl()

        def match = Stub(CustomFunction)
        match.getName() >> "my_match"
        match.getArguments() >> [
                new ImmutableCql2FunctionArgument.Builder().name("value").addType("STRING").build(),
                new ImmutableCql2FunctionArgument.Builder().name("pattern").addType("STRING").build()
        ]
        match.getReturns() >> ["BOOLEAN"]
        match.getExpression() >> "upper(\$value) LIKE \$pattern"
        match.getExpressions() >> [:]

        def join = Stub(CustomFunction)
        join.getName() >> "my_concat"
        join.getArguments() >> match.getArguments()
        join.getReturns() >> ["STRING"]
        join.getExpression() >> "concat(\$value, \$pattern)"
        join.getExpressions() >> [:]

        filterEncoder = new FilterEncoderSql(OgcCrs.CRS84, new SqlDialectPgis(), null, null, cql, [match, join], null)

        def defaults = new ImmutableSqlPathDefaults.Builder().primaryKey("id").sortKey("id").build()
        def mappingDeriver = new SqlMappingDeriver(new SqlPathParser(defaults, cql, Map.of()), new ImmutableQueryGeneratorSettings.Builder().build())
        mapping = mappingDeriver.derive(schema().accept(new MappingRulesDeriver()), schema()).get(0)
    }

    static FeatureSchema schema() {
        return new ImmutableFeatureSchema.Builder()
                .name("test")
                .sourcePath("/test")
                .type(SchemaBase.Type.OBJECT)
                .putProperties2("id", new ImmutableFeatureSchema.Builder()
                        .sourcePath("id")
                        .type(SchemaBase.Type.INTEGER)
                        .role(SchemaBase.Role.ID))
                .putProperties2("label", new ImmutableFeatureSchema.Builder()
                        .sourcePath("name")
                        .type(SchemaBase.Type.STRING))
                .putProperties2("part", new ImmutableFeatureSchema.Builder()
                        .sourcePath("[id=test_id]part{filter=kind<>'100%'}")
                        .type(SchemaBase.Type.OBJECT_ARRAY)
                        .putProperties2("code", new ImmutableFeatureSchema.Builder()
                                .sourcePath("code")
                                .type(SchemaBase.Type.STRING)))
                .putProperties2("note", new ImmutableFeatureSchema.Builder()
                        .sourcePath("[id=test_id]note{filter=kind<>' WHERE x --'}")
                        .type(SchemaBase.Type.OBJECT_ARRAY)
                        .putProperties2("text", new ImmutableFeatureSchema.Builder()
                                .sourcePath("text")
                                .type(SchemaBase.Type.STRING)))
                .build()
    }

    def 'A literal is not changed when the SQL is assembled: #filter'() {
        expect:
        filterEncoder.encode(cql.read(filter, Cql.Format.TEXT), mapping) == expected

        where:
        filter                          | expected
        // two literals
        "'%2\$s' = ' x '"               | "'%2\$s' = ' x '"
        "'%s%s' = ' x '"                | "'%s%s' = ' x '"
        "'%2\$S' = ' x '"               | "'%2\$S' = ' x '"
        "'%1\$s%2\$s' = ' x '"          | "'%1\$s%2\$s' = ' x '"
        "' x ' = '%2\$s'"               | "' x ' = '%2\$s'"
        "'100%' = '100%'"               | "'100%' = '100%'"
        "CASEI('%2\$S') = CASEI(' X ')" | "'%2\$s' = ' x '"
        "NOT ('%2\$s' = ' x ')"         | "'%2\$s' <> ' x '"
        // a literal and a property
        "label = '%2\$s'"               | "A.name = '%2\$s'"
        "'%1\$s%2\$s' = label"          | "'%1\$s%2\$s' = A.name"
        "'100%' = label"                | "'100%' = A.name"
        "label IN ('%2\$s', '100%')"    | "A.name IN ('%2\$s','100%')"
        // a literal in the filter of a source path
        "part.code = ' x '"             | "A.id IN (SELECT AA.id FROM test AA JOIN part AB ON (AA.id=AB.test_id AND (AB.kind <> '100%')) WHERE AB.code = ' x ')"
        // arguments of a function
        "my_match(label, '%2\$s')"      | "upper(A.name) LIKE '%2\$s'"
        "my_match('%2\$s', ' x ')"      | "upper('%2\$s') LIKE ' x '"
        "my_match('\$pattern', ' x ')"  | "upper('\$pattern') LIKE ' x '"
        "my_match('\$arg2', ' x ')"     | "upper('\$arg2') LIKE ' x '"
        "my_match('__ARG__', label)"    | "upper('__ARG__') LIKE A.name"
        // a literal with a keyword that is part of the SQL around a property
        "label = note.text"             | "A.name = AB.text"
        "label = my_concat('a', note.text)" | "A.name = concat('a', AB.text)"
        "label = my_concat(label, ' WHERE x --')" | "A.name = concat(A.name, ' WHERE x --')"
        "label = my_concat('a', my_concat(label, ' WHERE x --'))" | "A.name = concat('a', concat(A.name, ' WHERE x --'))"
        "label BETWEEN note.text AND 5" | "A.name BETWEEN AB.text AND 5"
    }
}
