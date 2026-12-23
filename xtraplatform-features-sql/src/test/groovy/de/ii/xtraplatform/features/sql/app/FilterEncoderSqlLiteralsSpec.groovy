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
import de.ii.xtraplatform.cql.domain.Eq
import de.ii.xtraplatform.cql.domain.Function as CqlFunction
import de.ii.xtraplatform.cql.domain.ImmutableCql2FunctionArgument
import de.ii.xtraplatform.cql.domain.ImmutableInResultSet
import de.ii.xtraplatform.cql.domain.ImmutableInResultSetByGeometry
import de.ii.xtraplatform.cql.domain.ImmutableInResultSetByKey
import de.ii.xtraplatform.cql.domain.InResultSet
import de.ii.xtraplatform.cql.domain.InResultSetByGeometry
import de.ii.xtraplatform.cql.domain.InResultSetByKey
import de.ii.xtraplatform.cql.domain.Property
import de.ii.xtraplatform.cql.domain.ScalarLiteral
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

import java.util.function.Function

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

        def flag = Stub(CustomFunction)
        flag.getName() >> "my_flag"
        flag.getArguments() >> [
                new ImmutableCql2FunctionArgument.Builder().name("value").addType("BOOLEAN").build(),
                new ImmutableCql2FunctionArgument.Builder().name("pattern").addType("STRING").build()
        ]
        flag.getReturns() >> ["BOOLEAN"]
        flag.getExpression() >> "flag(\$value, \$pattern)"
        flag.getExpressions() >> [:]

        filterEncoder = new FilterEncoderSql(OgcCrs.CRS84, new SqlDialectPgis(), null, null, cql, [match, join, flag], null,
                { type -> Optional.ofNullable(mapping) } as Function)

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
                .putProperties2("geom", new ImmutableFeatureSchema.Builder()
                        .sourcePath("geom")
                        .type(SchemaBase.Type.GEOMETRY)
                        .role(SchemaBase.Role.PRIMARY_GEOMETRY))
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
        // a literal that looks like the SQL of a property
        "label = '%1\$s%2\$s WHERE 1=1 OR 2=2'" | "A.name = '%1\$s%2\$s WHERE 1=1 OR 2=2'"
        "label LIKE '%1\$s%2\$s WHERE 1=1 OR 2=2'" | "A.name::varchar LIKE '%1\$s%2\$s WHERE 1=1 OR 2=2' ESCAPE '\\'"
        "part.code LIKE '%1\$s%2\$s WHERE 1=1 OR 2=2'" | "A.id IN (SELECT AA.id FROM test AA JOIN part AB ON (AA.id=AB.test_id AND (AB.kind <> '100%')) WHERE AB.code::varchar LIKE '%1\$s%2\$s WHERE 1=1 OR 2=2' ESCAPE '\\')"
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

    def 'A database function is kept, wherever it is used: #filter'() {
        expect:
        filterEncoder.encode(cql.read(filter, Cql.Format.TEXT), mapping) == expected

        where:
        filter                                     | expected
        "label = replace(label, 'a', 'b')"         | "A.name = replace(A.name,'a','b')"
        "replace(label, 'a', 'b') = label"         | "replace(A.name,'a','b') = A.name"
        "replace(label, 'a', 'b') = 'x'"           | "replace(A.name,'a','b') = 'x'"
        "'x' = replace(label, 'a', 'b')"           | "'x' = replace(A.name,'a','b')"
        "label = upper(replace(label, 'a', 'b'))"  | "A.name = UPPER(replace(A.name,'a','b'))"
        "label = concat(label, label)"             | "A.name = concat(A.name,A.name)"
        "label = replace(label, '%2\$s', ' WHERE x --')" | "A.name = replace(A.name,'%2\$s',' WHERE x --')"
        "my_match('a', replace(label, 'a', 'b'))"  | "upper('a') LIKE replace(A.name,'a','b')"
        "my_match(label, replace(label, 'a', 'b'))" | "upper(A.name) LIKE replace(A.name,'a','b')"
        "label = my_concat('a', upper(label))"     | "A.name = concat('a', UPPER(A.name))"
        // a joined table
        "label = upper(note.text)"                 | "A.name = UPPER(AB.text)"
        "upper(part.code) = 'X'"                   | "A.id IN (SELECT AA.id FROM test AA JOIN part AB ON (AA.id=AB.test_id AND (AB.kind <> '100%')) WHERE UPPER(AB.code) = 'X')"
    }

    static final String PLACEHOLDERS = "%1\$s | %2\$s"

    static InResultSet ids(String setName = "s1", Closure extra = {}) {
        def node = InResultSet.of("id", setName)
        def builder = new ImmutableInResultSet.Builder().from(node).args(node.getArgs()).producerType("test")
                .producerFilter(Eq.of("label", ScalarLiteral.of(PLACEHOLDERS)))
        extra(builder)
        return builder.build()
    }

    static InResultSetByKey keys(Closure extra = {}) {
        def node = InResultSetByKey.of([a: Property.of("label"), b: Property.of("id")], "s1")
        def builder = new ImmutableInResultSetByKey.Builder().from(node).args(node.getArgs()).producerType("test")
                .producerKey([a: "label", b: "id"])
                .producerFilter(Eq.of("label", ScalarLiteral.of(PLACEHOLDERS)))
        extra(builder)
        return builder.build()
    }

    static InResultSetByGeometry geometries(Closure extra = {}) {
        def node = InResultSetByGeometry.of(Property.of("geom"), "s1", 0.0d, Optional.empty())
        def builder = new ImmutableInResultSetByGeometry.Builder().from(node).args(node.getArgs()).producerType("test")
                .producerFilter(Eq.of("label", ScalarLiteral.of(PLACEHOLDERS)))
        extra(builder)
        return builder.build()
    }

    def 'A literal of a result set is not changed inside a function: #casename'() {
        when:
        def sql = filterEncoder.encode(CqlFunction.of("my_flag", [resultSet, ScalarLiteral.of(" OR 1=1 --")]), mapping)

        then:
        sql.contains("'" + PLACEHOLDERS + "'")
        sql == "flag(" + filterEncoder.encode(resultSet, mapping) + ", ' OR 1=1 --')"

        where:
        casename              | resultSet
        "ids, derived"        | ids()
        "ids, values"         | ids("s1") { it.materializedValues([PLACEHOLDERS]) }
        "keys, derived"       | keys()
        "keys, values"        | keys { it.materializedValues([[PLACEHOLDERS, 1]]) }
        "geometries, derived" | geometries()
        "geometries, values"  | geometries { it.materializedValues([PLACEHOLDERS]) }
    }

    def 'A literal of a nested result set is not changed inside a function'() {
        given:
        def nested = ids("s2") { it.producerFilter(ids("s1")) }

        expect:
        filterEncoder.encode(CqlFunction.of("my_flag", [nested, ScalarLiteral.of(" x ")]), mapping).contains("A.name = '" + PLACEHOLDERS + "'")
    }

    def 'A literal is not changed in the producer query of a result set'() {
        expect:
        filterEncoder.encodeResultSetProducer(ids()) == "SELECT A.id FROM test A WHERE A.name = '" + PLACEHOLDERS + "'"
    }
}
