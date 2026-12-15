/*
 * Copyright 2022 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.features.sql.app

import com.google.common.collect.ImmutableList
import de.ii.xtraplatform.base.domain.resiliency.VolatileRegistry
import de.ii.xtraplatform.cql.domain.CustomFunction
import de.ii.xtraplatform.cql.domain.Cql2FunctionArgument
import de.ii.xtraplatform.cql.domain.ImmutableCql2FunctionArgument
import de.ii.xtraplatform.cql.domain.Eq
import de.ii.xtraplatform.cql.domain.Gt
import de.ii.xtraplatform.cql.domain.Function
import de.ii.xtraplatform.cql.domain.Property
import de.ii.xtraplatform.blobs.domain.ResourceStore
import de.ii.xtraplatform.cql.app.CqlFilterExamples
import de.ii.xtraplatform.cql.app.CqlImpl
import de.ii.xtraplatform.cql.domain.ScalarLiteral
import de.ii.xtraplatform.cql.domain.In
import de.ii.xtraplatform.cql.domain.IsNull
import de.ii.xtraplatform.cql.domain.Not
import de.ii.xtraplatform.cql.domain.AContainedBy
import de.ii.xtraplatform.cql.domain.AContains
import de.ii.xtraplatform.cql.domain.AEquals
import de.ii.xtraplatform.cql.domain.AOverlaps
import de.ii.xtraplatform.cql.domain.ArrayLiteral
import de.ii.xtraplatform.crs.domain.CrsTransformerFactory
import de.ii.xtraplatform.crs.domain.BoundingBox
import de.ii.xtraplatform.crs.domain.OgcCrs
import de.ii.xtraplatform.features.domain.ExtentFilters
import de.ii.xtraplatform.features.domain.FeatureSchema
import de.ii.xtraplatform.features.domain.ImmutableFeatureSchema
import de.ii.xtraplatform.features.domain.SchemaBase
import de.ii.xtraplatform.crs.infra.CrsTransformerFactoryProj
import de.ii.xtraplatform.features.sql.domain.SqlDialectGpkg
import de.ii.xtraplatform.features.sql.domain.SqlDialectPgis
import de.ii.xtraplatform.proj.domain.ProjLoaderImpl
import spock.lang.Shared
import spock.lang.Specification

import java.nio.file.Path
import java.time.Instant
import java.util.concurrent.CompletableFuture

class FilterEncoderSqlSpec extends Specification {

    @Shared
    FilterEncoderSql filterEncoder

    @Shared
    FilterEncoderSql filterEncoder2

    @Shared
    FilterEncoderSql filterEncoderCustom

    @Shared
    FilterEncoderSql filterEncoderCustomBoolean

    @Shared
    FilterEncoderSql filterEncoderCustomGeometry

    @Shared
    FilterEncoderSql filterEncoderCustomConcatPgis

    @Shared
    FilterEncoderSql filterEncoderCustomConcatGpkg

    @Shared
    FilterEncoderSql filterEncoderCustomPgisOnlyOnGpkg

    def setupSpec() {

        filterEncoder = new FilterEncoderSql(OgcCrs.CRS84, new SqlDialectPgis(), null, null, new CqlImpl(), null)
        ResourceStore resourceStore = Stub()
        VolatileRegistry volatileRegistry = Stub()
        volatileRegistry.onAvailable(*_) >> CompletableFuture.completedFuture(null)
        CrsTransformerFactoryProj transformerFactory = new CrsTransformerFactoryProj(new ProjLoaderImpl(Path.of(System.getProperty("java.io.tmpdir"), "proj", "data")), resourceStore, volatileRegistry)
        transformerFactory.onStart(false).toCompletableFuture().join()
        filterEncoder2 = new FilterEncoderSql(OgcCrs.CRS84, new SqlDialectPgis(), (CrsTransformerFactory) transformerFactory, null, new CqlImpl(), null)
        def customFunction = Stub(CustomFunction)
        customFunction.getName() >> "my_concat"
        customFunction.getArguments() >> [
                new ImmutableCql2FunctionArgument.Builder().addType("string").build(),
                new ImmutableCql2FunctionArgument.Builder().addType("string").build()
        ]
        customFunction.getReturns() >> ["string"]
        customFunction.getExpression() >> "concat(\$arg1, '-', \$arg2)"
        customFunction.getExpressions() >> [:]
        filterEncoderCustom = new FilterEncoderSql(
                OgcCrs.CRS84,
                new SqlDialectPgis(),
                null,
                null,
                new CqlImpl(),
                [customFunction],
                null)

        def booleanFunction = Stub(CustomFunction)
        booleanFunction.getName() >> "my_upper_match"
        booleanFunction.getArguments() >> [
                new ImmutableCql2FunctionArgument.Builder().addType("STRING").build(),
                new ImmutableCql2FunctionArgument.Builder().addType("STRING").build()
        ]
        booleanFunction.getReturns() >> ["BOOLEAN"]
        booleanFunction.getExpression() >> "UPPER(\$arg1) LIKE UPPER(\$arg2)"
        booleanFunction.getExpressions() >> [:]
        filterEncoderCustomBoolean = new FilterEncoderSql(
                OgcCrs.CRS84,
                new SqlDialectPgis(),
                null,
                null,
                new CqlImpl(),
                [booleanFunction],
                null)

        def geometryFunction = Stub(CustomFunction)
        geometryFunction.getName() >> "ist_in_bereich"
        geometryFunction.getArguments() >> [
                new ImmutableCql2FunctionArgument.Builder().addType("GEOMETRY").build(),
                new ImmutableCql2FunctionArgument.Builder().addType("STRING").build()
        ]
        geometryFunction.getReturns() >> ["BOOLEAN"]
        geometryFunction.getExpression() >> "ST_Intersects(\$arg1, (SELECT geometrie FROM bereiche WHERE name=\$arg2))"
        geometryFunction.getExpressions() >> [:]
        filterEncoderCustomGeometry = new FilterEncoderSql(
                OgcCrs.CRS84,
                new SqlDialectPgis(),
                null,
                null,
                new CqlImpl(),
                [geometryFunction],
                null)

        def concatDialectFunction = Stub(CustomFunction)
        concatDialectFunction.getName() >> "my_concat"
        concatDialectFunction.getArguments() >> [
                new ImmutableCql2FunctionArgument.Builder().addType("STRING").build(),
                new ImmutableCql2FunctionArgument.Builder().addType("STRING").build()
        ]
        concatDialectFunction.getReturns() >> ["STRING"]
        concatDialectFunction.getExpression() >> null
        concatDialectFunction.getExpressions() >> ["SQL/GPKG": "concat(\$arg1, ' (', \$arg2, ')')", "SQL/PGIS": "\$arg1 || ' (' || \$arg2 || ')'"]
        filterEncoderCustomConcatPgis = new FilterEncoderSql(
                OgcCrs.CRS84,
                new SqlDialectPgis(),
                null,
                null,
                new CqlImpl(),
                [concatDialectFunction],
                null)
        filterEncoderCustomConcatGpkg = new FilterEncoderSql(
                OgcCrs.CRS84,
                new SqlDialectGpkg(),
                null,
                null,
                new CqlImpl(),
                [concatDialectFunction],
                null)

        def pgisOnlyFunction = Stub(CustomFunction)
        pgisOnlyFunction.getName() >> "my_pgis_only"
        pgisOnlyFunction.getArguments() >> [
                new ImmutableCql2FunctionArgument.Builder().addType("STRING").build()
        ]
        pgisOnlyFunction.getReturns() >> ["STRING"]
        pgisOnlyFunction.getExpression() >> null
        pgisOnlyFunction.getExpressions() >> ["SQL/PGIS": "UPPER(\$arg1)"]
        filterEncoderCustomPgisOnlyOnGpkg = new FilterEncoderSql(
                OgcCrs.CRS84,
                new SqlDialectGpkg(),
                null,
                null,
                new CqlImpl(),
                [pgisOnlyFunction],
                null)
    }

    def 'custom function dialect-specific expression: SQL/PGIS'() {

        given:
        def instanceContainer = QuerySchemaFixtures.SIMPLE_DATE
        def filter = Eq.of(
                [
                        Function.of("my_concat", [Property.of("name"), Property.of("created")]),
                        ScalarLiteral.of("Kupp (Serrig)")
                ])

        when:
        String expected = "A.name || ' (' || A.created || ')' = 'Kupp (Serrig)'"

        String actual = filterEncoderCustomConcatPgis.encode(filter, instanceContainer)

        then:
        actual == expected

    }

    def 'custom function dialect-specific expression: SQL/GPKG'() {

        given:
        def instanceContainer = QuerySchemaFixtures.SIMPLE_DATE
        def filter = Eq.of(
                [
                        Function.of("my_concat", [Property.of("name"), Property.of("created")]),
                        ScalarLiteral.of("Kupp (Serrig)")
                ])

        when:
        String expected = "concat(A.name, ' (', A.created, ')') = 'Kupp (Serrig)'"

        String actual = filterEncoderCustomConcatGpkg.encode(filter, instanceContainer)

        then:
        actual == expected

    }

    def 'custom function without expression for current dialect throws clear error'() {

        given:
        def instanceContainer = QuerySchemaFixtures.SIMPLE_DATE
        def filter = Eq.of(
                [
                        Function.of("my_pgis_only", [Property.of("name")]),
                        ScalarLiteral.of("KUPP")
                ])

        when:
        filterEncoderCustomPgisOnlyOnGpkg.encode(filter, instanceContainer)

        then:
        def e = thrown(IllegalArgumentException)
        e.message == "Custom function 'my_pgis_only' has no expression for dialect 'SQL/GPKG'"

    }

    def 'custom function template with property and literal'() {

        given:
        def instanceContainer = QuerySchemaFixtures.SIMPLE_DATE
        def filter = Eq.of(
                [
                        Function.of("my_concat", [Property.of("name"), ScalarLiteral.of("x")]),
                        ScalarLiteral.of("foo-x")
                ])

        when:
        String expected = "concat(A.name, '-', 'x') = 'foo-x'"

        String actual = filterEncoderCustom.encode(filter, instanceContainer)

        then:

        actual == expected

    }

    def 'custom boolean function with two string properties'() {

        given:
        def instanceContainer = QuerySchemaFixtures.SIMPLE_DATE
        def filter = Function.of("my_upper_match", [Property.of("name"), ScalarLiteral.of("kupp%")])

        when:
        String expected = "UPPER(A.name) LIKE UPPER('kupp%')"

        String actual = filterEncoderCustomBoolean.encode(filter, instanceContainer)

        then:
        actual == expected

    }

    def 'custom boolean geometry function (IST_IN_BEREICH pattern)'() {

        given:
        def instanceContainer = QuerySchemaFixtures.SIMPLE_GEOMETRY
        def filter = Function.of("ist_in_bereich", [Property.of("location"), ScalarLiteral.of("Bereich Saar")])

        when:
        String expected = "ST_Intersects(A.location, (SELECT geometrie FROM bereiche WHERE name='Bereich Saar'))"

        String actual = filterEncoderCustomGeometry.encode(filter, instanceContainer)

        then:
        actual == expected

    }

    def 'spatial operation, bbox, no join'() {

        given:
        def instanceContainer = QuerySchemaFixtures.SIMPLE_GEOMETRY
        def filter = CqlFilterExamples.EXAMPLE_15

        when:
        String expected = "ST_Within(A.location, ST_GeomFromText('POLYGON((-118.0 33.8,-117.9 33.8,-117.9 34.0,-118.0 34.0,-118.0 33.8))',4326))"

        String actual = filterEncoder.encode(filter, instanceContainer)

        then:

        actual == expected

    }

    def 'spatial operation, function returning a geometry, no join'() {

        given:
        def instanceContainer = QuerySchemaFixtures.SIMPLE_GEOMETRY
        def bufferFunction = CustomFunction.of("s_buffer", null, [
                new ImmutableCql2FunctionArgument.Builder().name("geometry").addType("GEOMETRY").build(),
                new ImmutableCql2FunctionArgument.Builder().name("distance").addType("FLOAT").build()
        ], ["GEOMETRY"], 'ST_Buffer($geometry, $distance)')
        def filterEncoderBuffer = new FilterEncoderSql(
                OgcCrs.CRS84,
                new SqlDialectPgis(),
                null,
                null,
                new CqlImpl(),
                [bufferFunction],
                null)
        def filter = CqlFilterExamples.EXAMPLE_16_FUNCTION

        when:
        String expected = "ST_Intersects(A.location, ST_Buffer(ST_GeomFromText('POLYGON((-10.0 -10.0,10.0 -10.0,10.0 10.0,-10.0 -10.0))',4326), -0.02))"

        String actual = filterEncoderBuffer.encode(filter, instanceContainer)

        then:

        actual == expected

    }

    def 'negated spatial operation, bbox, no join'() {

        given:
        def instanceContainer = QuerySchemaFixtures.SIMPLE_GEOMETRY
        def filter = Not.of(CqlFilterExamples.EXAMPLE_15)

        when:
        String expected = "NOT (ST_Within(A.location, ST_GeomFromText('POLYGON((-118.0 33.8,-117.9 33.8,-117.9 34.0,-118.0 34.0,-118.0 33.8))',4326)))"

        String actual = filterEncoder.encode(filter, instanceContainer)

        then:

        actual == expected

    }

    def 'spatial operation, polygon, 1:n join'() {

        given:
        def instanceContainer = QuerySchemaFixtures.JOINED_GEOMETRY
        def filter = CqlFilterExamples.EXAMPLE_16

        when:
        String expected = "A.id IN (SELECT AA.id FROM building AA JOIN geometry AB ON (AA.id=AB.id) WHERE ST_Intersects(AB.location, ST_GeomFromText('POLYGON((-10.0 -10.0,10.0 -10.0,10.0 10.0,-10.0 -10.0))',4326)))"

        String actual = filterEncoder.encode(filter, instanceContainer)

        then:

        actual == expected

    }

    def 'negated spatial operation, polygon, 1:n join'() {

        given:
        def instanceContainer = QuerySchemaFixtures.JOINED_GEOMETRY
        def filter = Not.of(CqlFilterExamples.EXAMPLE_16)

        when:
        String expected = "NOT EXISTS (SELECT 1 FROM (SELECT AA.id FROM building AA JOIN geometry AB ON (AA.id=AB.id) WHERE ST_Intersects(AB.location, ST_GeomFromText('POLYGON((-10.0 -10.0,10.0 -10.0,10.0 10.0,-10.0 -10.0))',4326))) NE_ WHERE NE_.id = A.id)"

        String actual = filterEncoder.encode(filter, instanceContainer)

        then:

        actual == expected

    }

    def 'spatial operation, bbox, no join with transformed coordinates'() {

        given:

        def instanceContainer = QuerySchemaFixtures.SIMPLE_GEOMETRY
        def filter = CqlFilterExamples.EXAMPLE_15_RandomCrs

        when:
        String expected = "ST_Within(A.location, ST_GeomFromText('POLYGON((-118.0 33.8,-118.0 34.0,-117.9 34.0,-117.9 33.8,-118.0 33.8))',4326))"

        String actual = filterEncoder2.encode(filter, instanceContainer)

        then:

        actual == expected
    }
    static FeatureSchema typeWithExtentProperties(Map<String, SchemaBase.Role> properties) {
        def builder = new ImmutableFeatureSchema.Builder().name("building").sourcePath("/building").type(SchemaBase.Type.OBJECT)
        properties.each { name, role ->
            builder.putProperties2(name, new ImmutableFeatureSchema.Builder()
                    .sourcePath(name)
                    .type(role == SchemaBase.Role.PRIMARY_GEOMETRY ? SchemaBase.Type.GEOMETRY : SchemaBase.Type.DATETIME)
                    .role(role))
        }
        builder.build()
    }

    def 'extent restriction, spatial'() {

        given:
        def type = typeWithExtentProperties(["location": SchemaBase.Role.PRIMARY_GEOMETRY])
        def extent = BoundingBox.of(-118.0, 33.8, -117.9, 34.0, OgcCrs.CRS84)

        when:
        def filters = ExtentFilters.of(type, Optional.of(extent), Optional.empty())
        String actual = filterEncoder.encode(filters[0], QuerySchemaFixtures.SIMPLE_GEOMETRY)

        then: 'intersects, not within, so features reaching beyond the extent are kept'
        filters.size() == 1
        actual == "ST_Intersects(A.location, ST_GeomFromText('POLYGON((-118.0 33.8,-117.9 33.8,-117.9 34.0,-118.0 34.0,-118.0 33.8))',4326))"
    }

    def 'extent restriction, temporal with open end'() {

        given:
        def type = typeWithExtentProperties(["updated": SchemaBase.Role.PRIMARY_INSTANT])
        def extent = org.threeten.extra.Interval.of(Instant.parse("2017-06-10T00:00:00Z"), Instant.MAX)

        when:
        def filters = ExtentFilters.of(type, Optional.empty(), Optional.of(extent))
        String actual = filterEncoder.encode(filters[0], QuerySchemaFixtures.SIMPLE_INTERVAL)

        then: 'the open end of the extent becomes infinity'
        filters.size() == 1
        actual == "(A.updated::timestamp(0),A.updated::timestamp(0)) OVERLAPS (TIMESTAMP '2017-06-10T00:00:00Z',TIMESTAMP 'infinity')"
    }

    def 'extent restriction, temporal on an interval'() {

        given:
        def type = typeWithExtentProperties([
                "start": SchemaBase.Role.PRIMARY_INTERVAL_START,
                "end"  : SchemaBase.Role.PRIMARY_INTERVAL_END])
        def extent = org.threeten.extra.Interval.of(Instant.parse("2017-06-10T00:00:00Z"), Instant.parse("2017-06-12T00:00:00Z"))

        when:
        def filters = ExtentFilters.of(type, Optional.empty(), Optional.of(extent))
        String actual = filterEncoder.encode(filters[0], QuerySchemaFixtures.SIMPLE_INTERVAL)

        then:
        filters.size() == 1
        actual == "(COALESCE(A.start,TIMESTAMP '-infinity'), COALESCE(A.end,TIMESTAMP 'infinity')) OVERLAPS (TIMESTAMP '2017-06-10T00:00:00Z',TIMESTAMP '2017-06-12T00:00:00Z')"
    }

    def 'temporal operation, timestamp'() {

        given:
        def instanceContainer = QuerySchemaFixtures.SIMPLE_TIMESTAMP
        def filter = CqlFilterExamples.EXAMPLE_12

        when:
        String expected = "A.built::timestamp(0) < TIMESTAMP '2012-06-05T00:00:00Z'"

        String actual = filterEncoder.encode(filter, instanceContainer)

        then:

        actual == expected

    }

    def 'negated temporal operation, timestamp'() {

        given:
        def instanceContainer = QuerySchemaFixtures.SIMPLE_TIMESTAMP
        def filter = Not.of(CqlFilterExamples.EXAMPLE_12)

        when:
        String expected = "A.built::timestamp(0) >= TIMESTAMP '2012-06-05T00:00:00Z'"

        String actual = filterEncoder.encode(filter, instanceContainer)

        then:

        actual == expected

    }

    def 'temporal operation, date'() {

        given:
        def instanceContainer = QuerySchemaFixtures.SIMPLE_DATE
        def filter = CqlFilterExamples.EXAMPLE_12_date

        when:
        String expected = "A.built::date < DATE '2012-06-05'"

        String actual = filterEncoder.encode(filter, instanceContainer)

        then:

        actual == expected

    }

    def 'negated temporal operation, date'() {

        given:
        def instanceContainer = QuerySchemaFixtures.SIMPLE_DATE
        def filter = Not.of(CqlFilterExamples.EXAMPLE_12_date)

        when:
        String expected = "A.built::date >= DATE '2012-06-05'"

        String actual = filterEncoder.encode(filter, instanceContainer)

        then:

        actual == expected

    }

    def 'temporal operation, interval'() {

        given:
        def instanceContainer = QuerySchemaFixtures.SIMPLE_INTERVAL
        def filter = CqlFilterExamples.EXAMPLE_14

        when:
        String expected = "(A.updated::timestamp(0) > TIMESTAMP '2017-06-10T07:30:00Z' AND A.updated::timestamp(0) < TIMESTAMP '2017-06-11T10:30:00Z')"

        String actual = filterEncoder.encode(filter, instanceContainer)

        then:

        actual == expected

    }

    def 'temporal operation, interval 2'() {

        given:
        def instanceContainer = QuerySchemaFixtures.SIMPLE_INTERVAL
        def filter = CqlFilterExamples.EXAMPLE_14_B

        when:
        String expected = "(TIMESTAMP '2017-06-10T07:30:00Z' > A.updated::timestamp(0) AND TIMESTAMP '2017-06-11T10:30:00Z' < A.updated::timestamp(0))"
        String actual = filterEncoder.encode(filter, instanceContainer)

        then:

        actual == expected

    }

    def 'temporal operation, interval 3'() {

        given:
        def instanceContainer = QuerySchemaFixtures.SIMPLE_INTERVAL
        def filter = CqlFilterExamples.EXAMPLE_Interval

        when:
        String expected = "(TIMESTAMP '2017-06-10T07:30:00Z', TIMESTAMP '2017-06-11T10:30:00Z') OVERLAPS (TIMESTAMP '2012-06-05T00:00:00Z', COALESCE(A.end,TIMESTAMP 'infinity'))"
        String actual = filterEncoder.encode(filter, instanceContainer)

        then:

        actual == expected

    }

    def 'temporal operation, interval 4'() {

        given:
        def instanceContainer = QuerySchemaFixtures.SIMPLE_INTERVAL
        def filter = CqlFilterExamples.EXAMPLE_Illegal_Interval

        when:
        String expected = "(TIMESTAMP '2017-06-10T07:30:00Z' > A.updated::timestamp(0) AND TIMESTAMP '2017-06-11T10:30:00Z' < A.updated::timestamp(0))"
        String actual = filterEncoder.encode(filter, instanceContainer)

        then:

        thrown(IllegalStateException)

    }

    def 'not operation'() {

        given:
        def instanceContainer = QuerySchemaFixtures.SIMPLE_INTERVAL
        def filter = CqlFilterExamples.EXAMPLE_14_Negation

        when:
        String expected = "(A.updated::timestamp(0) <= TIMESTAMP '2017-06-10T07:30:00Z' OR A.updated::timestamp(0) >= TIMESTAMP '2017-06-11T10:30:00Z')"
        String actual = filterEncoder.encode(filter, instanceContainer)

        then:

        actual == expected

    }

    def 'is Null test'() {

        given:
        def instanceContainer = QuerySchemaFixtures.SIMPLE_INTERVAL
        def filter = CqlFilterExamples.EXAMPLE_20

        when:
        String expected = "A.owner IS NULL"

        String actual = filterEncoder.encode(filter, instanceContainer)

        then:

        actual == expected

    }

    def 'not is Null test'() {

        given:
        def instanceContainer = QuerySchemaFixtures.SIMPLE_INTERVAL
        def filter = Not.of(CqlFilterExamples.EXAMPLE_20)

        when:
        String expected = "A.owner IS NOT NULL"

        String actual = filterEncoder.encode(filter, instanceContainer)

        then:

        actual == expected

    }

    def 'is Null test, joined property'() {

        given: 'a feature without any related row has no value, so it must match'
        def instanceContainer = QuerySchemaFixtures.JOINED_GEOMETRY
        def filter = IsNull.of("location")

        when:
        String expected = "NOT EXISTS (SELECT 1 FROM (SELECT AA.id FROM building AA JOIN geometry AB ON (AA.id=AB.id) WHERE AB.location IS NOT NULL) NE_ WHERE NE_.id = A.id)"

        String actual = filterEncoder.encode(filter, instanceContainer)

        then:

        actual == expected

    }

    def 'not in list test'() {

        given:
        def instanceContainer = QuerySchemaFixtures.SIMPLE_INTERVAL
        def filter = CqlFilterExamples.EXAMPLE_40

        when:
        String expected = "A.owner NOT IN ('Mike','John','Tom')"

        String actual = filterEncoder.encode(filter, instanceContainer)

        then:

        actual == expected

    }

    def 'a value is never in an empty list'() {

        given:
        def instanceContainer = QuerySchemaFixtures.SIMPLE_INTERVAL

        when:
        String empty = filterEncoder.encode(In.of("owner", List.of()), instanceContainer)
        String notEmpty = filterEncoder.encode(Not.of(In.of("owner", List.of())), instanceContainer)

        then:
        empty == "1 = 0"
        notEmpty == "NOT (1 = 0)"
    }

    def 'like test'() {

        given:
        def instanceContainer = QuerySchemaFixtures.SIMPLE_INTERVAL
        def filter = CqlFilterExamples.EXAMPLE_3

        when:
        String expected = "A.owner::varchar LIKE '% Jones %' ESCAPE '\\'"

        String actual = filterEncoder.encode(filter, instanceContainer)

        then:

        actual == expected

    }

    def 'not like test'() {

        given:
        def instanceContainer = QuerySchemaFixtures.SIMPLE_INTERVAL
        def filter = Not.of(CqlFilterExamples.EXAMPLE_3)

        when:
        String expected = "A.owner::varchar NOT LIKE '% Jones %' ESCAPE '\\'"

        String actual = filterEncoder.encode(filter, instanceContainer)

        then:

        actual == expected

    }

    def 'casei test'() {

        given:
        def instanceContainer = QuerySchemaFixtures.SIMPLE_INTERVAL
        def filter = CqlFilterExamples.EXAMPLE_CASEI

        when:
        String expected = "LOWER(A.road_class) IN ('οδος','straße')"

        String actual = filterEncoder.encode(filter, instanceContainer)

        then:

        actual == expected

    }

    def 'not casei test'() {

        given:
        def instanceContainer = QuerySchemaFixtures.SIMPLE_INTERVAL
        def filter = Not.of(CqlFilterExamples.EXAMPLE_CASEI)

        when:
        String expected = "LOWER(A.road_class) NOT IN ('οδος','straße')"

        String actual = filterEncoder.encode(filter, instanceContainer)

        then:

        actual == expected

    }

    def 'accenti test'() {

        given:
        def instanceContainer = QuerySchemaFixtures.SIMPLE_INTERVAL
        def filter = CqlFilterExamples.EXAMPLE_ACCENTI

        when:
        String expected = "LOWER(A.road_class) IN ('οδος','straße')"

        String actual = filterEncoder.encode(filter, instanceContainer)

        then:

        thrown(IllegalArgumentException)

    }

    def 'not accenti test'() {

        given:
        def instanceContainer = QuerySchemaFixtures.SIMPLE_INTERVAL
        def filter = Not.of(CqlFilterExamples.EXAMPLE_ACCENTI)

        when:
        String expected = "LOWER(A.road_class) NOT IN ('οδος','straße')"

        String actual = filterEncoder.encode(filter, instanceContainer)

        then:

        thrown(IllegalArgumentException)

    }

    def 'polygon test'() {

        given:
        def instanceContainer = QuerySchemaFixtures.SIMPLE_GEOMETRY
        def filter = CqlFilterExamples.EXAMPLE_16

        when:
        String expected = "ST_Intersects(A.location, ST_GeomFromText('POLYGON((-10.0 -10.0,10.0 -10.0,10.0 10.0,-10.0 -10.0))',4326))"

        String actual = filterEncoder.encode(filter, instanceContainer)

        then:

        actual == expected

    }

    def 'negated polygon test'() {

        given:
        def instanceContainer = QuerySchemaFixtures.SIMPLE_GEOMETRY
        def filter = Not.of(CqlFilterExamples.EXAMPLE_16)

        when:
        String expected = "NOT (ST_Intersects(A.location, ST_GeomFromText('POLYGON((-10.0 -10.0,10.0 -10.0,10.0 10.0,-10.0 -10.0))',4326)))"

        String actual = filterEncoder.encode(filter, instanceContainer)

        then:

        actual == expected

    }

    def 'test AContains'() {

        given:
        def instanceContainer = QuerySchemaFixtures.JOINED_GEOMETRY
        def filter = CqlFilterExamples.EXAMPLE_AContains_ValidFor_JOINED_GEOMETRY

        when:
        String expected = "(A.id IN (SELECT AA.id FROM building AA JOIN geometry AB ON (AA.id=AB.id) WHERE AB.location IN ('id')) AND A.id IN (SELECT AA.id FROM building AA JOIN geometry AB ON (AA.id=AB.id) WHERE AB.location IN ('location')))"

        String actual = filterEncoder.encode(filter, instanceContainer)

        then:

        actual == expected

    }

    def 'test AContains with a single value omits the tautological HAVING and GROUP BY'() {

        given:
        def instanceContainer = QuerySchemaFixtures.JOINED_GEOMETRY
        def filter = CqlFilterExamples.EXAMPLE_AContains_SingleValue_ValidFor_JOINED_GEOMETRY

        when:
        String expected = "A.id IN (SELECT AA.id FROM building AA JOIN geometry AB ON (AA.id=AB.id) WHERE AB.location IN ('id'))"

        String actual = filterEncoder.encode(filter, instanceContainer)

        then:

        actual == expected

    }

    def 'test AContains with not'() {

        given:
        def instanceContainer = QuerySchemaFixtures.JOINED_GEOMETRY
        def filter = Not.of(CqlFilterExamples.EXAMPLE_AContains_ValidFor_JOINED_GEOMETRY)

        when:
        String expected = "NOT ((A.id IN (SELECT AA.id FROM building AA JOIN geometry AB ON (AA.id=AB.id) WHERE AB.location IN ('id')) AND A.id IN (SELECT AA.id FROM building AA JOIN geometry AB ON (AA.id=AB.id) WHERE AB.location IN ('location'))))"

        String actual = filterEncoder.encode(filter, instanceContainer)

        then:

        actual == expected

    }

    def 'test AEquals'() {

        given:
        def instanceContainer = QuerySchemaFixtures.JOINED_GEOMETRY
        def filter = CqlFilterExamples.EXAMPLE_AEquals_ValidFor_JOINED_GEOMETRY

        when:
        String expected = "A.id IN (SELECT AA.id FROM building AA JOIN geometry AB ON (AA.id=AB.id) WHERE AB.location IS NOT NULL GROUP BY AA.id HAVING count(distinct AB.location) = 2 AND count(case when AB.location not in ('id','location') then AB.location else null end) = 0)"

        String actual = filterEncoder.encode(filter, instanceContainer)

        then:

        actual == expected

    }

    def 'test AOverlaps'() {

        given:
        def instanceContainer = QuerySchemaFixtures.JOINED_GEOMETRY
        def filter = CqlFilterExamples.EXAMPLE_AOverlaps_ValidFor_JOINED_GEOMETRY

        when:
        String expected = "A.id IN (SELECT AA.id FROM building AA JOIN geometry AB ON (AA.id=AB.id) WHERE AB.location IN ('id','location'))"

        String actual = filterEncoder.encode(filter, instanceContainer)

        then:

        actual == expected

    }

    def 'test AContainedBy'() {

        given:
        def instanceContainer = QuerySchemaFixtures.JOINED_GEOMETRY
        def filter = CqlFilterExamples.EXAMPLE_AContainedBy_ValidFor_JOINED_GEOMETRY

        when:
        String expected = "A.id IN (SELECT AA.id FROM building AA JOIN geometry AB ON (AA.id=AB.id) WHERE AB.location IS NOT NULL GROUP BY AA.id HAVING count(case when AB.location not in ('id','location') then AB.location else null end) = 0)"
        String actual = filterEncoder.encode(filter, instanceContainer)

        then:

        actual == expected

    }

    def 'negating a single semi-join becomes an anti-join, anything else is wrapped'() {

        expect:
        FilterEncoderSql.negate(predicate) == expected

        where:
        predicate                                                                                          || expected
        "A.id IN (SELECT AA.id FROM t AA WHERE AA.x = ')(')"                                               || "NOT EXISTS (SELECT 1 FROM (SELECT AA.id FROM t AA WHERE AA.x = ')(') NE_ WHERE NE_.id = A.id)"
        "A.id IN (SELECT AA.id FROM t AA WHERE AA.x = 1) AND A.id IN (SELECT AA.id FROM t AA WHERE AA.y = 2)" || "NOT (A.id IN (SELECT AA.id FROM t AA WHERE AA.x = 1) AND A.id IN (SELECT AA.id FROM t AA WHERE AA.y = 2))"
        "(A.id IN (SELECT AA.id FROM t AA WHERE AA.x = 1) AND A.id IN (SELECT AA.id FROM t AA WHERE AA.y = 2))" || "NOT ((A.id IN (SELECT AA.id FROM t AA WHERE AA.x = 1) AND A.id IN (SELECT AA.id FROM t AA WHERE AA.y = 2)))"
        "A.x = 1"                                                                                          || "NOT (A.x = 1)"
    }

    def 'array predicates with an empty array'() {

        given:
        def instanceContainer = QuerySchemaFixtures.JOINED_GEOMETRY
        def property = Property.of("location")
        def empty = ArrayLiteral.of(ImmutableList.of())
        def operators = [
                A_CONTAINS   : { a, b -> AContains.of(a, b) },
                A_CONTAINEDBY: { a, b -> AContainedBy.of(a, b) },
                A_OVERLAPS   : { a, b -> AOverlaps.of(a, b) },
                A_EQUALS     : { a, b -> AEquals.of(a, b) }]

        when:
        def filter = literalFirst ? operators[operator](empty, property) : operators[operator](property, empty)
        String actual = filterEncoder.encode(filter, instanceContainer)

        then:
        actual == expected

        where:
        operator        | literalFirst || expected
        "A_CONTAINS"    | false        || "A.id IN (SELECT AA.id FROM building AA JOIN geometry AB ON (AA.id=AB.id) WHERE AB.location IS NOT NULL)"
        "A_CONTAINEDBY" | true         || "A.id IN (SELECT AA.id FROM building AA JOIN geometry AB ON (AA.id=AB.id) WHERE AB.location IS NOT NULL)"
        "A_OVERLAPS"    | false        || "1=0"
        "A_EQUALS"      | false        || "1=0"
        "A_CONTAINEDBY" | false        || "1=0"
        "A_CONTAINS"    | true         || "1=0"
    }

    def 'interval list test'() {

        given:
        def instanceContainer = QuerySchemaFixtures.SIMPLE_GEOMETRY
        def filter = CqlFilterExamples.EXAMPLE_25z

        when:
        String expected = "(COALESCE(A.start,TIMESTAMP '-infinity'), TIMESTAMP 'infinity') OVERLAPS (DATE '2017-06-10',TIMESTAMP 'infinity')"

        String actual = filterEncoder.encode(filter, instanceContainer)

        then:

        actual == expected

    }

    def 'interval test'() {

        given:
        def instanceContainer = QuerySchemaFixtures.SIMPLE_DATE
        def filter = CqlFilterExamples.EXAMPLE_25y

        when:
        String expected = "(COALESCE(A.start,TIMESTAMP '-infinity'), COALESCE(A.end,TIMESTAMP 'infinity')) OVERLAPS (DATE '2017-06-10',DATE '2017-06-12')"

        String actual = filterEncoder.encode(filter, instanceContainer)

        then:

        actual == expected

    }

    def 'interval test with not'() {

        given:
        def instanceContainer = QuerySchemaFixtures.SIMPLE_DATE
        def filter = Not.of(CqlFilterExamples.EXAMPLE_25y)

        when:
        String expected = "NOT ((COALESCE(A.start,TIMESTAMP '-infinity'), COALESCE(A.end,TIMESTAMP 'infinity')) OVERLAPS (DATE '2017-06-10',DATE '2017-06-12'))"

        String actual = filterEncoder.encode(filter, instanceContainer)

        then:

        actual == expected

    }

    def 'multiPolygon test'() {

        given:
        def instanceContainer = QuerySchemaFixtures.SIMPLE_GEOMETRY
        def filter = CqlFilterExamples.EXAMPLE_16_MultiPolygon

        when:
        String expected = "ST_Intersects(A.location, ST_GeomFromText('MULTIPOLYGON(((-10.0 -10.0,10.0 -10.0,10.0 10.0,-10.0 -10.0)),((-15.0 -15.0,15.0 -15.0,15.0 15.0,-15.0 -15.0)))',4326))"

        String actual = filterEncoder.encode(filter, instanceContainer)

        then:

        actual == expected

    }

    def 'multiLineString test'() {

        given:
        def instanceContainer = QuerySchemaFixtures.SIMPLE_GEOMETRY
        def filter = CqlFilterExamples.EXAMPLE_16_MultiLineString

        when:
        String expected = "ST_Intersects(A.location, ST_GeomFromText('MULTILINESTRING((-10.0 -10.0,10.0 -10.0,10.0 10.0,-10.0 -10.0),(-15.0 -15.0,15.0 -15.0,15.0 15.0,-15.0 -15.0))',4326))"

        String actual = filterEncoder.encode(filter, instanceContainer)

        then:

        actual == expected

    }

    def 'lineString test'() {

        given:
        def instanceContainer = QuerySchemaFixtures.SIMPLE_GEOMETRY
        def filter = CqlFilterExamples.EXAMPLE_16_LineString

        when:
        String expected = "ST_Intersects(A.location, ST_GeomFromText('LINESTRING(-10.0 -10.0,10.0 -10.0,10.0 10.0,-10.0 -10.0)',4326))"

        String actual = filterEncoder.encode(filter, instanceContainer)

        then:

        actual == expected

    }

    def 'point test'() {

        given:
        def instanceContainer = QuerySchemaFixtures.SIMPLE_GEOMETRY
        def filter = CqlFilterExamples.EXAMPLE_16_Point

        when:
        String expected = "ST_Intersects(A.location, ST_GeomFromText('POINT(10.0 -10.0)',4326))"

        String actual = filterEncoder.encode(filter, instanceContainer)

        then:

        actual == expected

    }

    def 'multiPoint test'() {

        given:
        def instanceContainer = QuerySchemaFixtures.SIMPLE_GEOMETRY
        def filter = CqlFilterExamples.EXAMPLE_16_MultiPoint

        when:
        String expected = "ST_Intersects(A.location, ST_GeomFromText('MULTIPOINT(10.0 -10.0,10.0 10.0)',4326))"

        String actual = filterEncoder.encode(filter, instanceContainer)

        then:

        actual == expected

    }

    def 'temporal with list test'() {

        given:
        def instanceContainer = QuerySchemaFixtures.SIMPLE_DATE
        def filter = CqlFilterExamples.EXAMPLE_26

        when:
        String expected = "(A.updated > TIMESTAMP '2017-06-10T07:30:00Z' AND A.updated < TIMESTAMP 'infinity')"

        String actual = filterEncoder.encode(filter, instanceContainer)

        then:

        actual == expected

    }

    def 'temporal with list and not test'() {

        given:
        def instanceContainer = QuerySchemaFixtures.SIMPLE_DATE
        def filter = Not.of(CqlFilterExamples.EXAMPLE_26)

        when:
        String expected = "(A.updated <= TIMESTAMP '2017-06-10T07:30:00Z' OR A.updated >= TIMESTAMP 'infinity')"

        String actual = filterEncoder.encode(filter, instanceContainer)

        then:

        actual == expected

    }

    def 'function test'() {

        given:
        def instanceContainer = QuerySchemaFixtures.SIMPLE_DATE
        def filter = CqlFilterExamples.EXAMPLE_43

        when:
        String expected = "row_number BETWEEN 4 AND 8"

        String actual = filterEncoder.encode(filter, instanceContainer)

        then:

        actual == expected

    }

    def 'function 2 test'() {

        given:
        def instanceContainer = QuerySchemaFixtures.SIMPLE_DATE
        def filter = CqlFilterExamples.EXAMPLE_31

        when:
        String expected = "year(TIMESTAMP '2012-06-05T00:00:00Z') = 2012"

        String actual = filterEncoder.encode(filter, instanceContainer)

        then:

        actual == expected

    }

    def 'function 2 test with not'() {

        given:
        def instanceContainer = QuerySchemaFixtures.SIMPLE_DATE
        def filter = Not.of(CqlFilterExamples.EXAMPLE_31)

        when:
        String expected = "year(TIMESTAMP '2012-06-05T00:00:00Z') <> 2012"

        String actual = filterEncoder.encode(filter, instanceContainer)

        then:

        actual == expected

    }

    def 'nested not test'() {

        given:
        def instanceContainer = QuerySchemaFixtures.SIMPLE_DATE
        def filter = CqlFilterExamples.EXAMPLE_NOT

        when:
        String expected = "(A.test = 1 OR (A.test1 <> 1 AND A.test2 = 'foo' AND A.test3 <= 'bar') OR (A.test1 <> 1 OR A.test2 = 'foo' OR A.test3 <= 'bar') OR A.test <> 1)"

        String actual = filterEncoder.encode(filter, instanceContainer)

        then:

        actual == expected
    }

    def 'built-in ALIKE function, no join'() {

        given:
        def instanceContainer = QuerySchemaFixtures.SIMPLE_DATE
        def filter = Function.of("ALIKE", [Property.of("name"), ScalarLiteral.of("kupp%")])

        when:
        // ALIKE returns BOOLEAN — used directly as filter predicate
        String expected = "A.name::varchar LIKE 'kupp%' ESCAPE '\\'"

        String actual = filterEncoder.encode(filter, instanceContainer)

        then:
        actual == expected
    }

    def 'built-in DIAMETER2D function, 1:n join'() {

        given:
        def instanceContainer = QuerySchemaFixtures.JOINED_GEOMETRY
        def filter = Gt.ofFunction(
                Function.of("DIAMETER2D", [Property.of("location")]),
                ScalarLiteral.of(100))

        when:
        String expected = "A.id IN (SELECT AA.id FROM building AA JOIN geometry AB ON (AA.id=AB.id) WHERE ST_Length(ST_BoundingDiagonal(Box2D(ST_Transform(AB.location,3857)))) > 100)"

        String actual = filterEncoder.encode(filter, instanceContainer)

        then:
        actual == expected
    }

}