/*
 * Copyright 2026 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.features.sql.app

import de.ii.xtraplatform.cql.app.CqlImpl
import de.ii.xtraplatform.cql.domain.Eq
import de.ii.xtraplatform.cql.domain.ImmutableInResultSetByGeometry
import de.ii.xtraplatform.cql.domain.InResultSetByGeometry
import de.ii.xtraplatform.cql.domain.Not
import de.ii.xtraplatform.cql.domain.Property
import de.ii.xtraplatform.cql.domain.ScalarLiteral
import de.ii.xtraplatform.crs.domain.EpsgCrs
import de.ii.xtraplatform.features.domain.ImmutableFeatureSchema
import de.ii.xtraplatform.features.domain.MappingOperationResolver
import de.ii.xtraplatform.features.domain.MappingRulesDeriver
import de.ii.xtraplatform.features.domain.SchemaBase
import de.ii.xtraplatform.features.domain.SchemaBase.Type
import de.ii.xtraplatform.features.json.app.DecoderFactoryJson
import de.ii.xtraplatform.features.sql.domain.ImmutableQueryGeneratorSettings
import de.ii.xtraplatform.features.sql.domain.ImmutableSqlPathDefaults
import de.ii.xtraplatform.features.sql.domain.SqlDialectGpkg
import de.ii.xtraplatform.features.sql.domain.SqlDialectPgis
import de.ii.xtraplatform.features.sql.domain.SqlGeometryTests
import de.ii.xtraplatform.features.sql.domain.SqlPathParser
import de.ii.xtraplatform.features.sql.domain.SqlQueryMapping
import spock.lang.Shared
import spock.lang.Specification

import java.util.function.Function

class FilterEncoderSqlInResultSetByGeometrySpec extends Specification {

    @Shared
    Map<String, SqlQueryMapping> mappings = [:]
    @Shared
    FilterEncoderSql filterEncoder
    @Shared
    FilterEncoderSql filterEncoderWithoutGeometryTests
    @Shared
    FilterEncoderSql filterEncoderGpkg
    @Shared
    FilterEncoderSql filterEncoderGpkgWithRtree

    // the linearization of a geometry with arcs, as encoded for PostGIS
    static String L(String geometry) {
        return "CASE WHEN ST_HasArc(${geometry}) THEN ST_CurveToLine(${geometry}, 0.001, 1, 1) ELSE ${geometry} END"
    }

    // the shrunk geometry, or the geometry itself where it would be empty, as encoded for PostGIS
    static String S(String geometry, String distance) {
        return "(SELECT CASE WHEN ST_IsEmpty(_b) THEN _g ELSE _b END FROM (SELECT _g, ST_Buffer(_g, -${distance})" +
                " AS _b FROM (SELECT ${geometry} AS _g OFFSET 0) _l OFFSET 0) _s)"
    }

    def setupSpec() {
        def cql = new CqlImpl()
        def pathParser = new SqlPathParser(new ImmutableSqlPathDefaults.Builder().build(), cql,
                Map.of("JSON", new DecoderFactoryJson(), "EXPRESSION", new DecoderFactorySqlExpression()))
        def mappingDeriver = new SqlMappingDeriver(pathParser, new ImmutableQueryGeneratorSettings.Builder().build())
        def resolver = new MappingOperationResolver()
        def rulesDeriver = new MappingRulesDeriver()

        def prop = { String sourcePath -> new ImmutableFeatureSchema.Builder().sourcePath(sourcePath).type(Type.STRING) }
        def geometry = { String sourcePath -> new ImmutableFeatureSchema.Builder().sourcePath(sourcePath).type(Type.GEOMETRY) }

        // the producer table holds every version of a feature; only the current ones are features
        def producer = new ImmutableFeatureSchema.Builder()
                .name("flurstueck").sourcePath("/o11001{filter=endet IS NULL}").type(Type.OBJECT)
                .putProperties2("id", prop("objid").role(SchemaBase.Role.ID))
                .putProperties2("flaeche", geometry("wkb_geometry").role(SchemaBase.Role.PRIMARY_GEOMETRY))
                .putProperties2("punkt", geometry("position"))
                .putProperties2("bez", prop("bez"))
                .putProperties2("lage", new ImmutableFeatureSchema.Builder()
                        .sourcePath("[id=rid]o11001__lage/geom").type(Type.GEOMETRY))
                .build()

        def consumer = new ImmutableFeatureSchema.Builder()
                .name("gebaeude").sourcePath("/o31001").type(Type.OBJECT)
                .putProperties2("id", prop("objid").role(SchemaBase.Role.ID))
                .putProperties2("position", geometry("wkb_geometry").role(SchemaBase.Role.PRIMARY_GEOMETRY))
                .putProperties2("name", prop("nam"))
                .putProperties2("teil", new ImmutableFeatureSchema.Builder()
                        .sourcePath("[id=rid]o31001__teil/geom").type(Type.GEOMETRY))
                .build()

        [producer, consumer].each { schema ->
            def resolved = schema.accept(resolver, List.of())
            mappings[schema.getName()] = mappingDeriver.derive(resolved.accept(rulesDeriver), resolved).get(0)
        }

        filterEncoder = new FilterEncoderSql(EpsgCrs.of(25832), new SqlDialectPgis(), null, null, cql, List.of(), null,
                { type -> Optional.ofNullable(mappings[type]) } as Function)
        filterEncoderGpkg = new FilterEncoderSql(EpsgCrs.of(25832), new SqlDialectGpkg(), null, null, cql, List.of(), null,
                { type -> Optional.ofNullable(mappings[type]) } as Function)
        filterEncoderGpkgWithRtree = new FilterEncoderSql(EpsgCrs.of(25832), new SqlDialectGpkg(), null, null, cql, List.of(), null,
                { type -> Optional.ofNullable(mappings[type]) } as Function, Map.of("o31001.wkb_geometry", "fid"))
        def withoutGeometryTests = new SqlDialectGpkg() {
            @Override
            Optional<SqlGeometryTests> getGeometryTests() {
                return Optional.empty()
            }
        }
        filterEncoderWithoutGeometryTests = new FilterEncoderSql(EpsgCrs.of(25832), withoutGeometryTests, null, null, cql, List.of(), null,
                { type -> Optional.ofNullable(mappings[type]) } as Function)
    }

    static InResultSetByGeometry fs(double tolerance = 0.0d, Closure extra = { }) {
        def node = InResultSetByGeometry.of(Property.of("position"), "fs", tolerance, Optional.empty())
        def builder = new ImmutableInResultSetByGeometry.Builder()
                .from(node)
                .args(node.getArgs())
                .producerType("flurstueck")
                .producerFilter(Eq.of(Property.of("bez"), ScalarLiteral.of("Flur 1")))
        extra(builder)
        return builder.build()
    }

    def 'with a tolerance, the prepared member geometries are read from their table'() {

        when:
        def sql = filterEncoder.encode(
                fs(0.02d, { b -> b.materializedValues(["a", "b"]).materializedExtent([100d, 200d, 300d, 400d]).materializedGeometryTable("_rs_mat_g") }),
                mappings["gebaeude"])

        then: 'the extent restricts the candidates, the members are tested per pair by the dimension of the feature'
        sql == "(A.wkb_geometry && ST_MakeEnvelope(99.98, 199.98, 300.02, 400.02, 25832)" +
                " AND EXISTS (SELECT 1 FROM _rs_mat_g _rsg WHERE _rsg.rs_geometry && ST_Expand(A.wkb_geometry, 0.02)" +
                " AND CASE WHEN ST_Dimension(A.wkb_geometry) = 2" +
                " THEN ST_Intersects(${L('A.wkb_geometry')}, _rsg.rs_shrunk)" +
                " ELSE ST_DWithin(${L('A.wkb_geometry')}, _rsg.rs_geometry, 0.02) END))"
    }

    def 'without a geometry table, the members are joined from the producer table by their ids and prepared per pair'() {

        when:
        def sql = filterEncoder.encode(
                fs(0.02d, { b -> b.materializedValues(["a", "b"]).materializedExtent([100d, 200d, 300d, 400d]) }),
                mappings["gebaeude"])

        then: 'the filter of the producer table applies, because an id may occur in several rows'
        sql == "(A.wkb_geometry && ST_MakeEnvelope(99.98, 199.98, 300.02, 400.02, 25832)" +
                " AND EXISTS (SELECT 1 FROM (SELECT A.wkb_geometry AS rs_geometry FROM o11001 A" +
                " WHERE A.objid IN ('a', 'b') AND A.endet IS NULL) _rsg" +
                " WHERE _rsg.rs_geometry && ST_Expand(A.wkb_geometry, 0.02)" +
                " AND CASE WHEN ST_Dimension(A.wkb_geometry) = 2" +
                " THEN ST_Intersects(${L('A.wkb_geometry')}, ${S(L('_rsg.rs_geometry'), '0.02')})" +
                " ELSE ST_DWithin(${L('A.wkb_geometry')}, ${L('_rsg.rs_geometry')}, 0.02) END))"
    }

    def 'without a tolerance, the geometries have to intersect'() {

        when:
        def sql = filterEncoder.encode(
                fs(0.0d, { b -> b.materializedTable("_rs_mat_ids").materializedExtent([100d, 200d, 300d, 400d]) }),
                mappings["gebaeude"])

        then: 'the ids of an oversized set are read from their table'
        sql == "(A.wkb_geometry && ST_MakeEnvelope(100, 200, 300, 400, 25832)" +
                " AND EXISTS (SELECT 1 FROM (SELECT A.wkb_geometry AS rs_geometry FROM o11001 A" +
                " WHERE A.objid IN (SELECT rs_value FROM _rs_mat_ids) AND A.endet IS NULL) _rsg" +
                " WHERE _rsg.rs_geometry && A.wkb_geometry" +
                " AND ST_Intersects(${L('A.wkb_geometry')}, ${L('_rsg.rs_geometry')})))"
    }

    def 'an unmaterialized set selects its members with the producing query'() {

        when:
        def sql = filterEncoder.encode(fs(0.0d), mappings["gebaeude"])

        then:
        sql == "EXISTS (SELECT 1 FROM (SELECT A.wkb_geometry AS rs_geometry FROM o11001 A" +
                " WHERE (A.endet IS NULL AND A.bez = 'Flur 1')) _rsg" +
                " WHERE _rsg.rs_geometry && A.wkb_geometry" +
                " AND ST_Intersects(${L('A.wkb_geometry')}, ${L('_rsg.rs_geometry')}))"
    }

    def 'the producer geometry can be chosen'() {

        when:
        def node = new ImmutableInResultSetByGeometry.Builder().from(fs(0.0d, { b -> b.materializedValues(["a"]) }))
                .producerGeometry("punkt").build()
        def sql = filterEncoder.encode(node, mappings["gebaeude"])

        then:
        sql.contains("(SELECT A.position AS rs_geometry FROM o11001 A WHERE A.objid IN ('a') AND A.endet IS NULL) _rsg")
    }

    def 'an empty set, or a set without geometries, can never match'() {

        expect:
        filterEncoder.encode(fs(0.02d, { b -> b.materializedValues([]) }), mappings["gebaeude"]) == "1 = 0"
        filterEncoder.encode(fs(0.02d, { b -> b.materializedValues(["a"]).materializedExtent([]) }), mappings["gebaeude"]) == "1 = 0"
    }

    def 'the negation is NOT, around the extent prefilter and the EXISTS'() {

        when:
        def sql = filterEncoder.encode(
                Not.of(fs(0.0d, { b -> b.materializedTable("_rs_mat_ids").materializedExtent([100d, 200d, 300d, 400d]) })),
                mappings["gebaeude"])

        then:
        sql.startsWith("NOT ((A.wkb_geometry && ST_MakeEnvelope(100, 200, 300, 400, 25832) AND EXISTS (")
        sql.endsWith(")))")
    }

    def 'the extent of the members is selected by their ids'() {

        when:
        def sql = filterEncoder.encodeResultSetExtent(fs(0.02d, { b -> b.materializedValues(["a", "b"]) }))

        then:
        sql == "SELECT ST_Extent(A.wkb_geometry) FROM o11001 A WHERE A.objid IN ('a', 'b') AND A.endet IS NULL"

        and:
        filterEncoder.parseResultSetExtent(["BOX(100 200,300 400)"]) == [100d, 200d, 300d, 400d]
        filterEncoder.parseResultSetExtent([]) == []

        and: 'where the extent is not an aggregate, the rows are united'
        filterEncoder.parseResultSetExtent(["BOX(100 250,300 400)", "BOX(150 200,350 300)"]) == [100d, 200d, 350d, 400d]
    }

    def 'the prepared member geometries are linearized and shrunk once'() {

        when:
        def sql = filterEncoder.encodeResultSetGeometryTableProducer(
                fs(0.02d, { b -> b.materializedTable("_rs_mat_ids") }))

        then:
        sql == "SELECT _rsg.rs_geometry, ${S('_rsg.rs_geometry', '0.02')} AS rs_shrunk" +
                " FROM (SELECT ${L('A.wkb_geometry')} AS rs_geometry FROM o11001 A" +
                " WHERE A.objid IN (SELECT rs_value FROM _rs_mat_ids) AND A.endet IS NULL) _rsg"
    }

    def 'without a tolerance, the prepared member geometries are only linearized'() {

        when:
        def producer = filterEncoder.encodeResultSetGeometryTableProducer(fs(0.0d, { b -> b.materializedValues(["a"]) }))
        def consumer = filterEncoder.encode(
                fs(0.0d, { b -> b.materializedValues(["a"]).materializedExtent([100d, 200d, 300d, 400d]).materializedGeometryTable("_rs_mat_g") }),
                mappings["gebaeude"])

        then:
        producer == "SELECT ${L('A.wkb_geometry')} AS rs_geometry FROM o11001 A WHERE A.objid IN ('a') AND A.endet IS NULL"
        consumer == "(A.wkb_geometry && ST_MakeEnvelope(100, 200, 300, 400, 25832)" +
                " AND EXISTS (SELECT 1 FROM _rs_mat_g _rsg WHERE _rsg.rs_geometry && A.wkb_geometry" +
                " AND ST_Intersects(${L('A.wkb_geometry')}, _rsg.rs_geometry)))"
    }

    def 'the geometries must be on the main tables'() {

        when: 'the geometry of the feature is in a joined table'
        def consumerNode = new ImmutableInResultSetByGeometry.Builder().from(fs(0.0d, { b -> b.materializedValues(["a"]) }))
                .args([Property.of("teil"), ScalarLiteral.of("fs")]).build()
        filterEncoder.encode(consumerNode, mappings["gebaeude"])

        then:
        def e1 = thrown(IllegalArgumentException)
        e1.message.contains("'teil'")
        e1.message.contains("not on the main table")

        when: 'the geometry of the members is in a joined table'
        def producerNode = new ImmutableInResultSetByGeometry.Builder().from(fs(0.0d, { b -> b.materializedValues(["a"]) }))
                .producerGeometry("lage").build()
        filterEncoder.encode(producerNode, mappings["gebaeude"])

        then:
        def e2 = thrown(IllegalArgumentException)
        e2.message.contains("'lage'")
        e2.message.contains("not on the main table of feature type 'flurstueck'")
    }

    def 'the properties must be geometries'() {

        when:
        def consumerNode = new ImmutableInResultSetByGeometry.Builder().from(fs(0.0d, { b -> b.materializedValues(["a"]) }))
                .args([Property.of("name"), ScalarLiteral.of("fs")]).build()
        filterEncoder.encode(consumerNode, mappings["gebaeude"])

        then:
        def e1 = thrown(IllegalArgumentException)
        e1.message.contains("'name'")
        e1.message.contains("is not a geometry")

        when:
        def producerNode = new ImmutableInResultSetByGeometry.Builder().from(fs(0.0d, { b -> b.materializedValues(["a"]) }))
                .producerGeometry("bez").build()
        filterEncoder.encode(producerNode, mappings["gebaeude"])

        then:
        def e2 = thrown(IllegalArgumentException)
        e2.message.contains("'bez'")
        e2.message.contains("is not a geometry")
    }

    def 'GeoPackage: no linearization, a collapsed buffer is NULL, SpatiaLite predicates compare with 1'() {

        when:
        def sql = filterEncoderGpkg.encode(
                fs(0.02d, { b -> b.materializedValues(["a"]).materializedExtent([100d, 200d, 300d, 400d]) }),
                mappings["gebaeude"])

        then:
        sql == "(ST_EnvIntersects(A.wkb_geometry, 99.98, 199.98, 300.02, 400.02) = 1" +
                " AND EXISTS (SELECT 1 FROM (SELECT A.wkb_geometry AS rs_geometry FROM o11001 A" +
                " WHERE A.objid IN ('a') AND A.endet IS NULL) _rsg" +
                " WHERE ST_EnvIntersects(_rsg.rs_geometry, ST_MinX(A.wkb_geometry) - 0.02, ST_MinY(A.wkb_geometry) - 0.02," +
                " ST_MaxX(A.wkb_geometry) + 0.02, ST_MaxY(A.wkb_geometry) + 0.02) = 1" +
                " AND CASE WHEN ST_Dimension(A.wkb_geometry) = 2" +
                " THEN ST_Intersects(A.wkb_geometry, COALESCE(ST_Buffer(_rsg.rs_geometry, -0.02), _rsg.rs_geometry)) = 1" +
                " ELSE ST_Distance(A.wkb_geometry, _rsg.rs_geometry) <= 0.02 END))"
    }

    def 'GeoPackage: the extent is looked up in the R-tree of the consuming feature type'() {

        when:
        def sql = filterEncoderGpkgWithRtree.encode(
                fs(0.0d, { b -> b.materializedValues(["a"]).materializedExtent([100d, 200d, 300d, 400d]) }),
                mappings["gebaeude"])

        then:
        sql == "(A.\"fid\" IN (SELECT id FROM \"rtree_o31001_wkb_geometry\" WHERE maxx >= 100.0 AND minx <= 300.0" +
                " AND maxy >= 200.0 AND miny <= 400.0)" +
                " AND EXISTS (SELECT 1 FROM (SELECT A.wkb_geometry AS rs_geometry FROM o11001 A" +
                " WHERE A.objid IN ('a') AND A.endet IS NULL) _rsg" +
                " WHERE ST_EnvIntersects(_rsg.rs_geometry, ST_MinX(A.wkb_geometry), ST_MinY(A.wkb_geometry)," +
                " ST_MaxX(A.wkb_geometry), ST_MaxY(A.wkb_geometry)) = 1" +
                " AND ST_Intersects(A.wkb_geometry, _rsg.rs_geometry) = 1))"
    }

    def 'a dialect without the geometry tests reports that the predicate is not supported'() {

        when:
        filterEncoderWithoutGeometryTests.encode(fs(0.0d, { b -> b.materializedValues(["a"]) }), mappings["gebaeude"])

        then:
        def e = thrown(IllegalArgumentException)
        e.message.contains("inResultSetByGeometry is not supported")
    }
}
