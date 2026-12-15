/*
 * Copyright 2026 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.features.sql.app

import de.ii.xtraplatform.cql.app.CqlImpl
import de.ii.xtraplatform.cql.domain.And
import de.ii.xtraplatform.cql.domain.Cql2Expression
import de.ii.xtraplatform.cql.domain.Eq
import de.ii.xtraplatform.cql.domain.ImmutableInResultSet
import de.ii.xtraplatform.cql.domain.ImmutableInResultSetByGeometry
import de.ii.xtraplatform.cql.domain.InResultSet
import de.ii.xtraplatform.cql.domain.InResultSetByGeometry
import de.ii.xtraplatform.cql.domain.Property
import de.ii.xtraplatform.cql.domain.ScalarLiteral
import de.ii.xtraplatform.crs.domain.EpsgCrs
import de.ii.xtraplatform.features.domain.ImmutableFeatureSchema
import de.ii.xtraplatform.features.domain.ImmutableMultiFeatureQuery
import de.ii.xtraplatform.features.domain.ImmutableSubQuery
import de.ii.xtraplatform.features.domain.MappingOperationResolver
import de.ii.xtraplatform.features.domain.MappingRulesDeriver
import de.ii.xtraplatform.features.domain.MultiFeatureQuery
import de.ii.xtraplatform.features.domain.SchemaBase
import de.ii.xtraplatform.features.domain.SchemaBase.Type
import de.ii.xtraplatform.features.json.app.DecoderFactoryJson
import de.ii.xtraplatform.features.sql.domain.ImmutableQueryGeneratorSettings
import de.ii.xtraplatform.features.sql.domain.ImmutableSqlPathDefaults
import de.ii.xtraplatform.features.sql.domain.SqlClient
import de.ii.xtraplatform.features.sql.domain.SqlDialect
import de.ii.xtraplatform.features.sql.domain.SqlDialectPgis
import de.ii.xtraplatform.features.sql.domain.SqlGeometryTests
import de.ii.xtraplatform.features.sql.domain.SqlPathParser
import de.ii.xtraplatform.features.sql.domain.SqlQueryMapping
import de.ii.xtraplatform.features.sql.domain.SqlRow
import spock.lang.Shared
import spock.lang.Specification

import java.util.concurrent.CompletableFuture
import java.util.function.Function
import java.util.function.Supplier

class ResultSetMaterializerGeometrySpec extends Specification {

    @Shared
    Map<String, SqlQueryMapping> mappings = [:]
    @Shared
    FilterEncoderSql filterEncoder
    @Shared
    SqlDialect dialectWithoutGeometryTests
    @Shared
    FilterEncoderSql filterEncoderWithoutGeometryTests

    def setupSpec() {
        def cql = new CqlImpl()
        def pathParser = new SqlPathParser(new ImmutableSqlPathDefaults.Builder().build(), cql,
                Map.of("JSON", new DecoderFactoryJson(), "EXPRESSION", new DecoderFactorySqlExpression()))
        def mappingDeriver = new SqlMappingDeriver(pathParser, new ImmutableQueryGeneratorSettings.Builder().build())
        def resolver = new MappingOperationResolver()
        def rulesDeriver = new MappingRulesDeriver()

        def prop = { String sourcePath -> new ImmutableFeatureSchema.Builder().sourcePath(sourcePath).type(Type.STRING) }
        def geometry = { String sourcePath -> new ImmutableFeatureSchema.Builder().sourcePath(sourcePath).type(Type.GEOMETRY) }

        def producer = new ImmutableFeatureSchema.Builder()
                .name("flurstueck").sourcePath("/o11001").type(Type.OBJECT)
                .putProperties2("id", prop("objid").role(SchemaBase.Role.ID))
                .putProperties2("flaeche", geometry("wkb_geometry").role(SchemaBase.Role.PRIMARY_GEOMETRY))
                .putProperties2("bez", prop("bez"))
                .build()

        def consumer = new ImmutableFeatureSchema.Builder()
                .name("gebaeude").sourcePath("/o31001").type(Type.OBJECT)
                .putProperties2("id", prop("objid").role(SchemaBase.Role.ID))
                .putProperties2("position", geometry("wkb_geometry").role(SchemaBase.Role.PRIMARY_GEOMETRY))
                .build()

        [producer, consumer].each { schema ->
            def resolved = schema.accept(resolver, List.of())
            mappings[schema.getName()] = mappingDeriver.derive(resolved.accept(rulesDeriver), resolved).get(0)
        }

        filterEncoder = new FilterEncoderSql(EpsgCrs.of(25832), new SqlDialectPgis(), null, null, cql, List.of(), null,
                { type -> Optional.ofNullable(mappings[type]) } as Function)

        // like Oracle: neither geometry tests nor result-set tables
        dialectWithoutGeometryTests = new SqlDialectPgis() {
            @Override
            Optional<SqlGeometryTests> getGeometryTests() {
                return Optional.empty()
            }

            @Override
            boolean supportsResultSetTables() {
                return false
            }
        }
        filterEncoderWithoutGeometryTests = new FilterEncoderSql(EpsgCrs.of(25832), dialectWithoutGeometryTests, null, null, cql,
                List.of(), null, { type -> Optional.ofNullable(mappings[type]) } as Function)
    }

    static InResultSetByGeometry fs(double tolerance) {
        def node = InResultSetByGeometry.of(Property.of("position"), "fs", tolerance, Optional.empty())
        return new ImmutableInResultSetByGeometry.Builder()
                .from(node)
                .args(node.getArgs())
                .producerType("flurstueck")
                .producerFilter(Eq.of(Property.of("bez"), ScalarLiteral.of("Flur 1")))
                .build()
    }

    static MultiFeatureQuery query(Cql2Expression filter, String type = "gebaeude") {
        return ImmutableMultiFeatureQuery.builder()
                .addQueries(ImmutableSubQuery.builder().collectionId("c").type(type).addFilters(filter).build())
                .build()
    }

    CompletableFuture<Collection<SqlRow>> rows(Object... values) {
        return CompletableFuture.completedFuture(values.collect { value -> Stub(SqlRow) { getValues() >> [value] } })
    }

    CompletableFuture<Collection<SqlRow>> privilege(boolean canCreate) {
        def row = Stub(SqlRow) {
            getValues() >> ["public", String.valueOf(canCreate)]
        }
        return CompletableFuture.completedFuture([row])
    }

    CompletableFuture<Collection<SqlRow>> none() {
        return CompletableFuture.completedFuture([])
    }

    def 'with a tolerance, the ids, the extent and the prepared member geometries are materialized once'() {
        given:
        def sqlClient = Mock(SqlClient)
        def created = []
        def materializer = new ResultSetMaterializer({ -> sqlClient } as Supplier, filterEncoder, 100000, new SqlDialectPgis())

        when:
        def result = materializer.materialize(query(fs(0.02d)), created)

        then:
        1 * sqlClient.run({ it.startsWith("SELECT A.objid FROM o11001 A WHERE A.bez = 'Flur 1'") }, _) >> rows("a", "b")

        then: 'the extent and the table read the members by their ids'
        1 * sqlClient.run("SELECT ST_Extent(A.wkb_geometry) FROM o11001 A WHERE A.objid IN ('a', 'b')", _) >> rows("BOX(100 200,300 400)")
        1 * sqlClient.run({ it.contains("has_schema_privilege") }, _) >> privilege(true)
        1 * sqlClient.run({ it.startsWith("CREATE UNLOGGED TABLE _rs_mat_") && it.contains("_fs_g0 AS (SELECT _rsg.rs_geometry,") && it.contains("WHERE A.objid IN ('a', 'b')") }, _) >> none()
        1 * sqlClient.run({ it ==~ /CREATE INDEX ON _rs_mat_\w+_fs_g0 USING GIST \(rs_geometry\)/ }, _) >> none()
        0 * sqlClient.run(_, _)

        and:
        def node = (InResultSetByGeometry) result.getQueries().get(0).getFilters().get(0)
        node.getMaterializedValues().get() == ["a", "b"]
        node.getMaterializedExtent().get() == [100d, 200d, 300d, 400d]
        node.getMaterializedGeometryTable().get() ==~ /_rs_mat_[0-9a-f]+_\d+_fs_g0/
        created == [node.getMaterializedGeometryTable().get()]
    }

    def 'without a tolerance, the member geometries are only linearized'() {
        given:
        def sqlClient = Mock(SqlClient)
        def created = []
        def materializer = new ResultSetMaterializer({ -> sqlClient } as Supplier, filterEncoder, 100000, new SqlDialectPgis())

        when:
        def result = materializer.materialize(query(fs(0.0d)), created)

        then:
        1 * sqlClient.run({ it.startsWith("SELECT A.objid FROM o11001 A") }, _) >> rows("a")
        1 * sqlClient.run({ it.startsWith("SELECT ST_Extent(") }, _) >> rows("BOX(100 200,300 400)")
        1 * sqlClient.run({ it.contains("has_schema_privilege") }, _) >> privilege(true)
        1 * sqlClient.run({ it.startsWith("CREATE UNLOGGED TABLE") && it.contains("_fs_g0 AS (SELECT CASE WHEN ST_HasArc(") && !it.contains("rs_shrunk") }, _) >> none()
        1 * sqlClient.run({ it.startsWith("CREATE INDEX ON") }, _) >> none()
        0 * sqlClient.run(_, _)

        and:
        def node = (InResultSetByGeometry) result.getQueries().get(0).getFilters().get(0)
        node.getMaterializedExtent().get() == [100d, 200d, 300d, 400d]
        node.getMaterializedGeometryTable().isPresent()
        created == [node.getMaterializedGeometryTable().get()]
    }

    def 'an empty set needs neither extent nor table'() {
        given:
        def sqlClient = Mock(SqlClient)
        def materializer = new ResultSetMaterializer({ -> sqlClient } as Supplier, filterEncoder, 100000, new SqlDialectPgis())

        when:
        def result = materializer.materialize(query(fs(0.02d)))

        then:
        1 * sqlClient.run({ it.startsWith("SELECT A.objid FROM o11001 A") }, _) >> none()
        0 * sqlClient.run(_, _)

        and:
        def node = (InResultSetByGeometry) result.getQueries().get(0).getFilters().get(0)
        node.getMaterializedValues().get() == []
        node.getMaterializedExtent().isEmpty()
    }

    def 'members without geometries have an empty extent and need no table'() {
        given:
        def sqlClient = Mock(SqlClient)
        def materializer = new ResultSetMaterializer({ -> sqlClient } as Supplier, filterEncoder, 100000, new SqlDialectPgis())

        when:
        def result = materializer.materialize(query(fs(0.02d)))

        then:
        1 * sqlClient.run({ it.startsWith("SELECT A.objid FROM o11001 A") }, _) >> rows("a")
        1 * sqlClient.run({ it.startsWith("SELECT ST_Extent(") }, _) >> rows(new Object[]{null})
        0 * sqlClient.run(_, _)

        and:
        def node = (InResultSetByGeometry) result.getQueries().get(0).getFilters().get(0)
        node.getMaterializedExtent().get() == []
        filterEncoder.encode(node, mappings["gebaeude"]) == "1 = 0"
    }

    def 'two tolerances share the ids and the extent, but not the table'() {
        given:
        def sqlClient = Mock(SqlClient)
        def created = []
        def materializer = new ResultSetMaterializer({ -> sqlClient } as Supplier, filterEncoder, 100000, new SqlDialectPgis())

        when:
        def result = materializer.materialize(query(And.of(fs(0.02d), fs(0.05d))), created)

        then:
        1 * sqlClient.run({ it.startsWith("SELECT A.objid FROM o11001 A") }, _) >> rows("a")
        1 * sqlClient.run({ it.startsWith("SELECT ST_Extent(") }, _) >> rows("BOX(100 200,300 400)")
        2 * sqlClient.run({ it.contains("has_schema_privilege") }, _) >> privilege(true)
        1 * sqlClient.run({ it.startsWith("CREATE UNLOGGED TABLE") && it.contains("_fs_g0 AS") && it.contains("ST_Buffer(_g, -0.02)") }, _) >> none()
        1 * sqlClient.run({ it.startsWith("CREATE UNLOGGED TABLE") && it.contains("_fs_g1 AS") && it.contains("ST_Buffer(_g, -0.05)") }, _) >> none()
        2 * sqlClient.run({ it.startsWith("CREATE INDEX ON") }, _) >> none()
        0 * sqlClient.run(_, _)

        and:
        def nodes = ((And) result.getQueries().get(0).getFilters().get(0)).getArgs().collect { (InResultSetByGeometry) it }
        nodes*.getMaterializedGeometryTable()*.get()*.replaceAll(/.*_/, "") == ["g0", "g1"]
        created.size() == 2
    }

    def 'without the privilege to create tables, the members are prepared per pair'() {
        given:
        def sqlClient = Mock(SqlClient)
        def created = []
        def materializer = new ResultSetMaterializer({ -> sqlClient } as Supplier, filterEncoder, 100000, new SqlDialectPgis())

        when:
        def result = materializer.materialize(query(fs(0.02d)), created)

        then:
        1 * sqlClient.run({ it.startsWith("SELECT A.objid FROM o11001 A") }, _) >> rows("a")
        1 * sqlClient.run({ it.startsWith("SELECT ST_Extent(") }, _) >> rows("BOX(100 200,300 400)")
        1 * sqlClient.run({ it.contains("has_schema_privilege") }, _) >> privilege(false)
        0 * sqlClient.run(_, _)

        and:
        def node = (InResultSetByGeometry) result.getQueries().get(0).getFilters().get(0)
        node.getMaterializedExtent().isPresent()
        node.getMaterializedGeometryTable().isEmpty()
        created.isEmpty()
    }

    def 'a spatial set in the filter of another producer is materialized before that producer runs'() {
        given: 'the buildings on the selected parcels, and the consumer of their ids'
        def geb = new ImmutableInResultSet.Builder()
                .from(InResultSet.of("id", "geb"))
                .producerType("gebaeude")
                .producerFilter(fs(0.02d))
                .build()
        def sqlClient = Mock(SqlClient)
        def created = []
        def materializer = new ResultSetMaterializer({ -> sqlClient } as Supplier, filterEncoder, 100000, new SqlDialectPgis())

        when:
        def result = materializer.materialize(query(geb), created)

        then:
        1 * sqlClient.run({ it.startsWith("SELECT A.objid FROM o11001 A") }, _) >> rows("a")
        1 * sqlClient.run({ it.startsWith("SELECT ST_Extent(") }, _) >> rows("BOX(100 200,300 400)")
        1 * sqlClient.run({ it.contains("has_schema_privilege") }, _) >> privilege(true)
        1 * sqlClient.run({ it.startsWith("CREATE UNLOGGED TABLE") }, _) >> none()
        1 * sqlClient.run({ it.startsWith("CREATE INDEX ON") }, _) >> none()

        then: 'the producer of the buildings reads the prepared parcels'
        1 * sqlClient.run({ it.startsWith("SELECT A.objid FROM o31001 A WHERE (A.wkb_geometry && ST_MakeEnvelope(99.98, 199.98, 300.02, 400.02, 25832) AND EXISTS (SELECT 1 FROM _rs_mat_") }, _) >> rows("g1", "g2")
        0 * sqlClient.run(_, _)

        and:
        ((InResultSet) result.getQueries().get(0).getFilters().get(0)).getMaterializedValues().get() == ["g1", "g2"]
    }

    def 'a dialect without geometry tests materializes only the ids and then reports that the predicate is not supported'() {
        given:
        def sqlClient = Mock(SqlClient)
        def created = []
        def materializer = new ResultSetMaterializer({ -> sqlClient } as Supplier, filterEncoderWithoutGeometryTests, 100000,
                dialectWithoutGeometryTests)

        when:
        def result = materializer.materialize(query(fs(0.02d)), created)

        then: 'no extent and no table'
        1 * sqlClient.run({ it.startsWith("SELECT A.objid FROM o11001 A WHERE A.bez = 'Flur 1'") }, _) >> rows("a")
        0 * sqlClient.run(_, _)
        created.isEmpty()

        when:
        def node = (InResultSetByGeometry) result.getQueries().get(0).getFilters().get(0)
        filterEncoderWithoutGeometryTests.encode(node, mappings["gebaeude"])

        then:
        node.getMaterializedExtent().isEmpty()
        node.getMaterializedGeometryTable().isEmpty()
        def e = thrown(IllegalArgumentException)
        e.message == "Filter is invalid. inResultSetByGeometry is not supported by this feature provider."
    }

    def 'a dialect without geometry tests rejects a spatial set in the filter of another producer before that producer runs'() {
        given:
        def geb = new ImmutableInResultSet.Builder()
                .from(InResultSet.of("id", "geb"))
                .producerType("gebaeude")
                .producerFilter(fs(0.02d))
                .build()
        def sqlClient = Mock(SqlClient)
        def created = []
        def materializer = new ResultSetMaterializer({ -> sqlClient } as Supplier, filterEncoderWithoutGeometryTests, 100000,
                dialectWithoutGeometryTests)

        when:
        materializer.materialize(query(geb), created)

        then:
        1 * sqlClient.run({ it.startsWith("SELECT A.objid FROM o11001 A") }, _) >> rows("a")
        0 * sqlClient.run(_, _)
        def e = thrown(IllegalArgumentException)
        e.message.contains("inResultSetByGeometry is not supported")
        created.isEmpty()
    }
}
