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
import de.ii.xtraplatform.cql.domain.Property
import de.ii.xtraplatform.cql.domain.ScalarLiteral
import de.ii.xtraplatform.crs.domain.OgcCrs
import de.ii.xtraplatform.features.domain.FeatureSchema
import de.ii.xtraplatform.features.domain.FeatureSchemaFixtures
import de.ii.xtraplatform.features.domain.ImmutableFeatureSchema
import de.ii.xtraplatform.features.domain.MappingOperationResolver
import de.ii.xtraplatform.features.domain.MappingRulesDeriver
import de.ii.xtraplatform.features.domain.SchemaBase
import de.ii.xtraplatform.features.json.app.DecoderFactoryJson
import de.ii.xtraplatform.features.sql.domain.ImmutableQueryGeneratorSettings
import de.ii.xtraplatform.features.sql.domain.ImmutableSqlPathDefaults
import de.ii.xtraplatform.features.sql.domain.SqlDialectPgis
import de.ii.xtraplatform.features.sql.domain.SqlPathParser
import de.ii.xtraplatform.features.sql.domain.SqlQueryMapping
import spock.lang.Shared
import spock.lang.Specification

import java.util.function.Function

/** The main table is the table of the feature type, also if no property is a column of the table. */
class SqlMainTableSpec extends Specification {

    static final FeatureSchema JOINED_ONLY = FeatureSchemaFixtures.fromYaml("main_table_without_columns")

    @Shared
    SqlMappingDeriver mappingDeriver
    @Shared
    SqlQueryTemplatesDeriver templatesDeriver
    @Shared
    AggregateStatsQueryGenerator statsGenerator

    def setupSpec() {
        def cql = new CqlImpl()
        def pathParser = new SqlPathParser(new ImmutableSqlPathDefaults.Builder().build(), cql,
                Map.of("JSON", new DecoderFactoryJson(), "EXPRESSION", new DecoderFactorySqlExpression()))
        def filterEncoder = new FilterEncoderSql(OgcCrs.CRS84, new SqlDialectPgis(), null, null, cql, List.of(), null,
                { type -> Optional.empty() } as Function, Map.of())
        mappingDeriver = new SqlMappingDeriver(pathParser, new ImmutableQueryGeneratorSettings.Builder().build())
        templatesDeriver = new SqlQueryTemplatesDeriver(filterEncoder, new SqlDialectPgis(), true, false, Optional.empty())
        statsGenerator = new AggregateStatsQueryGenerator(new SqlDialectPgis(), filterEncoder)
    }

    SqlQueryMapping mapping(FeatureSchema schema) {
        def resolved = schema.accept(new MappingOperationResolver(), List.of())
        def mappings = mappingDeriver.derive(resolved.accept(new MappingRulesDeriver()), resolved)
        assert mappings.size() == 1
        return mappings.get(0)
    }

    static String metaQuery(SqlQueryTemplates templates, Eq filter) {
        return templates.getMetaQueryTemplate()
                .generateMetaQuery(10, 0, 0, List.of(), Optional.ofNullable(filter), Map.of(), false, true, false, true)
    }

    static List<String> valueQueries(SqlQueryTemplates templates) {
        return templates.getValueQueryTemplates()
                .collect { it.generateValueQuery(0, 0, List.of(), Optional.empty(), false, Optional.empty(), Map.of()) }
    }

    def 'the main table is the table of the feature type'() {

        when:
        def mapping = mapping(JOINED_ONLY)

        then:
        mapping.getMainTable().getName() == "building"
        mapping.getMainTable().getFilter().isPresent()
        mapping.getTables().collect { it.getName() } == ["building", "cityobject", "address"]
    }

    def 'the features are counted in the main table'() {

        when:
        String actual = metaQuery(templatesDeriver.derive(mapping(JOINED_ONLY)), null)

        then:
        actual.contains("(SELECT A.id AS SKEY FROM building A WHERE A.objectclass_id = 26 ORDER BY SKEY LIMIT 10)")
        actual.contains("(SELECT A.id AS SKEY FROM building A WHERE A.objectclass_id = 26 ORDER BY 1)")
    }

    def 'the features are filtered in the main table'() {

        when:
        String actual = metaQuery(templatesDeriver.derive(mapping(JOINED_ONLY)),
                Eq.of(Property.of("id"), ScalarLiteral.of("foo")))

        then:
        actual.contains("FROM building A WHERE (A.objectclass_id = 26 AND A.id IN (SELECT AA.id FROM building AA JOIN cityobject AB ON (AA.id=AB.id) WHERE AB.gmlid = 'foo'))")
    }

    def 'the features are read from the main table'() {

        given:
        def templates = templatesDeriver.derive(mapping(JOINED_ONLY))

        when:
        List<String> actual = valueQueries(templates)

        then: 'the first query provides the features, the others their properties'
        actual.size() == 3
        actual[0] == "SELECT A.id AS SKEY FROM building A WHERE (A.objectclass_id = 26) ORDER BY 1"
        actual[1].contains("FROM building A JOIN cityobject B ON (A.id=B.id) WHERE (A.objectclass_id = 26)")
        actual[2].contains("FROM building A JOIN address B ON (A.id=B.building_id) WHERE (A.objectclass_id = 26)")

        and:
        templates.getMapping().getMainTable().getName() == "building"
    }

    def 'the statistics are computed from the main table'() {

        given:
        def mapping = mapping(JOINED_ONLY)
        def geometry = mapping.getColumnForPrimaryGeometry().get()
        def instant = mapping.getColumnForPrimaryInstant().get()

        expect:
        statsGenerator.getCountQuery(mapping) == "SELECT COUNT(*) FROM building A WHERE A.objectclass_id = 26"
        statsGenerator.getSpatialExtentQuery(mapping, geometry.first(), geometry.second(), false)
                .contains("FROM building A JOIN cityobject B ON (A.id=B.id) WHERE A.objectclass_id = 26")
        statsGenerator.getTemporalExtentQuery(mapping, instant.first(), instant.second())
                .contains("FROM building A JOIN cityobject B ON (A.id=B.id) WHERE A.objectclass_id = 26")
    }

    def 'the features are read from the main table, if its columns are only used in filters'() {

        given:
        def schema = new ImmutableFeatureSchema.Builder()
                .from(JOINED_ONLY)
                .putProperties2("height", new ImmutableFeatureSchema.Builder()
                        .sourcePath("measured_height")
                        .type(SchemaBase.Type.FLOAT)
                        .addExcludedScopes(SchemaBase.Scope.RETURNABLE, SchemaBase.Scope.RECEIVABLE))
                .build()

        when:
        def templates = templatesDeriver.derive(mapping(schema))

        then:
        templates.getMapping().getMainTable().getName() == "building"
        valueQueries(templates)[0] == "SELECT A.id AS SKEY FROM building A WHERE (A.objectclass_id = 26) ORDER BY 1"
    }
}
