/*
 * Copyright 2026 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.features.sql.app

import com.google.common.collect.ImmutableMap
import de.ii.xtraplatform.cql.app.CqlImpl
import de.ii.xtraplatform.cql.domain.*
import de.ii.xtraplatform.crs.domain.OgcCrs
import de.ii.xtraplatform.features.domain.*
import de.ii.xtraplatform.features.domain.transform.WithoutProperties
import de.ii.xtraplatform.features.json.app.DecoderFactoryJson
import de.ii.xtraplatform.features.sql.domain.*
import spock.lang.Shared
import spock.lang.Specification

/** A query that selects properties only reads the columns and tables of these properties. */
class SqlQueryTemplatesSelectorSpec extends Specification {

    static final String TYPE = "test"

    @Shared
    Map<String, DecoderFactory> subDecoders
    @Shared
    SqlMappingDeriver mappingDeriver
    @Shared
    SqlQueryTemplatesDeriver templatesDeriver

    def setupSpec() {
        def cql = new CqlImpl()
        subDecoders = Map.of("JSON", new DecoderFactoryJson(), "EXPRESSION", new DecoderFactorySqlExpression())
        def pathParser = new SqlPathParser(new ImmutableSqlPathDefaults.Builder().build(), cql, subDecoders)
        mappingDeriver = new SqlMappingDeriver(pathParser, new ImmutableQueryGeneratorSettings.Builder().build())
        def filterEncoder = new FilterEncoderSql(OgcCrs.CRS84, new SqlDialectPgis(), null, null, cql, null)
        templatesDeriver = new SqlQueryTemplatesDeriver(filterEncoder, new SqlDialectPgis(), true, false, Optional.empty())
    }

    static FeatureSchema schema(String name) {
        return FeatureSchemaFixtures.fromYaml(name).accept(new MappingOperationResolver(), List.of())
    }

    Tuple2<SqlQueryTemplatesSelector, List<SqlQueryTemplates>> selector(String name) {
        // the rules of this fixture belong to another schema
        def schema = schema(name == "pfs_plan-hatObjekt" ? "pfs_plan-hatObjekt-2" : name)
        def mappings = mappingDeriver.derive(MappingRuleFixtures.fromYaml(name), schema)
        def templates = mappings.collect { templatesDeriver.derive(it) }
        def selector = new SqlQueryTemplatesSelector(Map.of(TYPE, mappings), Map.of(TYPE, templates),
                templatesDeriver, { SchemaMapping.of(schema) }, subDecoders)
        return new Tuple2<>(selector, templates)
    }

    static TypeQuery query(List<String> fields) {
        return ImmutableFeatureQuery.builder().type(TYPE).fields(fields).build()
    }

    static List<String> sql(List<SqlQueryTemplates> templates, List<SortKey> sortKeys = [], Cql2Expression filter = null) {
        return templates.collectMany { t ->
            t.valueQueryTemplates.collect {
                it.generateValueQuery(0, 0, sortKeys, Optional.ofNullable(filter), false, Optional.<Tuple<Object, Object>> empty(), ImmutableMap.of())
                        // expressions are numbered across all feature types
                        .replaceAll(/SQL__\d+/, "SQL__1")
            }
        }
    }

    def 'all templates are used, if all properties are selected: #fields'() {
        given:
        def (selector, templates) = selector("nested_joins")

        expect:
        selector.select(query(fields)).is(templates)

        where:
        fields << [["*"], [], ["id", "*"]]
    }

    def 'only the columns and tables of the selected properties are read: #name #fields'() {
        given:
        def (selector, templates) = selector(name)

        expect:
        sql(selector.select(query(fields))) == expected

        where:
        name                | fields                                        || expected
        "simple_expression" | ["id"]                                        || ["SELECT A.id AS SKEY, A.id FROM eignungsflaeche A ORDER BY 1"]
        "simple_expression" | ["label"]                                     || ["SELECT A.id AS SKEY, A.id, (CASE WHEN A.fsn__nen IS NOT NULL THEN A.fsn__zae||'/'||A.fsn__nen ELSE fsn__zae END) AS SQL__1 FROM eignungsflaeche A ORDER BY 1"]
        "simple_connector"  | ["id"]                                        || ["SELECT A.id AS SKEY, A.id FROM eignungsflaeche A ORDER BY 1"]
        "simple_connector"  | ["kennung"]                                   || ["SELECT A.id AS SKEY, A.id, A.osirisobjekt FROM eignungsflaeche A ORDER BY 1"]
        "nested_joins"      | ["id"]                                        || ["SELECT A.id AS SKEY, A.id FROM observationsubject A ORDER BY 1"]
        "nested_joins"      | ["filterValues.type"]                         || ["SELECT A.id AS SKEY, A.id FROM observationsubject A ORDER BY 1",
                                                                                "SELECT A.id AS SKEY, B.id AS SKEY_1, B._type FROM observationsubject A JOIN observationsubject_filtervalues B ON (A.id=B.observationsubjectid) ORDER BY 1,2"]
    }

    def 'the table of an object is read without columns, if only a nested object is selected'() {
        given:
        def (selector, templates) = selector("nested_joins")

        when:
        def selected = selector.select(query(["filterValues.filterValueProperty.title"]))

        then:
        sql(selected) == ["SELECT A.id AS SKEY, A.id FROM observationsubject A ORDER BY 1",
                          "SELECT A.id AS SKEY, B.id AS SKEY_1 FROM observationsubject A JOIN observationsubject_filtervalues B ON (A.id=B.observationsubjectid) ORDER BY 1,2",
                          "SELECT A.id AS SKEY, B.id AS SKEY_1, C.id AS SKEY_2, C.symbol FROM observationsubject A JOIN observationsubject_filtervalues B ON (A.id=B.observationsubjectid) JOIN observedproperty C ON (B.filtervalueproperty_fk=C.code) ORDER BY 1,2,3"]

        and: 'the tables describe the columns of the queries'
        selected[0].mapping.tables*.columns*.name == [["id"], [], ["symbol"]]
    }

    def 'an object is selected with all its properties'() {
        given:
        def (selector, templates) = selector("nested_joins")

        expect:
        sql(selector.select(query(["filterValues"]))) == sql(templates)
    }

    def 'filters and sort keys can use properties that are not selected'() {
        given:
        def (selector, templates) = selector("simple_filter_scopes")
        def filter = Eq.of(Property.of("planid"), ScalarLiteral.of("foo"))

        when:
        def all = sql(templates, [], filter)
        def selected = sql(selector.select(query(["id"])), [], filter)

        then:
        selected.size() == 1
        selected[0].contains("foo")
        selected[0].substring(selected[0].indexOf(" FROM ")) == all[0].substring(all[0].indexOf(" FROM "))

        when:
        def (selector2, templates2) = this.selector("simple_expression")
        def sorted = selector2.select(query(["id"]))

        then:
        sorted[0].mapping.tables[0].columns*.name == ["id"]
        sorted[0].mapping.getColumnForValue("label").isPresent()
        sql(sorted, [SortKey.of("created")]) == sql(templates2, [SortKey.of("created")]).collect { it.replaceAll(/, \(CASE .* END\) AS SQL__1/, "") }
    }

    def 'geometries are not read, if they are not selected: #name'() {
        given:
        def (selector, templates) = selector(name)
        def isSpatial = { SqlQuerySchema table -> table.columns.any { it.type == SchemaBase.Type.GEOMETRY } }
        def fields = SchemaMapping.of(schema(name)).targetSchema.properties.findAll { !it.isSpatial() }.collect { it.fullPathAsString }

        expect:
        !fields.isEmpty()
        templates.any { it.mapping.tables.any(isSpatial) }
        !selector.select(query(fields)).any { it.mapping.tables.any(isSpatial) }

        where:
        name << GEOMETRY_FIXTURES
    }

    static final List<String> FIXTURES = new File("../xtraplatform-features/src/testFixtures/resources/mapping-rules").list()
            .findAll { new File("../xtraplatform-features/src/testFixtures/resources/feature-schemas", it).exists() }
            .collect { it - ".yml" }.sort()

    static final List<String> GEOMETRY_FIXTURES = ["concat_root_objects", "strassen_unfaelle2"]

    def 'no value of a selected property is lost: #name'() {
        given:
        def (selector, templates) = selector(name)
        def mapping = SchemaMapping.of(schema(name == "pfs_plan-hatObjekt" ? "pfs_plan-hatObjekt-2" : name))
        def paths = { List<SqlQueryTemplates> ts ->
            ts.collect { t -> t.mapping.tables.collectMany { table -> table.columns.collect { resolve(table, it) } } as Set }
        }
        def all = paths(templates)

        expect:
        mapping.targetSchema.allNestedProperties.findAll { it.isValue() }.every { property ->
            def field = property.fullPathAsString
            def needed = mapping.getSourcePaths(mapping.targetSchema.accept(new WithoutProperties([field], false)))
            def selected = paths(selector.select(query([field])))

            return (0..<all.size()).every { i ->
                def mustRead = all[i].findAll { column -> needed.any { it.size() >= column.size() && it.subList(0, column.size()) == column } }
                assert selected[i].containsAll(mustRead): "$name $field"
                return true
            }
        }

        where:
        name << FIXTURES
    }

    List<String> resolve(SqlQuerySchema table, SqlQueryColumn column) {
        def connector = column.getOperationParameter(SqlQueryColumn.Operation.CONNECTOR)
        return connector.isPresent()
                ? subDecoders.get(connector.get()).resolvePath(table.getColumnPath(column))
                : table.getColumnPath(column)
    }
}
