/*
 * Copyright 2026 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.features.sql.app

import de.ii.xtraplatform.cql.app.CqlImpl
import de.ii.xtraplatform.crs.domain.OgcCrs
import de.ii.xtraplatform.features.domain.*
import de.ii.xtraplatform.features.domain.transform.ImplicitMappingResolver
import de.ii.xtraplatform.features.domain.transform.WithScope
import de.ii.xtraplatform.features.domain.transform.WithoutProperties
import de.ii.xtraplatform.features.json.app.DecoderFactoryJson
import de.ii.xtraplatform.features.sql.domain.*
import de.ii.xtraplatform.geometries.domain.transcode.wktwkb.WkbDialect
import groovy.json.JsonOutput
import spock.lang.Shared
import spock.lang.Specification

import java.time.ZoneId

/**
 * A query that selects properties returns the same features, whether the rows contain all columns
 * or only the columns of the selected properties. The rows are generated for the tables of the
 * feature type, then decoded and mapped in the same way as the result of a query.
 */
class SqlQueryTemplatesSelectorFeaturesSpec extends Specification {

    static final String TYPE = "test"

    static final List<String> SCHEMAS = [
            "coalesce_objects", "coalesce_values", "concat_root_joins", "concat_root_objects",
            "concat_values", "concat_values_with_join", "gemeinde_bezeichnung", "join_sortKey", "landcoverunit",
            "merge", "merge_connector", "merge_object_connector", "nested_joins", "nested_value_array",
            "object_array", "object_connector", "object_without_sourcePath",
            "object_without_sourcePath_with_nested_join", "okstra_abschnitt", "pfs_plan-hatObjekt-2",
            "pfs_plan-hatObjekt-embedded", "self_joins", "self_joins_filter",
            "self_joins_with_nested_duplicate_join", "simple", "simple_connector", "simple_expression",
            "simple_filter", "strassen_unfaelle2", "value_array", "value_ref"]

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

    def 'the features are the same: #name'() {
        given:
        def schema = FeatureSchemaFixtures.fromYaml(name)
                .accept(new MappingOperationResolver(true), List.of())
                .accept(new ImplicitMappingResolver(), List.of())
                .accept(new ConstantsResolver(), List.of())
                .accept(new MappingOperationResolver(), List.of())
                .accept(new WithScope(SchemaBase.Scope.RETURNABLE))
        if (name == "coalesce_values") {
            // the coalesce transformer only accepts values in an array, the columns of a table are not wrapped in one
            schema = schema.accept(new ImplicitMappingResolver(), List.of())
        }
        def mappings = mappingDeriver.derive(schema.accept(new MappingRulesDeriver()), schema)
        def templates = mappings.collect { templatesDeriver.derive(it) }
        def selector = new SqlQueryTemplatesSelector([(TYPE): mappings], [(TYPE): templates],
                templatesDeriver, { SchemaMapping.of(schema) }, subDecoders)
        def properties = schema.allNestedProperties*.fullPathAsString
        // in the API the branches of a concat or coalesce are one property
        def names = properties.collect { it.replaceAll(/(^|\.)\d+_/, '$1') }.unique()
        def selections = (properties + names).unique().collect { [it] } + [names, names.take(1) + names.takeRight(1)].unique()
        int fewerColumns = 0
        int withValues = 0

        expect:
        !mappings.isEmpty()
        [0, 1, 2, 3].every { seed ->
            def rows = rows(templates, SchemaMapping.of(schema), seed)

            selections.every { selection ->
                def query = ImmutableFeatureQuery.builder().type(TYPE).fields(expand(selection, schema)).build()
                def selected = selector.select(query)
                def selectedRows = select(rows, selected)
                def expected = features(rows*.row, schema, mappings, query)
                def actual = features(selectedRows, schema, mappings, query)

                fewerColumns += selectedRows.sum { it.values.size() } < rows.sum { it.row.values.size() } ? 1 : 0
                withValues += expected.size() > features(rows*.row, schema, mappings, NO_PROPERTIES).size() ? 1 : 0
                assert actual == expected: "$name $selection"
                return true
            }
        }

        and: 'the comparison covers selections with fewer columns and with values'
        properties.size() == 1 || (fewerColumns > 0 && withValues > 0)

        where:
        name << SCHEMAS
    }

    static final FeatureQuery NO_PROPERTIES = ImmutableFeatureQuery.builder().type(TYPE).fields(["-"]).build()

    /** see FeatureProviderSql.preprocessQuery() */
    static List<String> expand(List<String> fields, FeatureSchema schema) {
        def paths = schema.allNestedProperties*.fullPathAsString
        def expanded = fields.collectMany { f ->
            int i = f.lastIndexOf('.') + 1
            paths.contains(f) ? [f] : paths.findAll { it.matches(f.substring(0, i) + "[0-9]+_" + f.substring(i)) }
        }
        return expanded.isEmpty() ? fields : expanded
    }

    static class TableRow {
        int mainTable
        int table
        Row row
    }

    static class Row implements SqlRow {
        SqlQuerySchema table
        List<Comparable<?>> ids
        List<Object> values

        @Override
        List<Object> getValues() { return values }

        @Override
        String getName() { return table.name }

        @Override
        List<String> getPath() { return table.fullPath }

        @Override
        List<Comparable<?>> getIds() { return ids }

        @Override
        Optional<String> getType() { return Optional.of(TYPE) }

        @Override
        List<List<String>> getColumnPaths() { return table.columnPaths }

        @Override
        boolean isSpatialColumn(int i) { return table.columns[i].type == SchemaBase.Type.GEOMETRY }

        @Override
        boolean isSubDecoderColumn(int i) { return connector(table.columns[i]).isPresent() }

        @Override
        String getSubDecoder(int i) { return connector(table.columns[i]).orElse("") }

        @Override
        int getSchemaIndex(int i) { return table.columns[i].schemaIndex }
    }

    static Optional<String> connector(SqlQueryColumn column) {
        return column.getOperationParameter(SqlQueryColumn.Operation.CONNECTOR)
    }

    /** Two features per main table with two rows per joined table, some values are null. */
    List<TableRow> rows(List<SqlQueryTemplates> templates, SchemaMapping mapping, int seed) {
        List<TableRow> rows = []
        templates.eachWithIndex { t, main ->
            def tables = t.mapping.tables
            def parents = tables.indices.collect { i ->
                (0..<i).findAll { isNested(tables[i], tables[it]) }.max { tables[it].fullPath.size() }
            }
            def depths = tables.collect { it.sortKeys.size() }
            Closure<Void> add
            add = { int i, List<Integer> ids ->
                rows << new TableRow(mainTable: main, table: i, row: new Row(table: tables[i], ids: ids,
                        values: tables[i].columns.collect { value(tables[i], it, ids, mapping, seed) }))
                tables.indices.findAll { it > 0 && parents[it] == i }.each { child ->
                    ([[1, 2]] * (depths[child] - ids.size())).combinations().collect { it.reverse() }.sort { it.join("") }
                            .each { add(child, ids + it) }
                }
            }
            [1, 2].each { add(0, [main * 10 + it]) }
        }
        assert rows*.table.unique().size() == templates*.mapping*.tables*.size().max()
        return rows
    }

    static boolean isNested(SqlQuerySchema table, SqlQuerySchema parent) {
        return table.fullPath.size() > parent.fullPath.size() && table.fullPath.subList(0, parent.fullPath.size()) == parent.fullPath
    }

    Object value(SqlQuerySchema table, SqlQueryColumn column, List<Integer> ids, SchemaMapping mapping, int seed) {
        boolean isId = column.role.filter { it == SchemaBase.Role.ID }.isPresent()
        def key = "${table.fullPath.last()}.${column.name}${ids}".toString()

        if (!isId && seed > 0 && Math.floorMod((key + seed).hashCode(), 3) == 0) {
            return null
        }
        if (column.type == SchemaBase.Type.GEOMETRY) {
            return "POINT(${ids.last()} $seed)".toString()
        }
        if (connector(column).filter { it == "JSON" }.isPresent()) {
            def prefix = subDecoders.JSON.resolvePath(table.getColumnPath(column))
            def json = [:]
            mapping.schemasBySourcePath.keySet().findAll { it.size() > prefix.size() && it.subList(0, prefix.size()) == prefix }
                    .each { path ->
                        def nested = path.subList(prefix.size(), path.size())
                        def object = json
                        nested.dropRight(1).each { object = object.computeIfAbsent(it, { [:] }) }
                        object[nested.last()] = key + nested
                    }
            return JsonOutput.toJson(json)
        }
        return key
    }

    /** The rows of the selected tables with the values of the selected columns. */
    static List<Row> select(List<TableRow> rows, List<SqlQueryTemplates> selected) {
        // the same table may be joined more than once with the same path
        Map<List<Integer>, SqlQuerySchema> tables = [:]
        selected.eachWithIndex { t, main ->
            def candidates = rows.findAll { it.mainTable == main }.unique(false) { it.table }.sort(false) { it.table }
            int next = 0
            t.mapping.tables.each { table ->
                while (!isSelection(candidates[next].row.table, table)) {
                    next++
                }
                tables[[main, next]] = table
                next++
            }
        }

        return rows.findAll { tables.containsKey([it.mainTable, it.table]) }.collect {
            def table = tables[[it.mainTable, it.table]]
            def all = it.row.table.columns
            def values = []
            int next = 0
            table.columns.each { column ->
                while (all[next] != column) {
                    next++
                }
                values << it.row.values[next++]
            }
            new Row(table: table, ids: it.row.ids, values: values)
        }
    }

    static boolean isSelection(SqlQuerySchema all, SqlQuerySchema selected) {
        return all.fullPath == selected.fullPath && all.columns.containsAll(selected.columns)
    }

    /** see AbstractFeatureProvider.getFeatureTokenSource() and FeatureStreamImpl */
    List<Object> features(List<Row> rows, FeatureSchema schema, List<SqlQueryMapping> mappings, FeatureQuery query) {
        def transformations = FeatureStreamImpl.getMergedTransformations([(TYPE): schema], query, [:])
        def target = schema.accept(new WithoutProperties(query.fields, false))
                .accept(transformations[TYPE].getSchemaTransformations(null, true))
        def decoder = new FeatureDecoderSql([(TYPE): SchemaMapping.of(target)], mappings, query, subDecoders, false, WkbDialect.SQL_MM)
        def meta = new ImmutableSqlRowMeta.Builder()
                .minKey(0).maxKey(0).numberReturned(1).numberSkipped(0).build()

        List<Object> tokens = []
        def mapper = new FeatureTokenTransformerMappings(transformations, Map.of(), ZoneId.of("UTC"))
        decoder.fuse(mapper)
        mapper.init { tokens << it }
        ([meta] + rows).each { decoder.onPush(it) }
        decoder.onComplete()

        return tokens
    }
}
