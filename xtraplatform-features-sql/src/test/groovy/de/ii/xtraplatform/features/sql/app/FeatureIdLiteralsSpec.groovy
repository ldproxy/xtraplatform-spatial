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
import de.ii.xtraplatform.features.domain.ImmutableFeatureSchema
import de.ii.xtraplatform.features.domain.MappingRulesDeriver
import de.ii.xtraplatform.features.domain.SchemaBase
import de.ii.xtraplatform.features.sql.domain.ImmutableQueryGeneratorSettings
import de.ii.xtraplatform.features.sql.domain.ImmutableSqlPathDefaults
import de.ii.xtraplatform.features.sql.domain.SqlPathParser
import de.ii.xtraplatform.features.sql.domain.SqlQueryMapping
import spock.lang.Specification

/**
 * The id of a feature that is written comes from the request, so it must only ever be a literal in
 * the SQL.
 */
class FeatureIdLiteralsSpec extends Specification {

    static final PATH_DEFAULTS = new ImmutableSqlPathDefaults.Builder().primaryKey("id").sortKey("id").build()

    def mutations = new FeatureMutationsSql(null, new SqlInsertGenerator2(null, null, PATH_DEFAULTS), PATH_DEFAULTS)

    static SqlQueryMapping mapping(SchemaBase.Type idType) {
        def schema = new ImmutableFeatureSchema.Builder()
                .name("test")
                .sourcePath("/test")
                .type(SchemaBase.Type.OBJECT)
                .putProperties2("oid", new ImmutableFeatureSchema.Builder()
                        .sourcePath("oid")
                        .type(idType)
                        .role(SchemaBase.Role.ID))
                .putProperties2("label", new ImmutableFeatureSchema.Builder()
                        .sourcePath("name")
                        .type(SchemaBase.Type.STRING))
                .build()
        def pathParser = new SqlPathParser(PATH_DEFAULTS, new CqlImpl(), Map.of())
        return new SqlMappingDeriver(pathParser, new ImmutableQueryGeneratorSettings.Builder().build())
                .derive(schema.accept(new MappingRulesDeriver()), schema).get(0)
    }

    String delete(SchemaBase.Type idType, String id) {
        return mutations.createInstanceDelete(mapping(idType), id).get().first()
    }

    String insert(SchemaBase.Type idType, String id) {
        def mapping = mapping(idType)
        def table = mapping.getMainTable()
        def row = ModifiableSqlRowData.create()
        row.putValues("name", "'a'")
        def feature = ModifiableFeatureDataSql.create().setMapping(mapping)
        feature.addRows(de.ii.xtraplatform.base.domain.util.Tuple.of(table, row))

        return mutations.createInstanceInserts(
                feature, new RowCursor(table.getFullPath()), Optional.of(id), OgcCrs.CRS84, false)
                .get(0).get().first()
    }

    def 'the id is a literal in a delete: #type #id'() {
        expect:
        delete(type, id) == "DELETE FROM test WHERE oid=" + literal + " RETURNING oid"

        where:
        type                    | id                 || literal
        SchemaBase.Type.STRING  | "a.1"              || "'a.1'"
        SchemaBase.Type.STRING  | "x' OR '1'='1"     || "'x'' OR ''1''=''1'"
        SchemaBase.Type.INTEGER | "42"               || "42"
    }

    def 'the id is a literal in an insert: #type #id'() {
        when:
        def sql = insert(type, id)

        then:
        sql.startsWith("INSERT INTO test ")
        sql.contains(literal)

        where:
        type                    | id                         || literal
        SchemaBase.Type.STRING  | "a.1"                      || "'a.1'"
        SchemaBase.Type.STRING  | "x'); DROP TABLE test; --" || "'x''); DROP TABLE test; --'"
        SchemaBase.Type.INTEGER | "42"                       || "42"
    }

    def 'an id that is not a number is rejected for an integer column'() {
        when:
        delete(SchemaBase.Type.INTEGER, "1 OR 1=1")

        then:
        thrown(IllegalArgumentException)

        when:
        insert(SchemaBase.Type.INTEGER, "1); DROP TABLE test; --")

        then:
        thrown(IllegalArgumentException)
    }
}
