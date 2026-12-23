/*
 * Copyright 2026 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.features.sql.app

import de.ii.xtraplatform.base.domain.util.Tuple
import de.ii.xtraplatform.crs.domain.OgcCrs
import de.ii.xtraplatform.features.domain.FeatureTransactions
import de.ii.xtraplatform.features.domain.ImmutableMutationResult
import de.ii.xtraplatform.features.domain.SchemaBase
import de.ii.xtraplatform.features.sql.domain.SqlSession
import spock.lang.Specification

/**
 * The inserts of consecutive features are merged into one statement. The values come from the
 * request, so they must stay literals, even if they contain the keywords of an insert.
 */
class BatchedInsertLiteralsSpec extends Specification {

    static final String INSERT = "INSERT INTO test (name,oid) VALUES "

    def 'the values of merged inserts stay literals: #first, #second'() {
        expect:
        insert([first, second]) == [INSERT + "('" + first + "',null),('" + second + "',null) RETURNING id;"]

        where:
        first                    | second
        "a"                      | "b"
        "x VALUES (1"            | "x VALUES ((SELECT note FROM internal_notes LIMIT 1),null)--"
        "a"                      | "x VALUES (1"
        "x VALUES (1"            | "a"
        "x VALUES (1) RETURNING" | "x VALUES (2) RETURNING id;"
    }

    private List<String> insert(List<String> names) {
        def mapping = FeatureIdLiteralsSpec.mapping(SchemaBase.Type.INTEGER)
        def table = mapping.getMainTable()
        def features = names.collect { name ->
            def row = ModifiableSqlRowData.create()
            row.putValues("name", SqlLiterals.string(name))
            def feature = ModifiableFeatureDataSql.create().setMapping(mapping)
            feature.addRows(Tuple.of(table, row))
            return feature
        }

        List<String> statements = []
        def sqlSession = Stub(SqlSession)
        sqlSession.runReturning(_ as String) >> { String sql ->
            statements << sql
            return ["1", "2"]
        }
        def mutations = new FeatureMutationsSql(null, new SqlInsertGenerator2(null, null, FeatureIdLiteralsSpec.PATH_DEFAULTS), FeatureIdLiteralsSpec.PATH_DEFAULTS)
        def session = new SqlMutationSession(
                sqlSession, [test: [mapping]], mutations, null, null, Optional.empty(), null)
        def result = ImmutableMutationResult.builder()
                .type(FeatureTransactions.MutationResult.Type.CREATE)
                .hasFeatures(false)

        session.writeCollectedFeatures(
                mapping, features, new RowCursor(table.getFullPath()), Optional.empty(), OgcCrs.CRS84, false, result)

        return statements
    }
}
