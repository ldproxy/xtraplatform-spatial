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
import de.ii.xtraplatform.crs.domain.OgcCrs
import de.ii.xtraplatform.features.domain.FeatureSchema
import de.ii.xtraplatform.features.domain.ImmutableFeatureSchema
import de.ii.xtraplatform.features.domain.MappingOperationResolver
import de.ii.xtraplatform.features.domain.MappingRulesDeriver
import de.ii.xtraplatform.features.domain.SchemaBase
import de.ii.xtraplatform.features.domain.TypesResolver
import de.ii.xtraplatform.features.domain.transform.ImplicitMappingResolver
import de.ii.xtraplatform.features.sql.domain.ImmutableQueryGeneratorSettings
import de.ii.xtraplatform.features.sql.domain.ImmutableSqlPathDefaults
import de.ii.xtraplatform.features.sql.domain.SqlDialectPgis
import de.ii.xtraplatform.features.sql.domain.SqlPathParser
import de.ii.xtraplatform.features.sql.domain.SqlQueryMapping
import spock.lang.Shared
import spock.lang.Specification

/**
 * A nested filter like {@code owner[firstName = 'x'].lastName} restricts the objects of an array in
 * a joined table. Its properties are schema paths, which must be resolved to the columns of the
 * joined table, even if the property name differs from the table name or the column name.
 */
class FilterEncoderSqlNestedFilterSpec extends Specification {

    @Shared
    Cql cql

    @Shared
    SqlMappingDeriver mappingDeriver

    @Shared
    FilterEncoderSql filterEncoder

    def setupSpec() {
        def defaults = new ImmutableSqlPathDefaults.Builder().primaryKey("id").sortKey("id").build()
        cql = new CqlImpl()
        def pathParser = new SqlPathParser(defaults, cql, Map.of())
        mappingDeriver = new SqlMappingDeriver(pathParser, new ImmutableQueryGeneratorSettings.Builder().build())
        filterEncoder = new FilterEncoderSql(OgcCrs.CRS84, new SqlDialectPgis(), null, null, cql, null)
    }

    static FeatureSchema parcel() {
        return new ImmutableFeatureSchema.Builder()
                .name("parcel")
                .type(SchemaBase.Type.OBJECT)
                .sourcePath("/parcel")
                .putProperties2("id", new ImmutableFeatureSchema.Builder()
                        .sourcePath("id")
                        .type(SchemaBase.Type.INTEGER)
                        .role(SchemaBase.Role.ID))
                .putProperties2("parcelId", new ImmutableFeatureSchema.Builder()
                        .sourcePath("parcel_id")
                        .type(SchemaBase.Type.STRING))
                .putProperties2("owner", new ImmutableFeatureSchema.Builder()
                        .sourcePath("[parcel_id=parcel_id]owner_view{sortKey=uid}{primaryKey=uid}")
                        .type(SchemaBase.Type.OBJECT_ARRAY)
                        .objectType("Owner")
                        .putProperties2("lastName", new ImmutableFeatureSchema.Builder()
                                .sourcePath("surname")
                                .type(SchemaBase.Type.STRING))
                        .putProperties2("firstName", new ImmutableFeatureSchema.Builder()
                                .sourcePath("given_name")
                                .type(SchemaBase.Type.STRING)))
                .build()
    }

    SqlQueryMapping mapping(FeatureSchema type) {
        def resolved = resolve(type)
        return mappingDeriver.derive(resolved.accept(new MappingRulesDeriver()), resolved).get(0)
    }

    static FeatureSchema resolve(FeatureSchema type) {
        Map<String, FeatureSchema> types = Map.of(type.getName(), type)
        List<TypesResolver> resolvers = List.of(
                new MappingOperationResolver(true),
                new ImplicitMappingResolver(),
                new MappingOperationResolver())

        for (TypesResolver resolver : resolvers) {
            int rounds = 0
            while (resolver.needsResolving(types) && rounds < resolver.maxRounds()) {
                types = resolver.resolve(types)
                rounds++
            }
        }

        return types.get(type.getName())
    }

    String encode(String filter) {
        filterEncoder.encode(cql.read(filter, Cql.Format.TEXT), mapping(parcel()))
    }

    def 'A nested filter on an array in a joined table uses the columns of the joined table'() {
        when:
        String actual = encode("A_CONTAINS(owner[firstName = 'Jane'].lastName, ('Doe'))")

        then:
        actual == "A.id IN (SELECT AA.id FROM parcel AA JOIN owner_view AB ON (AA.parcel_id=AB.parcel_id AND (AB.given_name = 'Jane')) WHERE AB.surname IN ('Doe'))"
    }
}
