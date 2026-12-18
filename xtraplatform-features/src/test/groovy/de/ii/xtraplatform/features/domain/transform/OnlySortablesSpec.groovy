/*
 * Copyright 2026 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.features.domain.transform

import de.ii.xtraplatform.features.domain.FeatureSchema
import de.ii.xtraplatform.features.domain.ImmutableFeatureSchema
import de.ii.xtraplatform.features.domain.MappingOperationResolver
import de.ii.xtraplatform.features.domain.SchemaBase
import de.ii.xtraplatform.features.domain.TypesResolver
import spock.lang.Specification

import java.util.function.Predicate

class OnlySortablesSpec extends Specification {

    static ImmutableFeatureSchema.Builder value(String name, SchemaBase.Role role = null) {
        def builder = new ImmutableFeatureSchema.Builder()
                .sourcePath(name)
                .type(role == SchemaBase.Role.ID ? SchemaBase.Type.INTEGER : SchemaBase.Type.STRING)
        if (role != null) {
            builder.role(role)
        }
        return builder
    }

    static FeatureSchema member(String table, String... properties) {
        def builder = new ImmutableFeatureSchema.Builder()
                .name(table)
                .sourcePath("/" + table)
                .putProperties2("id", value("id", SchemaBase.Role.ID))
        properties.each { builder.putProperties2(it, value(it)) }
        return builder.build()
    }

    static FeatureSchema resolve(FeatureSchema type) {
        Map<String, FeatureSchema> types = Map.of(type.getName(), type)
        TypesResolver resolver = new MappingOperationResolver()
        int rounds = 0
        while (resolver.needsResolving(types) && rounds < resolver.maxRounds()) {
            types = resolver.resolve(types)
            rounds++
        }
        return types.get(type.getName())
    }

    static FeatureSchema concatType(FeatureSchema... members) {
        return resolve(new ImmutableFeatureSchema.Builder()
                .name("schulen")
                .type(SchemaBase.Type.OBJECT)
                .concat(members.toList())
                .build())
    }

    static Set<String> sortables(FeatureSchema schema, List<String> included = ["*"], List<String> excluded = []) {
        def sortables = schema.accept(new OnlySortables(included, excluded, ".", { path -> false } as Predicate))
        return sortables.getAllNestedProperties().findAll { it.sortable() }.collect { it.getFullPathAsString(".") } as Set
    }

    def 'Sortables of a type with multiple main tables use the plain property names'() {
        given:
        def schema = concatType(
                member("grundschulen", "schulnummer", "ort"),
                member("gymnasien", "schulnummer", "ort"))

        expect:
        sortables(schema) == ["id", "schulnummer", "ort"] as Set
    }

    def 'A property is only a sortable if every main table has it'() {
        given:
        def schema = concatType(
                member("grundschulen", "schulnummer", "ort"),
                member("gymnasien", "schulnummer", "traeger"))

        expect:
        sortables(schema) == ["id", "schulnummer"] as Set
    }

    def 'Included sortables of a type with multiple main tables are matched by the plain name'() {
        given:
        def schema = concatType(
                member("grundschulen", "schulnummer", "ort"),
                member("gymnasien", "schulnummer", "ort"))

        expect:
        sortables(schema, ["schulnummer"]) == ["schulnummer"] as Set
    }

    def 'Sortables of a type with a single main table are unchanged'() {
        given:
        def schema = member("schulen", "schulnummer", "ort")

        expect:
        sortables(schema) == ["id", "schulnummer", "ort"] as Set
    }
}
