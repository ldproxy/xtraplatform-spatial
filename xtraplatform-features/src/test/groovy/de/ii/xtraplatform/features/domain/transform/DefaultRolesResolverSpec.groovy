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
import de.ii.xtraplatform.features.domain.SchemaBase.Role
import de.ii.xtraplatform.features.domain.SchemaBase.Type
import de.ii.xtraplatform.features.domain.TypesResolver
import de.ii.xtraplatform.geometries.domain.GeometryType
import spock.lang.Specification

class DefaultRolesResolverSpec extends Specification {

    static final Map<String, Type> TYPES = [id: Type.INTEGER, area: Type.GEOMETRY, line: Type.GEOMETRY, begin: Type.DATE, end: Type.DATE, published: Type.DATE]

    static ImmutableFeatureSchema.Builder object(String name, List<String> properties, Map<String, Role> roles, boolean embedded = false) {
        def builder = new ImmutableFeatureSchema.Builder().name(name).type(Type.OBJECT)
        properties.each {
            def property = new ImmutableFeatureSchema.Builder().sourcePath(it).type(TYPES[it])
            if (TYPES[it] == Type.GEOMETRY) {
                property.geometryType(GeometryType.POLYGON)
            }
            if (roles[it]) {
                embedded ? property.embeddedRole(roles[it]) : property.role(roles[it])
            }
            builder.putProperties2(it, property)
        }
        return builder
    }

    static FeatureSchema type(List<String> properties, Map<String, Role> roles = [:]) {
        return object("test", properties, roles).sourcePath("/test").build()
    }

    static FeatureSchema concat(FeatureSchema... parts) {
        return new ImmutableFeatureSchema.Builder().name("test").type(Type.OBJECT).concat(parts as List).build()
    }

    static FeatureSchema resolve(FeatureSchema type) {
        Map<String, FeatureSchema> types = [(type.getName()): type]
        for (TypesResolver resolver : [new DefaultRolesResolver(), new MappingOperationResolver()]) {
            if (resolver.needsResolving(types)) {
                types = resolver.resolve(types)
            }
        }
        return types[type.getName()]
    }

    static Map<String, Role> roles(FeatureSchema schema) {
        return schema.getProperties().findAll { it.getRole().isPresent() }.collectEntries { [it.getFullPathAsString(), it.getRole().get()] }
    }

    def 'the first geometry and the first date are the default: #explicit'() {
        when:
        def resolved = resolve(type(["id", "area", "line", "begin", "end", "published"], explicit))

        then:
        roles(resolved) == expected
        resolved.getProperties()*.getName() == ["id", "area", "line", "begin", "end", "published"]

        where:
        explicit                                                              || expected
        [:]                                                                   || [area: Role.PRIMARY_GEOMETRY, begin: Role.PRIMARY_INSTANT]
        [line: Role.PRIMARY_GEOMETRY]                                         || [line: Role.PRIMARY_GEOMETRY, begin: Role.PRIMARY_INSTANT]
        [published: Role.PRIMARY_INSTANT]                                     || [area: Role.PRIMARY_GEOMETRY, published: Role.PRIMARY_INSTANT]
        [begin: Role.PRIMARY_INTERVAL_START, end: Role.PRIMARY_INTERVAL_END]  || [area: Role.PRIMARY_GEOMETRY, begin: Role.PRIMARY_INTERVAL_START, end: Role.PRIMARY_INTERVAL_END]
        [end: Role.PRIMARY_INTERVAL_END]                                      || [area: Role.PRIMARY_GEOMETRY, end: Role.PRIMARY_INTERVAL_END]
    }

    def 'nothing is resolved without a geometry or date, or if the roles are set: #properties'() {
        expect:
        !new DefaultRolesResolver().needsResolving([test: type(properties, explicit)])

        where:
        properties                    | explicit
        ["id"]                        | [:]
        ["area", "line", "published"] | [line: Role.PRIMARY_GEOMETRY, published: Role.PRIMARY_INSTANT]
    }

    def 'a schema without the primary properties has no primary geometry, instant or interval'() {
        given:
        def selected = resolve(type(["id", "area", "line", "begin", "published"])).accept(new WithoutProperties(["line", "published"], false))

        expect:
        selected.getProperties()*.getName().containsAll(["line", "published"])
        selected.getPrimaryGeometry().isEmpty()
        selected.getPrimaryInstant().isEmpty()
        selected.getPrimaryInterval().isEmpty()
    }

    def 'in an embedded feature, the embedded roles are set'() {
        given:
        def embedded = object("embedded", ["area", "line", "begin"], explicit, true).role(Role.EMBEDDED_FEATURE).sourcePath("[a=b]embedded")
        def schema = new ImmutableFeatureSchema.Builder().from(type(["id"])).putProperties2("embedded", embedded).build()

        when:
        def resolved = resolve(schema)
        def properties = resolved.getProperties().find { it.getName() == "embedded" }

        then:
        roles(properties).isEmpty()
        properties.getEmbeddedPrimaryGeometry().get().getName() == geometry
        properties.getEmbeddedPrimaryInstant().get().getName() == "begin"
        resolved.getPrimaryGeometry().isEmpty()

        where:
        explicit                      || geometry
        [:]                           || "area"
        [line: Role.PRIMARY_GEOMETRY] || "line"
    }

    def 'in a feature type with concat, the default is set in each concatenated type'() {
        when:
        def resolved = resolve(concat(type(["id", "area", "begin"]), type(["id", "line", "area", "begin"], [area: Role.PRIMARY_GEOMETRY])))

        then:
        resolved.getPrimaryGeometry().get().getFullPathAsString() == "0_area"
        resolved.getPrimaryGeometries()*.getName() == ["area", "area"]
        resolved.getPrimaryInstants()*.getName() == ["begin", "begin"]

        and: 'the properties of all types have the role'
        roles(resolved) == ["0_area": Role.PRIMARY_GEOMETRY, "0_begin": Role.PRIMARY_INSTANT, "1_area": Role.PRIMARY_GEOMETRY, "1_begin": Role.PRIMARY_INSTANT]
    }

    def 'there is no default instant, if another concatenated type has a primary interval'() {
        when:
        def resolved = resolve(concat(type(["id", "begin", "end"], [begin: Role.PRIMARY_INTERVAL_START, end: Role.PRIMARY_INTERVAL_END]), type(["id", "published"])))

        then:
        resolved.getPrimaryInterval().isPresent()
        resolved.getPrimaryInstant().isEmpty()
    }
}
