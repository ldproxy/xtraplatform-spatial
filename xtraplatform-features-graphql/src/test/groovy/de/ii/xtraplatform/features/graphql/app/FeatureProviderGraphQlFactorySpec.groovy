/*
 * Copyright 2026 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.features.graphql.app

import de.ii.xtraplatform.features.domain.ConnectorFactory
import de.ii.xtraplatform.features.domain.FeatureSchema
import de.ii.xtraplatform.features.domain.ImmutableFeatureSchema
import de.ii.xtraplatform.features.domain.SchemaBase.Type
import de.ii.xtraplatform.features.graphql.domain.ImmutableFeatureProviderGraphQlData
import de.ii.xtraplatform.features.graphql.domain.ImmutableConnectionInfoGraphQlHttp
import de.ii.xtraplatform.geometries.domain.GeometryType
import spock.lang.Specification

class FeatureProviderGraphQlFactorySpec extends Specification {

    def 'the first geometry and the first date are the default for the primary geometry and instant'() {
        given:
        def type = new ImmutableFeatureSchema.Builder()
                .name("test")
                .sourcePath("/test")
                .type(Type.OBJECT)
                .putProperties2("area", new ImmutableFeatureSchema.Builder().sourcePath("area").type(Type.GEOMETRY).geometryType(GeometryType.POLYGON))
                .putProperties2("line", new ImmutableFeatureSchema.Builder().sourcePath("line").type(Type.GEOMETRY).geometryType(GeometryType.LINE_STRING))
                .putProperties2("begin", new ImmutableFeatureSchema.Builder().sourcePath("begin").type(Type.DATE))
                .build()
        def data = new ImmutableFeatureProviderGraphQlData.Builder()
                .id("test")
                .providerType("FEATURE")
                .providerSubType("GRAPHQL")
                .connectionInfo(new ImmutableConnectionInfoGraphQlHttp.Builder().uri(URI.create("http://www.example.com")).build())
                .putTypes("test", type)
                .build()
        def factory = new FeatureProviderGraphQlFactory({ -> [] as Set } as dagger.Lazy, Stub(ConnectorFactory), null)

        when:
        FeatureSchema hydrated = factory.hydrateData(data).getTypes().get("test")

        then:
        hydrated.getPrimaryGeometry().get().getName() == "area"
        hydrated.getPrimaryInstant().get().getName() == "begin"
    }
}
