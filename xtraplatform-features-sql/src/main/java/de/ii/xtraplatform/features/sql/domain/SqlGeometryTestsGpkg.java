/*
 * Copyright 2026 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.features.sql.domain;

import java.util.Optional;

/**
 * The geometry tests of a spatial selection against a result set in GeoPackage (SpatiaLite). A
 * GeoPackage has no curve types, so geometries need no linearization.
 */
public final class SqlGeometryTestsGpkg implements SqlGeometryTests {

  public static final SqlGeometryTests INSTANCE = new SqlGeometryTestsGpkg();

  private SqlGeometryTestsGpkg() {}

  @Override
  public String shrunk(String geometry, double distance) {
    // SpatiaLite returns NULL, not an empty geometry, where the shrunk geometry would be empty
    return String.format(
        "COALESCE(ST_Buffer(%1$s, -%2$s), %1$s)",
        geometry, SqlGeometryTests.numericLiteral(distance));
  }

  @Override
  public String intersects(String geometry, String other) {
    // SpatiaLite returns -1 for invalid arguments, which would be true as a condition
    return String.format("ST_Intersects(%s, %s) = 1", geometry, other);
  }

  @Override
  public String withinDistance(String geometry, String other, double distance) {
    return String.format(
        "ST_Distance(%s, %s) <= %s", geometry, other, SqlGeometryTests.numericLiteral(distance));
  }

  // the MBR functions of SpatiaLite do not read GeoPackage geometries, ST_EnvIntersects does with
  // coordinates as the envelope
  @Override
  public String bboxIntersects(String geometry, String other, double distance) {
    String expand = distance > 0 ? SqlGeometryTests.numericLiteral(distance) : null;
    return String.format(
        "ST_EnvIntersects(%s, %s, %s, %s, %s) = 1",
        geometry,
        expanded("ST_MinX(" + other + ")", "-", expand),
        expanded("ST_MinY(" + other + ")", "-", expand),
        expanded("ST_MaxX(" + other + ")", "+", expand),
        expanded("ST_MaxY(" + other + ")", "+", expand));
  }

  @Override
  public Optional<String> bboxIntersectsEnvelope(
      String geometry, double[] min, double[] max, int srid) {
    return Optional.of(
        String.format(
            "ST_EnvIntersects(%s, %s, %s, %s, %s) = 1",
            geometry,
            SqlGeometryTests.numericLiteral(min[0]),
            SqlGeometryTests.numericLiteral(min[1]),
            SqlGeometryTests.numericLiteral(max[0]),
            SqlGeometryTests.numericLiteral(max[1])));
  }

  private static String expanded(String coordinate, String operator, String distance) {
    return distance == null ? coordinate : coordinate + " " + operator + " " + distance;
  }
}
