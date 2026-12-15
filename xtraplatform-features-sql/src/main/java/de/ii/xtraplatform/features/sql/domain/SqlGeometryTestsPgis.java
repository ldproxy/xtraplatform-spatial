/*
 * Copyright 2026 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.features.sql.domain;

import java.util.Optional;

/** The geometry tests of a spatial selection against a result set in PostGIS. */
public final class SqlGeometryTestsPgis implements SqlGeometryTests {

  public static final SqlGeometryTests INSTANCE = new SqlGeometryTestsPgis();

  private SqlGeometryTestsPgis() {}

  @Override
  public String linearized(String geometry) {
    // symmetric (flag 1) with a maximum deviation (type 1) of 1 mm; symmetric keeps the vertices on
    // the arc, so the same arc is linearized the same way in both neighbours that share it
    return String.format(
        "CASE WHEN ST_HasArc(%1$s) THEN ST_CurveToLine(%1$s, 0.001, 1, 1) ELSE %1$s END", geometry);
  }

  @Override
  public String shrunk(String geometry, double distance) {
    // OFFSET 0 keeps PostgreSQL from pulling the subqueries up, which would substitute the buffer
    // expression for both references and compute it twice
    return String.format(
        "(SELECT CASE WHEN ST_IsEmpty(_b) THEN _g ELSE _b END FROM (SELECT _g, ST_Buffer(_g, -%2$s)"
            + " AS _b FROM (SELECT %1$s AS _g OFFSET 0) _l OFFSET 0) _s)",
        geometry, SqlGeometryTests.numericLiteral(distance));
  }

  @Override
  public String bboxIntersects(String geometry, String other, double distance) {
    return distance > 0
        ? String.format(
            "%s && ST_Expand(%s, %s)", geometry, other, SqlGeometryTests.numericLiteral(distance))
        : String.format("%s && %s", geometry, other);
  }

  @Override
  public Optional<String> bboxIntersectsEnvelope(
      String geometry, double[] min, double[] max, int srid) {
    return Optional.of(
        String.format(
            "%s && ST_MakeEnvelope(%s, %s, %s, %s, %d)",
            geometry,
            SqlGeometryTests.numericLiteral(min[0]),
            SqlGeometryTests.numericLiteral(min[1]),
            SqlGeometryTests.numericLiteral(max[0]),
            SqlGeometryTests.numericLiteral(max[1]),
            srid));
  }
}
