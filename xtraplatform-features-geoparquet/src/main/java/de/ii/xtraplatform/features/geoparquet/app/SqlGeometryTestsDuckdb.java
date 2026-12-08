/*
 * Copyright 2026 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.features.geoparquet.app;

import de.ii.xtraplatform.features.sql.domain.SqlGeometryTests;
import java.util.Optional;

/**
 * The geometry tests of a spatial selection against a result set in DuckDB. GeoParquet has no curve
 * types, so geometries need no linearization.
 */
public final class SqlGeometryTestsDuckdb implements SqlGeometryTests {

  public static final SqlGeometryTests INSTANCE = new SqlGeometryTestsDuckdb();

  private SqlGeometryTestsDuckdb() {}

  @Override
  public String shrunk(String geometry, double distance) {
    // DuckDB returns an empty geometry where the shrunk geometry would be empty
    return String.format(
        "CASE WHEN ST_IsEmpty(ST_Buffer(%1$s, -%2$s)) THEN %1$s ELSE ST_Buffer(%1$s, -%2$s) END",
        geometry, SqlGeometryTests.numericLiteral(distance));
  }

  @Override
  public String bboxIntersects(String geometry, String other, double distance) {
    if (distance <= 0) {
      return String.format("ST_Intersects_Extent(%s, %s)", geometry, other);
    }
    return String.format(
        "ST_Intersects_Extent(%1$s, ST_MakeEnvelope(ST_XMin(%2$s) - %3$s, ST_YMin(%2$s) - %3$s,"
            + " ST_XMax(%2$s) + %3$s, ST_YMax(%2$s) + %3$s))",
        geometry, other, SqlGeometryTests.numericLiteral(distance));
  }

  @Override
  public Optional<String> bboxIntersectsEnvelope(
      String geometry, double[] min, double[] max, int srid) {
    return Optional.of(
        String.format(
            "ST_Intersects_Extent(%s, ST_MakeEnvelope(%s, %s, %s, %s))",
            geometry,
            SqlGeometryTests.numericLiteral(min[0]),
            SqlGeometryTests.numericLiteral(min[1]),
            SqlGeometryTests.numericLiteral(max[0]),
            SqlGeometryTests.numericLiteral(max[1])));
  }
}
