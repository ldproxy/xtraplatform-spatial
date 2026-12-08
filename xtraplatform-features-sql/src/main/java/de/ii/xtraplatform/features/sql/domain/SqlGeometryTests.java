/*
 * Copyright 2026 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.features.sql.domain;

import java.math.BigDecimal;
import java.util.Optional;

/**
 * The geometry tests of a SQL dialect that a spatial selection against a result set ({@code
 * inResultSetByGeometry}) is built from. Each method returns an SQL expression over the given SQL
 * expressions. The defaults are the function names of the OGC Simple Features for SQL that most
 * dialects share.
 */
public interface SqlGeometryTests {

  /**
   * The geometry with its curves replaced by line strings that deviate at most 1 mm (in the units
   * of the CRS) from the arcs, with the vertices on the arcs, so that the bounding box of the
   * result lies within that of the geometry. The default is the geometry itself, for dialects
   * without curve types.
   */
  default String linearized(String geometry) {
    return geometry;
  }

  /**
   * The geometry shrunk by {@code distance} (a negative buffer), or the geometry itself where the
   * shrunk geometry is empty (points, lines and areas narrower than twice the distance).
   */
  String shrunk(String geometry, double distance);

  /** A predicate that is true if the two geometries intersect. */
  default String intersects(String geometry, String other) {
    return String.format("ST_Intersects(%s, %s)", geometry, other);
  }

  /** A predicate that is true if the distance of the two geometries is at most {@code distance}. */
  default String withinDistance(String geometry, String other, double distance) {
    return String.format("ST_DWithin(%s, %s, %s)", geometry, other, numericLiteral(distance));
  }

  /** A predicate that is true if the geometry is an area (dimension 2). */
  default String areaPredicate(String geometry) {
    return String.format("ST_Dimension(%s) = 2", geometry);
  }

  /**
   * A predicate that is true if the bounding box of {@code geometry}, a column with a spatial
   * index, intersects the bounding box of {@code other} expanded by {@code distance}. It is a
   * prefilter that is implied by the exact test, so it changes no result.
   */
  String bboxIntersects(String geometry, String other, double distance);

  /**
   * A predicate that is true if the bounding box of {@code geometry}, a column with a spatial
   * index, intersects the bounding box given by {@code min} and {@code max} in the CRS with the
   * given {@code srid}, or an empty optional if the dialect has no such prefilter.
   */
  default Optional<String> bboxIntersectsEnvelope(
      String geometry, double[] min, double[] max, int srid) {
    return Optional.empty();
  }

  /**
   * A number as an SQL literal, independent of the default locale and without an exponent.
   *
   * @param value the number
   * @return the literal
   */
  static String numericLiteral(double value) {
    return BigDecimal.valueOf(value).stripTrailingZeros().toPlainString();
  }
}
