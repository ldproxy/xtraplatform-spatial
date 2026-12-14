/*
 * Copyright 2026 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.geometries.domain.transform;

import de.ii.xtraplatform.geometries.domain.Geometry;
import de.ii.xtraplatform.geometries.domain.LineString;
import de.ii.xtraplatform.geometries.domain.MultiLineString;
import de.ii.xtraplatform.geometries.domain.MultiPolygon;
import de.ii.xtraplatform.geometries.domain.Point;
import de.ii.xtraplatform.geometries.domain.Polygon;
import de.ii.xtraplatform.geometries.domain.PositionList;
import de.ii.xtraplatform.geometries.domain.SingleCurve;
import de.ii.xtraplatform.geometries.domain.transcode.jts.GeometryEncoderJts;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.function.Function;
import org.locationtech.jts.geom.GeometryFactory;

/**
 * Simplifies a geometry so that it deviates from the original geometry by at most the distance
 * tolerance, in the unit of the coordinates.
 *
 * <ul>
 *   <li>Lines and rings are simplified with the Douglas-Peucker algorithm, arcs are interpolated.
 *   <li>Interior rings of a polygon, polygons of a multi-polygon and line strings of a multi-line
 *       string are omitted, if their extent does not exceed the distance tolerance. The largest
 *       polygon or line string is always kept.
 *   <li>If a simplified polygon is not valid, for example because a ring intersects itself, the
 *       polygon is simplified again with half the distance tolerance. If it is still not valid
 *       after a few attempts, the original rings are used.
 * </ul>
 */
public class SimplifyGeometry implements GeometryTransformer {

  private static final int MAX_ATTEMPTS = 4;

  private final double distanceTolerance;
  private final GeometryEncoderJts jtsEncoder;

  public SimplifyGeometry(double distanceTolerance) {
    this.distanceTolerance = distanceTolerance;
    this.jtsEncoder = new GeometryEncoderJts(new GeometryFactory());
  }

  @Override
  public Geometry<?> visit(Point geometry) {
    return geometry;
  }

  @Override
  public Geometry<?> visit(SingleCurve geometry) {
    return geometry.accept(curveSimplifier(distanceTolerance));
  }

  @Override
  public Geometry<?> visit(MultiLineString geometry) {
    return MultiLineString.of(
        omitSmallParts(geometry.getValue(), LineString::getValue).stream()
            .map(this::visit)
            .map(LineString.class::cast)
            .toList(),
        geometry.getCrs());
  }

  @Override
  public Geometry<?> visit(MultiPolygon geometry) {
    return MultiPolygon.of(
        omitSmallParts(geometry.getValue(), polygon -> polygon.getValue().get(0).getValue())
            .stream()
            .map(this::visit)
            .map(Polygon.class::cast)
            .toList(),
        geometry.getCrs());
  }

  @Override
  public Geometry<?> visit(Polygon geometry) {
    if (geometry.isEmpty()) {
      return geometry;
    }

    List<LineString> rings = new ArrayList<>();
    rings.add(geometry.getValue().get(0));
    geometry.getValue().stream()
        .skip(1)
        .filter(ring -> extent(ring.getValue()) > distanceTolerance)
        .forEach(rings::add);

    Polygon original = Polygon.of(positionLists(rings), geometry.getCrs());
    double tolerance = distanceTolerance;
    for (int attempt = 0; attempt < MAX_ATTEMPTS; attempt++) {
      Polygon simplified = simplifyRings(rings, tolerance, geometry);
      // if no position was removed, the polygon is as valid as the original
      if (numberOfPositions(simplified) == numberOfPositions(original) || isValid(simplified)) {
        return simplified;
      }
      if (attempt == 0 && !isValid(original)) {
        // the original polygon is not valid either, so another attempt would not help
        return simplified;
      }
      tolerance /= 2;
    }

    return original;
  }

  private Polygon simplifyRings(List<LineString> rings, double tolerance, Polygon geometry) {
    CoordinatesTransformer simplifier = curveSimplifier(tolerance);
    return Polygon.of(
        rings.stream()
            .map(ring -> ring.accept(simplifier))
            .map(LineString.class::cast)
            .map(Geometry::getValue)
            .toList(),
        geometry.getCrs());
  }

  private boolean isValid(Polygon polygon) {
    return polygon.accept(jtsEncoder).isValid();
  }

  private <T> List<T> omitSmallParts(List<T> parts, Function<T, PositionList> outline) {
    List<T> kept =
        parts.stream().filter(part -> extent(outline.apply(part)) > distanceTolerance).toList();
    if (kept.isEmpty() && !parts.isEmpty()) {
      // keep the largest part, so that the geometry is not empty
      return List.of(
          parts.stream()
              .max(Comparator.comparingDouble(part -> extent(outline.apply(part))))
              .orElseThrow());
    }
    return kept;
  }

  private static int numberOfPositions(Polygon polygon) {
    return polygon.getValue().stream().mapToInt(ring -> ring.getValue().getNumPositions()).sum();
  }

  private static List<PositionList> positionLists(List<LineString> rings) {
    return rings.stream().map(Geometry::getValue).toList();
  }

  private static CoordinatesTransformer curveSimplifier(double tolerance) {
    return new CoordinatesTransformer(ImmutableSimplifyLine.of(Optional.empty(), tolerance));
  }

  // the diagonal of the bounding box, it is not smaller than the largest distance between two
  // positions, so a part is only omitted, if its extent does not exceed the distance tolerance
  private static double extent(PositionList positionList) {
    double[] coordinates = positionList.getCoordinates();
    int dimension = positionList.getAxes().size();
    double minX = Double.POSITIVE_INFINITY;
    double minY = Double.POSITIVE_INFINITY;
    double maxX = Double.NEGATIVE_INFINITY;
    double maxY = Double.NEGATIVE_INFINITY;
    for (int i = 0; i + 1 < coordinates.length; i += dimension) {
      minX = Math.min(minX, coordinates[i]);
      maxX = Math.max(maxX, coordinates[i]);
      minY = Math.min(minY, coordinates[i + 1]);
      maxY = Math.max(maxY, coordinates[i + 1]);
    }
    return Math.hypot(maxX - minX, maxY - minY);
  }
}
