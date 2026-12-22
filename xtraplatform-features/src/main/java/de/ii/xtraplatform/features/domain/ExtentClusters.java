/*
 * Copyright 2026 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.features.domain;

import com.google.common.base.Preconditions;
import de.ii.xtraplatform.crs.domain.BoundingBox;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.List;

/**
 * Combines bounding boxes to a small number of bounding boxes that describe where the data is
 * located. Every box is completely inside one of the resulting boxes.
 */
public final class ExtentClusters {

  /**
   * The longer side of the overall extent is divided into this number of cells. Boxes that are less
   * than one cell apart belong to the same cluster.
   */
  public static final int GRID_SIZE = 32;

  private static final Comparator<BoundingBox> ORDER =
      Comparator.comparingDouble(BoundingBox::getXmin)
          .thenComparingDouble(BoundingBox::getYmin)
          .thenComparingDouble(BoundingBox::getXmax)
          .thenComparingDouble(BoundingBox::getYmax);

  private ExtentClusters() {}

  /**
   * @param boxes the bounding boxes, all in the same CRS
   * @param maxClusters the maximum number of clusters, at least 1
   * @return the clusters from west to east, independent of the order of the boxes; empty if there
   *     are no boxes
   */
  public static List<BoundingBox> of(List<BoundingBox> boxes, int maxClusters) {
    Preconditions.checkArgument(maxClusters > 0, "The maximum number of clusters must be positive");

    if (boxes.isEmpty()) {
      return List.of();
    }

    BoundingBox first = boxes.get(0);
    Preconditions.checkArgument(
        boxes.stream().allMatch(box -> first.getEpsgCrs().equals(box.getEpsgCrs())),
        "All bounding boxes must have the same CRS");

    List<BoundingBox> sorted = boxes.stream().sorted(ORDER).toList();

    return reduce(mergeNeighbours(sorted, cellSize(union(boxes))), maxClusters).stream()
        .sorted(ORDER)
        .toList();
  }

  /**
   * @param boxes the bounding boxes, at least one, all in the same CRS
   * @return the bounding box of all boxes
   */
  public static BoundingBox union(List<BoundingBox> boxes) {
    return boxes.stream().reduce(BoundingBox::merge).orElseThrow();
  }

  /**
   * @param extent the overall extent
   * @return the size of a cell, 0 if the extent is a point
   */
  public static double cellSize(BoundingBox extent) {
    return Math.max(extent.getXmax() - extent.getXmin(), extent.getYmax() - extent.getYmin())
        / GRID_SIZE;
  }

  /** Merges boxes that are connected by a chain of boxes with gaps of less than one cell. */
  private static List<BoundingBox> mergeNeighbours(List<BoundingBox> boxes, double cellSize) {
    List<BoundingBox> remaining = new ArrayList<>(boxes);
    List<BoundingBox> clusters = new ArrayList<>();
    Deque<BoundingBox> open = new ArrayDeque<>();

    while (!remaining.isEmpty()) {
      open.add(remaining.remove(remaining.size() - 1));
      BoundingBox cluster = open.peek();

      while (!open.isEmpty()) {
        BoundingBox current = open.remove();
        cluster = BoundingBox.merge(cluster, current);
        remaining.removeIf(
            box -> {
              boolean isNeighbour = isNeighbour(current, box, cellSize);
              if (isNeighbour) {
                open.add(box);
              }
              return isNeighbour;
            });
      }

      clusters.add(cluster);
    }

    return clusters;
  }

  private static boolean isNeighbour(BoundingBox first, BoundingBox second, double cellSize) {
    double gapX =
        Math.max(first.getXmin(), second.getXmin()) - Math.min(first.getXmax(), second.getXmax());
    double gapY =
        Math.max(first.getYmin(), second.getYmin()) - Math.min(first.getYmax(), second.getYmax());
    double gap = Math.max(gapX, gapY);

    return gap <= 0 || gap < cellSize;
  }

  /**
   * Merges the two boxes whose union adds the least area, until there are not more than {@code
   * maxClusters} boxes and no two boxes can be merged without adding area.
   */
  private static List<BoundingBox> reduce(List<BoundingBox> boxes, int maxClusters) {
    List<BoundingBox> clusters = new ArrayList<>(boxes);

    while (clusters.size() > 1) {
      int first = 0;
      int second = 1;
      double leastAdded = Double.POSITIVE_INFINITY;

      for (int i = 0; i < clusters.size(); i++) {
        for (int j = i + 1; j < clusters.size(); j++) {
          double added = addedArea(clusters.get(i), clusters.get(j));
          if (added < leastAdded) {
            leastAdded = added;
            first = i;
            second = j;
          }
        }
      }

      if (clusters.size() <= maxClusters && leastAdded > 0) {
        break;
      }

      BoundingBox merged = BoundingBox.merge(clusters.get(first), clusters.remove(second));
      clusters.set(first, merged);
    }

    return clusters;
  }

  private static double addedArea(BoundingBox first, BoundingBox second) {
    return area(BoundingBox.merge(first, second)) - area(first) - area(second);
  }

  private static double area(BoundingBox box) {
    return (box.getXmax() - box.getXmin()) * (box.getYmax() - box.getYmin());
  }
}
