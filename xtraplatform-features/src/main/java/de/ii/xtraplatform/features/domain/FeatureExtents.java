/*
 * Copyright 2022 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.features.domain;

import de.ii.xtraplatform.crs.domain.BoundingBox;
import de.ii.xtraplatform.crs.domain.EpsgCrs;
import java.util.List;
import java.util.Optional;
import org.threeten.extra.Interval;

public interface FeatureExtents {

  String CAPABILITY = "extents";

  Optional<BoundingBox> getSpatialExtent(String typeName);

  Optional<BoundingBox> getSpatialExtent(String typeName, EpsgCrs crs);

  /**
   * Determine where the data of a type is located within its spatial extent. Every feature is
   * completely inside one of the bounding boxes.
   *
   * @param typeName the name of the type
   * @param maxClusters the maximum number of bounding boxes, at least 1
   * @return the bounding boxes in the native CRS; empty, if there is no data, if the extent is not
   *     computed from the data or if clusters are not supported by the provider
   */
  default List<BoundingBox> getSpatialExtentClusters(String typeName, int maxClusters) {
    return List.of();
  }

  /**
   * The extents of the data of a type in the cells of a coarse grid, from which the clusters are
   * derived. More precise than the clusters, there are up to {@link ExtentClusters#GRID_SIZE}²
   * bounding boxes. Every feature is completely inside one of them.
   *
   * @param typeName the name of the type
   * @return the bounding boxes in the native CRS; empty, if there is no data, if the extent is not
   *     computed from the data or if this is not supported by the provider
   */
  default List<BoundingBox> getSpatialExtentCells(String typeName) {
    return List.of();
  }

  Optional<Interval> getTemporalExtent(String typeName);
}
