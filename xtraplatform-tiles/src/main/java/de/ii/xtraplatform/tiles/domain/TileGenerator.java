/*
 * Copyright 2022 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.tiles.domain;

import de.ii.xtraplatform.base.domain.resiliency.VolatileComposed;
import de.ii.xtraplatform.crs.domain.BoundingBox;
import de.ii.xtraplatform.features.domain.FeatureProvider;
import de.ii.xtraplatform.features.domain.FeatureSchema;
import jakarta.ws.rs.core.MediaType;
import java.util.Optional;

public interface TileGenerator extends ChainedTileProvider, VolatileComposed {

  String CAPABILITY = "generation";

  boolean supports(MediaType mediaType);

  byte[] generateTile(TileQuery tileQuery);

  // NOTE: create on startup for all layers
  TileGenerationSchema getGenerationSchema(String tileset);

  Optional<BoundingBox> getBounds(String tilesetId);

  /**
   * Whether it is known that the feature type of the tileset has no features, so that there is
   * nothing to generate. This is different from unknown bounds, which may also have other reasons,
   * e.g. that the feature provider cannot determine an extent.
   */
  default boolean hasNoFeatures(String tilesetId) {
    return false;
  }

  /**
   * Whether it is known that the tileset has no features in the area of the tile. The location of
   * the features is only taken into account for sparse tilesets.
   *
   * @param tilesetId the tileset, may be a layer of the tileset of the tile
   * @param tile the tile
   */
  default boolean hasNoFeatures(String tilesetId, TileQuery tile) {
    return hasNoFeatures(tilesetId);
  }

  /**
   * Determine again which tilesets have no features, on startup and when the dataset changed. Also
   * discards what is known about the location of the features.
   */
  default void refreshHasNoFeatures() {}

  /**
   * Features of the type were changed, so it is no longer known that there are none and where they
   * are located.
   */
  default void resetHasNoFeatures(String featureType) {}

  FeatureSchema getVectorSchema(String tilesetId, MediaType encoding);

  Optional<FeatureProvider> getFeatureProvider(String featureProviderId);
}
