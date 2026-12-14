/*
 * Copyright 2024 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.tiles.domain;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import com.google.common.collect.ImmutableMap;
import de.ii.xtraplatform.tiles.domain.ImmutableTileSeedingJob.Builder;
import de.ii.xtraplatform.xtralink.domain.ImmutableJobDefinition;
import de.ii.xtraplatform.xtralink.domain.JobContext.JobContextEntity;
import de.ii.xtraplatform.xtralink.domain.JobDefinition;
import de.ii.xtraplatform.xtralink.domain.JobInputs;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;
import org.immutables.value.Value;

@Value.Immutable
@JsonDeserialize(builder = ImmutableTileSeedingJob.Builder.class)
public interface TileSeedingJob extends JobInputs {

  String TYPE = "tile-seeding";
  String TYPE_SETUP = type("setup");
  String TYPE_CLEANUP = type("cleanup");
  String LABEL = "Tile cache seeding";

  static String type(String... parts) {
    return String.join(":", TYPE, String.join(":", parts));
  }

  static JobDefinition of(
      String tileProvider,
      Map<String, TileGenerationParameters> tileSets,
      boolean reseed,
      int priority) {
    ImmutableTileSeedingJob tileSeedingJob =
        new Builder()
            .tileProvider(tileProvider)
            .tileSets(TilesetDetailsXL.of(tileSets))
            .isReseed(reseed)
            .build();
    Map<String, Object> progressDetails =
        tileSeedingJob.getTileSets().entrySet().stream()
            .collect(
                ImmutableMap.toImmutableMap(Map.Entry::getKey, e -> e.getValue().getProgress2()));

    // no partials: setup queues the seeding partials itself, they depend on the tiles to seed
    return new ImmutableJobDefinition.Builder()
        .kind(TYPE)
        .priority(priority)
        .label(LABEL)
        .description(String.format(" (Tilesets: %s)", tileSets.keySet()))
        .inputs(tileSeedingJob)
        .context(new JobContextEntity(tileProvider))
        .progressDetails(progressDetails)
        .ttlSeconds(3600)
        .build();
  }

  String getTileProvider();

  Map<String, TilesetDetailsXL> getTileSets();

  @JsonIgnore
  @Value.Lazy
  default Map<String, TileGenerationParameters> getTileSetParameters() {
    return getTileSets().entrySet().stream()
        .collect(ImmutableMap.toImmutableMap(Map.Entry::getKey, e -> e.getValue().getParameters()));
  }

  boolean isReseed();

  @Value.Immutable
  @JsonDeserialize(builder = ImmutableTilesetDetailsXL.Builder.class)
  interface TilesetDetailsXL {

    static Map<String, TilesetDetailsXL> of(Map<String, TileGenerationParameters> tilesets) {
      return tilesets.entrySet().stream()
          .collect(
              ImmutableMap.toImmutableMap(
                  Map.Entry::getKey, e -> TilesetDetailsXL.of(e.getValue())));
    }

    static TilesetDetailsXL of(TileGenerationParameters parameters) {
      return new ImmutableTilesetDetailsXL.Builder()
          .parameters(parameters)
          .progress2(new ImmutableTilesetProgressXL2.Builder().build())
          .build();
    }

    TileGenerationParameters getParameters();

    @Nullable
    @JsonIgnore
    TilesetProgressXL2 getProgress2();
  }

  @Value.Immutable
  @JsonDeserialize(builder = ImmutableTilesetProgressXL2.Builder.class)
  @SuppressWarnings("PMD.ImplicitFunctionalInterface")
  interface TilesetProgressXL2 {
    @Value.Default
    default int getTotal() {
      return -1;
    }

    @Value.Default
    default int getCurrent() {
      return 0;
    }

    default int getPercent() {
      if (getTotal() <= 0) {
        return getTotal() == 0 ? 100 : 0;
      }
      return Math.min(100, Math.max(getCurrent(), 0) * 100 / getTotal());
    }

    Map<String, List<Integer>> getLevels();
  }
}
