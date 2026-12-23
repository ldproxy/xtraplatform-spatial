/*
 * Copyright 2022 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.tiles.app;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Range;
import de.ii.xtraplatform.base.domain.resiliency.AbstractVolatileComposed;
import de.ii.xtraplatform.base.domain.resiliency.DelayedVolatile;
import de.ii.xtraplatform.base.domain.resiliency.VolatileRegistry;
import de.ii.xtraplatform.base.domain.resiliency.VolatileUnavailableException;
import de.ii.xtraplatform.crs.domain.BoundingBox;
import de.ii.xtraplatform.crs.domain.CrsInfo;
import de.ii.xtraplatform.crs.domain.CrsTransformationException;
import de.ii.xtraplatform.crs.domain.CrsTransformerFactory;
import de.ii.xtraplatform.crs.domain.EpsgCrs;
import de.ii.xtraplatform.crs.domain.OgcCrs;
import de.ii.xtraplatform.entities.domain.EntityRegistry;
import de.ii.xtraplatform.features.domain.FeatureExtents;
import de.ii.xtraplatform.features.domain.FeatureProvider;
import de.ii.xtraplatform.features.domain.FeatureProviderEntity;
import de.ii.xtraplatform.features.domain.FeatureSchema;
import de.ii.xtraplatform.features.domain.FeatureTokenEncoder;
import de.ii.xtraplatform.features.domain.SchemaBase;
import de.ii.xtraplatform.features.domain.profile.ImmutableProfileTransformations;
import de.ii.xtraplatform.features.domain.profile.ProfileTransformations;
import de.ii.xtraplatform.features.domain.transform.ImmutablePropertyTransformation;
import de.ii.xtraplatform.features.domain.transform.PropertyTransformations;
import de.ii.xtraplatform.features.domain.transform.WithTransformationsApplied;
import de.ii.xtraplatform.geometries.domain.GeometryType;
import de.ii.xtraplatform.tiles.domain.TileBuilder;
import de.ii.xtraplatform.tiles.domain.TileGenerationContext;
import de.ii.xtraplatform.tiles.domain.TileGenerationParameters;
import de.ii.xtraplatform.tiles.domain.TileGenerationSchema;
import de.ii.xtraplatform.tiles.domain.TileGenerator;
import de.ii.xtraplatform.tiles.domain.TileProviderFeaturesData;
import de.ii.xtraplatform.tiles.domain.TileQuery;
import de.ii.xtraplatform.tiles.domain.TileResult;
import de.ii.xtraplatform.tiles.domain.TilesetFeatures;
import jakarta.ws.rs.core.MediaType;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Function;
import java.util.function.Predicate;
import javax.measure.Unit;
import org.osgeo.proj.Units;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@SuppressWarnings("PMD.CouplingBetweenObjects")
public class TileGeneratorFeatures extends AbstractVolatileComposed implements TileGenerator {

  private static final Logger LOGGER = LoggerFactory.getLogger(TileGeneratorFeatures.class);

  private static final Map<
          MediaType, Function<TileGenerationContext, ? extends FeatureTokenEncoder<?>>>
      ENCODERS = ImmutableMap.of(FeatureEncoderMVT.FORMAT, FeatureEncoderMVT::new);
  static final Map<MediaType, byte[]> EMPTY_TILES =
      ImmutableMap.of(FeatureEncoderMVT.FORMAT, FeatureEncoderMVT.EMPTY_TILE);
  private static final Map<MediaType, PropertyTransformations> TRANSFORMATIONS =
      ImmutableMap.of(
          FeatureEncoderMVT.FORMAT,
          () ->
              ImmutableMap.of(
                  PropertyTransformations.WILDCARD,
                  ImmutableList.of(
                      new ImmutablePropertyTransformation.Builder().flatten(".").build())));
  private static final double BUFFER_DEGREE = 0.000_01;
  private static final double BUFFER_METRE = 10.0;
  // in relation to the size of the tile; only the corners of the tile are transformed to the CRS of
  // the features, but the edges of the tile may be curved in that CRS
  private static final double BUFFER_CELLS = 0.05;

  private final CrsInfo crsInfo;
  private final CrsTransformerFactory crsTransformerFactory;
  private final EntityRegistry entityRegistry;
  private final TileProviderFeaturesData data;
  private final Set<TileBuilder> tileBuilders;
  private final Map<String, DelayedVolatile<FeatureProvider>> featureProviders;
  private final Map<String, TileBuilder> tileBuilderForProvider;
  private final Set<String> tilesetsWithoutFeatures;
  private final ReentrantLock withoutFeaturesLock;
  private final Map<String, List<BoundingBox>> extentCells;
  private final boolean async;

  @SuppressWarnings("PMD.ConstructorCallsOverridableMethod")
  public TileGeneratorFeatures(
      TileProviderFeaturesData data,
      CrsInfo crsInfo,
      CrsTransformerFactory crsTransformerFactory,
      EntityRegistry entityRegistry,
      Set<TileBuilder> tileBuilders,
      VolatileRegistry volatileRegistry,
      boolean asyncStartup) {
    super("generator", volatileRegistry, true);
    this.data = data;
    this.crsInfo = crsInfo;
    this.crsTransformerFactory = crsTransformerFactory;
    this.entityRegistry = entityRegistry;
    this.tileBuilders = tileBuilders;
    this.featureProviders = new LinkedHashMap<>();
    this.tileBuilderForProvider = new LinkedHashMap<>();
    this.tilesetsWithoutFeatures = ConcurrentHashMap.newKeySet();
    this.withoutFeaturesLock = new ReentrantLock();
    this.extentCells = new ConcurrentHashMap<>();
    this.async = asyncStartup;

    if (async) {
      initAsync(volatileRegistry);
    } else {
      setState(State.AVAILABLE);
      init();
    }
  }

  @SuppressWarnings("PMD.AvoidInstantiatingObjectsInLoops")
  private void initAsync(VolatileRegistry volatileRegistry) {
    onVolatileStart();

    for (TilesetFeatures tileset : data.getTilesets().values()) {
      String featureProviderId =
          tileset
              .mergeDefaults(data.getTilesetDefaults())
              .getFeatureProvider()
              .orElse(TileProviderFeatures.clean(data.getId()));

      if (featureProviders.containsKey(featureProviderId)) {
        continue;
      }

      DelayedVolatile<FeatureProvider> delayedVolatile =
          new DelayedVolatile<>(
              volatileRegistry,
              String.format("generator.%s", featureProviderId),
              false,
              "generation");

      addSubcomponent(delayedVolatile);

      featureProviders.putIfAbsent(featureProviderId, delayedVolatile);

      entityRegistry
          .getEntity(FeatureProviderEntity.class, featureProviderId)
          .ifPresent(delayedVolatile::set);
    }

    init();

    onVolatileStarted();
  }

  @SuppressWarnings("PMD.AvoidInstantiatingObjectsInLoops")
  private void init() {
    for (TilesetFeatures tileset : data.getTilesets().values()) {
      String featureProviderId =
          tileset
              .mergeDefaults(data.getTilesetDefaults())
              .getFeatureProvider()
              .orElse(TileProviderFeatures.clean(data.getId()));

      tileBuilderForProvider.putIfAbsent(
          featureProviderId,
          tileBuilders.stream()
              .sorted(Comparator.comparingInt(TileBuilder::getPriority))
              .filter(tb -> tb.isApplicable(featureProviderId))
              .findFirst()
              .orElseThrow(() -> new IllegalStateException("No applicable tile builder found")));
    }
  }

  private FeatureProvider getFeatureProvider(TilesetFeatures tileset) {
    String featureProviderId =
        tileset.getFeatureProvider().orElse(TileProviderFeatures.clean(data.getId()));

    if (async) {
      DelayedVolatile<FeatureProvider> provider = featureProviders.get(featureProviderId);

      // NOTE: only crs, extents, queries needed
      if (!provider.isAvailable()) {
        throw new VolatileUnavailableException(
            String.format("Feature provider with id '%s' is not available.", featureProviderId));
      }

      return provider.get();
    }

    return entityRegistry
        .getEntity(FeatureProviderEntity.class, featureProviderId)
        .orElseThrow(
            () ->
                new IllegalStateException(
                    String.format("Feature provider with id '%s' not found.", featureProviderId)));
  }

  @Override
  public Optional<FeatureProvider> getFeatureProvider(String featureProviderId) {
    if (async) {
      DelayedVolatile<FeatureProvider> provider = featureProviders.get(featureProviderId);

      if (!provider.isAvailable()) {
        return Optional.empty();
      }

      return Optional.of(provider.get());
    }

    return entityRegistry
        .getEntity(FeatureProviderEntity.class, featureProviderId)
        .map(fpe -> (FeatureProvider) fpe);
  }

  @Override
  public Map<String, Map<String, Range<Integer>>> getTmsRanges() {
    return data.getTmsRanges();
  }

  @Override
  public boolean canProvide(TileQuery tile) {
    return TileGenerator.super.canProvide(tile)
        && data.getTilesets().get(tile.getTileset()).getCombine().isEmpty();
  }

  @Override
  public TileResult getTile(TileQuery tile) {
    return TileResult.found(generateTile(tile));
  }

  @Override
  public boolean supports(MediaType mediaType) {
    return ENCODERS.containsKey(mediaType);
  }

  @Override
  @SuppressWarnings("PMD.CyclomaticComplexity")
  public byte[] generateTile(TileQuery tileQuery) {
    if (!ENCODERS.containsKey(tileQuery.getMediaType())) {
      throw new IllegalArgumentException(
          String.format("Encoding not supported: %s", tileQuery.getMediaType()));
    }

    TilesetFeatures tileset =
        data.getTilesets().get(tileQuery.getTileset()).mergeDefaults(data.getTilesetDefaults());
    FeatureProvider featureProvider = getFeatureProvider(tileset);

    if (!featureProvider.queries().isSupported()) {
      throw new IllegalStateException("Feature provider has no Queries support.");
    }
    if (!featureProvider.crs().isSupported()) {
      throw new IllegalStateException("Feature provider has no CRS support.");
    }

    // if the tileset is sparse, check, if there are no features at all or if the tile is outside
    // the extent of the feature data; if yes, return an empty tile. An absent extent alone means
    // the extent is unknown, e.g. because the computation failed; only an extent that is known not
    // to intersect the tile proves that there is nothing to generate, everything else goes through
    // the regular generation
    if (Boolean.TRUE.equals(tileset.getSparse())
        && hasNoFeatures(tileQuery.getTileset(), tileQuery)) {
      return EMPTY_TILES.get(tileQuery.getMediaType());
    }

    EpsgCrs nativeCrs = featureProvider.crs().get().getNativeCrs();
    Set<FeatureSchema> types = featureProvider.info().getSchemas();

    String featureType = tileset.getFeatureType().orElse(tileset.getId());
    FeatureSchema schema = featureProvider.info().getSchema(featureType).orElse(null);

    if (Objects.isNull(schema)) {
      throw new IllegalArgumentException(
          String.format("Unknown feature type '%s' in tileset '%s'", featureType, tileset.getId()));
    }

    PropertyTransformations baseTransformations =
        getPropertyTransformations(tileset, schema, tileQuery.getMediaType());

    return tileBuilderForProvider
        .get(featureProvider.getId())
        .getMvtData(
            tileQuery,
            tileset,
            types,
            nativeCrs,
            tileQuery.getBoundingBox(),
            clip(tileQuery.getBoundingBox(), getBounds(tileQuery)),
            featureProvider,
            baseTransformations);
  }

  /**
   * Whether the tile is outside the extent of the features or in an area within the extent where
   * there are no features, if the provider knows where the features are located.
   */
  private boolean isOutsideOfExtent(
      TileQuery tileQuery, String tilesetId, String featureType, FeatureExtents extents) {
    Optional<BoundingBox> extent = extents.getSpatialExtent(featureType);

    if (extent.isEmpty()) {
      return false;
    }

    try {
      BoundingBox tile = tileQuery.getBoundingBox(extent.get().getEpsgCrs(), crsTransformerFactory);

      if (!BoundingBox.intersects(extent.get(), tile)) {
        return true;
      }

      // kept in memory, since this is needed for every tile
      List<BoundingBox> cells =
          extentCells.computeIfAbsent(
              tilesetId, ignore -> extents.getSpatialExtentCells(featureType));
      double buffer =
          Math.max(tile.getXmax() - tile.getXmin(), tile.getYmax() - tile.getYmin()) * BUFFER_CELLS;

      return !cells.isEmpty()
          && cells.stream()
              .noneMatch(cell -> BoundingBox.intersect2d(tile, cell, buffer).isPresent());
    } catch (CrsTransformationException e) {
      // ignore, assume there are features
      return false;
    }
  }

  private PropertyTransformations getPropertyTransformations(
      TilesetFeatures tileset, FeatureSchema schema, MediaType mediaType) {
    ImmutableProfileTransformations.Builder transformationBuilder =
        new ImmutableProfileTransformations.Builder().from(TRANSFORMATIONS.get(mediaType));
    tileset
        .getProfiles()
        .forEach(
            profileId ->
                ProfileTransformations.addPredefined(
                    profileId, schema, mediaType.toString(), transformationBuilder));
    return transformationBuilder.build();
  }

  private Optional<BoundingBox> getBounds(TileQuery tileQuery) {
    return tileQuery
        .getGenerationParameters()
        .flatMap(TileGenerationParameters::getClipBoundingBox)
        .flatMap(
            clipBoundingBox ->
                Objects.equals(
                        tileQuery.getBoundingBox().getEpsgCrs(), clipBoundingBox.getEpsgCrs())
                    ? Optional.of(clipBoundingBox)
                    : crsTransformerFactory
                        .getTransformer(
                            clipBoundingBox.getEpsgCrs(), tileQuery.getBoundingBox().getEpsgCrs())
                        .map(
                            transformer -> {
                              try {
                                return transformer.transformBoundingBox(clipBoundingBox);
                              } catch (CrsTransformationException e) {
                                // ignore
                                return clipBoundingBox;
                              }
                            }));
  }

  // NOTE: create on startup for all tilesets
  @Override
  public TileGenerationSchema getGenerationSchema(String tilesetId) {
    TilesetFeatures tileset =
        data.getTilesets().get(tilesetId).mergeDefaults(data.getTilesetDefaults());
    FeatureProvider featureProvider = getFeatureProvider(tileset);
    String featureType = tileset.getFeatureType().orElse(tilesetId);
    FeatureSchema featureSchema = featureProvider.info().getSchema(featureType).orElse(null);

    return new TileGenerationSchema() {
      @Override
      public GeometryType getGeometryType() {
        return featureSchema.getEffectiveGeometryType();
      }

      @Override
      public Optional<String> getTemporalProperty() {
        return featureSchema
            .getPrimaryInterval()
            .map(
                interval ->
                    String.format(
                        "%s%s%s",
                        interval.first().getFullPathAsString(),
                        "/", // NOTE: use constant
                        interval.second().getFullPathAsString()))
            .or(() -> featureSchema.getPrimaryInstant().map(SchemaBase::getFullPathAsString));
      }

      @Override
      public Map<String, FeatureSchema> getProperties() {
        return featureSchema.getPropertyMap();
      }
    };
  }

  @Override
  public FeatureSchema getVectorSchema(String tilesetId, MediaType encoding) {
    TilesetFeatures tileset = data.getTilesets().get(tilesetId);

    if (Objects.isNull(tileset)) {
      throw new IllegalArgumentException(String.format("Unknown tileset '%s'", tilesetId));
    }

    FeatureProvider featureProvider =
        getFeatureProvider(tileset.mergeDefaults(data.getTilesetDefaults()));
    String featureType = tileset.getFeatureType().orElse(tileset.getId());
    FeatureSchema featureSchema = featureProvider.info().getSchema(featureType).orElse(null);

    if (Objects.isNull(featureSchema)) {
      throw new IllegalArgumentException(
          String.format("Unknown feature type '%s' in tileset '%s'", featureType, tilesetId));
    }

    return featureSchema.accept(
        new WithTransformationsApplied(
            getPropertyTransformations(tileset, featureSchema, encoding)));
  }

  @Override
  public Optional<BoundingBox> getBounds(String tilesetId) {
    TilesetFeatures tileset = data.getTilesets().get(tilesetId);

    if (Objects.isNull(tileset)) {
      throw new IllegalArgumentException(String.format("Unknown tileset '%s'", tilesetId));
    }

    FeatureProvider featureProvider =
        getFeatureProvider(tileset.mergeDefaults(data.getTilesetDefaults()));

    if (!featureProvider.extents().isAvailable()) {
      return Optional.empty();
    }

    String featureType = tileset.getFeatureType().orElse(tileset.getId());

    return featureProvider.extents().get().getSpatialExtent(featureType, OgcCrs.CRS84);
  }

  @Override
  public boolean hasNoFeatures(String tilesetId) {
    return tilesetsWithoutFeatures.contains(tilesetId);
  }

  @Override
  public boolean hasNoFeatures(String tilesetId, TileQuery tile) {
    if (hasNoFeatures(tilesetId)) {
      return true;
    }

    TilesetFeatures tileset =
        data.getTilesets().get(tilesetId).mergeDefaults(data.getTilesetDefaults());

    if (!Boolean.TRUE.equals(tileset.getSparse()) || tileset.isCombined()) {
      return false;
    }

    FeatureProvider featureProvider = getFeatureProvider(tileset);

    return featureProvider.extents().isAvailable()
        && isOutsideOfExtent(
            tile,
            tilesetId,
            tileset.getFeatureType().orElse(tilesetId),
            featureProvider.extents().get());
  }

  @Override
  public void refreshHasNoFeatures() {
    extentCells.clear();

    // the lock is shared with resetHasNoFeatures, otherwise features that are added between
    // counting and updating the set would be missed
    withoutFeaturesLock.lock();
    try {
      for (TilesetFeatures tileset : data.getTilesets().values()) {
        if (!tileset.isCombined() && countIsZero(tileset)) {
          tilesetsWithoutFeatures.add(tileset.getId());
        } else {
          tilesetsWithoutFeatures.remove(tileset.getId());
        }
      }
    } finally {
      withoutFeaturesLock.unlock();
    }

    if (LOGGER.isDebugEnabled() && !tilesetsWithoutFeatures.isEmpty()) {
      LOGGER.debug("Tilesets without features: {}", tilesetsWithoutFeatures);
    }
  }

  @Override
  public void resetHasNoFeatures(String featureType) {
    Predicate<String> hasFeatureType =
        tilesetId ->
            Objects.equals(
                data.getTilesets().get(tilesetId).getFeatureType().orElse(tilesetId), featureType);

    // not with removeIf, only remove also waits for cells that are being computed, these are from
    // before the change
    data.getTilesets().keySet().stream().filter(hasFeatureType).forEach(extentCells::remove);

    withoutFeaturesLock.lock();
    try {
      tilesetsWithoutFeatures.removeIf(hasFeatureType);
    } finally {
      withoutFeaturesLock.unlock();
    }
  }

  /**
   * The features are only counted, if there is no extent, since a type with an extent has features
   * and counting them may be expensive. A negative count means that the count is unknown.
   */
  private boolean countIsZero(TilesetFeatures tileset) {
    if (getBounds(tileset.getId()).isPresent()) {
      return false;
    }

    FeatureProvider featureProvider =
        getFeatureProvider(tileset.mergeDefaults(data.getTilesetDefaults()));

    return featureProvider.queries().isAvailable()
        && featureProvider
                .queries()
                .get()
                .getFeatureCount(tileset.getFeatureType().orElse(tileset.getId()))
            == 0;
  }

  /**
   * Reduce bbox to the area in which there is data to avoid coordinate transformation issues with
   * large scale and data that is stored in a regional, projected CRS. A small buffer is used to
   * avoid issues with point features and queries in other CRSs where features on the boundary of
   * the spatial extent are suddenly no longer included in the result.
   */
  private Optional<BoundingBox> clip(BoundingBox bbox, Optional<BoundingBox> limits) {
    if (limits.isEmpty()) {
      return Optional.of(bbox);
    }

    return BoundingBox.intersect2d(bbox, limits.get(), getBuffer(bbox.getEpsgCrs()));
  }

  private double getBuffer(EpsgCrs crs) {
    List<Unit<?>> units = crsInfo.getAxisUnits(crs);
    if (!units.isEmpty()) {
      return Units.METRE.equals(units.get(0)) ? BUFFER_METRE : BUFFER_DEGREE;
    }
    // fallback to meters
    return BUFFER_METRE;
  }
}
