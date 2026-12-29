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
import com.google.common.io.Files;
import dagger.assisted.Assisted;
import dagger.assisted.AssistedInject;
import de.ii.xtraplatform.base.domain.AppContext;
import de.ii.xtraplatform.base.domain.LogContext;
import de.ii.xtraplatform.base.domain.LogContext.MARKER;
import de.ii.xtraplatform.base.domain.LogContext.MdcCloseable;
import de.ii.xtraplatform.base.domain.MapStreams;
import de.ii.xtraplatform.base.domain.resiliency.OptionalVolatileCapability;
import de.ii.xtraplatform.base.domain.resiliency.VolatileRegistry;
import de.ii.xtraplatform.base.domain.util.Tuple;
import de.ii.xtraplatform.blobs.domain.BlobStore;
import de.ii.xtraplatform.blobs.domain.ResourceStore;
import de.ii.xtraplatform.crs.domain.BoundingBox;
import de.ii.xtraplatform.crs.domain.CrsInfo;
import de.ii.xtraplatform.crs.domain.CrsTransformerFactory;
import de.ii.xtraplatform.crs.domain.OgcCrs;
import de.ii.xtraplatform.entities.domain.Entity;
import de.ii.xtraplatform.entities.domain.Entity.SubType;
import de.ii.xtraplatform.entities.domain.EntityRegistry;
import de.ii.xtraplatform.features.domain.DatasetChange;
import de.ii.xtraplatform.features.domain.DatasetChangeListener;
import de.ii.xtraplatform.features.domain.Extent;
import de.ii.xtraplatform.features.domain.FeatureChange;
import de.ii.xtraplatform.features.domain.FeatureChangeListener;
import de.ii.xtraplatform.features.domain.FeatureProvider;
import de.ii.xtraplatform.features.domain.FeatureProvider.FeatureVolatileCapability;
import de.ii.xtraplatform.features.domain.FeatureSchema;
import de.ii.xtraplatform.features.domain.ProviderData;
import de.ii.xtraplatform.tiles.domain.Cache;
import de.ii.xtraplatform.tiles.domain.Cache.Storage;
import de.ii.xtraplatform.tiles.domain.Cache.Type;
import de.ii.xtraplatform.tiles.domain.ChainedTileProvider;
import de.ii.xtraplatform.tiles.domain.ImmutableMinMax;
import de.ii.xtraplatform.tiles.domain.ImmutableSeedingOptions;
import de.ii.xtraplatform.tiles.domain.ImmutableTilesetMetadata;
import de.ii.xtraplatform.tiles.domain.MinMax;
import de.ii.xtraplatform.tiles.domain.SeedingOptions;
import de.ii.xtraplatform.tiles.domain.TileAccess;
import de.ii.xtraplatform.tiles.domain.TileBuilder;
import de.ii.xtraplatform.tiles.domain.TileCache;
import de.ii.xtraplatform.tiles.domain.TileGenerationParameters;
import de.ii.xtraplatform.tiles.domain.TileGenerationSchema;
import de.ii.xtraplatform.tiles.domain.TileGenerator;
import de.ii.xtraplatform.tiles.domain.TileMatrixPartitions;
import de.ii.xtraplatform.tiles.domain.TileMatrixSetBase;
import de.ii.xtraplatform.tiles.domain.TileMatrixSetLimits;
import de.ii.xtraplatform.tiles.domain.TileMatrixSetRepository;
import de.ii.xtraplatform.tiles.domain.TileProviderData;
import de.ii.xtraplatform.tiles.domain.TileProviderFeaturesData;
import de.ii.xtraplatform.tiles.domain.TileQuery;
import de.ii.xtraplatform.tiles.domain.TileResult;
import de.ii.xtraplatform.tiles.domain.TileSeeding;
import de.ii.xtraplatform.tiles.domain.TileSeedingJob;
import de.ii.xtraplatform.tiles.domain.TileSeedingPartialJob;
import de.ii.xtraplatform.tiles.domain.TileStore;
import de.ii.xtraplatform.tiles.domain.TileSubMatrix;
import de.ii.xtraplatform.tiles.domain.TileWalker;
import de.ii.xtraplatform.tiles.domain.TilesFormat;
import de.ii.xtraplatform.tiles.domain.TilesetCommon;
import de.ii.xtraplatform.tiles.domain.TilesetFeatures;
import de.ii.xtraplatform.tiles.domain.TilesetMetadata;
import de.ii.xtraplatform.tiles.domain.TilesetRaster;
import de.ii.xtraplatform.values.domain.ValueStore;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.AbstractMap.SimpleImmutableEntry;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.threeten.extra.AmountFormats;

@Entity(
    type = TileProviderData.ENTITY_TYPE,
    subTypes = {
      @SubType(key = ProviderData.PROVIDER_TYPE_KEY, value = TileProviderData.PROVIDER_TYPE),
      @SubType(
          key = ProviderData.PROVIDER_SUB_TYPE_KEY,
          value = TileProviderFeaturesData.PROVIDER_SUBTYPE)
    },
    data = TileProviderFeaturesData.class)
@SuppressWarnings({
  "PMD.CouplingBetweenObjects",
  "PMD.GodClass",
  "PMD.CyclomaticComplexity",
  "PMD.TooManyMethods",
  "PMD.CognitiveComplexity",
  // the state that depends on the data is replaced on a reload, while other threads read it
  "PMD.AvoidUsingVolatile"
})
public class TileProviderFeatures extends AbstractTileProvider<TileProviderFeaturesData>
    implements TileSeeding, DatasetChangeListener, FeatureChangeListener {

  private static final Logger LOGGER = LoggerFactory.getLogger(TileProviderFeatures.class);
  static final String TILES_DIR_NAME = "tiles";

  private final Supplier<TileGenerator> tileGeneratorFactory;
  private final CrsTransformerFactory crsTransformerFactory;
  private final ResourceStore tilesStore;
  private final BlobStore stylesStore;
  private final TileWalker tileWalker;
  private final boolean asyncStartup;
  private final Optional<TileMatrixSetRepository> tileMatrixSetRepository;
  private final String dataDir;
  // changes of features may be handled during a reload
  private final ReentrantLock stateLock;
  private final List<FeatureProvider> observedProviders;
  private volatile TileGenerator tileGenerator;
  private volatile Map<Type, Map<Storage, TileStore>> tileStores;
  private volatile List<TileCache> generatorCaches;
  private volatile List<TileCache> combinerCaches;
  private volatile Map<String, TilesetMetadata> metadata;
  private volatile TileEncoders tileEncoders;
  private volatile ChainedTileProvider generatorProviderChain;
  private volatile ChainedTileProvider combinerProviderChain;
  private volatile ChainedTileProvider rasterProviderChain;

  @AssistedInject
  public TileProviderFeatures(
      CrsInfo crsInfo,
      CrsTransformerFactory crsTransformerFactory,
      EntityRegistry entityRegistry,
      AppContext appContext,
      Set<TileBuilder> customGenerators,
      ResourceStore blobStore,
      ValueStore valueStore,
      TileWalker tileWalker,
      VolatileRegistry volatileRegistry,
      TileMatrixSetRepository tileMatrixSetRepository,
      @Assisted TileProviderFeaturesData data) {
    super(
        volatileRegistry,
        data,
        TileAccess.CAPABILITY,
        TileGenerator.CAPABILITY,
        TileSeeding.CAPABILITY);

    this.asyncStartup = appContext.getConfiguration().getModules().isStartupAsync();
    this.tileMatrixSetRepository = Optional.of(tileMatrixSetRepository);
    this.dataDir = appContext.getDataDir().toString();
    this.crsTransformerFactory = crsTransformerFactory;
    this.tileGeneratorFactory =
        () ->
            new TileGeneratorFeatures(
                getData(),
                crsInfo,
                crsTransformerFactory,
                entityRegistry,
                customGenerators,
                volatileRegistry,
                asyncStartup);
    this.tileGenerator = tileGeneratorFactory.get();
    this.stateLock = new ReentrantLock();
    this.observedProviders = new ArrayList<>();
    this.tileStores = Map.of();
    this.generatorCaches = List.of();
    this.combinerCaches = List.of();
    this.metadata = Map.of();
    this.tilesStore = blobStore.with(TILES_DIR_NAME, clean(data.getId()));
    this.stylesStore = valueStore.asBlobStore();
    this.tileWalker = tileWalker;
  }

  @Override
  protected boolean onStartup() throws InterruptedException {
    // this is also called on a reload, the generator only knows the data that it was created with
    unregisterChangeHandlers();
    this.tileGenerator = tileGeneratorFactory.get();

    addSubcomponent(
        tilesStore, true, TileAccess.CAPABILITY, TileGenerator.CAPABILITY, TileSeeding.CAPABILITY);
    addSubcomponent(tileGenerator, true, TileGenerator.CAPABILITY, TileSeeding.CAPABILITY);
    addSubcomponent(tileWalker, TileSeeding.CAPABILITY);

    // This has to be after the new generator is set, because volatileInit() may be called
    // immediately when the provider is enabled again. It has to be before anything that may fail,
    // otherwise the provider would be missing in the health checks.
    onVolatileStart();

    if (!asyncStartup) {
      init();
    }

    return super.onStartup();
  }

  @Override
  protected Tuple<State, String> volatileInit() {
    if (asyncStartup) {
      init();
    }
    return super.volatileInit();
  }

  @Override
  protected void onReloaded(boolean forceReload) {
    if (asyncStartup) {
      initWhenAvailable(tileGenerator);
    }
    super.onReloaded(forceReload);
  }

  // volatileInit() is only called once, so it does not cover reloads
  private void initWhenAvailable(TileGenerator generator) {
    AtomicBoolean pending = new AtomicBoolean(true);
    Runnable initOnce =
        () -> {
          // the generator is replaced by the next reload
          if (Objects.equals(generator, tileGenerator)
              && generator.isAvailable()
              && pending.compareAndSet(true, false)) {
            reinit();
          }
        };

    generator.onStateChange((from, to) -> initOnce.run(), false);
    initOnce.run();
  }

  // an exception would be lost in the callers, there is nothing else that would report it
  @SuppressWarnings("PMD.AvoidCatchingGenericException")
  private void reinit() {
    try {
      init();
    } catch (RuntimeException e) {
      LogContext.error(
          LOGGER, e, "Changes to tile provider with id '{}' could not be applied", getId());
    }
  }

  private void init() {
    stateLock.lock();
    try {
      initState();
    } finally {
      stateLock.unlock();
    }

    registerChangeHandlers();

    // after registering the handlers, so that no added features are missed
    tileGenerator.refreshHasNoFeatures();
  }

  @SuppressWarnings("PMD.AvoidInstantiatingObjectsInLoops")
  private void initState() {
    Map<Type, Map<Storage, TileStore>> newStores =
        Map.of(Type.DYNAMIC, new LinkedHashMap<>(), Type.IMMUTABLE, new LinkedHashMap<>());
    List<TileCache> newGeneratorCaches = new ArrayList<>();
    List<TileCache> newCombinerCaches = new ArrayList<>();
    ChainedTileProvider current = tileGenerator;

    for (int i = 0; i < getData().getCaches().size(); i++) {
      Cache cache = getData().getCaches().get(i);
      ResourceStore cacheStore =
          tilesStore.writableWith(String.format("cache_%s", cache.getType().getSuffix()));
      TileStore tileStore =
          getTileStore(
              newStores, cache, cacheStore, getId(), getData().getTilesets(), getRasterTilesets());

      if (cache.getType() == Type.DYNAMIC) {
        current =
            new TileCacheDynamic(
                tileWalker,
                tileStore,
                current,
                getCacheRanges(cache),
                getCacheRanges(cache, 1),
                cache.getSeeded());
        newGeneratorCaches.add((TileCache) current);
      } else if (cache.getType() == Type.IMMUTABLE) {
        current =
            new TileCacheImmutable(
                tileWalker, tileStore, current, getCacheRanges(cache), getCacheRanges(cache, 1));
        newGeneratorCaches.add((TileCache) current);
      }
    }

    ChainedTileProvider newGeneratorProviderChain = current;

    TileEncoders newTileEncoders =
        new TileEncoders(
            getData(),
            newGeneratorProviderChain,
            this::getTilesetBounds,
            tileGenerator::hasNoFeatures,
            crsTransformerFactory);
    current = newTileEncoders;

    for (int i = 0; i < getData().getCaches().size(); i++) {
      Cache cache = getData().getCaches().get(i);
      ResourceStore cacheStore =
          tilesStore.writableWith(String.format("cache_%s", cache.getType().getSuffix()));
      TileStore tileStore =
          getTileStore(
              newStores, cache, cacheStore, getId(), getData().getTilesets(), getRasterTilesets());

      if (cache.getType() == Type.DYNAMIC) {
        current =
            new TileCacheDynamic(
                tileWalker,
                tileStore,
                current,
                getCacheRanges(cache),
                getCacheRanges(cache, 1),
                cache.getSeeded());
        newCombinerCaches.add((TileCache) current);
      } else if (cache.getType() == Type.IMMUTABLE) {
        current =
            new TileCacheImmutable(
                tileWalker, tileStore, current, getCacheRanges(cache), getCacheRanges(cache, 1));
        newCombinerCaches.add((TileCache) current);
      }
    }

    ChainedTileProvider newCombinerProviderChain = current;

    ChainedTileProvider newRasterProviderChain = createRasterProviderChain(newStores);
    Map<String, TilesetMetadata> newMetadata = loadMetadata();

    // the metadata comes last, a tileset without metadata is not accessible
    this.tileStores = newStores;
    this.generatorCaches = newGeneratorCaches;
    this.combinerCaches = newCombinerCaches;
    this.tileEncoders = newTileEncoders;
    this.generatorProviderChain = newGeneratorProviderChain;
    this.combinerProviderChain = newCombinerProviderChain;
    this.rasterProviderChain = newRasterProviderChain;
    this.metadata = newMetadata;
  }

  @SuppressWarnings("PMD.AvoidInstantiatingObjectsInLoops")
  private ChainedTileProvider createRasterProviderChain(
      Map<Type, Map<Storage, TileStore>> newStores) {
    ChainedTileProvider current = ChainedTileProvider.noOp();

    for (int i = 0; i < getData().getCaches().size(); i++) {
      Cache cache = getData().getCaches().get(i);

      if (!cache.getSeeded()) {
        continue;
      }

      ResourceStore cacheStore =
          tilesStore.writableWith(String.format("cache_%s", cache.getType().getSuffix()));
      TileStore tileStore =
          getTileStore(
              newStores, cache, cacheStore, getId(), getData().getTilesets(), getRasterTilesets());

      if (cache.getType() == Type.DYNAMIC) {
        current =
            new TileCacheDynamic(
                tileWalker,
                tileStore,
                current,
                getCacheRanges(cache, 1),
                getCacheRanges(cache, 1),
                cache.getSeeded());
      } else if (cache.getType() == Type.IMMUTABLE) {
        current =
            new TileCacheImmutable(
                tileWalker, tileStore, current, getCacheRanges(cache, 1), getCacheRanges(cache, 1));
      }
    }

    return current;
  }

  @Override
  protected void onStopped() {
    unregisterChangeHandlers();

    super.onStopped();
  }

  private Set<String> getTileMatrixSets(String tileset) {
    if (!getData().getTilesets().containsKey(tileset) && !getRasterTilesets().contains(tileset)) {
      return Set.of();
    }

    String vectorTileset =
        getData().getTilesets().containsKey(tileset)
            ? tileset
            : getRasterToVectorTilesets().get(tileset);

    return getData()
        .getTilesets()
        .get(vectorTileset)
        .mergeDefaults(getData().getTilesetDefaults())
        .getTmsRanges()
        .keySet();
  }

  private TileStore getTileStore(
      Map<Type, Map<Storage, TileStore>> newStores,
      Cache cache,
      ResourceStore cacheStore,
      String id,
      Map<String, TilesetFeatures> tilesets,
      List<String> rasterTilesets) {
    Map<String, Set<String>> tileMatrixSets =
        Stream.concat(tilesets.keySet().stream(), rasterTilesets.stream())
            .map(tileset -> Map.entry(tileset, getTileMatrixSets(tileset)))
            .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));

    // a store has state that must not get lost, e.g. if a seeding is in progress
    Optional<TileStore> previous =
        Optional.ofNullable(tileStores.get(cache.getType()))
            .map(stores -> stores.get(cache.getStorage()));

    return newStores
        .get(cache.getType())
        .computeIfAbsent(
            cache.getStorage(),
            storage -> {
              Optional<TileMatrixPartitions> partitions =
                  cache.getStorage() == Storage.PER_JOB
                      ? Optional.of(new TileMatrixPartitions(getOptions().getEffectiveJobSize()))
                      : Optional.empty();

              if (cache.getType() == Type.IMMUTABLE) {
                return new TileStoreMulti(
                    cacheStore,
                    cache.getStorage(),
                    id,
                    getTileSchemas(tileGenerator, tilesets, rasterTilesets),
                    tileMatrixSets,
                    tileMatrixSetRepository,
                    partitions,
                    previous);
              }

              return storage == Storage.PER_TILESET || storage == Storage.PER_JOB
                  ? TileStoreMbTiles.readWrite(
                      cacheStore,
                      id,
                      getTileSchemas(tileGenerator, tilesets, rasterTilesets),
                      tileMatrixSets,
                      tileMatrixSetRepository,
                      partitions,
                      cache.getSeeded() && cache.isSeededOnly(),
                      previous)
                  : new TileStorePlain(cacheStore);
            });
  }

  private List<String> getRasterTilesets() {
    return getData().getRasterTilesets().entrySet().stream()
        .flatMap(
            entry ->
                entry.getValue().getStyles().stream()
                    .map(
                        style ->
                            getRasterTilesetId(
                                entry.getValue().getPrefix().orElse(entry.getKey()), style)))
        .collect(Collectors.toList());
  }

  private Map<String, String> getRasterToVectorTilesets() {
    return getData().getRasterTilesets().entrySet().stream()
        .flatMap(
            entry ->
                entry.getValue().getStyles().stream()
                    .map(
                        style ->
                            Map.entry(
                                getRasterTilesetId(
                                    entry.getValue().getPrefix().orElse(entry.getKey()), style),
                                entry.getKey())))
        .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
  }

  private Map<String, Map<String, Range<Integer>>> getCacheRanges(Cache cache) {
    return getCacheRanges(cache, (tileset, ranges) -> ranges);
  }

  private Map<String, Map<String, Range<Integer>>> getCacheRanges(Cache cache, int delta) {
    return getCacheRanges(cache, (tileset, ranges) -> addToCacheRanges(ranges, delta));
  }

  private Map<String, Map<String, Range<Integer>>> getCacheRanges(
      Cache cache,
      BiFunction<String, Map<String, Range<Integer>>, Map<String, Range<Integer>>> rangeMapper) {
    return Stream.concat(
            getData().getTilesets().keySet().stream()
                .map(
                    tileset ->
                        new SimpleImmutableEntry<>(
                            tileset,
                            rangeMapper.apply(
                                tileset,
                                capCacheRanges(
                                    mergeCacheRanges(
                                        cache.getTmsRanges(),
                                        cache.getTilesetTmsRanges().get(tileset)),
                                    getTilesetRanges(tileset))))),
            getRasterTilesets().stream()
                .map(
                    tileset ->
                        new SimpleImmutableEntry<>(
                            tileset,
                            rangeMapper.apply(
                                tileset,
                                capCacheRanges(
                                    mergeCacheRanges(
                                        cache.getTmsRanges(),
                                        cache.getTilesetTmsRanges().get(tileset)),
                                    getTilesetRanges(getVectorTilesetId(tileset).orElseThrow()))))))
        .collect(MapStreams.toMap());
  }

  private Map<String, Range<Integer>> mergeCacheRanges(
      Map<String, Range<Integer>> defaults, Map<String, Range<Integer>> tileset) {
    if (Objects.isNull(tileset)) {
      return defaults;
    }
    Map<String, Range<Integer>> merged = new LinkedHashMap<>();

    merged.putAll(defaults);
    merged.putAll(tileset);

    return merged;
  }

  private Map<String, Range<Integer>> addToCacheRanges(
      Map<String, Range<Integer>> ranges, int delta) {
    return ranges.entrySet().stream()
        .map(
            entry ->
                new SimpleImmutableEntry<>(
                    entry.getKey(),
                    Range.closed(
                        entry.getValue().lowerEndpoint() == 0
                            ? entry.getValue().lowerEndpoint()
                            : entry.getValue().lowerEndpoint() + delta,
                        entry.getValue().upperEndpoint() + delta)))
        .collect(MapStreams.toMap());
  }

  private Map<String, Range<Integer>> capCacheRanges(
      Map<String, Range<Integer>> ranges, Map<String, Range<Integer>> capRanges) {
    return ranges.entrySet().stream()
        .filter(
            entry ->
                capRanges.containsKey(entry.getKey())
                    && capRanges.get(entry.getKey()).isConnected(entry.getValue()))
        .map(
            entry ->
                new SimpleImmutableEntry<>(
                    entry.getKey(),
                    Range.closed(
                        Math.max(
                            entry.getValue().lowerEndpoint(),
                            capRanges.get(entry.getKey()).lowerEndpoint()),
                        Math.min(
                            entry.getValue().upperEndpoint(),
                            capRanges.get(entry.getKey()).upperEndpoint()))))
        .collect(MapStreams.toMap());
  }

  static String clean(String id) {
    return id.replace("-tiles", "").replace("tiles-", "");
  }

  private static Map<String, Map<String, TileGenerationSchema>> getTileSchemas(
      TileGenerator tileGenerator,
      Map<String, TilesetFeatures> tilesets,
      List<String> rasterTilesets) {
    return Stream.concat(
            tilesets.values().stream()
                .map(
                    tileset -> {
                      Map<String, TileGenerationSchema> schemas =
                          tileset.isCombined()
                              ? tileset.getCombine().stream()
                                  .flatMap(
                                      layer -> {
                                        if (Objects.equals(layer, TilesetFeatures.COMBINE_ALL)) {
                                          return tilesets.entrySet().stream()
                                              .filter(entry -> !entry.getValue().isCombined())
                                              .map(Entry::getKey);
                                        }
                                        return Stream.of(layer);
                                      })
                                  .map(
                                      layer ->
                                          new SimpleImmutableEntry<>(
                                              layer, tileGenerator.getGenerationSchema(layer)))
                                  .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue))
                              : Map.of(
                                  tileset.getId(),
                                  tileGenerator.getGenerationSchema(tileset.getId()));

                      return new SimpleImmutableEntry<>(tileset.getId(), schemas);
                    }),
            rasterTilesets.stream()
                .map(
                    tileset ->
                        new SimpleImmutableEntry<>(
                            tileset, Map.<String, TileGenerationSchema>of())))
        .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
  }

  private List<String> getLayers(TilesetFeatures tileset) {
    if (!tileset.isCombined()) {
      return ImmutableList.of(tileset.getId());
    }

    return tileset.getCombine().stream()
        .flatMap(
            layer -> {
              if (Objects.equals(layer, TilesetFeatures.COMBINE_ALL)) {
                return getData().getTilesets().entrySet().stream()
                    .filter(entry -> !entry.getValue().isCombined())
                    .map(Entry::getKey);
              }
              return Stream.of(layer);
            })
        .collect(ImmutableList.toImmutableList());
  }

  @Override
  public Optional<TilesetMetadata> getMetadata(String tilesetId) {
    return Optional.ofNullable(metadata.get(tilesetId));
  }

  /**
   * The area in which the tileset may have data, that is the spatial extent of the feature types of
   * its layers. Empty, if the extent is unknown.
   */
  private Optional<BoundingBox> getTilesetBounds(String tileset) {
    return getMetadata(tileset).flatMap(TilesetMetadata::getBounds);
  }

  @Override
  public Optional<TilesetMetadata> getMetadata(String vectorTilesetId, String mapStyleId) {
    return Optional.ofNullable(metadata.get(getMapStyleTileset(vectorTilesetId, mapStyleId)));
  }

  @Override
  public List<String> getMapStyles(String vectorTilesetId) {
    return metadata.entrySet().stream()
        .filter(entry -> entry.getValue().isRaster())
        .map(entry -> getStyleId(vectorTilesetId, entry.getKey()))
        .filter(Optional::isPresent)
        .map(Optional::get)
        .collect(Collectors.toUnmodifiableList());
  }

  @Override
  public String getMapStyleTileset(String vectorTilesetId, String mapStyleId) {
    return String.format("%s_%s", vectorTilesetId, mapStyleId);
  }

  @Override
  public TileResult getTile(TileQuery tile) {
    Optional<TileResult> error = validate(tile);

    if (error.isPresent()) {
      return error.get();
    }

    TilesetFeatures tileset = getData().getTilesets().get(tile.getTileset());

    TileResult result =
        Objects.isNull(tileset)
            ? rasterProviderChain.get(tile)
            : tileset.isCombined()
                ? combinerProviderChain.get(tile)
                : generatorProviderChain.get(tile);

    if (result.isNotFound() && tileEncoders.canEncode(tile.getMediaType())) {
      return TileResult.notFound(tileEncoders.empty(tile.getMediaType(), tile.getTileMatrixSet()));
    }

    return result;
  }

  @Override
  public void deleteFromCache(
      String tileset, TileMatrixSetBase tileMatrixSet, TileMatrixSetLimits limits) {
    for (TileStore cache :
        tileStores.values().stream()
            .flatMap(m -> m.values().stream())
            .collect(Collectors.toList())) {
      try {
        cache.delete(tileset, tileMatrixSet, limits, false);
      } catch (IOException e) {
        // ignore, continue deleting from other caches
      }
    }

    for (TileStore cache :
        tileStores.values().stream()
            .flatMap(m -> m.values().stream())
            .collect(Collectors.toList())) {
      cache.tidyup();
    }
  }

  @Override
  public OptionalVolatileCapability<TileGenerator> generator() {
    return new FeatureVolatileCapability<>(tileGenerator, TileGenerator.CAPABILITY, this);
  }

  @Override
  public SeedingOptions getOptions() {
    return getData().getSeeding().orElseGet(() -> new ImmutableSeedingOptions.Builder().build());
  }

  @Override
  public Map<String, Map<String, Set<TileMatrixSetLimits>>> getCoverage(
      Map<String, TileGenerationParameters> tilesets) throws IOException {
    Map<String, TileGenerationParameters> validTilesets = validTilesets(tilesets);
    Map<String, TileGenerationParameters> sourcedTilesets = sourcedTilesets(validTilesets);
    Map<String, TileGenerationParameters> combinedTilesets = combinedTilesets(validTilesets);

    Map<String, Map<String, Set<TileMatrixSetLimits>>> coverage = new LinkedHashMap<>();

    if (!sourcedTilesets.isEmpty()) {
      for (TileCache cache : generatorCaches) {
        if (cache.isSeeded()) {
          TileSeeding.mergeCoverageInto(cache.getCoverage(sourcedTilesets), coverage);
        }
      }
    }
    if (!combinedTilesets.isEmpty()) {
      for (TileCache cache : combinerCaches) {
        if (cache.isSeeded()) {
          TileSeeding.mergeCoverageInto(cache.getCoverage(combinedTilesets), coverage);
        }
      }
    }

    return coverage;
  }

  @Override
  public Map<String, Map<String, Set<TileMatrixSetLimits>>> getRasterCoverage(
      Map<String, TileGenerationParameters> tilesets) throws IOException {
    Map<String, TileGenerationParameters> validTilesets = rasterTilesets(tilesets);

    Map<String, Map<String, Set<TileMatrixSetLimits>>> coverage = new LinkedHashMap<>();

    for (TileCache cache : generatorCaches) {
      if (cache.isSeeded()) {
        TileSeeding.mergeCoverageInto(cache.getRasterCoverage(validTilesets), coverage);
      }
    }
    for (TileCache cache : combinerCaches) {
      if (cache.isSeeded()) {
        TileSeeding.mergeCoverageInto(cache.getRasterCoverage(validTilesets), coverage);
      }
    }

    return coverage;
  }

  @Override
  public Map<String, String> getRasterStorageInfo(
      String rasterTileset, String tileMatrixSet, TileSubMatrix subMatrix) {
    Optional<String> vectorTilesetId = getVectorTilesetId(rasterTileset);

    if (vectorTilesetId.isEmpty()) {
      return Map.of();
    }

    return getRasterStorageInfo(
        rasterTileset,
        tileMatrixSet,
        subMatrix,
        vectorTilesetId.get(),
        subMatrix.toLowerLevelSubMatrix());
  }

  @Override
  public Map<String, String> getRasterStorageInfo(
      String rasterTileset,
      String tileMatrixSet,
      TileSubMatrix subMatrix,
      String vectorTileset,
      TileSubMatrix vectorSubMatrix) {
    Map<String, String> result =
        findRasterStorageInfo(
                generatorCaches,
                rasterTileset,
                tileMatrixSet,
                subMatrix,
                vectorTileset,
                vectorSubMatrix)
            .or(
                () ->
                    findRasterStorageInfo(
                        combinerCaches,
                        rasterTileset,
                        tileMatrixSet,
                        subMatrix,
                        vectorTileset,
                        vectorSubMatrix))
            .orElseGet(LinkedHashMap::new);

    // NOTE: get style from api/values
    getStyleId(vectorTileset, rasterTileset)
        .ifPresent(
            style -> {
              try {
                stylesStore
                    .asLocalPath(Path.of("maplibre-styles", clean(getId()), style + ".mbs"), false)
                    .ifPresent(
                        path -> result.put("style", path.toString().replace(dataDir + "/", "")));

                if (!result.containsKey("style")) {
                  stylesStore
                      .asLocalPath(
                          Path.of("maplibre-styles", clean(getId()), style + ".json"), false)
                      .ifPresent(
                          path -> result.put("style", path.toString().replace(dataDir + "/", "")));
                }
              } catch (IOException e) {
                // ignore
              }
            });

    return result;
  }

  private Optional<Map<String, String>> findRasterStorageInfo(
      List<TileCache> caches,
      String rasterTileset,
      String tileMatrixSet,
      TileSubMatrix subMatrix,
      String vectorTileset,
      TileSubMatrix vectorSubMatrix) {
    return caches.stream()
        .filter(TileCache::isSeeded)
        .findFirst()
        .map(
            cache ->
                toRasterStorageInfo(
                    cache,
                    rasterTileset,
                    tileMatrixSet,
                    subMatrix,
                    vectorTileset,
                    vectorSubMatrix));
  }

  private Map<String, String> toRasterStorageInfo(
      TileCache cache,
      String rasterTileset,
      String tileMatrixSet,
      TileSubMatrix subMatrix,
      String vectorTileset,
      TileSubMatrix vectorSubMatrix) {
    Optional<String> vectorStorage =
        cache
            .getStorageInfo(vectorTileset, tileMatrixSet, vectorSubMatrix.toLimits())
            .map(path -> toPartitionedPath(cache, path));
    Optional<String> rasterStorage =
        cache
            .getStorageInfo(rasterTileset, tileMatrixSet, subMatrix.toLimits())
            .map(path -> path.replaceAll("\\.mvt", ".png"));

    Map<String, String> result = new LinkedHashMap<>();
    result.put("type", cache.getStorageType().name());
    result.put("jobSize", String.valueOf(getOptions().getEffectiveJobSize()));
    vectorStorage.ifPresent(s -> result.put("vector", s.replace(dataDir + "/", "")));
    rasterStorage.ifPresent(s -> result.put("raster", s.replace(dataDir + "/", "")));
    return result;
  }

  private static String toPartitionedPath(TileCache cache, String path) {
    if (cache.getStorageType() != Storage.PER_JOB) {
      return path;
    }
    String fileName = Path.of(path).getFileName().toString();
    String ext = Files.getFileExtension(fileName);
    return path.replace(fileName, "{partition}." + ext);
  }

  @Override
  public void setupSeeding(TileSeedingJob jobSet) throws IOException {
    for (Tuple<TileCache, String> cache : getCaches(jobSet)) {
      cache.first().setupSeeding(jobSet, cache.second());
    }
  }

  @Override
  public void cleanupSeeding(TileSeedingJob jobSet) throws IOException {
    LOGGER.debug("{}: cleaning up tile caches", TileSeedingJob.LABEL);

    for (Tuple<TileCache, String> cache : getCaches(jobSet)) {
      cache.first().cleanupSeeding(jobSet, cache.second());
    }

    // TODO: cleanup all orphaned tiles that are not within current cache limits // NOPMD
  }

  private List<Tuple<TileCache, String>> getCaches(TileSeedingJob jobSet) {
    List<Tuple<TileCache, String>> result = new ArrayList<>();
    Set<TileCache> done = new LinkedHashSet<>();

    jobSet
        .getTileSets()
        .keySet()
        .forEach(
            tileSet -> {
              if (!metadata.containsKey(tileSet)) {
                LOGGER.warn("Tileset with name '{}' not found", tileSet);
                return;
              }

              boolean isCombined = isCombined(tileSet);
              List<TileCache> caches = isCombined ? combinerCaches : generatorCaches;
              String label = isCombined ? "tile combiner" : "tile generator";

              for (TileCache cache : caches) {
                if (cache.canProcess(jobSet) && !done.contains(cache)) {
                  done.add(cache);
                  result.add(Tuple.of(cache, label));
                }
              }
            });

    return result;
  }

  private boolean isCombined(String tileset) {
    return getData().getTilesets().containsKey(tileset)
        && getData().getTilesets().get(tileset).isCombined();
  }

  @Override
  @SuppressWarnings("PMD.NPathComplexity")
  public void runSeeding(TileSeedingPartialJob job, Consumer<Integer> updateProgress)
      throws IOException {
    if (!metadata.containsKey(job.getTileSet())) {
      if (LOGGER.isWarnEnabled()) {
        LOGGER.warn("Tileset with name '{}' not found", job.getTileSet());
      }
      return;
    }

    boolean isCombined = isCombined(job.getTileSet());
    List<TileCache> caches = isCombined ? combinerCaches : generatorCaches;
    String label = isCombined ? "tile combiner" : "tile generator";
    String action = isCombined ? "combining" : "generating";
    Instant start = Instant.now();

    if (LOGGER.isDebugEnabled() || LOGGER.isDebugEnabled(MARKER.JOBS)) {
      LOGGER.debug(
          MARKER.JOBS,
          "{}: {} {} tiles (Tileset: {}, TileMatrixSet: {}, Scope: {}, Encoding: {})",
          TileSeedingJob.LABEL,
          action,
          job.getNumberOfTiles(),
          job.getTileSet(),
          job.getTileMatrixSet(),
          job.getSubMatrices().get(0).asString(),
          job.getEncoding());
    }

    if (job.isReseed()) {
      for (TileCache cache : caches) {
        if (cache.canProcess(job)) {
          cache.purge(job, label);
        }
      }
    }

    AtomicInteger current = new AtomicInteger(0);
    Runnable updateProgress2 =
        () -> {
          int cur = current.incrementAndGet();
          updateProgress.accept(cur);
        };

    for (TileCache cache : caches) {
      if (cache.canProcess(job)) {
        cache.seed(job, label, updateProgress2);
      }
    }

    if (LOGGER.isDebugEnabled() || LOGGER.isDebugEnabled(MARKER.JOBS)) {
      long duration = Instant.now().toEpochMilli() - start.toEpochMilli();
      LOGGER.debug(
          MARKER.JOBS,
          "{}: finished {} {} tiles in {} (Tileset: {}, TileMatrixSet: {}, Scope: {}, Encoding: {})",
          TileSeedingJob.LABEL,
          action,
          job.getNumberOfTiles(),
          pretty(duration),
          job.getTileSet(),
          job.getTileMatrixSet(),
          job.getSubMatrices().get(0).asString(),
          job.getEncoding());
    }
  }

  private static String pretty(long milliseconds) {
    Duration d =
        milliseconds > 999
            ? Duration.ofSeconds(milliseconds / 1000)
            : Duration.ofMillis(milliseconds);
    return AmountFormats.wordBased(d, Locale.ENGLISH);
  }

  private Map<String, TileGenerationParameters> validTilesets(
      Map<String, TileGenerationParameters> tilesets) {
    return tilesets.entrySet().stream()
        .filter(
            entry -> {
              if (getRasterTilesets().contains(entry.getKey())) {
                return false;
              }
              if (!getData().getTilesets().containsKey(entry.getKey())) {
                if (LOGGER.isWarnEnabled()) {
                  LOGGER.warn("Tileset with name '{}' not found", entry.getKey());
                }
                return false;
              }
              return true;
            })
        .collect(MapStreams.toMap());
  }

  private Map<String, TileGenerationParameters> sourcedTilesets(
      Map<String, TileGenerationParameters> tilesets) {
    return tilesets.entrySet().stream()
        .filter(
            entry ->
                getData().getTilesets().containsKey(entry.getKey())
                    && !getData().getTilesets().get(entry.getKey()).isCombined())
        .collect(MapStreams.toMap());
  }

  private Map<String, TileGenerationParameters> combinedTilesets(
      Map<String, TileGenerationParameters> tilesets) {
    return tilesets.entrySet().stream()
        .filter(
            entry ->
                getData().getTilesets().containsKey(entry.getKey())
                    && getData().getTilesets().get(entry.getKey()).isCombined())
        .collect(MapStreams.toMap());
  }

  private Map<String, TileGenerationParameters> rasterTilesets(
      Map<String, TileGenerationParameters> tilesets) {
    return tilesets.entrySet().stream()
        .filter(entry -> getRasterTilesets().contains(entry.getKey()))
        .collect(MapStreams.toMap());
  }

  private void updateMetadata() {
    stateLock.lock();
    try {
      this.metadata = loadMetadata();
    } finally {
      stateLock.unlock();
    }
  }

  private Map<String, TilesetMetadata> loadMetadata() {
    Map<String, TilesetMetadata> newMetadata = new LinkedHashMap<>();

    getData().getTilesets().forEach((key, tileset) -> newMetadata.put(key, loadMetadata(tileset)));

    Optional<Cache> rasterCache =
        getData().getCaches().stream().filter(Cache::getSeeded).findFirst();

    if (rasterCache.isPresent()) {
      getData()
          .getRasterTilesets()
          .forEach(
              (key, tileset) -> {
                String vectorTilesetId = tileset.getPrefix().orElse(key);

                tileset
                    .getStyles()
                    .forEach(
                        style ->
                            loadMetadata(
                                    vectorTilesetId,
                                    style,
                                    tileset,
                                    rasterCache.get(),
                                    Optional.ofNullable(newMetadata.get(vectorTilesetId)))
                                .ifPresent(
                                    tilesetMetadata ->
                                        newMetadata.put(
                                            getRasterTilesetId(vectorTilesetId, style),
                                            tilesetMetadata)));
              });
    }

    return newMetadata;
  }

  private static String getRasterTilesetId(String vectorTilesetId, String style) {
    return String.format("%s_%s", vectorTilesetId, getStyleId(style));
  }

  private Optional<String> getVectorTilesetId(String rasterTilesetId) {
    for (String vectorTilesetId : getData().getTilesets().keySet()) {
      if (rasterTilesetId.startsWith(String.format("%s_", vectorTilesetId))) {
        return Optional.of(vectorTilesetId);
      }
    }
    return Optional.empty();
  }

  private static String getStyleId(String style) {
    return Files.getNameWithoutExtension(Path.of(style).getFileName().toString());
  }

  private static Optional<String> getStyleId(String vectorTilesetId, String rasterTilesetId) {
    if (rasterTilesetId.startsWith(String.format("%s_", vectorTilesetId))) {
      return Optional.of(rasterTilesetId.substring(vectorTilesetId.length() + 1));
    }
    return Optional.empty();
  }

  private TilesetMetadata loadMetadata(TilesetFeatures tileset) {
    List<FeatureSchema> vectorSchemas =
        getLayers(tileset).stream()
            .map(id -> tileGenerator.getVectorSchema(id, FeatureEncoderMVT.FORMAT))
            .collect(Collectors.toList());

    Optional<BoundingBox> configuredExtent =
        Extent.inherit(tileset.getExtent(), getData().getTilesetDefaults().getExtent())
            .getSpatial()
            .flatMap(extent -> extent.toBoundingBox(OgcCrs.CRS84));

    Optional<BoundingBox> bounds;
    if (configuredExtent.isPresent()) {
      bounds = configuredExtent;
    } else {
      bounds =
          getLayers(tileset).stream()
              .map(tileGenerator::getBounds)
              .reduce(
                  Optional.empty(),
                  (a, b) -> {
                    if (b.isEmpty()) {
                      return a;
                    }
                    if (a.isPresent()) {
                      return Optional.of(BoundingBox.merge(b.get(), a.get()));
                    }
                    return b;
                  });
    }

    return ImmutableTilesetMetadata.builder()
        .addEncodings(TilesFormat.MVT)
        .levels(getTilesetLevels(tileset))
        .center(tileset.getCenter().or(() -> getData().getTilesetDefaults().getCenter()))
        .bounds(bounds)
        .vectorSchemas(vectorSchemas)
        .build();
  }

  private Map<String, MinMax> getTilesetLevels(TilesetCommon tileset) {
    return tileset.getLevels().isEmpty()
        ? getData().getTilesetDefaults().getLevels()
        : tileset.getLevels();
  }

  private Map<String, Range<Integer>> getTilesetRanges(String tileset) {
    return getTilesetLevels(getData().getTilesets().get(tileset)).entrySet().stream()
        .collect(Collectors.toMap(Entry::getKey, entry -> entry.getValue().asRange()));
  }

  private Optional<TilesetMetadata> loadMetadata(
      String vectorTilesetId,
      String style,
      TilesetRaster tileset,
      Cache cache,
      Optional<TilesetMetadata> vectorMetadata) {
    Optional<BoundingBox> bounds = tileGenerator.getBounds(vectorTilesetId);

    Map<String, Map<String, Range<Integer>>> cacheRanges = getCacheRanges(cache, 1);

    Map<String, Integer> defaults =
        vectorMetadata
            .map(TilesetMetadata::getLevels)
            .map(
                levels ->
                    levels.entrySet().stream()
                        .filter(entry -> entry.getValue().getDefault().isPresent())
                        .collect(
                            Collectors.toMap(
                                Entry::getKey, entry -> entry.getValue().getDefault().get())))
            .orElse(ImmutableMap.of());
    Map<String, MinMax> levels =
        cacheRanges.get(getRasterTilesetId(vectorTilesetId, style)).entrySet().stream()
            .collect(
                Collectors.toMap(
                    Map.Entry::getKey,
                    entry ->
                        new ImmutableMinMax.Builder()
                            .min(entry.getValue().lowerEndpoint())
                            .max(entry.getValue().upperEndpoint())
                            .getDefault(Optional.ofNullable(defaults.get(entry.getKey())))
                            .build()));

    if (levels.isEmpty()) {
      return Optional.empty();
    }

    return Optional.of(
        ImmutableTilesetMetadata.builder()
            .addEncodings(TilesFormat.PNG)
            .levels(levels)
            .center(tileset.getCenter().or(() -> getData().getTilesetDefaults().getCenter()))
            .bounds(bounds)
            .styleId(getStyleId(style))
            .build());
  }

  @Override
  public void onDatasetChange(DatasetChange change) {
    try (MdcCloseable ignored =
        LogContext.withCloseable(LogContext.CONTEXT.SERVICE, getId(), true)) {
      tileGenerator.refreshHasNoFeatures();
      updateMetadata();
    }
  }

  @Override
  public void onFeatureChange(FeatureChange change) {
    try (MdcCloseable ignored =
        LogContext.withCloseable(LogContext.CONTEXT.SERVICE, getId(), true)) {
      tileGenerator.resetHasNoFeatures(change.getFeatureType());
      updateMetadata();
    }
  }

  void registerChangeHandlers() {
    stateLock.lock();
    try {
      unregisterChangeHandlers();
      observedProviders.addAll(getFeatureProviders());
      observedProviders.forEach(
          provider -> {
            provider.changes().addListener((DatasetChangeListener) this);
            provider.changes().addListener((FeatureChangeListener) this);
          });
    } finally {
      stateLock.unlock();
    }
  }

  void unregisterChangeHandlers() {
    stateLock.lock();
    try {
      observedProviders.forEach(
          provider -> {
            provider.changes().removeListener((DatasetChangeListener) this);
            provider.changes().removeListener((FeatureChangeListener) this);
          });
      observedProviders.clear();
    } finally {
      stateLock.unlock();
    }
  }

  private List<FeatureProvider> getFeatureProviders() {
    return getData().getTilesets().values().stream()
        .map(ts -> getFeatureProviderId(ts.mergeDefaults(getData().getTilesetDefaults())))
        .distinct()
        .map(tileGenerator::getFeatureProvider)
        .filter(Optional::isPresent)
        .map(Optional::get)
        .toList();
  }

  private String getFeatureProviderId(TilesetFeatures tileset) {
    return tileset.getFeatureProvider().orElse(clean(getData().getId()));
  }
}
