/*
 * Copyright 2022 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.tiles3d.app;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Range;
import dagger.assisted.Assisted;
import dagger.assisted.AssistedInject;
import de.ii.xtraplatform.base.domain.AppContext;
import de.ii.xtraplatform.base.domain.LogContext;
import de.ii.xtraplatform.base.domain.MapStreams;
import de.ii.xtraplatform.base.domain.resiliency.VolatileRegistry;
import de.ii.xtraplatform.base.domain.util.Tuple;
import de.ii.xtraplatform.blobs.domain.Blob;
import de.ii.xtraplatform.blobs.domain.ImmutableBlob;
import de.ii.xtraplatform.blobs.domain.ResourceStore;
import de.ii.xtraplatform.cql.domain.Cql;
import de.ii.xtraplatform.crs.domain.BoundingBox;
import de.ii.xtraplatform.crs.domain.CrsTransformerFactory;
import de.ii.xtraplatform.entities.domain.Entity;
import de.ii.xtraplatform.entities.domain.Entity.SubType;
import de.ii.xtraplatform.entities.domain.EntityRegistry;
import de.ii.xtraplatform.features.domain.ProviderData;
import de.ii.xtraplatform.tiles.domain.MinMax;
import de.ii.xtraplatform.tiles.domain.TileCache;
import de.ii.xtraplatform.tiles.domain.TileMatrixSet;
import de.ii.xtraplatform.tiles.domain.TileMatrixSetBase;
import de.ii.xtraplatform.tiles.domain.TileMatrixSetData;
import de.ii.xtraplatform.tiles.domain.TileMatrixSetLimits;
import de.ii.xtraplatform.tiles.domain.TileResult;
import de.ii.xtraplatform.tiles.domain.TileSeeding;
import de.ii.xtraplatform.tiles.domain.TileSubMatrix;
import de.ii.xtraplatform.tiles.domain.TileWalker;
import de.ii.xtraplatform.tiles3d.domain.Cache3d;
import de.ii.xtraplatform.tiles3d.domain.ImmutableCache3d;
import de.ii.xtraplatform.tiles3d.domain.ImmutableSeedingOptions3d;
import de.ii.xtraplatform.tiles3d.domain.ImmutableTile3dQuery;
import de.ii.xtraplatform.tiles3d.domain.SeedingOptions3d;
import de.ii.xtraplatform.tiles3d.domain.Tile3dBuilder;
import de.ii.xtraplatform.tiles3d.domain.Tile3dCoordinates;
import de.ii.xtraplatform.tiles3d.domain.Tile3dGenerationParameters;
import de.ii.xtraplatform.tiles3d.domain.Tile3dGenerator;
import de.ii.xtraplatform.tiles3d.domain.Tile3dProvider;
import de.ii.xtraplatform.tiles3d.domain.Tile3dProviderData;
import de.ii.xtraplatform.tiles3d.domain.Tile3dProviderFeaturesData;
import de.ii.xtraplatform.tiles3d.domain.Tile3dQuery;
import de.ii.xtraplatform.tiles3d.domain.Tile3dSeeding;
import de.ii.xtraplatform.tiles3d.domain.Tile3dSeedingJob;
import de.ii.xtraplatform.tiles3d.domain.Tile3dSeedingPartialJob;
import de.ii.xtraplatform.tiles3d.domain.Tile3dStore;
import de.ii.xtraplatform.tiles3d.domain.TileTree;
import de.ii.xtraplatform.tiles3d.domain.Tileset3dFeatures;
import de.ii.xtraplatform.tiles3d.domain.spec.ImmutableAssetMetadata;
import de.ii.xtraplatform.tiles3d.domain.spec.ImmutableBoundingVolume;
import de.ii.xtraplatform.tiles3d.domain.spec.ImmutableImplicitTiling;
import de.ii.xtraplatform.tiles3d.domain.spec.ImmutableTile3d;
import de.ii.xtraplatform.tiles3d.domain.spec.ImmutableTileset3d;
import de.ii.xtraplatform.tiles3d.domain.spec.ImmutableWithUri;
import de.ii.xtraplatform.tiles3d.domain.spec.Subtree;
import de.ii.xtraplatform.tiles3d.domain.spec.Tileset3d;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.time.Instant;
import java.util.AbstractMap.SimpleImmutableEntry;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@Entity(
    type = Tile3dProviderData.ENTITY_TYPE,
    subTypes = {
      @SubType(key = ProviderData.PROVIDER_TYPE_KEY, value = Tile3dProviderData.PROVIDER_TYPE),
      @SubType(
          key = ProviderData.PROVIDER_SUB_TYPE_KEY,
          value = Tile3dProviderFeaturesData.PROVIDER_SUBTYPE)
    },
    data = Tile3dProviderFeaturesData.class)
// the state that depends on the data is replaced on a reload, while other threads read it
@SuppressWarnings({"PMD.GodClass", "PMD.CouplingBetweenObjects", "PMD.AvoidUsingVolatile"})
public class Tile3dProviderFeatures extends AbstractTile3dProvider<Tile3dProviderFeaturesData>
    implements Tile3dSeeding {

  private static final Logger LOGGER = LoggerFactory.getLogger(Tile3dProviderFeatures.class);
  private static final byte[] NO_CONTENT = new byte[0];

  private final ResourceStore rootStore;
  private final Supplier<Tile3dGenerator> tileGeneratorFactory;
  private final TileWalker tileWalker;
  // private final Map<String, Map<String, TileMatrixSetBase>> customTms;
  private final boolean asyncStartup;
  private volatile Map<String, Tileset3d> metadata;
  private volatile Map<String, Tile3dStore> stores;
  private volatile Tile3dGenerator tileGenerator;
  private volatile List<TileCache> generatorCaches;

  @AssistedInject
  public Tile3dProviderFeatures(
      ResourceStore blobStore,
      AppContext appContext,
      EntityRegistry entityRegistry,
      VolatileRegistry volatileRegistry,
      Cql cql,
      CrsTransformerFactory crsTransformerFactory,
      TileWalker tileWalker,
      Set<Tile3dBuilder> tileBuilders,
      @Assisted Tile3dProviderFeaturesData data) {
    super(volatileRegistry, data, "access", "seeding", "generation");

    this.rootStore =
        blobStore.with(STORE_DIR_NAME, Tile3dProvider.clean(data.getId()), "cache_dyn");
    this.metadata = Map.of();
    this.stores = Map.of();
    this.asyncStartup = appContext.getConfiguration().getModules().isStartupAsync();
    this.tileGeneratorFactory =
        () ->
            new Tile3dGeneratorFeatures(
                getData(),
                cql,
                crsTransformerFactory,
                entityRegistry,
                volatileRegistry,
                tileBuilders,
                appContext,
                asyncStartup);
    this.tileGenerator = tileGeneratorFactory.get();
    this.tileWalker = tileWalker;
    this.generatorCaches = List.of();
    // this.customTms = new LinkedHashMap<>();
  }

  @Override
  protected boolean onStartup() throws InterruptedException {
    // this is also called on a reload, the generator only knows the data that it was created with
    this.tileGenerator = tileGeneratorFactory.get();

    addSubcomponent(rootStore, "access", "seeding");
    addSubcomponent(tileGenerator, true, "generation", "seeding");

    // This has to be after the new generator is set, because volatileInit() may be called
    // immediately when the provider is enabled again. It has to be before anything that may fail,
    // otherwise the provider would be missing in the health checks.
    onVolatileStart();

    tileGenerator.init();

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
  private void initWhenAvailable(Tile3dGenerator generator) {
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
          LOGGER, e, "Changes to 3dTile provider with id '{}' could not be applied", getId());
    }
  }

  private void init() {
    Map<String, Tileset3d> newMetadata = new LinkedHashMap<>();
    Map<String, Tile3dStore> newStores = new LinkedHashMap<>();

    for (Entry<String, Tileset3dFeatures> entry : getData().getTilesets().entrySet()) {
      Tileset3dFeatures tilesetCfg = entry.getValue().mergeDefaults(getData().getTilesetDefaults());

      newMetadata.put(tilesetCfg.getId(), getTileset(tilesetCfg));

      Tile3dStore store = Tile3dStorePlain.readWrite(rootStore.with(tilesetCfg.getId()));

      newStores.put(tilesetCfg.getId(), store);
    }

    List<Cache3d> caches = getData().getCaches();
    if (caches.isEmpty()) {
      caches = List.of(createDefaultCache());
    }

    List<TileCache> newCaches = createGeneratorCaches(caches);

    // the metadata comes last, a tileset without metadata is not accessible
    this.generatorCaches = newCaches;
    this.stores = newStores;
    this.metadata = newMetadata;

    // registerChangeHandlers();
  }

  private List<TileCache> createGeneratorCaches(List<Cache3d> caches) {
    List<TileCache> newCaches = new ArrayList<>();

    for (Cache3d cache : caches) {
      if (cache.getType() == Cache3d.Type.DYNAMIC) {
        newCaches.add(createDynamicCache(cache));
      }
    }

    return newCaches;
  }

  private Cache3d createDefaultCache() {
    return new ImmutableCache3d.Builder()
        .type(Cache3d.Type.DYNAMIC)
        .levels(getData().getTilesetDefaults().getLevels().getOrDefault("default", MinMax.of(0, 0)))
        .tilesetLevels(
            getData().getTilesets().entrySet().stream()
                .collect(
                    Collectors.toMap(Entry::getKey, e -> e.getValue().getLevels().get("default"))))
        .build();
  }

  private Tile3dCacheDynamic createDynamicCache(Cache3d cache) {
    Map<String, Map<String, Range<Integer>>> cacheRanges = getCacheRanges(cache);
    Map<String, Map<String, TileMatrixSetBase>> customTms =
        cacheRanges.entrySet().stream()
            .map(
                entry ->
                    Map.entry(
                        entry.getKey(),
                        entry.getValue().entrySet().stream()
                            .map(
                                tmsEntry -> {
                                  String tmsId = tmsEntry.getKey();
                                  TileMatrixSetData tmsData =
                                      tileGenerator.getTileMatrixSetData(
                                          entry.getKey(), tmsId, tmsEntry.getValue());
                                  return Map.entry(
                                      tmsId, (TileMatrixSetBase) TileMatrixSet.custom(tmsData));
                                })
                            .collect(MapStreams.toMap())))
            .collect(MapStreams.toMap());

    return new Tile3dCacheDynamic(tileWalker, customTms, cacheRanges, cache.getSeeded());
  }

  @Override
  public Optional<Tileset3d> getMetadata(String tilesetId) {
    return Optional.ofNullable(metadata.get(tilesetId));
  }

  @Override
  @SuppressWarnings({"PMD.CyclomaticComplexity", "PMD.AvoidDeeplyNestedIfStmts"})
  public Optional<Blob> getFile(Tile3dQuery tileQuery) throws IOException {
    Optional<TileResult> error = validate(tileQuery);

    if (error.isPresent()) {
      throw new IllegalArgumentException(error.get().getError().orElse("Invalid tile query."));
    }

    if (!stores.get(tileQuery.getTileset()).has(tileQuery) && tileQuery.mayBeImplicit()) {
      Tile3dQuery tileQueryImplicit = tileQuery.toImplicit();
      Tileset3dFeatures tileset =
          getData()
              .getTilesets()
              .get(tileQueryImplicit.getTileset())
              .mergeDefaults(getData().getTilesetDefaults());
      boolean shouldStore =
          generatorCaches.stream()
              .anyMatch(
                  cache ->
                      cache
                          .getTmsRanges()
                          .get(tileQueryImplicit.getTileset())
                          .get("default")
                          .contains(tileQueryImplicit.getLevel()));

      if (tileQueryImplicit.isContent()) {
        byte[] bytes =
            seedTiles(
                tileQueryImplicit.toTileSubMatrix(),
                tileset,
                delta -> {},
                tileQueryImplicit.getGenerationParameters().get(),
                true,
                shouldStore);

        if (!shouldStore && bytes.length > 0) {
          return Optional.of(
              ImmutableBlob.builder()
                  .path(java.nio.file.Path.of(tileQuery.getFileName().get()))
                  .lastModified(Instant.now().toEpochMilli())
                  .size(bytes.length)
                  .contentSupplier(() -> new ByteArrayInputStream(bytes))
                  .build());
        }
      } else if (tileQueryImplicit.isSubtree()) {
        byte[] bytes =
            seedSubtree(tileQueryImplicit.toTileSubMatrix(), tileset, () -> {}, true, shouldStore);

        if (!shouldStore && bytes.length > 0) {
          return Optional.of(
              ImmutableBlob.builder()
                  .path(java.nio.file.Path.of(tileQuery.getFileName().get()))
                  .lastModified(Instant.now().toEpochMilli())
                  .size(bytes.length)
                  .contentSupplier(() -> new ByteArrayInputStream(bytes))
                  .build());
        }
      }
    }

    return stores.get(tileQuery.getTileset()).get(tileQuery);
  }

  @Override
  public SeedingOptions3d getOptions() {
    return getData().getSeeding().orElseGet(() -> new ImmutableSeedingOptions3d.Builder().build());
  }

  @Override
  public Map<String, Map<String, Set<TileMatrixSetLimits>>> getCoverage(
      Map<String, Tile3dGenerationParameters> tilesets) throws IOException {
    Map<String, Tile3dGenerationParameters> validTilesets = validTilesets(tilesets);
    Map<String, Tile3dGenerationParameters> sourcedTilesets = sourcedTilesets(validTilesets);

    Map<String, Map<String, Set<TileMatrixSetLimits>>> coverage = new LinkedHashMap<>();

    if (!sourcedTilesets.isEmpty()) {
      for (TileCache cache : generatorCaches) {
        if (cache.isSeeded()) {
          TileSeeding.mergeCoverageInto(cache.getCoverage(sourcedTilesets), coverage);
        }
      }
    }

    return coverage;
  }

  @Override
  public void setupSeeding(Tile3dSeedingJob jobSet) throws IOException {
    /*for (Tuple<TileCache, String> cache : getCaches(jobSet)) {
      cache.first().setupSeeding(jobSet, cache.second());
    }*/
  }

  @Override
  public void cleanupSeeding(Tile3dSeedingJob jobSet) throws IOException {
    LOGGER.debug("{}: cleaning up tile caches", Tile3dSeedingJob.LABEL);

    /*for (Tuple<TileCache, String> cache : getCaches(jobSet)) {
      cache.first().cleanupSeeding(jobSet, cache.second());
    }*/
  }

  @Override
  public void seedSubtrees(Tile3dSeedingPartialJob job, Consumer<Integer> updateProgress)
      throws IOException {

    Tileset3dFeatures tileset =
        getData().getTilesets().get(job.getTileSet()).mergeDefaults(getData().getTilesetDefaults());
    AtomicInteger current = new AtomicInteger(0);
    Runnable updateProgress2 =
        () -> {
          int cur = current.incrementAndGet();
          updateProgress.accept(cur);
        };

    for (TileSubMatrix t : job.getSubMatrices()) {
      seedSubtree(t, tileset, updateProgress2, job.isReseed(), true);
    }
  }

  @SuppressWarnings({
    "PMD.CognitiveComplexity",
    "PMD.CyclomaticComplexity",
    "PMD.AvoidDeeplyNestedIfStmts"
  })
  private byte[] seedSubtree(
      TileSubMatrix coords,
      Tileset3dFeatures tileset,
      Runnable updateProgress2,
      boolean reseed,
      boolean shouldStore)
      throws IOException {
    Tile3dStore store = stores.get(tileset.getId());

    try {
      if (reseed || !store.hasSubtree(coords.getLevel(), coords.getColMin(), coords.getRowMin())) {
        TileTree child = TileTree.fromSubMatrix(coords);

        if (child.getLevel() > 0) {
          TileTree parent = child.parent(tileset.getSubtreeLevels());

          if (!store.hasSubtree(parent.getLevel(), parent.getCol(), parent.getRow())) {
            if (LOGGER.isTraceEnabled()) {
              LOGGER.trace(
                  "Parent subtree {}/{}/{} not available, skipping subtree {}/{}/{}",
                  parent.getLevel(),
                  parent.getCol(),
                  parent.getRow(),
                  child.getLevel(),
                  child.getCol(),
                  child.getRow());
            }
            return NO_CONTENT;
          }

          byte[] subtreeBytes =
              store.getSubtree(parent.getLevel(), parent.getCol(), parent.getRow());
          Subtree subtreeParent = tileGenerator.subtreeFromBinary(subtreeBytes);

          if (!tileGenerator.isSubtreeAvailable(subtreeParent, child, tileset.getSubtreeLevels())) {
            if (LOGGER.isTraceEnabled()) {
              LOGGER.trace(
                  "Subtree {}/{}/{} not available, skipping",
                  coords.getLevel(),
                  coords.getColMin(),
                  coords.getRowMin());
            }
            return NO_CONTENT;
          }
        }

        Subtree subtree = tileGenerator.generateSubtree(tileset.getId(), child);
        byte[] subtreeAsBinary = tileGenerator.subtreeToBinary(subtree);
        if (shouldStore) {
          store.putSubtree(
              coords.getLevel(), coords.getColMin(), coords.getRowMin(), subtreeAsBinary);
        } else {
          return subtreeAsBinary;
        }
      } else if (LOGGER.isTraceEnabled()) {
        LOGGER.trace(
            "Subtree {}/{}/{} already exists, skipping",
            coords.getLevel(),
            coords.getColMin(),
            coords.getRowMin());
      }
    } finally {
      updateProgress2.run();
    }
    return NO_CONTENT;
  }

  @Override
  public void seedTiles(
      Tile3dSeedingPartialJob job, Tile3dSeedingJob jobSet, Consumer<Integer> updateProgress)
      throws IOException {
    Tileset3dFeatures tileset =
        getData().getTilesets().get(job.getTileSet()).mergeDefaults(getData().getTilesetDefaults());

    AtomicInteger current = new AtomicInteger(0);
    Consumer<Integer> updateProgress2 =
        (delta) -> {
          int cur = current.addAndGet(delta);
          updateProgress.accept(cur);
        };

    for (TileSubMatrix subMatrix : job.getSubMatrices()) {
      Tile3dGenerationParameters generationParameters =
          jobSet.getTileSets().get(tileset.getId()).getParameters();

      seedTiles(subMatrix, tileset, updateProgress2, generationParameters, job.isReseed(), true);
    }
  }

  @SuppressWarnings({
    "PMD.CognitiveComplexity",
    "PMD.CyclomaticComplexity",
    "PMD.AvoidDeeplyNestedIfStmts"
  })
  private byte[] seedTiles(
      TileSubMatrix subMatrix,
      Tileset3dFeatures tileset,
      Consumer<Integer> updateProgress2,
      Tile3dGenerationParameters parameters,
      boolean reseed,
      boolean shouldStore)
      throws IOException {
    Tile3dStore store = stores.get(tileset.getId());
    TileTree parent = TileTree.parentOf(subMatrix, tileset.getSubtreeLevels());

    if (!store.hasSubtree(parent.getLevel(), parent.getCol(), parent.getRow())) {
      if (LOGGER.isTraceEnabled()) {
        LOGGER.trace(
            "Subtree {}/{}/{} not available, skipping content {}",
            parent.getLevel(),
            parent.getCol(),
            parent.getRow(),
            subMatrix.asStringXY());
      }

      updateProgress2.accept((int) subMatrix.getNumberOfTiles());
      return NO_CONTENT;
    }

    byte[] subtreeBytes = store.getSubtree(parent.getLevel(), parent.getCol(), parent.getRow());
    Subtree subtree = tileGenerator.subtreeFromBinary(subtreeBytes);

    for (int row = subMatrix.getRowMin(); row <= subMatrix.getRowMax(); row++) {
      for (int col = subMatrix.getColMin(); col <= subMatrix.getColMax(); col++) {
        try {
          Tile3dCoordinates t =
              ImmutableTile3dQuery.builder()
                  .tileset(tileset.getId())
                  .level(subMatrix.getLevel())
                  .col(col)
                  .row(row)
                  .build();
          if (tileGenerator.isTileAvailable(subtree, t, tileset.getSubtreeLevels())) {
            if (reseed || !store.hasContent(subMatrix.getLevel(), col, row)) {
              byte[] tileBytes = tileGenerator.generateTile(tileset, t, parameters);

              if (shouldStore) {
                store.putContent(subMatrix.getLevel(), col, row, tileBytes);
              } else {
                return tileBytes;
              }
            } else if (LOGGER.isTraceEnabled()) {
              LOGGER.trace(
                  "Tile {}/{}/{} already exists, skipping", subMatrix.getLevel(), col, row);
            }
          } else if (LOGGER.isTraceEnabled()) {
            LOGGER.trace(
                "Tile {}/{}/{} not available in subtree, skipping", subMatrix.getLevel(), col, row);
          }
        } finally {
          updateProgress2.accept(1);
        }
      }
    }
    return NO_CONTENT;
  }

  private Map<String, Tile3dGenerationParameters> validTilesets(
      Map<String, Tile3dGenerationParameters> tilesets) {
    return tilesets.entrySet().stream()
        .filter(
            entry -> {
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

  private Map<String, Tile3dGenerationParameters> sourcedTilesets(
      Map<String, Tile3dGenerationParameters> tilesets) {
    return tilesets.entrySet().stream()
        .filter(
            entry ->
                getData().getTilesets().containsKey(entry.getKey())
                    && !getData().getTilesets().get(entry.getKey()).isCombined())
        .collect(MapStreams.toMap());
  }

  private Tileset3d getTileset(Tileset3dFeatures cfg) {
    BoundingBox bbox = tileGenerator.getBounds(cfg.getId()).orElseThrow();

    @SuppressWarnings("ConstantConditions")
    Tileset3d tileset =
        new ImmutableTileset3d.Builder()
            .asset(
                new ImmutableAssetMetadata.Builder()
                    .version("1.1")
                    .generator(tileGenerator.getLabel())
                    .build())
            .geometricError(10_000)
            .root(
                new ImmutableTile3d.Builder()
                    .boundingVolume(
                        new ImmutableBoundingVolume.Builder()
                            .region(
                                ImmutableList.of(
                                    Math.toRadians(bbox.getXmin()),
                                    Math.toRadians(bbox.getYmin()),
                                    Math.toRadians(bbox.getXmax()),
                                    Math.toRadians(bbox.getYmax()),
                                    Objects.requireNonNull(bbox.getZmin()),
                                    Objects.requireNonNull(bbox.getZmax())))
                            .build())
                    .geometricError(cfg.getGeometricErrorRoot())
                    .refine("ADD")
                    .content(new ImmutableWithUri.Builder().uri("{level}_{x}_{y}.glb").build())
                    .implicitTiling(
                        new ImmutableImplicitTiling.Builder()
                            .subdivisionScheme("QUADTREE")
                            .availableLevels(cfg.getContentLevels().getMax() + 1)
                            .subtreeLevels(Objects.requireNonNull(cfg.getSubtreeLevels()))
                            .subtrees(
                                new ImmutableWithUri.Builder()
                                    .uri("{level}_{x}_{y}.subtree")
                                    .build())
                            .build())
                    .build())
            .extensionsUsed(
                ImmutableList.of(
                    "3DTILES_content_gltf", "3DTILES_implicit_tiling", "3DTILES_metadata"))
            .extensionsRequired(ImmutableList.of("3DTILES_content_gltf", "3DTILES_implicit_tiling"))
            .build();
    return tileset;
  }

  private Map<String, Map<String, Range<Integer>>> getCacheRanges(Cache3d cache) {
    return getCacheRanges(cache, (tileset, ranges) -> ranges);
  }

  private Map<String, Map<String, Range<Integer>>> getCacheRanges(
      Cache3d cache,
      BiFunction<String, Map<String, Range<Integer>>, Map<String, Range<Integer>>> rangeMapper) {
    return getData().getTilesets().keySet().stream()
        .map(
            tileset ->
                new SimpleImmutableEntry<>(
                    tileset,
                    rangeMapper.apply(
                        tileset,
                        capCacheRanges(
                            mergeCacheRanges(
                                cache.getTmsRanges(), cache.getTilesetTmsRanges().get(tileset)),
                            getTilesetRanges(tileset)))))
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

  private Map<String, MinMax> getTilesetLevels(Tileset3dFeatures tileset) {
    return tileset.getLevels().isEmpty()
        ? getData().getTilesetDefaults().getLevels()
        : tileset.getLevels();
  }

  private Map<String, Range<Integer>> getTilesetRanges(String tileset) {
    return getTilesetLevels(getData().getTilesets().get(tileset)).entrySet().stream()
        .collect(Collectors.toMap(Entry::getKey, entry -> entry.getValue().asRange()));
  }
}
