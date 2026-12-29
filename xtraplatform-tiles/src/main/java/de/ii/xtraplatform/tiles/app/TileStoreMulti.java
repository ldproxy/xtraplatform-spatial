/*
 * Copyright 2022 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.tiles.app;

import static de.ii.xtraplatform.base.domain.util.LambdaWithException.consumerMayThrow;

import com.google.common.collect.Lists;
import de.ii.xtraplatform.base.domain.LogContext;
import de.ii.xtraplatform.base.domain.util.Tuple;
import de.ii.xtraplatform.blobs.domain.ResourceStore;
import de.ii.xtraplatform.tiles.domain.Cache;
import de.ii.xtraplatform.tiles.domain.Cache.Storage;
import de.ii.xtraplatform.tiles.domain.TileGenerationSchema;
import de.ii.xtraplatform.tiles.domain.TileMatrixPartitions;
import de.ii.xtraplatform.tiles.domain.TileMatrixSetBase;
import de.ii.xtraplatform.tiles.domain.TileMatrixSetLimits;
import de.ii.xtraplatform.tiles.domain.TileMatrixSetRepository;
import de.ii.xtraplatform.tiles.domain.TileQuery;
import de.ii.xtraplatform.tiles.domain.TileResult;
import de.ii.xtraplatform.tiles.domain.TileStore;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.commons.lang3.NotImplementedException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@SuppressWarnings({"PMD.CouplingBetweenObjects", "PMD.GodClass"})
public class TileStoreMulti implements TileStore, TileStore.Staging {

  private static final Logger LOGGER = LoggerFactory.getLogger(TileStoreMulti.class);
  private static final String STAGING_MARKER = ".staging";

  private final ResourceStore cacheStore;
  private final Cache.Storage storage;
  private final String tileSetName;
  private final Map<String, Map<String, TileGenerationSchema>> tileSchemas;
  private final List<Tuple<TileStore, ResourceStore>> active;
  private final Map<String, Map<String, List<TileMatrixSetLimits>>> dirty;
  private final Map<String, Set<String>> tileMatrixSets;
  private final Optional<TileMatrixSetRepository> tileMatrixSetRepository;
  private final Optional<TileMatrixPartitions> partitions;
  private final ReentrantLock lock = new ReentrantLock();
  private Optional<Tuple<TileStore, ResourceStore>> staging;

  /**
   * @param previous the store that is replaced by the new store, if any. A seeding that is in
   *     progress is continued with the new store.
   */
  public TileStoreMulti(
      ResourceStore cacheStore,
      Storage storage,
      String tileSetName,
      Map<String, Map<String, TileGenerationSchema>> tileSchemas,
      Map<String, Set<String>> tileMatrixSets,
      Optional<TileMatrixSetRepository> tileMatrixSetRepository,
      Optional<TileMatrixPartitions> partitions,
      Optional<TileStore> previous) {
    this.cacheStore = cacheStore;
    this.storage = storage;
    this.tileSetName = tileSetName;
    this.tileSchemas = tileSchemas;
    this.tileMatrixSets = tileMatrixSets;
    this.tileMatrixSetRepository = tileMatrixSetRepository;
    this.partitions = partitions;
    this.dirty = new ConcurrentHashMap<>();

    Optional<TileStoreMulti> replaced =
        previous.filter(TileStoreMulti.class::isInstance).map(TileStoreMulti.class::cast);

    tileSchemas
        .keySet()
        .forEach(
            tileset ->
                dirty.put(
                    tileset,
                    replaced
                        .map(store -> store.dirty.get(tileset))
                        .orElseGet(ConcurrentHashMap::new)));
    this.staging =
        replaced
            .flatMap(TileStoreMulti::getStaging)
            .map(
                level ->
                    Tuple.of(
                        getTileStore(level.second(), Optional.of(level.first())), level.second()));
    // this comes last, a cleanup that is in progress has finished now
    this.active = getActive(replaced.map(store -> store.active).orElse(List.of()));
  }

  private Optional<Tuple<TileStore, ResourceStore>> getStaging() {
    lock.lock();
    try {
      return staging;
    } finally {
      lock.unlock();
    }
  }

  private List<Tuple<TileStore, ResourceStore>> getActive(
      List<Tuple<TileStore, ResourceStore>> previous) {
    try (Stream<ResourceStore> activeLevels = getActiveLevels()) {
      List<Tuple<TileStore, ResourceStore>> active =
          activeLevels
              .map(
                  cacheLevel ->
                      Tuple.of(
                          getTileStore(cacheLevel, getTileStore(previous, cacheLevel)), cacheLevel))
              .collect(Collectors.toList());

      if (LOGGER.isDebugEnabled() && !active.isEmpty()) {
        LOGGER.debug(
            "Active tile cache levels: {}",
            active.stream().map(a -> a.second().getPrefix()).collect(Collectors.toList()));
      }

      return active;
    } catch (IOException e) {
      // ignore
    }

    return List.of();
  }

  private static Optional<TileStore> getTileStore(
      List<Tuple<TileStore, ResourceStore>> levels, ResourceStore cacheLevel) {
    return levels.stream()
        .filter(level -> Objects.equals(level.second().getPrefix(), cacheLevel.getPrefix()))
        .map(Tuple::first)
        .findFirst();
  }

  @Override
  public boolean has(TileQuery tile) throws IOException {
    for (Tuple<TileStore, ResourceStore> store : active) {
      if (store.first().has(tile)) {
        return true;
      }
    }

    return false;
  }

  @Override
  public TileResult get(TileQuery tile) throws IOException {
    for (Tuple<TileStore, ResourceStore> store : active) {
      TileResult result = store.first().get(tile);
      if (!result.isNotFound()) {
        return result;
      }
    }

    return TileResult.notFound();
  }

  @Override
  public Optional<Boolean> isEmpty(TileQuery tile) throws IOException {
    for (Tuple<TileStore, ResourceStore> store : active) {
      Optional<Boolean> result = store.first().isEmpty(tile);
      if (result.isPresent()) {
        return result;
      }
    }

    return Optional.empty();
  }

  @Override
  public boolean isEmpty() throws IOException {
    return false;
  }

  @Override
  public void walk(Walker walker) {
    throw new NotImplementedException();
  }

  @Override
  public boolean has(String tileset, String tms, int level, int row, int col) throws IOException {
    throw new NotImplementedException();
  }

  @Override
  public void put(TileQuery tile, InputStream content) throws IOException {
    if (!inProgress()) {
      throw new IllegalStateException("Writing is only allowed during staging.");
    }
    staging.get().first().put(tile, content);
  }

  @Override
  public void delete(TileQuery tile) throws IOException {
    throw new NotImplementedException();
  }

  @Override
  @SuppressWarnings("PMD.AvoidCatchingGenericException")
  public void delete(
      String tileset, TileMatrixSetBase tileMatrixSet, TileMatrixSetLimits limits, boolean inverse)
      throws IOException {
    if (!inverse) {
      if (!dirty.containsKey(tileset)) {
        return;
      }
      if (!dirty.get(tileset).containsKey(tileMatrixSet.getId())) {
        dirty.get(tileset).put(tileMatrixSet.getId(), new CopyOnWriteArrayList<>());
      }

      dirty.get(tileset).get(tileMatrixSet.getId()).add(limits);

      return;
    }

    try (Stream<ResourceStore> activeLevels = getActiveLevels()) {
      activeLevels.forEach(
          consumerMayThrow(
              level -> {
                try (Stream<Path> matchingFiles =
                    level.walk(
                        Path.of(""),
                        5,
                        (path, fileAttributes) ->
                            fileAttributes.isValue()
                                && TileStore.isInsideBounds(
                                    path, tileset, tileMatrixSet.getId(), limits, true))) {
                  matchingFiles.forEach(consumerMayThrow(level::delete));
                }
              }));
    } catch (RuntimeException e) {
      if (e.getCause() instanceof IOException) {
        throw (IOException) e.getCause(); // NOPMD
      }
      throw e;
    }
  }

  @Override
  public void delete(String tileset, String tms, int level, int row, int col) throws IOException {
    throw new NotImplementedException();
  }

  @Override
  public Storage getStorageType() {
    return storage;
  }

  @Override
  public Optional<String> getStorageInfo(
      String tileset, String tileMatrixSet, TileMatrixSetLimits limits) {
    List<String> paths = new ArrayList<>();

    if (inProgress()) {
      staging.get().first().getStorageInfo(tileset, tileMatrixSet, limits).ifPresent(paths::add);
    }

    for (Tuple<TileStore, ResourceStore> store : active) {
      store.first().getStorageInfo(tileset, tileMatrixSet, limits).ifPresent(paths::add);
    }

    return paths.isEmpty() ? Optional.empty() : Optional.of("[" + String.join(",", paths) + "]");
  }

  @Override
  public boolean isDirty(TileQuery tile) {
    return dirty.containsKey(tile.getTileset())
        && dirty.get(tile.getTileset()).containsKey(tile.getTileMatrixSet().getId())
        && dirty.get(tile.getTileset()).get(tile.getTileMatrixSet().getId()).stream()
            .anyMatch(
                limits ->
                    Objects.equals(limits.getTileMatrix(), String.valueOf(tile.getLevel()))
                        && limits.contains(tile.getRow(), tile.getCol()));
  }

  @Override
  public boolean inProgress() {
    lock.lock();
    try {
      return staging.isPresent();
    } finally {
      lock.unlock();
    }
  }

  @Override
  public boolean init() throws IOException {
    lock.lock();
    try {
      if (inProgress()) {
        return false;
      }
      ResourceStore stagingStore =
          cacheStore.writableWith(String.format("%d", Instant.now().toEpochMilli()));

      stagingStore.put(Path.of(".staging"), new ByteArrayInputStream(new byte[0]));

      TileStore tileStore = getTileStore(stagingStore, Optional.empty());

      this.staging = Optional.of(Tuple.of(tileStore, stagingStore));

      if (LOGGER.isDebugEnabled()) {
        LOGGER.debug("Staging cache level {}", stagingStore.getPrefix());
      }

      return true;
    } finally {
      lock.unlock();
    }
  }

  private TileStore getTileStore(ResourceStore blobStore, Optional<TileStore> previous) {
    return storage == Storage.PER_TILESET || storage == Storage.PER_JOB
        ? TileStoreMbTiles.readWrite(
            blobStore,
            tileSetName,
            tileSchemas,
            tileMatrixSets,
            tileMatrixSetRepository,
            partitions,
            false,
            previous)
        : new TileStorePlain(blobStore);
  }

  @Override
  public void promote() throws IOException {
    lock.lock();
    try {
      if (inProgress()) {
        promoteStaging(staging.get());
      }
    } finally {
      lock.unlock();
    }
  }

  private void promoteStaging(Tuple<TileStore, ResourceStore> stagingLevel) throws IOException {
    if (!isStagingEmpty(stagingLevel)) {
      if (LOGGER.isDebugEnabled()) {
        LOGGER.debug("Promoting cache level {}", stagingLevel.second().getPrefix());
      }

      stagingLevel.second().delete(Path.of(".staging"));
      this.active.add(0, stagingLevel);
    }

    this.staging = Optional.empty();

    for (String tileset : dirty.keySet()) {
      for (String tms : dirty.get(tileset).keySet()) {
        dirty.get(tileset).get(tms).clear();
      }
    }
  }

  private boolean isStagingEmpty(Tuple<TileStore, ResourceStore> stagingLevel) {
    try (Stream<Path> files = stagingLevel.second().walk(Path.of(""), 1, (p, a) -> true)) {
      // only self and .staging
      return files.count() == 2;
    } catch (IOException e) {
      return false;
    }
  }

  @Override
  public void abort() throws IOException {
    lock.lock();
    try {
      if (inProgress()) {
        this.staging = Optional.empty();
      }
    } finally {
      lock.unlock();
    }
  }

  @Override
  public void cleanup() throws IOException {
    lock.lock();
    try {
      if (inProgress()) {
        throw new IllegalStateException("Cleanup is not allowed during staging.");
      }

      if (LOGGER.isDebugEnabled()) {
        LOGGER.debug("Cleaning up cache levels");
      }

      cleanupStaging();

      cleanupDuplicates();

      if (LOGGER.isDebugEnabled()) {
        LOGGER.debug("Cleaned up cache levels");
      }
    } finally {
      lock.unlock();
    }
  }

  private void cleanupStaging() {
    try (Stream<ResourceStore> stagingLevels = getStagingLevels()) {
      stagingLevels.forEach(this::deleteCacheLevel);
    } catch (IOException e) {
      LogContext.errorAsDebug(LOGGER, e, "Error during cleanup of staging caches.");
    }
  }

  @SuppressWarnings("PMD.CognitiveComplexity")
  private void cleanupDuplicates() {
    List<Tuple<TileStore, ResourceStore>> reverseLevels = Lists.reverse(active);

    for (int i = 0; i < reverseLevels.size() - 1; i++) {
      TileStore current = reverseLevels.get(i).first();
      List<Tuple<TileStore, ResourceStore>> others =
          reverseLevels.subList(i + 1, reverseLevels.size());

      current.walk(
          (tileset, tms, level, row, col) -> {
            for (Tuple<TileStore, ResourceStore> other : others) {
              try {
                if (other.first().has(tileset, tms, level, row, col)) {
                  try {
                    current.delete(tileset, tms, level, row, col);
                    break;
                  } catch (IOException e) {
                    LogContext.errorAsDebug(
                        LOGGER,
                        e,
                        "Could not delete cache level duplicate {} {}/{}/{}/{}.",
                        tileset,
                        tms,
                        level,
                        row,
                        col);
                  }
                }
              } catch (IOException e) {
                // ignore
              }
            }
          });

      boolean deleted = deleteCacheLevelIfEmpty(reverseLevels.get(i));
      if (deleted) {
        active.remove(reverseLevels.get(i));
      }
    }
  }

  private void deleteCacheLevel(ResourceStore cacheLevel) {
    try (Stream<Path> paths = cacheStore.walk(cacheLevel.getPrefix(), 5, (p, a) -> true)) {
      paths
          .sorted(Comparator.reverseOrder())
          .forEach(
              path -> {
                Path path1 = cacheLevel.getPrefix().resolve(path);
                try {
                  cacheStore.delete(path1);
                } catch (IOException e) {
                  LogContext.errorAsDebug(
                      LOGGER, e, "Could not delete cache level entry {}.", path1);
                }
              });
    } catch (IOException e) {
      LogContext.errorAsDebug(
          LOGGER, e, "Could not delete cache level {}.", cacheLevel.getPrefix());
    }
  }

  private boolean deleteCacheLevelIfEmpty(Tuple<TileStore, ResourceStore> cacheLevel) {
    try {
      if (cacheLevel.first().isEmpty()) {
        deleteCacheLevel(cacheLevel.second());
        return true;
      }
    } catch (IOException e) {
      // ignore
    }

    return false;
  }

  private Stream<ResourceStore> getCacheLevels() throws IOException {
    return cacheStore
        .walk(Path.of(""), 1, (p, a) -> !a.isValue())
        .skip(1)
        .map(dir -> cacheStore.writableWith(dir.getFileName().toString()))
        .sorted(Comparator.comparing(ResourceStore::getPrefix).reversed());
  }

  private Stream<ResourceStore> getStagingLevels() throws IOException {
    return getCacheLevels()
        .filter(
            cacheLevel -> {
              try {
                return isStaging(cacheLevel);
              } catch (IOException e) {
                return false;
              }
            });
  }

  private Stream<ResourceStore> getActiveLevels() throws IOException {
    return getCacheLevels()
        .filter(
            cacheLevel -> {
              try {
                return !isStaging(cacheLevel);
              } catch (IOException e) {
                return false;
              }
            });
  }

  private boolean isStaging(ResourceStore cacheLevel) throws IOException {
    return cacheLevel.has(Path.of(STAGING_MARKER));
  }
}
