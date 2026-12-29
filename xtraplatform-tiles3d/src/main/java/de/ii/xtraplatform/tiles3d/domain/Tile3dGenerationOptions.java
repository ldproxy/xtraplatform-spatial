/*
 * Copyright 2022 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.tiles3d.domain;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.google.common.base.Preconditions;
import de.ii.xtraplatform.tiles.domain.MinMax;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import javax.annotation.Nullable;
import org.immutables.value.Value;

public interface Tile3dGenerationOptions {

  int DEFAULT_TEXTURE_SIZE = 4096;
  int MAX_TEXTURE_SIZE = 8192;

  enum Refinement {
    ADD,
    REPLACE
  }

  /**
   * @langEn The error, in meters, introduced if a tile at level 0 (root) is rendered and its
   *     children at level 1 are not. At runtime, the geometric error is used to compute screen
   *     space error (SSE), i.e., the error measured in pixels.
   * @langDe Der Fehler in Metern, der entsteht, wenn eine Kachel auf Ebene 0 (Root) gerendert wird,
   *     ihre Kinder auf Ebene 1 jedoch nicht. Zur Laufzeit wird der geometrische Fehler zur
   *     Berechnung des Bildschirmabstandsfehlers (SSE) verwendet, d. h. des in Pixeln gemessenen
   *     Fehlers.
   * @default 0
   * @since v4.6
   */
  @Nullable
  Float getGeometricErrorRoot();

  /**
   * @langEn If set to `true`, each feature will be translated vertically so that the bottom of the
   *     feature is on the WGS 84 ellipsoid. Use this option, if the data is intended to be rendered
   *     without a terrain model.
   * @langDe Bei der Einstellung `true` wird jedes Feature vertikal so verschoben, dass der Boden
   *     des Features auf dem WGS 84-Ellipsoid liegt. Verwenden Sie diese Option, wenn die Daten
   *     ohne ein Geländemodell gerendert werden sollen.
   * @default false
   * @since v4.6
   */
  @Nullable
  Boolean getClampToEllipsoid();

  @JsonIgnore
  @Value.Derived
  @Value.Auxiliary
  default boolean shouldClampToEllipsoid() {
    return Boolean.TRUE.equals(getClampToEllipsoid());
  }

  /**
   * @langEn The number of levels in each Subtree.
   * @langDe Die Anzahl der Ebenen in jedem Subtree.
   * @default 3
   * @since v4.6
   */
  @Nullable
  Integer getSubtreeLevels();

  /**
   * @langEn `min` is the first level of the tileset which will contain buildings. The value will
   *     depend on the spatial extent of the dataset, i.e., at what level of the implicit tiling
   *     scheme large buildings can be displayed.<br>
   *     `max` is the last level of the tileset which will contain buildings. The value will depend
   *     on the spatial extent of the dataset, i.e., at what level of the implicit tiling scheme
   *     small buildings can be displayed in detail.
   * @langDe `min` ist die erste Ebene des Kachelsatzes, die Gebäude enthalten wird. Der Wert hängt
   *     von der räumlichen Ausdehnung des Datensatzes ab, d. h. davon, auf welcher Ebene des
   *     impliziten Kachelschemas große Gebäude dargestellt werden können. `max` ist die letzte
   *     Ebene des Kachelsatzes, die Gebäude enthalten wird. Der Wert hängt von der räumlichen
   *     Ausdehnung des Datensatzes ab, d. h. davon, auf welcher Ebene des impliziten Kachelschemas
   *     kleine Gebäude im Detail dargestellt werden können.
   * @default null
   * @since v4.6
   */
  @Nullable
  MinMax getContentLevels();

  @JsonIgnore
  @Value.Derived
  @Value.Auxiliary
  default Map<String, MinMax> getLevels() {
    return Objects.nonNull(getContentLevels()) ? Map.of("default", getContentLevels()) : Map.of();
  }

  /**
   * @langEn A CQL2 text filter expression for each level between the `firstLevelWithContent` and
   *     the `maxLevel` to select the buildings to include in the tile on that level. If `refine` is
   *     `ADD`, specify disjoint filter expressions, so that each building will be included on
   *     exactly one level. If `refine` is `REPLACE`, each filter expression must also select all
   *     buildings that are selected on the previous level, and the filter expression on the last
   *     level must select all buildings.
   * @langDe Ein CQL2-Text-Filterausdruck für jede Ebene zwischen `firstLevelWithContent` und
   *     `maxLevel` zur Auswahl der Gebäude, die in die Kachel auf dieser Ebene aufgenommen werden
   *     sollen. Wenn `refine` den Wert `ADD` hat, geben Sie disjunkte Filterausdrücke an, sodass
   *     jedes Gebäude auf genau einer Ebene einbezogen wird. Wenn `refine` den Wert `REPLACE` hat,
   *     muss jeder Filterausdruck auch alle Gebäude auswählen, die auf der vorherigen Ebene
   *     ausgewählt werden, und der Filterausdruck auf der letzten Ebene muss alle Gebäude
   *     auswählen.
   * @default []
   * @since v4.6
   */
  List<String> getContentFilters();

  /**
   * @langEn The [refinement strategy](https://docs.ogc.org/cs/22-025r4/22-025r4.html#toc19) of the
   *     tileset. With `ADD`, the buildings of a tile are displayed in addition to the buildings of
   *     its parent tile, each building is included on one level. With `REPLACE`, the buildings of a
   *     tile are displayed instead of the buildings of its parent tile, a building is included on
   *     every level from the first level where it is visible.
   * @langDe Die [Verfeinerungsstrategie](https://docs.ogc.org/cs/22-025r4/22-025r4.html#toc19) des
   *     Kachelsatzes. Bei `ADD` werden die Gebäude einer Kachel zusätzlich zu den Gebäuden der
   *     übergeordneten Kachel dargestellt, jedes Gebäude ist auf einer Ebene enthalten. Bei
   *     `REPLACE` werden die Gebäude einer Kachel anstelle der Gebäude der übergeordneten Kachel
   *     dargestellt, ein Gebäude ist ab der ersten Ebene, auf der es sichtbar ist, auf jeder Ebene
   *     enthalten.
   * @default ADD
   * @since v4.10
   */
  @Nullable
  Refinement getRefine();

  @JsonIgnore
  @Value.Derived
  @Value.Auxiliary
  default Refinement getRefineOrDefault() {
    return Objects.requireNonNullElse(getRefine(), Refinement.ADD);
  }

  /**
   * @langEn The maximum width and height of the texture image of a tile in pixels, for each level
   *     between the `min` and the `max` of `contentLevels`. If the images of the buildings in a
   *     tile need more space, their resolution is reduced. With `0`, the tiles on the level have no
   *     textures. The maximum value is `8192`. By default, `4096` is used on all levels. The option
   *     is only relevant, if the features have textures and textures are enabled in the API.
   * @langDe Die maximale Breite und Höhe des Texturbildes einer Kachel in Pixeln, für jede Ebene
   *     zwischen `min` und `max` von `contentLevels`. Falls die Bilder der Gebäude in einer Kachel
   *     mehr Platz benötigen, wird ihre Auflösung reduziert. Mit `0` haben die Kacheln auf der
   *     Ebene keine Texturen. Der größte zulässige Wert ist `8192`. Standardmäßig wird `4096` auf
   *     allen Ebenen verwendet. Die Option ist nur relevant, wenn die Features Texturen haben und
   *     Texturen in der API aktiviert sind.
   * @default []
   * @since v4.10
   */
  List<Integer> getContentTextureSizes();

  /**
   * @param level a level with content
   * @return the maximum width and height of the texture image of a tile on the level, 0 if the
   *     tiles have no textures
   */
  default int getContentTextureSize(int level) {
    int index = level - Objects.requireNonNullElse(getContentLevels(), MinMax.of(0, 0)).getMin();

    return index >= 0 && index < getContentTextureSizes().size()
        ? getContentTextureSizes().get(index)
        : DEFAULT_TEXTURE_SIZE;
  }

  /**
   * @langEn A CQL2 text filter expression for each level between the `firstLevelWithContent` and
   *     the `maxLevel` to select the buildings to include in the tile on that level or in any of
   *     the child tiles. This filter expression is the same as all the `contentFilters` on this or
   *     higher levels combined with an `OR`. This is also the default value. However, depending on
   *     the filter expressions, this may lead to inefficient tile filters and to improve
   *     performance the tile filters can also be specified explicitly.
   * @langDe Ein CQL2-Text-Filterausdruck für jede Ebene zwischen `firstLevelWithContent` und
   *     `maxLevel` zur Auswahl der Gebäude, die in die Kachel auf dieser Ebene aufgenommen werden
   *     sollen oder in eine Kachel auf den tieferen Ebenen. Dieser Filterausdruck ist derselbe wie
   *     alle `contentFilters` auf dieser oder tieferen Ebenen, kombiniert mit einem `OR`. Dies ist
   *     auch der Standardwert. Je nach den Filterausdrücken kann dies jedoch zu ineffizienten
   *     Kachelfiltern führen, und zur Verbesserung der Leistung können die Kachelfilter auch
   *     explizit angegeben werden.
   * @default [ ... ]
   * @since v4.6
   */
  List<String> getTileFilters();

  @JsonIgnore
  @Value.Lazy
  default List<String> getTileFiltersOrDefault() {
    if (Objects.nonNull(getTileFilters()) && !getTileFilters().isEmpty()) {
      return getTileFilters();
    }
    int levels = getContentFilters().size();
    return IntStream.range(0, levels)
        .mapToObj(
            i ->
                String.format(
                    "(%s)",
                    IntStream.range(i, levels)
                        .mapToObj(j -> getContentFilters().get(j))
                        .collect(Collectors.joining(") OR ("))))
        .toList();
  }

  @Value.Check
  default void check() {
    int minLevel = Objects.requireNonNullElse(getContentLevels(), MinMax.of(0, 0)).getMin();
    int maxLevel = Objects.requireNonNullElse(getContentLevels(), MinMax.of(0, 0)).getMax();
    Preconditions.checkState(
        maxLevel <= 16, "The maximum level that is supported is 16. Found: %s.", maxLevel);
    //noinspection ConstantConditions
    Preconditions.checkState(
        getContentFilters().isEmpty() || getContentFilters().size() == maxLevel - minLevel + 1,
        "The length of 'contentFilters' must be the same as the levels with content. Found: %s filters and %s levels with content.",
        getContentFilters().size(),
        maxLevel - minLevel + 1);
    Preconditions.checkState(
        getContentTextureSizes().isEmpty()
            || getContentTextureSizes().size() == maxLevel - minLevel + 1,
        "The length of 'contentTextureSizes' must be the same as the levels with content. Found: %s sizes and %s levels with content.",
        getContentTextureSizes().size(),
        maxLevel - minLevel + 1);
    Preconditions.checkState(
        getContentTextureSizes().stream().allMatch(size -> size >= 0 && size <= MAX_TEXTURE_SIZE),
        "The values of 'contentTextureSizes' must be between 0 and %s. Found: %s.",
        MAX_TEXTURE_SIZE,
        getContentTextureSizes());
  }
}
