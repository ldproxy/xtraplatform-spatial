/*
 * Copyright 2022 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.features.domain;

import de.ii.xtraplatform.crs.domain.CrsTransformer;
import de.ii.xtraplatform.crs.domain.CrsTransformerFactory;
import de.ii.xtraplatform.crs.domain.EpsgCrs;
import de.ii.xtraplatform.geometries.domain.Geometry;
import de.ii.xtraplatform.geometries.domain.transform.CoordinatesTransformer;
import de.ii.xtraplatform.geometries.domain.transform.ImmutableCrsTransform;
import de.ii.xtraplatform.geometries.domain.transform.SimplifyGeometry;
import java.util.Optional;

public class FeatureTokenTransformerCoordinates extends FeatureTokenTransformer {

  private final Optional<CrsTransformer> crsTransformerTargetCrs;
  private final Optional<CrsTransformer> crsTransformerWgs84;
  private final CrsTransformerFactory crsTransformerFactory;

  public FeatureTokenTransformerCoordinates(
      Optional<CrsTransformer> crsTransformerTargetCrs,
      Optional<CrsTransformer> crsTransformerWgs84,
      CrsTransformerFactory crsTransformerFactory) {
    super();
    this.crsTransformerTargetCrs = crsTransformerTargetCrs;
    this.crsTransformerWgs84 = crsTransformerWgs84;
    this.crsTransformerFactory = crsTransformerFactory;
  }

  @Override
  public void onGeometry(ModifiableContext<FeatureSchema, SchemaMapping> context) {
    Geometry<?> geometry = context.geometry();
    if (geometry == null) {
      getDownstream().onGeometry(context);
      return;
    }

    // A geometry property that is stored in its own CRS (schema option `nativeCrs`) carries a
    // position as-is in a non-native CRS — possibly 1D/3D or a CRS the query pipeline cannot
    // transform. It is not transformed to the target CRS; when the property declares an
    // `originalCrs` (the CRS of the recorded positions, e.g. the authority axis order of a
    // geographic CRS whose stored coordinates follow the GIS axis order), the position is
    // transformed back to it, so downstream formats reproduce the recorded position verbatim.
    Optional<EpsgCrs> propertyCrs = context.schema().flatMap(SchemaBase::getNativeCrs);
    if (propertyCrs.isPresent()) {
      transformToOriginalCrs(context, geometry, propertyCrs.get());
      getDownstream().onGeometry(context);
      return;
    }

    transformToTargetCrs(context, geometry);

    getDownstream().onGeometry(context);
  }

  private void transformToOriginalCrs(
      ModifiableContext<FeatureSchema, SchemaMapping> context,
      Geometry<?> geometry,
      EpsgCrs propertyCrs) {
    Optional<EpsgCrs> originalCrs = context.schema().flatMap(FeatureSchema::getOriginalCrs);
    if (originalCrs.isEmpty() || originalCrs.get().equals(propertyCrs)) {
      return;
    }

    Optional<CrsTransformer> toOriginal =
        crsTransformerFactory.getTransformer(propertyCrs, originalCrs.get());
    if (toOriginal.isPresent()) {
      context.setGeometry(
          geometry.accept(
              new CoordinatesTransformer(
                  ImmutableCrsTransform.of(Optional.empty(), toOriginal.get()))));
    }
  }

  private void transformToTargetCrs(
      ModifiableContext<FeatureSchema, SchemaMapping> context, Geometry<?> geometry) {
    // A SECONDARY_GEOMETRY is always forced to WGS84 longitude/latitude, not the target CRS
    boolean isSecondaryGeometry =
        context.schema().filter(SchemaBase::isSecondaryGeometry).isPresent();

    // the offset is in the unit of the target CRS; the secondary geometry is in WGS84, so the
    // offset is converted
    double maxAllowableOffset = context.query().getMaxAllowableOffset();
    if (maxAllowableOffset > 0 && isSecondaryGeometry) {
      maxAllowableOffset =
          wgs84MaxAllowableOffset(maxAllowableOffset, crsTransformerTargetCrs, crsTransformerWgs84);
    }

    Optional<CrsTransformer> crsTransformer =
        isSecondaryGeometry ? crsTransformerWgs84 : crsTransformerTargetCrs;
    Geometry<?> transformed =
        crsTransformer
            .<Geometry<?>>map(
                transformer ->
                    geometry.accept(
                        new CoordinatesTransformer(
                            ImmutableCrsTransform.of(Optional.empty(), transformer))))
            .orElse(geometry);

    // the geometry is simplified in the target CRS, after the coordinates have been transformed
    if (maxAllowableOffset > 0) {
      transformed = transformed.accept(new SimplifyGeometry(maxAllowableOffset));
    }

    if (crsTransformer.isPresent() || maxAllowableOffset > 0) {
      context.setGeometry(transformed);
    }
  }

  // the offset in the unit of WGS84; without a transformer to the target CRS, the target CRS is
  // the native CRS, and without a transformer to WGS84, WGS84 is the native CRS
  static double wgs84MaxAllowableOffset(
      double maxAllowableOffset,
      Optional<CrsTransformer> crsTransformerTargetCrs,
      Optional<CrsTransformer> crsTransformerWgs84) {
    double targetUnitInMeters =
        crsTransformerTargetCrs
            .map(CrsTransformer::getTargetUnitEquivalentInMeters)
            .or(() -> crsTransformerWgs84.map(CrsTransformer::getSourceUnitEquivalentInMeters))
            .orElse(1.0);
    double wgs84UnitInMeters =
        crsTransformerWgs84
            .map(CrsTransformer::getTargetUnitEquivalentInMeters)
            .or(() -> crsTransformerTargetCrs.map(CrsTransformer::getSourceUnitEquivalentInMeters))
            .orElse(1.0);
    return maxAllowableOffset * targetUnitInMeters / wgs84UnitInMeters;
  }
}
