/*
 * Copyright 2022 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.features.domain.transform;

import de.ii.xtraplatform.features.domain.FeatureSchema;
import de.ii.xtraplatform.features.domain.ImmutableFeatureSchema;
import de.ii.xtraplatform.features.domain.SchemaBase;
import de.ii.xtraplatform.features.domain.SchemaBase.Role;
import de.ii.xtraplatform.features.domain.TypesResolver;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Predicate;

/**
 * Sets the default roles in feature types and embedded features: without a primary geometry, the
 * first geometry is the primary geometry; without a primary instant or interval, the first temporal
 * property is the primary instant.
 *
 * <p>The roles must be set on the complete schema. In a schema that has been reduced to some of its
 * properties, the first geometry or temporal property may be a different one.
 *
 * <p>In a feature type with concat, the roles are set in each of the concatenated types, so the
 * resolver has to run before the concat is resolved.
 */
public class DefaultRolesResolver implements TypesResolver {

  @Override
  public boolean needsResolving(
      FeatureSchema property, boolean isFeature, boolean isInConcat, boolean isInCoalesce) {
    if (property.isEmbeddedFeature()) {
      return needsRoles(property, true, hasTemporalRole(property, true));
    }
    if (!isFeature) {
      return false;
    }
    if (property.getConcat().isEmpty()) {
      return property.isFeature() && needsRoles(property, false, hasTemporalRole(property, false));
    }

    boolean hasTemporalRole = hasIntervalInConcat(property);

    return property.getConcat().stream()
        .anyMatch(part -> needsRoles(part, false, hasTemporalRole || hasTemporalRole(part, false)));
  }

  @Override
  public FeatureSchema resolve(FeatureSchema property, List<FeatureSchema> parents) {
    if (property.isEmbeddedFeature() || property.getConcat().isEmpty()) {
      boolean isEmbedded = property.isEmbeddedFeature();

      return withRoles(property, isEmbedded, hasTemporalRole(property, isEmbedded));
    }

    boolean hasTemporalRole = hasIntervalInConcat(property);

    return new ImmutableFeatureSchema.Builder()
        .from(property)
        .concat(
            property.getConcat().stream()
                .map(
                    part -> withRoles(part, false, hasTemporalRole || hasTemporalRole(part, false)))
                .toList())
        .build();
  }

  private static boolean needsRoles(
      FeatureSchema schema, boolean isEmbedded, boolean hasTemporalRole) {
    return defaultGeometry(schema, isEmbedded).isPresent()
        || defaultInstant(schema, hasTemporalRole).isPresent();
  }

  private static FeatureSchema withRoles(
      FeatureSchema schema, boolean isEmbedded, boolean hasTemporalRole) {
    Optional<String> geometry = defaultGeometry(schema, isEmbedded);
    Optional<String> instant = defaultInstant(schema, hasTemporalRole);
    Map<String, FeatureSchema> properties = new LinkedHashMap<>(schema.getPropertyMap());

    geometry.ifPresent(
        name ->
            properties.computeIfPresent(
                name, (key, prop) -> withRole(prop, Role.PRIMARY_GEOMETRY, isEmbedded)));
    instant.ifPresent(
        name ->
            properties.computeIfPresent(
                name, (key, prop) -> withRole(prop, Role.PRIMARY_INSTANT, isEmbedded)));

    return new ImmutableFeatureSchema.Builder().from(schema).propertyMap(properties).build();
  }

  private static FeatureSchema withRole(FeatureSchema property, Role role, boolean isEmbedded) {
    ImmutableFeatureSchema.Builder builder = new ImmutableFeatureSchema.Builder().from(property);

    return isEmbedded ? builder.embeddedRole(role).build() : builder.role(role).build();
  }

  private static Optional<String> defaultGeometry(FeatureSchema schema, boolean isEmbedded) {
    return hasProperty(
            schema,
            isEmbedded ? SchemaBase::isEmbeddedPrimaryGeometry : SchemaBase::isPrimaryGeometry)
        ? Optional.empty()
        : firstProperty(schema, SchemaBase::isSpatial);
  }

  private static Optional<String> defaultInstant(FeatureSchema schema, boolean hasTemporalRole) {
    return hasTemporalRole ? Optional.empty() : firstProperty(schema, SchemaBase::isTemporal);
  }

  private static boolean hasTemporalRole(FeatureSchema schema, boolean isEmbedded) {
    return isEmbedded
        ? hasProperty(schema, SchemaBase::isEmbeddedPrimaryInstant)
            || hasProperty(schema, SchemaBase::isEmbeddedPrimaryIntervalStart)
            || hasProperty(schema, SchemaBase::isEmbeddedPrimaryIntervalEnd)
        : hasProperty(schema, SchemaBase::isPrimaryInstant) || hasInterval(schema);
  }

  // A primary instant takes precedence over a primary interval, so with a default instant in one
  // of the concatenated types, the interval of the others would no longer be used in filters.
  private static boolean hasIntervalInConcat(FeatureSchema schema) {
    return schema.getConcat().stream().anyMatch(DefaultRolesResolver::hasInterval);
  }

  private static boolean hasInterval(FeatureSchema schema) {
    return hasProperty(schema, SchemaBase::isPrimaryIntervalStart)
        || hasProperty(schema, SchemaBase::isPrimaryIntervalEnd);
  }

  private static boolean hasProperty(FeatureSchema schema, Predicate<FeatureSchema> predicate) {
    return schema.getAllNestedFeatureProperties().stream().anyMatch(predicate);
  }

  private static Optional<String> firstProperty(
      FeatureSchema schema, Predicate<FeatureSchema> predicate) {
    return schema.getPropertyMap().entrySet().stream()
        .filter(entry -> predicate.test(entry.getValue()))
        .map(Map.Entry::getKey)
        .findFirst();
  }
}
