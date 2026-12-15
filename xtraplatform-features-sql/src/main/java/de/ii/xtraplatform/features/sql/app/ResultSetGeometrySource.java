/*
 * Copyright 2026 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.features.sql.app;

import de.ii.xtraplatform.base.domain.util.Tuple;
import de.ii.xtraplatform.cql.domain.InResultSetByGeometry;
import de.ii.xtraplatform.features.domain.SchemaBase;
import de.ii.xtraplatform.features.sql.domain.SqlQueryColumn;
import de.ii.xtraplatform.features.sql.domain.SqlQueryMapping;
import de.ii.xtraplatform.features.sql.domain.SqlQuerySchema;
import java.util.Optional;
import java.util.function.Function;

/**
 * The producer of a spatial result set: the mapping of the producing feature type, its main table
 * with the alias it is referenced by, and its id column and the column of the geometry that is
 * tested, both qualified with that alias. Both columns must be on the main table, so that the
 * member geometries can be read without joins.
 */
record ResultSetGeometrySource(
    SqlQueryMapping mapping, String table, String alias, String idColumn, String geometryColumn) {

  /** The main table with its alias, for a FROM clause. */
  String from() {
    return table + " " + alias;
  }

  static ResultSetGeometrySource of(
      InResultSetByGeometry inResultSet,
      Function<String, Optional<SqlQueryMapping>> mappingResolver) {
    String setName = inResultSet.getSetName();
    String producerType =
        inResultSet
            .getProducerType()
            .orElseThrow(
                () ->
                    new IllegalArgumentException(
                        String.format("Filter is invalid. Unknown result set: '%s'.", setName)));
    SqlQueryMapping mapping =
        mappingResolver
            .apply(producerType)
            .orElseThrow(
                () ->
                    new IllegalArgumentException(
                        String.format(
                            "Filter is invalid. Result set '%s' cannot be resolved for feature type '%s'.",
                            setName, producerType)));

    Tuple<SqlQuerySchema, SqlQueryColumn> id =
        mapping
            .getColumnForId()
            .filter(column -> column.first().getRelations().isEmpty())
            .orElseThrow(
                () ->
                    new IllegalArgumentException(
                        String.format(
                            "Filter is invalid. Feature type '%s' has no id property on its main table for result set '%s'.",
                            producerType, setName)));

    String geometryName =
        inResultSet
            .getProducerGeometry()
            .map(property -> String.format("geometry property '%s'", property))
            .orElse("primary geometry");
    Tuple<SqlQuerySchema, SqlQueryColumn> geometry =
        (inResultSet.getProducerGeometry().isPresent()
                ? mapping.getColumnForValue(inResultSet.getProducerGeometry().get())
                : mapping.getColumnForPrimaryGeometry())
            .orElseThrow(
                () ->
                    new IllegalArgumentException(
                        String.format(
                            "Filter is invalid. Feature type '%s' of result set '%s' has no %s.",
                            producerType, setName, geometryName)));

    if (geometry.second().getType() != SchemaBase.Type.GEOMETRY) {
      throw new IllegalArgumentException(
          String.format(
              "Filter is invalid. The %s of result set '%s' is not a geometry.",
              geometryName, setName));
    }
    if (!geometry.first().getRelations().isEmpty()) {
      throw new IllegalArgumentException(
          String.format(
              "Filter is invalid. The %s of result set '%s' is not on the main table of feature type '%s'. The geometry of a spatial result set must be on the main table.",
              geometryName, setName, producerType));
    }

    String alias = AliasGenerator.getAliases(mapping.getMainTable()).get(0);

    return new ResultSetGeometrySource(
        mapping,
        mapping.getMainTable().getName(),
        alias,
        alias + "." + id.second().getName(),
        alias + "." + geometry.second().getName());
  }
}
