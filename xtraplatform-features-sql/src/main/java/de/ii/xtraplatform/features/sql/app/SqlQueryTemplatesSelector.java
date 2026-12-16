/*
 * Copyright 2026 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.features.sql.app;

import de.ii.xtraplatform.features.domain.DecoderFactory;
import de.ii.xtraplatform.features.domain.FeatureSchema;
import de.ii.xtraplatform.features.domain.SchemaBase.Role;
import de.ii.xtraplatform.features.domain.SchemaMapping;
import de.ii.xtraplatform.features.domain.TypeQuery;
import de.ii.xtraplatform.features.domain.transform.WithoutProperties;
import de.ii.xtraplatform.features.sql.domain.ImmutableSqlQuerySchema;
import de.ii.xtraplatform.features.sql.domain.SqlQueryColumn;
import de.ii.xtraplatform.features.sql.domain.SqlQueryColumn.Operation;
import de.ii.xtraplatform.features.sql.domain.SqlQueryMapping;
import de.ii.xtraplatform.features.sql.domain.SqlQuerySchema;
import java.util.ArrayDeque;
import java.util.Collection;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import java.util.stream.IntStream;

/**
 * Selects the query templates for a query. If the query selects only some of the properties of the
 * feature type, the value queries only read the columns and joined tables of these properties.
 *
 * <p>A column is only left out, if it is mapped to a property and that property is not selected.
 * The decoder would discard its values, so the features are the same with and without the column.
 * Filters and sort keys do not depend on the columns that are read.
 */
public class SqlQueryTemplatesSelector {

  private final Map<String, List<SqlQueryMapping>> queryMappings;
  private final Map<String, List<SqlQueryTemplates>> allQueryTemplates;
  private final SqlQueryTemplatesDeriver queryTemplatesDeriver;
  private final Function<String, SchemaMapping> schemaMappingProvider;
  private final Map<String, DecoderFactory> subDecoderFactories;
  private final Map<String, SchemaMapping> schemaMappings;

  /**
   * @param queryMappings the mappings per feature type
   * @param allQueryTemplates the templates that read all properties per feature type, in the order
   *     of the mappings
   * @param queryTemplatesDeriver derives the templates for a selection
   * @param schemaMappingProvider provides the mapping of the source paths to all returnable
   *     properties of a feature type
   * @param subDecoderFactories the decoders for the values of connected columns
   */
  public SqlQueryTemplatesSelector(
      Map<String, List<SqlQueryMapping>> queryMappings,
      Map<String, List<SqlQueryTemplates>> allQueryTemplates,
      SqlQueryTemplatesDeriver queryTemplatesDeriver,
      Function<String, SchemaMapping> schemaMappingProvider,
      Map<String, DecoderFactory> subDecoderFactories) {
    this.queryMappings = queryMappings;
    this.allQueryTemplates = allQueryTemplates;
    this.queryTemplatesDeriver = queryTemplatesDeriver;
    this.schemaMappingProvider = schemaMappingProvider;
    this.subDecoderFactories = subDecoderFactories;
    this.schemaMappings = new ConcurrentHashMap<>();
  }

  /**
   * @param query the query with the selected properties
   * @return the templates for the main tables of the feature type
   */
  public List<SqlQueryTemplates> select(TypeQuery query) {
    List<SqlQueryTemplates> queryTemplates = allQueryTemplates.get(query.getType());

    if (selectsAllProperties(query)) {
      return queryTemplates;
    }

    SchemaMapping schemaMapping =
        schemaMappings.computeIfAbsent(query.getType(), schemaMappingProvider);
    FeatureSchema selectedSchema =
        schemaMapping
            .getTargetSchema()
            .accept(new WithoutProperties(query.getFields(), query.skipGeometry()));
    Set<List<String>> allPaths = schemaMapping.getSchemasBySourcePath().keySet();
    Set<List<String>> selectedPaths = schemaMapping.getSourcePaths(selectedSchema);
    List<SqlQueryMapping> mappings = queryMappings.get(query.getType());

    return IntStream.range(0, queryTemplates.size())
        .mapToObj(
            i -> {
              List<SqlQuerySchema> allTables = queryTemplates.get(i).getMapping().getTables();
              List<SqlQuerySchema> tables = selectTables(allTables, allPaths, selectedPaths);

              return tables.equals(allTables)
                  ? queryTemplates.get(i)
                  : queryTemplatesDeriver.derive(mappings.get(i), tables);
            })
        .toList();
  }

  private static boolean selectsAllProperties(TypeQuery query) {
    return !query.skipGeometry()
        && (query.getFields().isEmpty() || query.getFields().contains("*"));
  }

  private List<SqlQuerySchema> selectTables(
      List<SqlQuerySchema> tables, Set<List<String>> allPaths, Set<List<String>> selectedPaths) {
    Deque<SqlQuerySchema> selected = new ArrayDeque<>();

    // nested tables follow the table that they are joined to
    for (int i = tables.size() - 1; i >= 0; i--) {
      SqlQuerySchema table = selectColumns(tables.get(i), allPaths, selectedPaths);

      // the rows of the main table are the features, the rows of other tables may be objects; they
      // are needed without any column, too, if the object is selected (a branch of a concatenated
      // array does not need to have the selected property) or if it contains a selected object
      if (i == 0
          || !table.getColumns().isEmpty()
          || selectedPaths.contains(table.getFullPath())
          || selected.stream().anyMatch(other -> isNested(other, table))) {
        selected.addFirst(table);
      }
    }

    return List.copyOf(selected);
  }

  private static boolean isNested(SqlQuerySchema table, SqlQuerySchema parent) {
    return table.getFullPath().size() > parent.getFullPath().size()
        && startsWith(table.getFullPath(), parent.getFullPath());
  }

  private SqlQuerySchema selectColumns(
      SqlQuerySchema table, Set<List<String>> allPaths, Set<List<String>> selectedPaths) {
    List<SqlQueryColumn> columns =
        table.getColumns().stream()
            .filter(
                column ->
                    column.getRole().filter(role -> role == Role.ID).isPresent()
                        || isMapped(table, column, selectedPaths)
                        || !isMapped(table, column, allPaths))
            .toList();

    return columns.size() == table.getColumns().size()
        ? table
        : new ImmutableSqlQuerySchema.Builder().from(table).columns(columns).build();
  }

  // the paths are resolved in the same way as by the decoder
  private boolean isMapped(
      SqlQuerySchema table, SqlQueryColumn column, Collection<List<String>> paths) {
    List<String> columnPath = table.getColumnPath(column);
    Optional<String> connector = column.getOperationParameter(Operation.CONNECTOR);

    if (connector.isEmpty()) {
      return paths.contains(columnPath);
    }

    List<String> connectedPath =
        Optional.ofNullable(subDecoderFactories.get(connector.get()))
            .map(factory -> factory.resolvePath(columnPath))
            .orElse(columnPath);

    // a connected column may contain the values of several properties
    return paths.stream().anyMatch(path -> startsWith(path, connectedPath));
  }

  private static boolean startsWith(List<String> path, List<String> prefix) {
    return path.size() >= prefix.size() && path.subList(0, prefix.size()).equals(prefix);
  }
}
