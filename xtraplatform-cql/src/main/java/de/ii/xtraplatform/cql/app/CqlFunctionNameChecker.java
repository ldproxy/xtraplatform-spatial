/*
 * Copyright 2026 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.cql.app;

import de.ii.xtraplatform.cql.domain.ArrayLiteral;
import de.ii.xtraplatform.cql.domain.CqlNode;
import de.ii.xtraplatform.cql.domain.CqlVisitorBase;
import de.ii.xtraplatform.cql.domain.Function;
import de.ii.xtraplatform.cql.domain.Property;
import java.util.List;
import java.util.Locale;
import java.util.Set;

class CqlFunctionNameChecker extends CqlVisitorBase<Void> {

  private final Set<String> knownFunctions;

  CqlFunctionNameChecker(Set<String> knownFunctions) {
    super();
    this.knownFunctions = knownFunctions;
  }

  @Override
  public Void visit(Function function, List<Void> children) {
    if (!knownFunctions.contains(function.getName().toUpperCase(Locale.ROOT))) {
      throw new IllegalArgumentException("Unknown function: " + function.getName());
    }
    return null;
  }

  @Override
  public Void visit(ArrayLiteral arrayLiteral, List<Void> children) {
    if (arrayLiteral.getValue() instanceof List<?> elements) {
      elements.stream()
          .filter(CqlNode.class::isInstance)
          .map(CqlNode.class::cast)
          .forEach(element -> element.accept(this));
    }
    return null;
  }

  @Override
  public Void visit(Property property, List<Void> children) {
    property.getNestedFilters().values().forEach(filter -> filter.accept(this));
    return null;
  }
}
