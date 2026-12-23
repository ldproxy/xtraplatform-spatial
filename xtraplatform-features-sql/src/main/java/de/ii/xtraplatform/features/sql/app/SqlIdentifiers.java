/*
 * Copyright 2026 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.features.sql.app;

import java.util.regex.Pattern;

/**
 * Names in a filter may come from a request and become part of the SQL, so only names that cannot
 * be anything but an identifier are accepted.
 */
final class SqlIdentifiers {

  // a leading dollar sign would open a dollar-quoted string in PostgreSQL and DuckDB
  private static final String NAME = "[\\p{L}_][\\p{L}\\p{M}\\p{N}_$]*";
  // the colon is part of an identifier in CQL2, but two colons are a type cast in PostgreSQL
  private static final Pattern COLUMN_NAME = Pattern.compile(NAME + "(:" + NAME + ")*");
  private static final Pattern FUNCTION_NAME = Pattern.compile(NAME + "(\\." + NAME + ")*");

  private SqlIdentifiers() {}

  /** The column for a property that is not in the mapping. */
  static String toColumnName(String propertyName) {
    String column = propertyName.substring(propertyName.lastIndexOf('.') + 1);
    if (!COLUMN_NAME.matcher(column).matches()) {
      throw new IllegalArgumentException(
          String.format("Filter is invalid. Unknown property: %s", propertyName));
    }
    return column;
  }

  /** A function that is not a custom function is passed on to the database. */
  static void checkFunctionName(String functionName) {
    if (!FUNCTION_NAME.matcher(functionName).matches()) {
      throw new IllegalArgumentException(
          String.format("Filter is invalid. Unknown function: %s", functionName));
    }
  }
}
