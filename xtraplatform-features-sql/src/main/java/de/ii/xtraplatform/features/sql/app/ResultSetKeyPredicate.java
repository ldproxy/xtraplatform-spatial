/*
 * Copyright 2026 interactive instruments GmbH
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at http://mozilla.org/MPL/2.0/.
 */
package de.ii.xtraplatform.features.sql.app;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

/**
 * Assembles the SQL of a composite-key result-set predicate: a semi-join on several key parts at
 * once. It is encoded as {@code EXISTS} rather than as a plain row-constructor {@code IN} so that
 * the negation is exact: with {@code IN}, a null in any key part would make {@code NOT IN} unknown
 * and drop the feature, although "this key is not a member" is what the filter asks for. The
 * exception are small inlined sets, see {@link #withMemberTuples}.
 *
 * @param keyColumns the key columns of the consuming feature type, qualified with the alias of the
 *     main table, unconverted so that their indexes can be used
 */
record ResultSetKeyPredicate(List<String> keyColumns) {

  static final String ALIAS = "_rsk";

  /**
   * Up to this number of members, an inlined set is encoded as a list of key tuples, which
   * PostgreSQL evaluates with an index on the key columns; the {@code EXISTS} over {@code VALUES}
   * that larger sets keep is evaluated in a sequential scan when it is one branch of an {@code OR}.
   * Beyond a few thousand tuples the list is slower than the scan and eventually exceeds the stack
   * depth of the PostgreSQL parser.
   */
  static final int MEMBER_TUPLES_MAX = 1000;

  private static final String AND = " AND ";

  /**
   * The key columns as a row constructor in the list of member tuples. A member value is converted
   * where the result set holds the key part in a different type. The conditions on the key columns
   * make the predicate false instead of unknown for a feature with a null key part, so that its
   * negation is exact, also inside other logical operators.
   *
   * @param members the members, rendered as SQL literals, none of them null
   * @param casts per key part, the SQL type to convert a member value to
   */
  String withMemberTuples(List<List<String>> members, List<Optional<String>> casts) {
    String tuples =
        members.stream()
            .map(
                member -> {
                  List<String> values = new ArrayList<>();
                  for (int i = 0; i < member.size(); i++) {
                    String literal = member.get(i);
                    values.add(casts.get(i).map(type -> cast(literal, type)).orElse(literal));
                  }
                  return "(" + String.join(", ", values) + ")";
                })
            .collect(Collectors.joining(", "));
    String notNull =
        keyColumns.stream().map(column -> column + " IS NOT NULL").collect(Collectors.joining(AND));

    return String.format("((%s) IN (%s)%s%s)", String.join(", ", keyColumns), tuples, AND, notNull);
  }

  /**
   * The predicate against the members as a {@code VALUES} list.
   *
   * @param members the members, rendered as SQL literals
   * @param valueColumns the names of the value columns, one per key part
   * @param values per key part, the value column of the result set, converted where needed
   */
  String withMemberValues(
      List<List<String>> members, List<String> valueColumns, List<String> values) {
    String rows =
        members.stream()
            .map(member -> "(" + String.join(", ", member) + ")")
            .collect(Collectors.joining(", "));

    return exists(
        String.format("(VALUES %s) %s (%s)", rows, ALIAS, String.join(", ", valueColumns)),
        values,
        "");
  }

  /**
   * The predicate against a table or a CTE that holds the members.
   *
   * @param table the table or the CTE
   * @param values per key part, the value column of the result set, converted where needed
   * @param with a WITH clause the CTE depends on, or an empty string
   */
  String withMemberTable(String table, List<String> values, String with) {
    return exists(String.format("%s %s", table, ALIAS), values, with);
  }

  static String cast(String value, String type) {
    return String.format("CAST(%s AS %s)", value, type);
  }

  private String exists(String fromClause, List<String> values, String with) {
    StringBuilder conditions = new StringBuilder();

    for (int i = 0; i < keyColumns.size(); i++) {
      if (i > 0) {
        conditions.append(AND);
      }
      conditions.append(values.get(i)).append(" = ").append(keyColumns.get(i));
    }

    return String.format("EXISTS (%sSELECT 1 FROM %s WHERE %s)", with, fromClause, conditions);
  }
}
