/*
 * Copyright © 2021-present Arcade Data Ltd (info@arcadedata.com)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 * SPDX-FileCopyrightText: 2021-present Arcade Data Ltd (info@arcadedata.com)
 * SPDX-License-Identifier: Apache-2.0
 */
package com.arcadedb.query.opencypher;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14319: a {@code WHERE} refused {@code count(n) > 0} but let an aggregate through one operand deeper - inside a list literal
 * or index, a slice, a {@code CASE}, a map, a comprehension, {@code reduce}, {@code any}, a pattern comprehension, or as an element of
 * the right-hand list of {@code IN} - and evaluated it once per row. Neo4j 5.26.34 refuses every shape below, in the {@code WHERE} of
 * {@code MATCH}, {@code WITH}, {@code OPTIONAL MATCH} and {@code CALL ... YIELD}, with "Invalid use of aggregating function".
 */
class CypherAggregateInWhereOperandIssue14319Test extends TestHelper {
  /** Operands holding an aggregate of {@code %s}; the aggregate is where the statement is invalid. */
  private static final String[] OPERANDS = { //
      "[count(%s)][0]", "[1, count(%s)][1]", "[1, count(%s)][1..][0]", "CASE WHEN count(%s) > 0 THEN 1 ELSE 0 END",
      "CASE WHEN true THEN count(%s) END", "{k: count(%s)}.k", "size([y IN [1] WHERE count(%s) > 0])", "[y IN [1] | count(%s)][0]",
      "reduce(s = 0, y IN [1] | s + count(%s))", "size([count(%s)])", "count(%s)", "abs(count(%s))", "-count(%s)",
      "toString(count(%s)) + 'x'", "coalesce(count(%s), 0)", "size(collect(%s))" };

  /** The predicates the operand sits in; {@code %s} is the operand. */
  private static final String[] PREDICATES = { "%s > 0", "%s IS NULL", "%s IN [1]", "1 IN [%s]", "%s = 1 AND true", "NOT (%s = 1)" };

  @Override
  protected void beginTest() {
    database.transaction(() -> database.command("opencypher", "CREATE (:P {id: 1})-[:R]->(:P {id: 2}), (:P {id: 3})"));
  }

  @Test
  void anAggregateInAnOperandOfAMatchWhereIsRefused() {
    assertEveryShapeRefused("MATCH (n:P) WHERE %s RETURN n", "n");
  }

  @Test
  void anAggregateInAnOperandOfAWithWhereIsRefused() {
    assertEveryShapeRefused("MATCH (n:P) WITH n WHERE %s RETURN n", "n");
  }

  @Test
  void anAggregateInAnOperandOfAnOptionalMatchWhereIsRefused() {
    assertEveryShapeRefused("MATCH (n:P) OPTIONAL MATCH (n)-[:R]->(m) WHERE %s RETURN n", "n");
  }

  @Test
  void anAggregateInAnOperandOfAYieldWhereIsRefused() {
    assertEveryShapeRefused("CALL db.labels() YIELD label WHERE %s RETURN label", "label");
  }

  @Test
  void anAggregateInAPatternComprehensionOfAWhereIsRefused() {
    for (final String predicate : PREDICATES)
      assertRefused("MATCH (n:P) WHERE " + predicate.formatted("size([(n)-->(m) | count(m)])") + " RETURN n");
  }

  @Test
  void aWhereWithoutAnAggregateInItsOperandsIsStillAccepted() {
    assertThat(ids("MATCH (n:P) WHERE [n.id][0] > 1 RETURN n.id AS id ORDER BY id")).containsExactly(2, 3);
    assertThat(ids("MATCH (n:P) WHERE 1 IN [n.id, 2] RETURN n.id AS id ORDER BY id")).containsExactly(1);
    assertThat(ids("MATCH (n:P) WHERE CASE WHEN n.id > 1 THEN true ELSE false END RETURN n.id AS id ORDER BY id")).containsExactly(2, 3);
    assertThat(ids("MATCH (n:P) WHERE size([(n)-->(m) | m]) > 0 RETURN n.id AS id ORDER BY id")).containsExactly(1);
    assertThat(ids("MATCH (n:P) WHERE all(x IN [1, 2] WHERE x < n.id + 5) RETURN n.id AS id ORDER BY id")).containsExactly(1, 2, 3);
    assertThat(ids("MATCH (n:P) WHERE reduce(s = 0, x IN [1, 2] | s + x) = n.id RETURN n.id AS id ORDER BY id")).containsExactly(3);
  }

  @Test
  void anAggregateInsideASubqueryExpressionOfAWhereIsAccepted() {
    assertThat(ids("MATCH (n:P) WHERE EXISTS { MATCH (m:P) RETURN count(m) AS c } RETURN n.id AS id ORDER BY id")).containsExactly(1, 2, 3);
    assertThat(ids("MATCH (n:P) WHERE COUNT { MATCH (m:P) RETURN m } = 3 RETURN n.id AS id ORDER BY id")).containsExactly(1, 2, 3);
  }

  private void assertEveryShapeRefused(final String template, final String variable) {
    final List<String> notRefused = new ArrayList<>();
    for (final String operand : OPERANDS)
      for (final String predicate : PREDICATES) {
        final String query = template.formatted(predicate.formatted(operand.formatted(variable)));
        try {
          database.query("opencypher", query).close();
          notRefused.add(query);
        } catch (final CommandParsingException e) {
          if (!e.getMessage().contains("InvalidAggregation"))
            notRefused.add(query + "  ->  " + e.getMessage());
        }
      }
    assertThat(notRefused).as("statements that were not refused with InvalidAggregation").isEmpty();
  }

  private void assertRefused(final String query) {
    try {
      database.query("opencypher", query).close();
      Assertions.fail("not refused: " + query);
    } catch (final CommandParsingException e) {
      assertThat(e.getMessage()).contains("InvalidAggregation");
    }
  }

  private List<Object> ids(final String query) {
    final List<Object> values = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query)) {
      while (rs.hasNext())
        values.add(rs.next().getProperty("id"));
    }
    return values;
  }
}
