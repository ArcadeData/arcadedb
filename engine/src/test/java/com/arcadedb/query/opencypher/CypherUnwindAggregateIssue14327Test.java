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
 * Issue #14327: an aggregate in the expression of an {@code UNWIND} was accepted and evaluated once per row, as if each row were
 * alone, so {@code UNWIND collect(n.id) AS m} lost every row without an error. Neo4j 5.26.34 refuses every shape below at compile
 * time; the aggregate belongs in a {@code WITH} before the {@code UNWIND}.
 */
class CypherUnwindAggregateIssue14327Test extends TestHelper {
  /** Expressions holding an aggregate, each of which an UNWIND must refuse, bare and inside a list literal. */
  private static final String[] AGGREGATES = { //
      "count(*)", "collect(n)", "collect(n.id)", "sum(n.id)", "[count(*)]", "[count(*)][0]", "CASE WHEN count(*) > 0 THEN 1 END", "count(*) + 1",
      "abs(count(*))", "size(collect(n))", "count(DISTINCT n)", "max(n.id) + 1", "{k: count(*)}.k", "count(*) > 0", "toString(count(*))",
      "[x IN collect(n.id) | x]" };

  @Override
  protected void beginTest() {
    database.transaction(() -> database.command("opencypher", "CREATE (:P {id: 1}), (:P {id: 2}), (:P {id: 3})"));
  }

  @Test
  void anAggregateInTheExpressionOfAnUnwindIsRefused() {
    final List<String> notRefused = new ArrayList<>();
    for (final String aggregate : AGGREGATES) {
      collectNotRefused("MATCH (n:P) UNWIND " + aggregate + " AS x RETURN x", notRefused);
      collectNotRefused("MATCH (n:P) UNWIND [" + aggregate + "] AS x RETURN x", notRefused);
    }
    assertThat(notRefused).as("statements that were not refused with InvalidAggregation").isEmpty();
  }

  @Test
  void anAggregateInAnUnwindOfASubqueryBodyIsRefused() {
    assertRefused("MATCH (n:P) CALL (n) { UNWIND collect(n.id) AS x RETURN x } RETURN x");
    assertRefused("MATCH (n:P) RETURN COLLECT { UNWIND [count(*)] AS x RETURN x } AS xs");
    assertRefused("MATCH (n:P) WITH n.id AS i UNWIND collect(i) AS x RETURN x");
    assertRefused("MATCH (n:P) RETURN n.id AS i UNION MATCH (m:P) UNWIND collect(m.id) AS i RETURN i");
  }

  @Test
  void theAggregateComputedByAWithBeforeTheUnwindIsAccepted() {
    assertThat(column("MATCH (n:P) WITH collect(n.id) AS ids UNWIND ids AS m RETURN m AS v ORDER BY v")).containsExactly(1, 2, 3);
    assertThat(column("MATCH (n:P) WITH count(*) AS c UNWIND range(1, c) AS m RETURN m AS v ORDER BY v")).containsExactly(1L, 2L, 3L);
  }

  @Test
  void anUnwindWithoutAnAggregateInItsExpressionIsStillAccepted() {
    assertThat(column("MATCH (n:P) UNWIND [x IN [1, 2] | x * n.id] AS v RETURN v ORDER BY v")).containsExactly(1L, 2L, 2L, 3L, 4L, 6L);
    assertThat(column("UNWIND [1, 2, 3] AS x RETURN count(*) AS v")).containsExactly(3L);
    assertThat(column("MATCH (n:P) UNWIND COLLECT { MATCH (m:P) RETURN m.id } AS v RETURN v ORDER BY v")).hasSize(9);
    assertThat(column("MATCH (n:P) UNWIND range(1, COUNT { MATCH (m:P) RETURN m }) AS v RETURN v ORDER BY v")).hasSize(9);
  }

  private void collectNotRefused(final String query, final List<String> notRefused) {
    try {
      database.query("opencypher", query).close();
      notRefused.add(query);
    } catch (final CommandParsingException e) {
      if (!e.getMessage().contains("InvalidAggregation"))
        notRefused.add(query + "  ->  " + e.getMessage());
    }
  }

  private void assertRefused(final String query) {
    try {
      database.query("opencypher", query).close();
      Assertions.fail("not refused: " + query);
    } catch (final CommandParsingException e) {
      assertThat(e.getMessage()).contains("InvalidAggregation");
    }
  }

  private List<Object> column(final String query) {
    final List<Object> values = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query)) {
      while (rs.hasNext())
        values.add(rs.next().getProperty("v"));
    }
    return values;
  }
}
