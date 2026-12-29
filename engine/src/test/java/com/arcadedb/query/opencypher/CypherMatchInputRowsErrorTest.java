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
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * An error raised by the clauses ahead of a MATCH fails the statement, whether or not the MATCH finds anything to pair their rows with
 * (#15850).
 * <pre>
 * T (id, unique index)   1, 2, 3
 * U (id, no index)       1, 2, 3
 * N (id, unique index)   empty
 * M (id, no index)       empty
 * Log                    empty
 * </pre>
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class CypherMatchInputRowsErrorTest extends TestHelper {
  /** The second row fails: the first one is enough for a join to know that its other side is empty. */
  private static final String FAILING_ROWS = "UNWIND [1, 0] AS d WITH 1 / d AS k ";

  @Override
  protected void beginTest() {
    for (final String type : new String[] { "T", "U", "N", "M", "Log" })
      database.command("sql", "CREATE VERTEX TYPE " + type);
    database.command("sql", "CREATE EDGE TYPE R");
    for (final String type : new String[] { "T", "N" }) {
      database.command("sql", "CREATE PROPERTY " + type + ".id LONG");
      database.command("sql", "CREATE INDEX ON " + type + " (id) UNIQUE");
    }
    database.transaction(() -> {
      for (final String type : new String[] { "T", "U" })
        database.command("opencypher", "UNWIND [1, 2, 3] AS i CREATE (:" + type + " {id: i})").close();
    });
  }

  @ParameterizedTest
  @ValueSource(strings = {
      // The type matched has nodes, or none: with an index on the key, without one, and with no key at all
      "MATCH (m:T {id: k})", "MATCH (m:U {id: k})", "MATCH (m:N {id: k})", "MATCH (m:M {id: k})", "MATCH (m:N)", "MATCH (m:M)",
      "MATCH (m:M) WHERE m.id = k", "MATCH (m:M) WHERE m.id > k", "MATCH (m:N) WHERE m.id IN [k, 2]",
      // A relationship, two parts, two runs of MATCH clauses, an OPTIONAL MATCH
      "MATCH (m:T {id: k})-[:R]->(n:N)", "MATCH (m:M {id: k}), (n:T)", "MATCH (m:M {id: k}) WITH m, k MATCH (n:N {id: k})",
      "OPTIONAL MATCH (m:M {id: k})",
      // A WHERE that never holds
      "MATCH (m:T {id: k}) WHERE false", "MATCH (m:M) WHERE false" })
  void anErrorOfTheInputRowsFailsTheStatement(final String match) {
    assertThatThrownBy(() -> column(FAILING_ROWS + match + " RETURN count(*) AS c")).hasStackTraceContaining("/ by zero");
    assertThatThrownBy(() -> column(FAILING_ROWS + match + " RETURN m.id AS c")).hasStackTraceContaining("/ by zero");
  }

  @Test
  void anErrorPastManyInputRowsFailsTheStatement() {
    for (final String match : new String[] { "MATCH (m:N {id: k})", "MATCH (m:M {id: k})", "MATCH (m:M)" })
      assertThatThrownBy(() -> column("UNWIND range(1, 300) AS i WITH 1 / (250 - i) AS k " + match + " RETURN count(*) AS c"))
          .as(match).hasStackTraceContaining("/ by zero");
  }

  @Test
  void aMissingCsvFileFailsTheStatement() {
    for (final String type : new String[] { "T", "N", "M" })
      assertThatThrownBy(() -> column("LOAD CSV WITH HEADERS FROM 'file:///no/such/file.csv' AS row MATCH (m:" + type
          + " {id: toInteger(row.id)}) RETURN count(*) AS c")).as(type).hasStackTraceContaining("file.csv");
  }

  @Test
  void aUnionWhoseReadingBranchFailsWritesNothing() {
    for (final String match : new String[] { "MATCH (m:N {id: k})", "MATCH (m:M {id: k})" }) {
      final String reading = FAILING_ROWS + match + " RETURN count(*) AS c";
      final String writing = "CREATE (:Log {id: 7}) RETURN 1 AS c";
      for (final String union : new String[] { reading + " UNION ALL " + writing, writing + " UNION ALL " + reading }) {
        assertThatThrownBy(() -> database.transaction(() -> column(union))).as(union).hasStackTraceContaining("/ by zero");
        assertThat(database.countType("Log", false)).as(union).isZero();
      }
    }
  }

  @Test
  void inputRowsThatRaiseNoErrorAnswerAsBefore() {
    for (final String type : new String[] { "N", "M" })
      assertThat(column("UNWIND range(1, 300) AS k MATCH (m:" + type + " {id: k}) RETURN count(*) AS c")).containsExactly(0L);
    for (final String type : new String[] { "T", "U" })
      assertThat(column("UNWIND range(1, 300) AS k MATCH (m:" + type + " {id: k}) RETURN count(*) AS c")).containsExactly(3L);
  }

  /** The row that fails is past the one the LIMIT is met on: the statement never gets to it. */
  @Test
  void aLimitMetBeforeTheErrorReadsNoFurther() {
    assertThat(column(FAILING_ROWS + "MATCH (m:T {id: k}) RETURN m.id AS c LIMIT 1")).containsExactly(1L);
  }

  private List<Object> column(final String query) {
    final List<Object> values = new ArrayList<>();
    try (final ResultSet rows = database.command("opencypher", query)) {
      while (rows.hasNext())
        values.add(rows.next().getProperty("c"));
    }
    return values;
  }
}
