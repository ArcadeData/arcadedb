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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.exception.HeapLimitExceededException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #16085: the body of a {@code CALL { }} runs once per outer row, and a row an earlier run answered kept the copy of a node
 * from before a later run wrote it. The clause that reads the rows reads what every run wrote, as after the same write outside a
 * {@code CALL}.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class CypherCallBodyWriteVisibleToEveryRowTest extends TestHelper {
  /** The first run writes node 3, the second one node 2, which the row of the first run holds as {@code n}. */
  private static final String TARGETS = "MATCH (n:A {id: 2}), (m:A {id: 4 - k}) ";

  @Override
  protected void beginTest() {
    database.getSchema().createVertexType("A");
    database.getSchema().createEdgeType("R");
    run("CREATE (a:A {id: 1, v: 1}), (b:A {id: 2, v: 2}), (c:A {id: 3, v: 3}), (b)-[:R {w: 1}]->(c)");
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "SET m.v = 7 RETURN n",
      "SET m += {v: 7} RETURN n",
      "FOREACH (_ IN [1] | SET m.v = 7) RETURN n",
      "MERGE (x:A {id: m.id}) ON MATCH SET x.v = 7 RETURN n",
      "CALL (m) { SET m.v = 7 } RETURN n",
      "CALL (n, m) { SET m.v = 7 RETURN n AS inner } RETURN inner AS n" })
  void aRowReadsWhatTheBodyOfALaterRowWrote(final String body) {
    assertThat(rows("UNWIND [1, 2] AS k CALL (k) { " + TARGETS + body + " } RETURN k, n.v AS v", "k", "v"))
        .containsExactly("1|7", "2|7");
  }

  /** The control of the tests above: the same write outside a CALL. */
  @Test
  void theSameWriteOutsideACallAnswersTheSame() {
    assertThat(rows("UNWIND [1, 2] AS k " + TARGETS + "SET m.v = 7 RETURN k, n.v AS v", "k", "v")).containsExactly("1|7", "2|7");
  }

  @Test
  void aPropertyTheBodyOfALaterRowRemovedIsGone() {
    assertThat(rows("UNWIND [1, 2] AS k CALL (k) { " + TARGETS + "REMOVE m.v RETURN n } RETURN k, n.v AS v", "k", "v"))
        .containsExactly("1|null", "2|null");
  }

  @Test
  void aNodeInAListAMapOrAPathIsReadTheSame() {
    assertThat(rows("UNWIND [1, 2] AS k CALL (k) { MATCH p = (n:A {id: 2})-[:R]->(), (m:A {id: 4 - k}) SET m.v = 7 "
        + "RETURN [n] AS l, {n: n} AS o, p } RETURN k, head(l).v AS a, o.n.v AS b, head(nodes(p)).v AS c", "k", "a", "b", "c"))
        .containsExactly("1|7|7|7", "2|7|7|7");
  }

  @Test
  void aRelationshipIsReadTheSame() {
    assertThat(rows("UNWIND [1, 2] AS k CALL (k) { MATCH ()-[r:R]->() FOREACH (_ IN CASE WHEN k = 2 THEN [1] ELSE [] END | SET r.w = 7) "
        + "RETURN r } RETURN k, r.w AS w", "k", "w")).containsExactly("1|7", "2|7");
  }

  @Test
  void anOuterVariableOfAnEarlierRowIsReadTheSame() {
    assertThat(rows("UNWIND [1, 2] AS k MATCH (n:A {id: 2}) CALL (k) { MATCH (m:A {id: 4 - k}) SET m.v = 7 } "
        + "RETURN k, n.v AS v", "k", "v")).containsExactly("1|7", "2|7");
  }

  @Test
  void anImportingWithBodyAndAnOptionalCallAnswerTheSame() {
    assertThat(rows("UNWIND [1, 2] AS k CALL { WITH k " + TARGETS + "SET m.v = 7 RETURN n } RETURN k, n.v AS v", "k", "v"))
        .containsExactly("1|7", "2|7");
    assertThat(rows("UNWIND [1, 2] AS k MATCH (n:A {id: 2}) OPTIONAL CALL (k) { MATCH (m:A {id: 4 - k}) SET m.v = 8 "
        + "WITH m WHERE false RETURN m } RETURN k, n.v AS v, m", "k", "v", "m")).containsExactly("1|8|null", "2|8|null");
  }

  @Test
  void aUnionBodyAnswersTheSame() {
    assertThat(rows("UNWIND [1, 2] AS k CALL (k) { " + TARGETS + "SET m.v = 7 RETURN n UNION ALL MATCH (n:A {id: 2}) RETURN n } "
        + "RETURN k, n.v AS v", "k", "v")).containsExactly("1|7", "1|7", "2|7", "2|7");
  }

  @Test
  void aCallInTheBodyOfAnotherOneAnswersTheSame() {
    assertThat(rows("UNWIND [0] AS z CALL (z) { UNWIND [1, 2] AS k CALL (k) { " + TARGETS + "SET m.v = 7 RETURN n } RETURN k, n } "
        + "RETURN k, n.v AS v", "k", "v")).containsExactly("1|7", "2|7");
  }

  /** The replacement a label write leaves is itself written by a later run. */
  @Test
  void aNodeALaterRowRelabelledAndThenWroteIsReadAsItWasLeft() {
    assertThat(rows("""
        UNWIND [1, 2, 3] AS k
        CALL (k) {
          MATCH (n {id: 2})
          FOREACH (_ IN CASE WHEN k = 2 THEN [1] ELSE [] END | SET n:B)
          FOREACH (_ IN CASE WHEN k = 3 THEN [1] ELSE [] END | SET n.v = 7)
          RETURN n }
        RETURN k, n.v AS v, 'B' IN labels(n) AS b""", "k", "v", "b")).containsExactly("1|7|true", "2|7|true", "3|7|true");
  }

  /** More outer rows than one pull batch: the answer does not depend on where a batch ends. */
  @Test
  void aRowOfAnEarlierPullBatchReadsTheWriteOfALaterOne() {
    final List<String> rows = rows("UNWIND range(1, 250) AS k CALL (k) { MATCH (n:A {id: 2}) SET n.v = k RETURN n } RETURN n.v AS v", "v");
    assertThat(rows).hasSize(250).containsOnly("250");
  }

  /** The property is read by a clause between the CALL and the RETURN. */
  @Test
  void aWithAfterTheCallReadsTheSame() {
    assertThat(rows("UNWIND [1, 2] AS k CALL (k) { " + TARGETS + "SET m.v = 7 RETURN n } WITH k, n.v AS v WHERE v = 7 RETURN k, v", "k",
        "v")).containsExactly("1|7", "2|7");
  }

  /** A value the body projected is a value of its own run, not a record: no later write changes it. */
  @Test
  void aValueTheBodyProjectedKeepsWhatItsRunRead() {
    assertThat(rows("UNWIND [1, 2] AS k CALL (k) { MATCH (n:A {id: 2}) SET n.v = k RETURN n.v AS v } RETURN k, v", "k", "v"))
        .containsExactly("1|1", "2|2");
  }

  @Test
  void theRowsOfOneTransactionBatchReadTheWritesOfThatBatch() {
    final List<String> rows = new ArrayList<>();
    try (final ResultSet resultSet = database.command("opencypher",
        "UNWIND [1, 2] AS k CALL (k) { " + TARGETS + "SET m.v = 7 RETURN n } IN TRANSACTIONS OF 10 ROWS RETURN k, n.v AS v")) {
      flatten(resultSet, rows, "k", "v");
    }
    assertThat(rows).containsExactly("1|7", "2|7");
  }

  /** The rows held until every body has run count against the heap limit of one operation, as those of a SET do. */
  @Test
  void theHeldRowsAreBounded() {
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, 10L);
    assertThatThrownBy(() -> rows("UNWIND range(1, 250) AS k CALL (k) { MATCH (n:A {id: 2}) SET n.v = k RETURN n } "
        + "WITH n.v AS v RETURN count(v) AS c", "c")).isInstanceOf(HeapLimitExceededException.class)
        .hasMessageContaining("CALL subquery read/write barrier");
  }

  /** Nothing after the CALL reads what the body writes, or the body writes no record a row can already hold: no row is held. */
  @ParameterizedTest
  @ValueSource(strings = {
      "CALL (k) { MATCH (n:A {id: 2}) SET n.v = k }",
      "CALL (k) { MATCH (n:A {id: 2}) SET n.v = k RETURN n } WITH k AS c RETURN count(c) AS c",
      "CALL (k) { CREATE (n:A {id: k + 1000}) RETURN n } WITH n.id AS c RETURN count(c) AS c" })
  void aCallWhoseWritesAreNotReadLaterHoldsNoRow(final String call) {
    database.getConfiguration().setValue(GlobalConfiguration.QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP, 10L);
    run("UNWIND range(1, 250) AS k " + call);
  }

  private void run(final String cypher) {
    database.transaction(() -> database.command("opencypher", cypher).close());
  }

  private List<String> rows(final String query, final String... columns) {
    final List<String> rows = new ArrayList<>();
    database.transaction(() -> {
      try (final ResultSet resultSet = database.command("opencypher", query)) {
        flatten(resultSet, rows, columns);
      }
    });
    return rows;
  }

  private static void flatten(final ResultSet resultSet, final List<String> rows, final String... columns) {
    while (resultSet.hasNext()) {
      final Result row = resultSet.next();
      final StringBuilder flattened = new StringBuilder();
      for (final String column : columns) {
        if (!flattened.isEmpty())
          flattened.append('|');
        flattened.append((Object) row.getProperty(column));
      }
      rows.add(flattened.toString());
    }
  }
}
