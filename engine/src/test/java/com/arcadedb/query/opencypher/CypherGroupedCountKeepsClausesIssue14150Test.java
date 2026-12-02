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
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression tests for #14150: the grouped one-hop count shortcut ({@code MATCH (a)-[:T]->(b) RETURN a.k, count(*)}) replaced
 * the whole step chain, so a SET, REMOVE, CREATE, MERGE, FOREACH or CALL between the MATCH and the RETURN was never run, and a
 * CALL that changed the number of rows did not change the count. The answers are those of Neo4j 5.26.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CypherGroupedCountKeepsClausesIssue14150Test extends TestHelper {

  @Override
  protected void beginTest() {
    database.getSchema().createVertexType("P");
    database.getSchema().createVertexType("Z");
    database.getSchema().createVertexType("H");
    database.getSchema().createVertexType("L");
    database.getSchema().createEdgeType("KNOWS");
    database.getSchema().createEdgeType("HAS");
    database.transaction(() -> database.command("opencypher",
        "CREATE (a:P {id: 1, v: 0}), (b:P {id: 2, v: 0}), (c:P {id: 3, v: 0}), (a)-[:KNOWS]->(b), (b)-[:KNOWS]->(c), (c)-[:KNOWS]->(a)"));
  }

  private List<Result> rows(final String query) {
    final List<Result> rows = new ArrayList<>();
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", query)) {
        while (rs.hasNext())
          rows.add(rs.next());
      }
    });
    return rows;
  }

  private long count(final String query) {
    final List<Result> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query)) {
      while (rs.hasNext())
        rows.add(rs.next());
    }
    return ((Number) rows.getFirst().getProperty("c")).longValue();
  }

  private void assertEveryNodeCountedOnce(final List<Result> rows, final long expected) {
    assertThat(rows).hasSize(3);
    for (final Result row : rows)
      assertThat(((Number) row.getProperty("c")).longValue()).isEqualTo(expected);
  }

  @Test
  void plainGroupedCountStillUsesTheShortcut() {
    final String query = "MATCH (n:P)-[:KNOWS]->(m) RETURN n.id AS i, count(*) AS c";
    try (final ResultSet plan = database.query("opencypher", "EXPLAIN " + query)) {
      assertThat(plan.getExecutionPlan().get().prettyPrint(0, 2)).contains("COUNT EDGES RETURN");
    }
    assertEveryNodeCountedOnce(rows(query), 1L);
  }

  @Test
  void setIsApplied() {
    assertEveryNodeCountedOnce(rows("MATCH (n:P)-[:KNOWS]->(m) SET n.v = 5 RETURN n.id AS i, count(*) AS c"), 1L);
    assertThat(count("MATCH (n:P) WHERE n.v = 5 RETURN count(*) AS c")).isEqualTo(3L);
  }

  @Test
  void setIsAppliedWhenTheTargetIsCounted() {
    assertEveryNodeCountedOnce(rows("MATCH (n:P)-[:KNOWS]->(m) SET n.v = 5 RETURN n.id AS i, count(m) AS c"), 1L);
    assertThat(count("MATCH (n:P) WHERE n.v = 5 RETURN count(*) AS c")).isEqualTo(3L);
  }

  @Test
  void removeIsApplied() {
    assertEveryNodeCountedOnce(rows("MATCH (n:P)-[:KNOWS]->(m) REMOVE n.v RETURN n.id AS i, count(*) AS c"), 1L);
    assertThat(count("MATCH (n:P) WHERE n.v IS NULL RETURN count(*) AS c")).isEqualTo(3L);
  }

  @Test
  void labelWriteIsApplied() {
    assertEveryNodeCountedOnce(rows("MATCH (n:P)-[:KNOWS]->(m) SET n:X RETURN n.id AS i, count(*) AS c"), 1L);
    assertThat(count("MATCH (n:X) RETURN count(*) AS c")).isEqualTo(3L);
  }

  @Test
  void createIsApplied() {
    assertEveryNodeCountedOnce(rows("MATCH (n:P)-[:KNOWS]->(m) CREATE (:Z) RETURN n.id AS i, count(*) AS c"), 1L);
    assertThat(count("MATCH (z:Z) RETURN count(*) AS c")).isEqualTo(3L);
  }

  @Test
  void mergeIsApplied() {
    assertEveryNodeCountedOnce(rows("MATCH (n:P)-[:KNOWS]->(m) MERGE (:Z {k: 1}) RETURN n.id AS i, count(*) AS c"), 1L);
    assertThat(count("MATCH (z:Z) RETURN count(*) AS c")).isEqualTo(1L);
  }

  @Test
  void foreachIsApplied() {
    assertEveryNodeCountedOnce(
        rows("MATCH (n:P)-[:KNOWS]->(m) FOREACH (x IN [1] | CREATE (:Z)) RETURN n.id AS i, count(*) AS c"), 1L);
    assertThat(count("MATCH (z:Z) RETURN count(*) AS c")).isEqualTo(3L);
  }

  @Test
  void detachDeleteIsApplied() {
    // a hub with three leaves: the leaves are deleted by the clause between the MATCH and the RETURN, and the hub is still counted per leaf
    database.transaction(
        () -> database.command("opencypher", "CREATE (h:H {id: 1}), (h)-[:HAS]->(:L), (h)-[:HAS]->(:L), (h)-[:HAS]->(:L)"));

    final List<Result> rows = rows("MATCH (h:H)-[:HAS]->(l) DETACH DELETE l RETURN h.id AS i, count(*) AS c");
    assertThat(rows).hasSize(1);
    assertThat(((Number) rows.getFirst().getProperty("c")).longValue()).isEqualTo(3L);
    assertThat(count("MATCH (l:L) RETURN count(l) AS c")).isEqualTo(0L);
  }

  @Test
  void reversedPatternKeepsTheClause() {
    // the anchor is the target of the relationship here (the source has no variable): the shortcut counts the other side, and
    // declines for the clause all the same
    try (final ResultSet plan = database.query("opencypher", "EXPLAIN MATCH (:P)<-[:KNOWS]-(n:P) RETURN n.id AS i, count(*) AS c")) {
      assertThat(plan.getExecutionPlan().get().prettyPrint(0, 2)).contains("COUNT EDGES RETURN");
    }
    assertEveryNodeCountedOnce(rows("MATCH (:P)<-[:KNOWS]-(n:P) SET n.v = 5 RETURN n.id AS i, count(*) AS c"), 1L);
    assertThat(count("MATCH (n:P) WHERE n.v = 5 RETURN count(*) AS c")).isEqualTo(3L);
  }

  @Test
  void writingSubqueryIsApplied() {
    assertEveryNodeCountedOnce(rows("MATCH (n:P)-[:KNOWS]->(m) CALL (n) { SET n.v = 7 } RETURN n.id AS i, count(*) AS c"), 1L);
    assertThat(count("MATCH (n:P) WHERE n.v = 7 RETURN count(*) AS c")).isEqualTo(3L);
  }

  @Test
  void subqueryMultiplyingRowsMultipliesTheCount() {
    assertEveryNodeCountedOnce(
        rows("MATCH (n:P)-[:KNOWS]->(m) CALL { UNWIND [1, 2] AS x RETURN x } RETURN n.id AS i, count(*) AS c"), 2L);
    assertEveryNodeCountedOnce(
        rows("MATCH (n:P)-[:KNOWS]->(m) CALL { UNWIND [1, 2] AS x RETURN x } RETURN n.id AS i, count(m) AS c"), 2L);
  }

  @Test
  void subqueryAnsweringNoRowDropsTheRows() {
    assertThat(rows("MATCH (n:P)-[:KNOWS]->(m) CALL (n) { WITH n WHERE false RETURN 1 AS x } RETURN n.id AS i, count(*) AS c"))
        .isEmpty();
  }
}
