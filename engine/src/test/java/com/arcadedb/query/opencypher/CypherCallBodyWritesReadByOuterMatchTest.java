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

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A {@code CALL { ... }} subquery whose body creates what the MATCH in front of it reads, or relabels what that MATCH scans,
 * runs after the MATCH has produced every row, as a Cypher clause runs for all its rows before the next one starts (Neo4j 5.26
 * answers 1500 rows for 1500 :A nodes). Streamed, the scan went on to find the nodes and relationships the body had
 * written for the rows before: {@code MATCH (n:A) CALL { WITH n CREATE (:A {p: n.p + 1}) }} answered 1780 rows and left 3980
 * nodes where 1100 :A nodes held 1100 rows and 2200 nodes in all (the scan reads the nodes of a page that is filled by the
 * body's creations, which is what a label does once an earlier load of it has been deleted). A FOREACH, a MERGE and a CREATE of the same statement got
 * that barrier already; the subquery body was weighed for the properties it writes and the entities it deletes, not for the
 * nodes and relationships it adds.
 */
class CypherCallBodyWritesReadByOuterMatchTest extends TestHelper {

  private static final int SIZE = 1500;

  @Test
  void aBodyThatCreatesTheScannedLabelDoesNotFeedTheScan() {
    seedLabelA();
    assertThat(rows("MATCH (n:A) CALL { WITH n CREATE (:A {p: n.p + 10000}) } RETURN n.p AS p")).isEqualTo(SIZE);
    assertThat(count("MATCH (n:A) RETURN count(n) AS c")).as("one copy per original node").isEqualTo(2L * SIZE);
  }

  @Test
  void aBodyThatCreatesTheScannedLabelWithAReturnDoesNotFeedTheScan() {
    seedLabelA();
    assertThat(rows("MATCH (n:A) CALL { WITH n CREATE (m:A {p: n.p + 10000}) RETURN m } RETURN n.p AS p")).isEqualTo(SIZE);
    assertThat(count("MATCH (n:A) RETURN count(n) AS c")).isEqualTo(2L * SIZE);
  }

  @Test
  void aBodyThatMergesTheScannedLabelDoesNotFeedTheScan() {
    seedLabelA();
    assertThat(rows("MATCH (n:A) CALL { WITH n MERGE (:A {p: n.p + 10000}) } RETURN n.p AS p")).isEqualTo(SIZE);
    assertThat(count("MATCH (n:A) RETURN count(n) AS c")).isEqualTo(2L * SIZE);
  }

  @Test
  void aBodyThatCreatesThroughTheScopeClauseDoesNotFeedTheScan() {
    seedLabelA();
    assertThat(rows("MATCH (n:A) CALL (n) { CREATE (:A {p: n.p + 10000}) } RETURN n.p AS p")).isEqualTo(SIZE);
    assertThat(count("MATCH (n:A) RETURN count(n) AS c")).isEqualTo(2L * SIZE);
  }

  @Test
  void aBodyThatCreatesInANestedSubqueryOrAUnionBranchDoesNotFeedTheScan() {
    seedLabelA();
    assertThat(rows("MATCH (n:A) CALL { WITH n CALL { WITH n CREATE (:A {p: n.p + 10000}) } RETURN 1 AS x } RETURN n.p AS p"))
        .isEqualTo(SIZE);
    assertThat(count("MATCH (n:A) RETURN count(n) AS c")).as("a nested subquery").isEqualTo(2L * SIZE);
    clear();
    seedLabelA();
    assertThat(rows("MATCH (n:A) CALL { WITH n CREATE (:A {p: n.p + 10000}) RETURN 1 AS x UNION ALL WITH n RETURN 2 AS x } RETURN n.p AS p"))
        .isEqualTo(2L * SIZE);
    assertThat(count("MATCH (n:A) RETURN count(n) AS c")).as("a UNION branch").isEqualTo(2L * SIZE);
  }

  @Test
  void aBodyThatCreatesTheTypeOfTheScannedRelationshipDoesNotFeedTheScan() {
    // an unlabelled pattern: the relationships the body creates are of the type the walk reads
    database.command("opencypher", "UNWIND range(1, " + 250 + ") AS i CREATE (:A {p: i})-[:R]->(:B {p: i})").close();
    assertThat(rows("MATCH (a)-[r:R]->(b) CALL { WITH a, b CREATE (b)-[:R]->(a) } RETURN count(*) AS c")).isEqualTo(1L);
    assertThat(count("MATCH (a)-[r:R]->(b) RETURN count(r) AS c")).as("one reverse relationship per original one").isEqualTo(500L);
    try (final ResultSet rs = database.command("opencypher",
        "MATCH (a)-[r:R]->(b) CALL { WITH a, b CREATE (b)-[:R]->(a) } RETURN count(*) AS c")) {
      assertThat(((Number) rs.next().getProperty("c")).longValue()).as("the second run reads the 500 of the first one").isEqualTo(500L);
    }
  }

  @Test
  void aBodyThatAddsALabelToTheScannedNodesDoesNotMakeTheScanRepeatThem() {
    seedLabelA();
    assertThat(count("MATCH (n:A) CALL { WITH n SET n:C } RETURN count(*) AS c")).isEqualTo((long) SIZE);
    assertThat(count("MATCH (n:C) RETURN count(n) AS c")).isEqualTo((long) SIZE);
  }

  @Test
  void aNameAWithInsideTheBodyDropsIsANewVariableWhenItIsCreatedAgain() {
    seedLabelA();
    database.command("opencypher", "CREATE (:B {p: 1})").close();
    // n is dropped by WITH a, so CREATE (n:A) creates a node on every row instead of referring to the one MATCH (n:B) bound
    assertThat(rows("MATCH (a:A) CALL { WITH a MATCH (n:B) WITH a CREATE (n:A {p: a.p}) } RETURN a.p AS p")).isEqualTo(SIZE);
    assertThat(count("MATCH (n:A) RETURN count(n) AS c")).as("one copy per original node").isEqualTo(2L * SIZE);
  }

  @Test
  void anIsolatedCreationIsNotFedToAWalkThatOnlyMeetsNodesAtTheEndOfAnEdge() {
    // the end of the walk is reached through an edge, so a node created with no edge is not met by it
    assertThat(explain("MATCH p=(n:N)-[*1..3]->() CALL (n) { CREATE (:X) RETURN 1 AS x } RETURN count(*) AS c")).doesNotContain("EAGER");
    assertThat(explain("MATCH (a:N)-[r]->(b) CALL (a) { CREATE (:X) RETURN 1 AS x } RETURN count(*) AS c")).doesNotContain("EAGER");
    // a node of the pattern that no label names and that starts it is scanned, and finds it
    assertThat(explain("MATCH (n) CALL (n) { CREATE (:X) RETURN 1 AS x } RETURN count(*) AS c")).contains("EAGER");
    // one created with an edge can be met by the walk
    assertThat(explain("MATCH p=(n:N)-[*1..3]->() CALL (n) { CREATE (n)-[:R]->(:X) RETURN 1 AS x } RETURN count(*) AS c")).contains("EAGER");
  }

  private String explain(final String cypher) {
    try (final ResultSet plan = database.command("opencypher", "EXPLAIN " + cypher)) {
      return plan.next().getProperty("executionPlanAsString");
    }
  }

  @Test
  void aBodyThatCreatesAnotherLabelStillStreams() {
    seedLabelA();
    assertThat(rows("MATCH (n:A) CALL { WITH n CREATE (:B {p: n.p}) } RETURN n.p AS p")).isEqualTo(SIZE);
    assertThat(count("MATCH (n:B) RETURN count(n) AS c")).isEqualTo((long) SIZE);
  }

  /**
   * The scan only meets the nodes a body writes when they land in a page it has not read yet: the nodes of an earlier, larger
   * load were deleted, so the creations of the body reuse the pages ahead of the scan.
   */
  private void seedLabelA() {
    database.command("opencypher", "UNWIND range(1, 9000) AS i CREATE (:A {p: i})").close();
    clear();
    database.command("opencypher", "UNWIND range(1, " + SIZE + ") AS i CREATE (:A {p: i})").close();
  }

  private long rows(final String cypher) {
    long count = 0;
    try (final ResultSet rs = database.command("opencypher", cypher)) {
      while (rs.hasNext()) {
        rs.next();
        ++count;
      }
    }
    return count;
  }

  private long count(final String cypher) {
    try (final ResultSet rs = database.command("opencypher", cypher)) {
      return ((Number) rs.next().getProperty("c")).longValue();
    }
  }

  private void clear() {
    database.command("opencypher", "MATCH (n) DETACH DELETE n").close();
  }
}
