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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A {@code CALL { ... }} subquery whose body creates what the MATCH in front of it reads, or relabels what that MATCH scans,
 * runs after the MATCH has produced every row, as a Cypher clause runs for all its rows before the next one starts (Neo4j 5.26
 * answers 1500 rows for 1500 :A nodes). Streamed, the scan went on to find the nodes and relationships the body had written for
 * the rows before: {@code MATCH (n:A) CALL { WITH n CREATE (:A {p: n.p + 1}) }} answered 3516 rows and left 5016 nodes where
 * 1500 :A nodes held 1500 rows and 3000 nodes in all (the scan reads the nodes of a page that is filled by the body's
 * creations, which is what a label does once an earlier load of it has been deleted).
 * <p>
 * A FOREACH, a MERGE and a CREATE of the same statement got that barrier already; the subquery body was weighed for the
 * properties it writes and the entities it deletes, not for the nodes and relationships it adds, nor for the labels it writes. A
 * label write rewrites the node under another type, and the scan meets the rewritten node again when that type already exists, so
 * the label cases below create the type first.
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
    database.command("opencypher", "UNWIND range(1, 250) AS i CREATE (:A {p: i})-[:R]->(:B {p: i})").close();
    assertThat(count("MATCH (a)-[r:R]->(b) CALL { WITH a, b CREATE (b)-[:R]->(a) } RETURN count(*) AS c"))
        .as("the relationships the walk reads").isEqualTo(250L);
    assertThat(count("MATCH ()-[r:R]->() RETURN count(r) AS c")).as("one reverse relationship per original one").isEqualTo(500L);
  }

  @Test
  void aBodyThatAddsALabelToTheScannedNodesDoesNotMakeTheScanRepeatThem() {
    seedLabelAWithTheLabelCombinationOf("C");
    assertThat(count("MATCH (n:A) CALL { WITH n SET n:C } RETURN count(*) AS c")).isEqualTo((long) SIZE);
    assertThat(count("MATCH (n:C) RETURN count(n) AS c")).isEqualTo((long) SIZE);
  }

  @Test
  void aBodyThatRemovesTheScannedLabelIsWeighedLikeARemoveOfTheOuterStatement() {
    seedLabelA();
    assertThat(explain("MATCH (n:A) CALL { WITH n REMOVE n:A } RETURN count(*) AS c")).contains("EAGER");
    assertThat(count("MATCH (n:A) CALL { WITH n REMOVE n:A } RETURN count(*) AS c")).isEqualTo((long) SIZE);
    assertThat(count("MATCH (n:A) RETURN count(n) AS c")).isZero();
  }

  /**
   * The pattern of a MERGE does not see that {@code ON MATCH SET n:C} relabels the node of the scan in flight, so the body of a
   * CALL weighs the label actions of its MERGE as a SET, as it could answer 2899 rows, 1501 or 2900 for the 1500 nodes otherwise.
   * The MERGE of the outer statement is weighed the same way (issue #14873, {@code CypherLabelWriteRegressionTest}).
   */
  @ParameterizedTest
  @ValueSource(strings = {//
      "MATCH (n:A) CALL { WITH n MERGE (m:B {k: 1}) ON MATCH SET n:C } RETURN count(*) AS c",
      "MATCH (n:A) CALL { WITH n MERGE (m:B {k: 1}) ON CREATE SET n:C } RETURN count(*) AS c",
      "MATCH (n:A) CALL { WITH n MERGE (n)-[:R]->(:B) ON CREATE SET n:C } RETURN count(*) AS c",
      "MATCH (n:A) CALL (n) { MERGE (m:B {k: 1}) ON MATCH SET n:C } RETURN count(*) AS c",
      "MATCH (n:A) CALL { WITH n FOREACH (x IN [1] | MERGE (m:B {k: 1}) ON MATCH SET n:C) } RETURN count(*) AS c" })
  void aLabelActionOfAMergeInTheBodyDoesNotMakeTheScanRepeatTheNodes(final String statement) {
    seedLabelAWithTheLabelCombinationOf("C");
    assertThat(explain(statement)).contains("EAGER");
    assertThat(count(statement)).isEqualTo((long) SIZE);
    assertThat(count("MATCH (n:A) RETURN count(n) AS c")).isEqualTo((long) SIZE);
  }

  @Test
  void aWithThatProjectsAMapKeepsTheNameOfItsVariable() {
    seedLabelA();
    // WITH a{.p} is the column a, so the backticked name of the CREATE is another variable and the node it creates is new
    assertThat(rows("MATCH (a:A) CALL { WITH a WITH a{.p} CREATE (`a{.p}`:A {p: 10000}) } RETURN a.p AS p")).isEqualTo(SIZE);
    assertThat(count("MATCH (n:A) RETURN count(n) AS c")).as("one node per original node").isEqualTo(2L * SIZE);
  }

  @Test
  void aNameAWithInsideTheBodyDropsIsANewVariableWhenItIsCreatedAgain() {
    seedLabelA();
    database.command("opencypher", "CREATE (:B {p: 1})").close();
    // n is dropped by WITH a, so CREATE (n:A) creates a node on every row instead of referring to the one MATCH (n:B) bound
    assertThat(rows("MATCH (a:A) CALL { WITH a MATCH (n:B) WITH a CREATE (n:A {p: a.p}) } RETURN a.p AS p")).isEqualTo(SIZE);
    assertThat(count("MATCH (n:A) RETURN count(n) AS c")).as("one copy per original node").isEqualTo(2L * SIZE);
  }

  /**
   * The labels of {@code n} are read for a row after a clause aggregated, so the enumeration is closed and what keeps the SET apart
   * from that read is that {@code n} holds another entity on every row. A body that binds {@code n} itself matches every :A node,
   * and its SET is no longer a write of that row's node only.
   */
  @Test
  void aNameTheBodyBindsItselfDoesNotInheritTheRowUniqueExemptionOfTheOuterVariable() {
    seedLabelA();
    final String prefix = "MATCH (n:A) WITH n, count(n) AS c WITH n, labels(n) AS before ";
    assertThat(explain(prefix + "CALL { MATCH (n:A) SET n:C } RETURN before")).as("a variable of the body that shadows n").contains("EAGER");
    assertThat(explain(prefix + "CALL { WITH n MATCH (m:A) SET m:C } RETURN before")).as("another variable").contains("EAGER");
    assertThat(explain(prefix + "CALL (n) { SET n:C } RETURN before")).as("the imported variable of the row").doesNotContain("EAGER");
    assertThat(explain(prefix + "CALL { WITH n SET n:C } RETURN before")).as("imported by its WITH").doesNotContain("EAGER");
    // the pattern of a MERGE binds its names before its actions run, and an imported one is still the node of the row
    assertThat(explain(prefix + "CALL (n) { MERGE (n)-[:R]->(:B) ON CREATE SET n:C } RETURN before")).as("the imported end of a MERGE")
        .doesNotContain("EAGER");
    assertThat(explain(prefix + "CALL { WITH n MERGE (m:A {p: 1500}) ON MATCH SET m:C } RETURN before")).as("a variable of the MERGE")
        .contains("EAGER");
    // an UNWIND or a YIELD cannot declare a name the body already holds: refused as in Neo4j (#13889)
    assertThatThrownBy(() -> explain(prefix + "CALL (n) { MATCH (m:A) UNWIND [m] AS n SET n:C } RETURN before"))
        .as("a name an UNWIND would rebind").hasMessageContaining("VariableAlreadyBound");
    assertThatThrownBy(() -> explain(prefix + "CALL (n) { CALL db.labels() YIELD label AS n SET n:C } RETURN before"))
        .as("a name a YIELD would rebind").hasMessageContaining("VariableAlreadyBound");
    assertThat(explain(prefix + "CALL (n) { CALL db.labels() YIELD * SET n:C } RETURN before")).as("a YIELD * may rebind any name")
        .contains("EAGER");
    assertThat(explain(prefix + "CALL (n) { CALL db.labels() YIELD label SET n:C } RETURN before")).as("a YIELD of another name")
        .doesNotContain("EAGER");
  }

  /**
   * A write procedure writes what the planner cannot name, a label of any node among them, so the labels a clause ahead of it read
   * for the rows (after an aggregation closed the enumeration) are weighed as a label write through an unknown variable would be.
   */
  @Test
  void aWriteProcedureIsWeighedForTheLabelsReadForTheRowsAhead() {
    seedLabelA();
    final String prefix = "MATCH (n:A) WITH n, count(n) AS c WITH n, labels(n) AS before ";
    final String relabel = "apoc.do.when(true, 'MATCH (m:A) SET m:C RETURN 1 AS x', 'RETURN 0 AS x') YIELD value";
    assertThat(explain(prefix + "CALL " + relabel + " RETURN before")).as("a write procedure of the statement").contains("EAGER");
    assertThat(explain(prefix + "CALL { CALL " + relabel + " RETURN value } RETURN before")).as("in the body of a subquery")
        .contains("EAGER");
    assertThat(explain(prefix + "CALL db.labels() YIELD label RETURN before")).as("a procedure that reads").doesNotContain("EAGER");
    assertThat(explain("MATCH (n:A) WITH n, count(n) AS c CALL " + relabel + " RETURN c")).as("no label of a row is read")
        .doesNotContain("EAGER");
  }

  @Test
  void anIsolatedCreationIsNotFedToAWalkThatOnlyMeetsNodesAtTheEndOfAnEdge() {
    // the end of the walk is reached through an edge, so a node created with no edge is not met by it
    assertThat(explain("MATCH p=(n:N)-[*1..3]->() CALL (n) { CREATE (:X) RETURN 1 AS x } RETURN count(*) AS c")).doesNotContain("EAGER");
    assertThat(explain("MATCH (a:N)-[r]->(b) CALL (a) { CREATE (:X) RETURN 1 AS x } RETURN count(*) AS c")).doesNotContain("EAGER");
    // a node of the pattern that no label names and that starts it is scanned, and finds it
    assertThat(explain("MATCH (n) CALL (n) { CREATE (:X) RETURN 1 AS x } RETURN count(*) AS c")).contains("EAGER");
    // so does the first node of a pattern whose end is labelled: the optimizer may start the pattern from either end
    assertThat(explain("MATCH (a)-[r]->(b:N) CALL (b) { CREATE (:X) RETURN 1 AS x } RETURN count(*) AS c")).contains("EAGER");
    // one created with an edge can be met by the walk
    assertThat(explain("MATCH p=(n:N)-[*1..3]->() CALL (n) { CREATE (n)-[:R]->(:X) RETURN 1 AS x } RETURN count(*) AS c")).contains("EAGER");
  }

  @Test
  void aBodyThatCreatesAnotherLabelStillStreams() {
    seedLabelA();
    assertThat(explain("MATCH (n:A) CALL { WITH n CREATE (:B {p: n.p}) } RETURN n.p AS p")).doesNotContain("EAGER");
    assertThat(rows("MATCH (n:A) CALL { WITH n CREATE (:B {p: n.p}) } RETURN n.p AS p")).isEqualTo(SIZE);
    assertThat(count("MATCH (n:B) RETURN count(n) AS c")).isEqualTo((long) SIZE);
  }

  @Test
  void aBodyThatOnlyReferencesTheBoundNodesStillStreams() {
    seedLabelA();
    // the node n of the body is the one of the row: the body adds a relationship of another type and a node of another label
    assertThat(explain("MATCH (n:A) CALL { WITH n CREATE (n)-[:R]->(:B) } RETURN n.p AS p")).doesNotContain("EAGER");
    assertThat(explain("MATCH (n:A) CALL { WITH n MERGE (n)-[:R]->(:B) } RETURN n.p AS p")).doesNotContain("EAGER");
    assertThat(rows("MATCH (n:A) CALL { WITH n CREATE (n)-[:R]->(:B {p: n.p}) } RETURN n.p AS p")).isEqualTo(SIZE);
    assertThat(count("MATCH (:A)-[r:R]->(:B) RETURN count(r) AS c")).isEqualTo((long) SIZE);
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

  /**
   * {@link #seedLabelA()} after the type of the nodes that hold both labels has been created: a label write moves a node to that
   * type, and the scan of :A reads its nodes again only when the type exists before the statement starts.
   */
  private void seedLabelAWithTheLabelCombinationOf(final String label) {
    database.command("opencypher", "CREATE (:A:" + label + " {p: 0})").close();
    clear();
    seedLabelA();
  }

  private String explain(final String cypher) {
    try (final ResultSet plan = database.command("opencypher", "EXPLAIN " + cypher)) {
      return plan.next().getProperty("executionPlanAsString");
    }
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
