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
package com.arcadedb.query.opencypher.paths;

import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.opencypher.planner.CypherExecutionPlanner;
import com.arcadedb.query.opencypher.query.OpenCypherQueryEngine;
import com.arcadedb.query.opencypher.parser.Cypher25AntlrParser;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.function.Consumer;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The both-paths harness (#15724): it must agree where the paths agree, and be able to fail. */
class BothPathsTest extends TestHelper {
  /** Divides by zero on the second node, once the first one is written. */
  private static final String FAILS_MIDWAY = "MATCH (a:A) SET a.x = 1 / (a.id - 2)";

  @BeforeEach
  void graph() {
    database.getSchema().createVertexType("A");
    database.getSchema().createVertexType("B");
    database.getSchema().createEdgeType("R");
    database.transaction(() -> {
      for (int i = 0; i < 20; i++) {
        final MutableVertex a = database.newVertex("A").set("id", i).save();
        a.newEdge("R", database.newVertex("B").set("id", i).save()).save();
      }
    });
  }

  @Test
  void agreesOnASimpleExpand() {
    BothPaths.assertBothPathsAgree(database, "MATCH (a:A)-[:R]->(b:B) RETURN a, b", Map.of());
  }

  @Test
  void recordsCompareByIdentity() {
    assertThat(BothPaths.compare((DatabaseInternal) database, "MATCH (a:A)-[r:R]->(b:B) RETURN a, r, b", Map.of()).verdict())
        .isEqualTo(Verdict.AGREE);
  }

  @Test
  void embeddedDocumentsCompareByContent() {
    database.getSchema().createDocumentType("E");
    database.transaction(() -> {
      final MutableVertex a = database.newVertex("A").set("id", 100);
      a.newEmbeddedDocument("E", "e").set("x", 1);
      a.save();
    });
    assertThat(BothPaths.compare((DatabaseInternal) database, "MATCH (a:A) WHERE a.id = 100 RETURN a.e AS e", Map.of()).verdict())
        .isEqualTo(Verdict.AGREE);
  }

  @Test
  void reportsNotOptimized() {
    assertThat(BothPaths.compare((DatabaseInternal) database, "OPTIONAL MATCH (n) RETURN n", Map.of()).verdict())
        .isEqualTo(Verdict.NOT_OPTIMIZED);
  }

  @Test
  void aPathOverItsBudgetIsReportedApart() {
    // A budget of 0 against 20^4 rows each path walks one by one: the path that runs first stops on the deadline long before the end
    assertThat(BothPaths.compare((DatabaseInternal) database, "MATCH (a:A), (b:A), (c:A), (d:A) RETURN a, b, c, d", Map.of(), 0)
        .verdict()).isIn(Verdict.OPTIMIZER_TIMEOUT, Verdict.LEGACY_TIMEOUT);
  }

  @Test
  void aLimitOrSkipComparesCountsOnlyWithOrWithoutOrderBy() {
    // Rows tied on the ORDER BY keys may be cut differently by each path
    assertThat(BothPaths.comparesCountsOnly(new Cypher25AntlrParser().parse("MATCH (a:A) RETURN a ORDER BY a.k LIMIT 3"))).isTrue();
    assertThat(BothPaths.comparesCountsOnly(new Cypher25AntlrParser().parse("MATCH (a:A) RETURN a SKIP 3"))).isTrue();
    assertThat(BothPaths.comparesCountsOnly(new Cypher25AntlrParser().parse("MATCH (a:A) RETURN a ORDER BY a.k"))).isFalse();
  }

  @Test
  void aQueryBothPathsRefuseAgrees() {
    final Outcome outcome = BothPaths.compare((DatabaseInternal) database, "MATCH (a:A)-[:R]->(b:B) WHERE a.id IN 5 RETURN a", Map.of());
    assertThat(outcome.verdict()).as(outcome.detail()).isEqualTo(Verdict.BOTH_FAILED);
  }

  @Test
  void aUnionIsComparedOnBothPaths() {
    final Outcome outcome = BothPaths.compare((DatabaseInternal) database, "MATCH (a:A) RETURN a.id AS x UNION MATCH (b:B) RETURN b.id AS x",
        Map.of());
    assertThat(outcome.verdict()).as(outcome.detail()).isEqualTo(Verdict.AGREE);
  }

  @Test
  void aLimitOfAWithComparesCountsOnly() {
    assertThat(BothPaths.comparesCountsOnly(new Cypher25AntlrParser().parse("MATCH (a:A) WITH a LIMIT 3 RETURN a.id"))).isTrue();
    assertThat(BothPaths.comparesCountsOnly(new Cypher25AntlrParser().parse("MATCH (a:A) WITH a SKIP 1 RETURN a.id"))).isTrue();
  }

  @Test
  void listsCompareInOrderOnlyUnderAnOrderBy() {
    assertThat(BothPaths.listsAreOrdered(new Cypher25AntlrParser().parse("MATCH (a:A) RETURN collect(a.id) AS c"))).isFalse();
    assertThat(BothPaths.listsAreOrdered(new Cypher25AntlrParser().parse("MATCH (a:A) WITH a ORDER BY a.id RETURN collect(a.id) AS c")))
        .isTrue();
  }

  @Test
  void aBudgetedRunIsATopLevelReadOnlyStatement() {
    // A budget is passed as the outer context of the plan: it must not make the plan run as a nested one (#12565)
    assertThat(BothPaths.budget((DatabaseInternal) database, new Cypher25AntlrParser().parse("MATCH (a:A) RETURN a"), 1000)
        .isCurrentRecordsOnly()).isTrue();
  }

  @Test
  void twoFailuresAgreeOnlyWithTheSameCause() {
    final RuntimeException typeError = new CommandExecutionException("x", new IllegalArgumentException("a type error"));
    final RuntimeException npe = new CommandExecutionException("x", new NullPointerException());
    assertThat(BothPaths.sameRefusal(typeError, npe)).isFalse();
    assertThat(BothPaths.sameRefusal(typeError, new CommandExecutionException("y", new IllegalArgumentException("a type error")))).isTrue();
  }

  @Test
  void catchesADifference() {
    final String query = "MATCH (a:A)-[:R]->(b:B) RETURN a.id AS id";
    final String other = "MATCH (a:A)-[:R]->(b:B) WHERE a.id < 5 RETURN a.id AS id";
    final DatabaseInternal db = (DatabaseInternal) database;
    final CypherExecutionPlanner otherPlanner = new CypherExecutionPlanner(db, new Cypher25AntlrParser().parse(other), Map.of(),
        OpenCypherQueryEngine.getExpressionEvaluator(), other);
    assertThat(BothPaths.compare(db, new Cypher25AntlrParser().parse(query), Map.of(), query, otherPlanner).verdict())
        .isEqualTo(Verdict.MISMATCH);
  }

  @Test
  void twoPathsThatWriteTheSameGraphAgree() {
    BothPaths.assertBothPathsWriteAlike(BothPathsTest::pairs,
        "MATCH (a:A)-[:R]->(b:B) SET b.x = a.id CREATE (a)-[s:S {n: a.id}]->(c:C {id: a.id}) RETURN a, b, s, c", Map.of());
    assertThat(BothPaths.compareWrites(BothPathsTest::pairs, "MATCH (a:A {id: 1}) DETACH DELETE a RETURN a", Map.of()).verdict())
        .isEqualTo(Verdict.AGREE);
  }

  @Test
  void aWriteOfAnotherPropertyIsAMismatchThoughTheRowsAreTheSame() {
    assertWritesDiffer("MATCH (a:A) SET a.x = 1 RETURN a.id AS id", "MATCH (a:A) SET a.y = 1 RETURN a.id AS id");
  }

  /** The LIMIT excuses which rows each path answers, not what it wrote. */
  @Test
  void aWriteOfAnotherPropertyIsAMismatchUnderALimitToo() {
    assertWritesDiffer("MATCH (a:A) SET a.x = 1 RETURN a.id AS id LIMIT 1", "MATCH (a:A) SET a.y = 1 RETURN a.id AS id LIMIT 1");
  }

  @Test
  void aNodeCreatedTwiceIsAMismatch() {
    assertWritesDiffer("MATCH (a:A {id: 1}) CREATE (:C {id: 9})", "MATCH (a:A {id: 1}) CREATE (:C {id: 9}), (:C {id: 9})");
  }

  /** The two C have the same content, and so do the relationships: only the node each one starts from tells the graphs apart. */
  @Test
  void aRelationshipOnAnotherNodeOfTheSameContentIsAMismatch() {
    final Consumer<Database> fixture = database -> {
      pairs(database);
      database.transaction(() -> {
        database.newVertex("C").save();
        database.newVertex("C").save();
      });
    };
    final Outcome outcome = compareWrites(fixture, "MATCH (c:C) MATCH (b:B {id: 1}) CREATE (c)-[:S]->(b)", database -> {
      final String first = database.iterateType("C", false).next().getIdentity().toString();
      return "MATCH (c:C) WHERE id(c) = '" + first + "' MATCH (b:B {id: 1}) CREATE (c)-[:S]->(b), (c)-[:S]->(b)";
    });
    assertThat(outcome.verdict()).as(outcome.detail()).isEqualTo(Verdict.MISMATCH);
    assertThat(outcome.detail()).contains("graphs differ");
  }

  /** The record IDs of the nodes a path creates follow the order it creates them in: neither the graph nor the rows depend on it. */
  @Test
  void createdNodesCompareByContentAndNotByRecordId() {
    final String query = "MATCH (a:A {id: 1}) CREATE (x:C {id: 1}), (y:C {id: 2}) RETURN x, y";
    final Outcome otherOrder = compareWrites(BothPathsTest::pairs, query,
        database -> "MATCH (a:A {id: 1}) CREATE (y:C {id: 2}), (x:C {id: 1}) RETURN x, y");
    assertThat(otherOrder.verdict()).as(otherOrder.detail()).isEqualTo(Verdict.AGREE);
    final Outcome otherRows = compareWrites(BothPathsTest::pairs, query,
        database -> "MATCH (a:A {id: 1}) CREATE (x:C {id: 1}), (y:C {id: 2}) RETURN y AS x, x AS y");
    assertThat(otherRows.verdict()).as(otherRows.detail()).isEqualTo(Verdict.MISMATCH);
  }

  @Test
  void aWriteTheOptimizerDoesNotPlanIsNotOptimized() {
    assertThat(BothPaths.compareWrites(BothPathsTest::pairs, "OPTIONAL MATCH (a:A) SET a.x = 1", Map.of()).verdict())
        .isEqualTo(Verdict.NOT_OPTIMIZED);
  }

  /** The second node fails after the first one was written: the harness itself checks that nothing of it stayed. */
  @Test
  void aWriteBothPathsRefuseLeavesTheGraphsAsTheyWere() {
    final Outcome outcome = BothPaths.compareWrites(BothPathsTest::pairs, FAILS_MIDWAY, Map.of());
    assertThat(outcome.verdict()).as(outcome.detail()).isEqualTo(Verdict.BOTH_FAILED);
  }

  @Test
  void aRefusedWriteThatLeavesSomethingBehindIsAMismatch() {
    final Outcome outcome = compareWrites(BothPathsTest::pairs, FAILS_MIDWAY, database -> {
      database.newVertex("C").save();
      database.commit();
      database.begin();
      return FAILS_MIDWAY;
    });
    assertThat(outcome.verdict()).as(outcome.detail()).isEqualTo(Verdict.MISMATCH);
    assertThat(outcome.detail()).contains("refused");
  }

  @Test
  void aFixtureThatBuildsAnotherGraphEachTimeIsRefused() {
    final int[] built = { 0 };
    assertThatThrownBy(() -> BothPaths.compareWrites(database -> {
      pairs(database);
      database.transaction(() -> database.newVertex("C").set("id", built[0]++).save());
    }, "MATCH (a:A) SET a.x = 1", Map.of())).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("fixture");
  }

  /** (A 1)-[R]-&gt;(B 1), (A 2)-[R]-&gt;(B 2), (A 3)-[R]-&gt;(B 3), and the empty types C and S. */
  private static void pairs(final Database database) {
    for (final String type : new String[] { "A", "B", "C" })
      database.getSchema().createVertexType(type);
    database.getSchema().createEdgeType("R");
    database.getSchema().createEdgeType("S");
    database.transaction(() -> {
      for (int i = 1; i <= 3; i++)
        database.newVertex("A").set("id", i).save().newEdge("R", database.newVertex("B").set("id", i).save()).save();
    });
  }

  /** The optimizer path runs another statement, which returns the same rows and writes something else. */
  private static void assertWritesDiffer(final String query, final String other) {
    final Outcome outcome = compareWrites(BothPathsTest::pairs, query, database -> other);
    assertThat(outcome.verdict()).as(outcome.detail()).isEqualTo(Verdict.MISMATCH);
    assertThat(outcome.detail()).contains("graphs differ");
  }

  /** Compares the statement on the legacy path with another one on the optimizer path. */
  private static Outcome compareWrites(final Consumer<Database> fixture, final String query,
      final Function<DatabaseInternal, String> other) {
    return BothPaths.compareWrites(fixture, query, Map.of(), database -> {
      final String text = other.apply(database);
      return new CypherExecutionPlanner(database, new Cypher25AntlrParser().parse(text), Map.of(),
          OpenCypherQueryEngine.getExpressionEvaluator(), text);
    });
  }
}
