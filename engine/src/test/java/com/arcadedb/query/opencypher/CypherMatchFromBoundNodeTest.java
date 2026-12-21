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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.olap.GraphAnalyticalView;
import com.arcadedb.graph.olap.GraphAnalyticalViewRegistry;
import com.arcadedb.query.opencypher.optimizer.plan.PhysicalPlan;
import com.arcadedb.query.opencypher.paths.BothPaths;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The rows of a {@code MATCH} that starts from a node an earlier clause bound ({@code MATCH (a:A) WITH a MATCH (a)-[:R]->(b)}),
 * pinned as literals before that shape moves from the legacy steps to the optimizer (#15769). Every pin is a statement that only
 * reads; each expected row is the values of the row joined by a dash, in the order of the RETURN columns.
 * <p>
 * The fixture, by {@code id}:
 * <pre>
 * A:  1, 2, 3, 4 (4 has no relationship)        B: 10, 11     C: 20, 21     BC (extends B, C): 30
 * R:  1-&gt;10 (n 1), 1-&gt;10 (n 2, parallel), 1-&gt;30 (n 3), 2-&gt;11 (n 5), 2-&gt;2 (n 6, self loop), 3-&gt;1 (n 8),
 *     10-&gt;30 (n 9), 11-&gt;2 (n 11)
 * S:  1-&gt;20 (n 4), 2-&gt;21 (n 7), 30-&gt;20 (n 10)
 * </pre>
 */
class CypherMatchFromBoundNodeTest extends TestHelper {

  /** A query and the rows it returns, in any order. */
  record Pin(String query, String... rows) {
  }

  // Review Focus 1: null, a value that is not a node, and a node without the label: no row and no exception
  static final Pin NOT_A_NODE = new Pin("""
      MATCH (n:A {id: 3}) UNWIND [null, 1, 'x', n] AS a
      MATCH (a)-[:R]->(b) RETURN b.id""", "1");
  static final Pin NOT_A_NODE_ALONE = new Pin("""
      UNWIND [null, 1, 'x', {id: 1}] AS a
      MATCH (a)-[:R]->(b) RETURN b.id""");
  static final Pin NOT_THE_LABEL = new Pin("""
      MATCH (x) WHERE x.id IN [1, 10] WITH x AS a
      MATCH (a:A)-[:R]->(b) RETURN a.id, b.id""", "1-10", "1-10", "1-30");

  // Review Focus 2: duplicate input rows are both matched
  static final Pin DUPLICATE_INPUT = new Pin("""
      UNWIND [1, 1] AS x MATCH (a:A {id: 3}) WITH x, a
      MATCH (a)-[:R]->(b) RETURN x, b.id""", "1-1", "1-1");

  // Review Focus 3: relationships are distinct within one MATCH and reusable across two, also when the row carries the first one
  static final Pin REUSED_ACROSS = new Pin("""
      MATCH (a:A {id: 3})-[r:R]->(m) WITH a, r, m
      MATCH (a)-[s:R]->(n) RETURN r.n, s.n""", "8-8");
  static final Pin REUSED_IN_ONE_RUN = new Pin("""
      MATCH (a:A {id: 2}) WITH a
      MATCH (a)-[r:R]->(m), (a)-[q:R]->(o) MATCH (a)-[s:R]->(n), (a)-[t:R]->(p) RETURN r.n, q.n, s.n, t.n""",
      "5-6-5-6", "5-6-6-5", "6-5-5-6", "6-5-6-5");
  static final Pin DISTINCT_WITHIN = new Pin("""
      MATCH (a:A {id: 1}) WITH a
      MATCH (a)-[r:R]->(b)<-[s:R]-(a) RETURN r.n, s.n""", "1-2", "2-1");

  // Review Focus 5: a carried value and a relationship bound in the segment, read two clauses later
  static final Pin LATER_CLAUSES = new Pin("""
      MATCH (a:A {id: 2}) WITH a, a.id * 100 AS carried
      MATCH (a)-[r:R]->(b) WITH carried, r, b
      WITH carried, r ORDER BY r.n RETURN carried, r.n""", "200-5", "200-6");

  static final Pin WITH_ALIAS = new Pin("""
      MATCH (a:A {id: 2}) WITH a AS x
      MATCH (x)-->(b) RETURN x.id, b.id""", "2-11", "2-2", "2-21");
  static final Pin WITH_DISTINCT = new Pin("""
      MATCH (a:A)-[:R]->(b:B) WITH DISTINCT a
      MATCH (a)-[:S]->(c) RETURN a.id, c.id""", "1-20", "2-21");
  static final Pin WITH_AGGREGATE = new Pin("""
      MATCH (a:A)-[:R]->(b) WITH a, count(b) AS n
      MATCH (a)-[:S]->(c) RETURN a.id, n, c.id""", "1-3-20", "2-2-21");
  static final Pin WITH_ORDER_SKIP_LIMIT = new Pin("""
      MATCH (a:A) WITH a ORDER BY a.id DESC SKIP 1 LIMIT 2
      MATCH (a)-[:R]->(b) RETURN a.id, b.id""", "3-1", "2-11", "2-2");
  static final Pin WITH_WHERE = new Pin("""
      MATCH (a:A) WITH a WHERE a.id >= 2
      MATCH (a)-[:R]->(b) RETURN a.id, b.id""", "2-11", "2-2", "3-1");

  static final Pin BOTH_ENDS_BOUND = new Pin("""
      MATCH (a:A), (b:B) WITH a, b
      MATCH (a)-[r:R]->(b) RETURN a.id, b.id, r.n""", "1-10-1", "1-10-2", "1-30-3", "2-11-5");
  static final Pin CLOSES_A_CYCLE = new Pin("""
      MATCH (a:A) WITH a
      MATCH (a)-[:R]->(b)-[:R]->(a) RETURN a.id, b.id""", "2-11");
  static final Pin FROM_THE_UNBOUND_END = new Pin("""
      MATCH (a:A) WITH a
      MATCH (b)-[:R]->(a) RETURN a.id, b.id""", "1-3", "2-2", "2-11");

  static final Pin TWO_HOPS = new Pin("""
      MATCH (a:A) WITH a
      MATCH (a)-[:R]->(b)-[:R]->(c) RETURN a.id, b.id, c.id""",
      "1-10-30", "1-10-30", "2-11-2", "2-2-11", "3-1-10", "3-1-10", "3-1-30");
  static final Pin VARIABLE_LENGTH = new Pin("""
      MATCH (a:A) WHERE a.id IN [2, 3] WITH a
      MATCH (a)-[:R*1..2]->(b) RETURN a.id, b.id""",
      "2-11", "2-2", "2-2", "2-11", "3-1", "3-10", "3-10", "3-30");
  static final Pin UNDIRECTED = new Pin("""
      MATCH (a:A {id: 1}) WITH a
      MATCH (a)-[:R]-(b) RETURN b.id""", "10", "10", "30", "3");
  static final Pin ALONE = new Pin("""
      MATCH (a)-[:S]->(c) WITH a
      MATCH (a) RETURN a.id""", "1", "2", "30");
  static final Pin ALONE_WITH_LABEL = new Pin("""
      MATCH (a)-[:S]->(c) WITH a
      MATCH (a:A) RETURN a.id""", "1", "2");

  static final Pin WHERE_READS_CARRIED = new Pin("""
      MATCH (a:A) WITH a, a.id * 10 AS x
      MATCH (a)-[:R]->(b) WHERE b.id > x RETURN a.id, b.id""", "1-30");
  static final Pin WHERE_READS_ONLY_INPUT = new Pin("""
      MATCH (a:A) WITH a, a.id AS x
      MATCH (a)-[:R]->(b) WHERE x = 2 RETURN a.id, b.id""", "2-11", "2-2");

  static final Pin TWO_BOUND_NODES = new Pin("""
      MATCH (a:A {id: 1}), (c:A {id: 2}) WITH a, c
      MATCH (a)-[:R]->(b), (c)-[:S]->(d) RETURN b.id, d.id""", "10-21", "10-21", "30-21");
  static final Pin THREE_SEGMENTS = new Pin("""
      MATCH (a:A {id: 3}) WITH a
      MATCH (a)-[:R]->(b) WITH b
      MATCH (b)-[:R]->(c) RETURN b.id, c.id""", "1-10", "1-10", "1-30");
  static final Pin NO_INPUT_ROWS = new Pin("""
      MATCH (a:A) WHERE a.id > 100 WITH a
      MATCH (a)-[:R]->(b) RETURN b.id""");
  static final Pin UNWIND_COLLECT = new Pin("""
      MATCH (a:A) WITH collect(a) AS list UNWIND list AS a
      MATCH (a)-->(b) RETURN a.id, b.id""", "1-10", "1-10", "1-30", "1-20", "2-11", "2-2", "2-21", "3-1");
  static final Pin FROM_OPTIONAL_MATCH = new Pin("""
      MATCH (a:A) OPTIONAL MATCH (a)-[:S]->(c) WITH a, c
      MATCH (c)<-[:S]-(x) RETURN a.id, c.id, x.id""", "1-20-1", "1-20-30", "2-21-2");

  // Two parts of the pattern, each holding a node of the input row: one chain that extends from both, no cross product
  static final Pin TWO_PARTS_ONE_CHAIN = new Pin("""
      MATCH (a:A)-[:R]->(m)-[:R]->(c) WITH a, c
      MATCH (a)-[:R]->(b), (c)-[:S]->(d) RETURN a.id, b.id, c.id, d.id""",
      "1-10-30-20", "1-10-30-20", "1-10-30-20", "1-10-30-20", "1-30-30-20", "1-30-30-20", "2-11-2-21", "2-2-2-21", "3-1-30-20");
  // A RETURN DISTINCT that reads the first MATCH of the run and not the second: the run is still one step
  static final Pin DISTINCT_INSIDE_THE_RUN = new Pin("""
      MATCH (a:A) WITH a
      MATCH (a)-[:R]->(b) MATCH (b)-[:S]->(c) RETURN DISTINCT a.id, b.id""", "1-30", "2-2", "3-1");
  // The label of the bound node: a node of a subtype has it, a disjunction takes a node of any of its labels
  static final Pin SUBTYPE_LABEL = new Pin("""
      MATCH (a) WHERE a.id IN [1, 30] WITH a
      MATCH (a:B)-[:S]->(c) RETURN a.id, c.id""", "30-20");
  static final Pin LABEL_DISJUNCTION = new Pin("""
      MATCH (a) WHERE a.id IN [3, 10, 30] WITH a
      MATCH (a:A|C)-[:R]->(b) RETURN a.id, b.id""", "3-1");
  // A node the first MATCH reached: through a view, the node the view hands out
  static final Pin LABEL_OF_A_REACHED_NODE = new Pin("""
      MATCH (a:A)-[:R]->(b) WITH b
      MATCH (b:B)-[:S]->(c) RETURN b.id, c.id""", "30-20");

  static final List<Pin> ALL = List.of(TWO_PARTS_ONE_CHAIN, DISTINCT_INSIDE_THE_RUN, SUBTYPE_LABEL, LABEL_DISJUNCTION,
      LABEL_OF_A_REACHED_NODE, NOT_A_NODE, NOT_A_NODE_ALONE, NOT_THE_LABEL, DUPLICATE_INPUT, REUSED_ACROSS, REUSED_IN_ONE_RUN, DISTINCT_WITHIN,
      LATER_CLAUSES, WITH_ALIAS, WITH_DISTINCT, WITH_AGGREGATE, WITH_ORDER_SKIP_LIMIT, WITH_WHERE, BOTH_ENDS_BOUND, CLOSES_A_CYCLE,
      FROM_THE_UNBOUND_END, TWO_HOPS, VARIABLE_LENGTH, UNDIRECTED, ALONE, ALONE_WITH_LABEL, WHERE_READS_CARRIED,
      WHERE_READS_ONLY_INPUT, TWO_BOUND_NODES, THREE_SEGMENTS, NO_INPUT_ROWS, UNWIND_COLLECT, FROM_OPTIONAL_MATCH);

  @Override
  protected void beginTest() {
    database.command("sql", "CREATE VERTEX TYPE A");
    database.command("sql", "CREATE VERTEX TYPE B");
    database.command("sql", "CREATE VERTEX TYPE C");
    database.command("sql", "CREATE VERTEX TYPE BC EXTENDS B, C");
    database.command("sql", "CREATE EDGE TYPE R");
    database.command("sql", "CREATE EDGE TYPE S");
    database.transaction(() -> {
      final MutableVertex a1 = vertex("A", 1);
      final MutableVertex a2 = vertex("A", 2);
      final MutableVertex a3 = vertex("A", 3);
      vertex("A", 4);
      final MutableVertex b10 = vertex("B", 10);
      final MutableVertex b11 = vertex("B", 11);
      final MutableVertex c20 = vertex("C", 20);
      final MutableVertex c21 = vertex("C", 21);
      final MutableVertex bc30 = vertex("BC", 30);
      a1.newEdge("R", b10).set("n", 1).save();
      a1.newEdge("R", b10).set("n", 2).save();
      a1.newEdge("R", bc30).set("n", 3).save();
      a1.newEdge("S", c20).set("n", 4).save();
      a2.newEdge("R", b11).set("n", 5).save();
      a2.newEdge("R", a2).set("n", 6).save();
      a2.newEdge("S", c21).set("n", 7).save();
      a3.newEdge("R", a1).set("n", 8).save();
      b10.newEdge("R", bc30).set("n", 9).save();
      bc30.newEdge("S", c20).set("n", 10).save();
      b11.newEdge("R", a2).set("n", 11).save();
    });
  }

  @Test
  void aBoundValueThatIsNotAMatchingNodeGivesNoRow() {
    assertPin(NOT_A_NODE);
    assertPin(NOT_A_NODE_ALONE);
    assertPin(NOT_THE_LABEL);
  }

  @Test
  void everyInputRowIsMatched() {
    assertPin(DUPLICATE_INPUT);
  }

  @Test
  void aRelationshipOfAnEarlierMatchIsWalkedAgain() {
    assertPin(REUSED_ACROSS);
    assertPin(REUSED_IN_ONE_RUN);
    assertPin(DISTINCT_WITHIN);
  }

  @Test
  void whatLaterClausesReadIsKept() {
    assertPin(LATER_CLAUSES);
  }

  @Test
  void withAnAlias() {
    assertPin(WITH_ALIAS);
  }

  @Test
  void withDistinct() {
    assertPin(WITH_DISTINCT);
  }

  @Test
  void withAnAggregate() {
    assertPin(WITH_AGGREGATE);
  }

  @Test
  void withOrderBySkipLimit() {
    assertPin(WITH_ORDER_SKIP_LIMIT);
  }

  @Test
  void withAWhere() {
    assertPin(WITH_WHERE);
  }

  @Test
  void bothEndsOfAHopBound() {
    assertPin(BOTH_ENDS_BOUND);
  }

  @Test
  void aHopThatClosesACycle() {
    assertPin(CLOSES_A_CYCLE);
  }

  @Test
  void aHopWrittenFromTheUnboundEnd() {
    assertPin(FROM_THE_UNBOUND_END);
  }

  @Test
  void twoHops() {
    assertPin(TWO_HOPS);
  }

  @Test
  void variableLength() {
    assertPin(VARIABLE_LENGTH);
  }

  @Test
  void anUndirectedHop() {
    assertPin(UNDIRECTED);
  }

  @Test
  void theBoundNodeAloneWithAndWithoutALabel() {
    assertPin(ALONE);
    assertPin(ALONE_WITH_LABEL);
  }

  @Test
  void aWhereThatReadsACarriedValue() {
    assertPin(WHERE_READS_CARRIED);
  }

  @Test
  void aWhereThatReadsOnlyInputValues() {
    assertPin(WHERE_READS_ONLY_INPUT);
  }

  @Test
  void twoBoundNodesThatShareNoRelationship() {
    assertPin(TWO_BOUND_NODES);
  }

  @Test
  void threeSegments() {
    assertPin(THREE_SEGMENTS);
  }

  @Test
  void noInputRows() {
    assertPin(NO_INPUT_ROWS);
  }

  @Test
  void unwindOfACollectedNode() {
    assertPin(UNWIND_COLLECT);
  }

  @Test
  void aNullableNodeFromOptionalMatch() {
    assertPin(FROM_OPTIONAL_MATCH);
  }

  /** The same pins over a graph analytical view: the one hop is walked through the view, the two hops reach its fused chain. */
  @Test
  void throughAViewTheRowsAreTheSame() {
    database.command("sql",
        "CREATE GRAPH ANALYTICAL VIEW v VERTEX TYPES (A, B, C, BC) EDGE TYPES (R, S) PROPERTIES (id) UPDATE MODE OFF");
    final GraphAnalyticalView view = GraphAnalyticalViewRegistry.get(database, "v");
    assertThat(view.awaitReady(60, TimeUnit.SECONDS)).isTrue();

    for (final Pin pin : ALL)
      assertPin(pin);

    assertThat(explain(WITH_WHERE.query())).contains("InputRows(a)").contains("GAVExpandAll");
    assertThat(explain(TWO_HOPS.query())).contains("InputRows(a)").contains("GAVFusedChain(a)");
    // the node the next run of MATCH clauses starts from is one the view handed out
    assertThat(explain(LABEL_OF_A_REACHED_NODE.query())).contains("GAVExpandAll(a)").contains("InputRows(b:B)");
  }

  /** The pins whose MATCH after another clause is not planned by the optimizer, each for a reason of its own shape. */
  static final List<Pin> ON_THE_STEPS = List.of(
      // the first MATCH clauses hold an OPTIONAL MATCH, which keeps the whole statement on the steps
      FROM_OPTIONAL_MATCH);

  @Test
  void theMatchAfterAnotherClauseRunsOnTheOptimizer() {
    final List<String> onTheOptimizer = new ArrayList<>();
    final List<String> expected = new ArrayList<>();
    for (final Pin pin : ALL) {
      final String explain = explain(pin.query());
      if (explain.contains("Using Cost-Based Query Optimizer for runs of MATCH clauses") && explain.contains("InputRows"))
        onTheOptimizer.add(pin.query());
      if (!ON_THE_STEPS.contains(pin))
        expected.add(pin.query());
    }
    assertThat(onTheOptimizer).containsExactlyInAnyOrderElementsOf(expected);
  }

  @Test
  void bothPathsAgreeOnEveryPin() {
    for (final Pin pin : ALL)
      if (!ON_THE_STEPS.contains(pin))
        BothPaths.assertBothPathsAgree(database, pin.query(), Map.of());
  }

  /**
   * Whether the patterns are connected is judged for each run of MATCH clauses on its own: a run is not kept on the steps because a
   * node pattern alone in another run shares no name with its hop. The statement whose first run holds an OPTIONAL MATCH keeps its
   * steps, every run of it.
   */
  @Test
  void eachRunOfMatchClausesIsConnectedOnItsOwn() {
    for (final Pin pin : List.of(NOT_A_NODE, NOT_THE_LABEL, WITH_ALIAS, TWO_BOUND_NODES))
      assertThat(explain(pin.query())).as(pin.query()).contains("OPTIMIZED MATCH (physical operators, clause 0)").contains("InputRows");
    assertThat(explain(FROM_OPTIONAL_MATCH.query())).doesNotContain("OPTIMIZED MATCH");
  }

  @Test
  void explainShowsThePlanOfEachRunOfMatchClauses() {
    final String explain = explain(THREE_SEGMENTS.query());
    assertThat(explain).contains("Using Cost-Based Query Optimizer for runs of MATCH clauses")
        .contains("OPTIMIZED MATCH (physical operators, clause 0)")
        .contains("OPTIMIZED MATCH (physical operators, clause 2)")
        .contains("OPTIMIZED MATCH (physical operators, clause 4)")
        .contains("InputRows(a)").contains("InputRows(b)");
  }

  @Test
  void profileShowsThePlanOfEachRunOfMatchClauses() {
    final String profile;
    try (final ResultSet rs = database.query("opencypher", "PROFILE " + THREE_SEGMENTS.query())) {
      int rows = 0;
      while (rs.hasNext()) {
        rs.next();
        rows++;
      }
      assertThat(rows).isEqualTo(THREE_SEGMENTS.rows().length);
      profile = rs.getExecutionPlan().get().prettyPrint(0, 2);
    }
    assertThat(profile).contains("Cost-Based Optimizer for runs of MATCH clauses")
        .contains("OPTIMIZED MATCH (physical operators, clause 2)")
        .contains("OPTIMIZED MATCH (physical operators, clause 4)")
        .contains("InputRows(b)");
  }

  /** One cached plan, two executions read in turns, each with rows of its own: the plan keeps no row of an execution. */
  @Test
  void aCachedPlanServesTwoExecutionsAtOnce() {
    final String query = """
        MATCH (a:A) WHERE a.id = $id WITH a
        MATCH (a)-[r:R]->(b) RETURN r.n AS n ORDER BY n""";
    assertThat(column(database.query("opencypher", query, Map.of("id", 1)), "n")).containsExactly(1, 2, 3);
    final PhysicalPlan cached = ((DatabaseInternal) database).getCypherPlanCache().get(query);
    assertThat(cached).isNotNull();
    assertThat(cached.hasSegments()).isTrue();

    final String streaming = """
        MATCH (a:A) WHERE a.id = $id WITH a
        MATCH (a)-[r:R]->(b) RETURN r.n AS n""";
    database.query("opencypher", streaming, Map.of("id", 1)).close();
    final PhysicalPlan streamingPlan = ((DatabaseInternal) database).getCypherPlanCache().get(streaming);
    assertThat(streamingPlan.hasSegments()).isTrue();

    try (final ResultSet one = database.query("opencypher", streaming, Map.of("id", 1));
        final ResultSet two = database.query("opencypher", streaming, Map.of("id", 2))) {
      assertThat(((DatabaseInternal) database).getCypherPlanCache().get(streaming)).isSameAs(streamingPlan);
      final List<Integer> first = new ArrayList<>();
      final List<Integer> second = new ArrayList<>();
      while (one.hasNext() || two.hasNext()) {
        if (one.hasNext())
          first.add(one.next().getProperty("n"));
        if (two.hasNext())
          second.add(two.next().getProperty("n"));
      }
      assertThat(first).containsExactlyInAnyOrder(1, 2, 3);
      assertThat(second).containsExactlyInAnyOrder(5, 6);
    }
  }

  /**
   * A LIMIT after the run of MATCH clauses stops the reading of the clauses before it: the rows stream through the plan. The scan of
   * the label reads its records a batch at a time, so the bound is what the scan alone reads for one row, and a few more.
   */
  @Test
  void aLimitAfterTheSegmentStopsTheReading() {
    database.transaction(() -> {
      for (int i = 0; i < 5_000; i++) {
        final MutableVertex a = vertex("A", 1_000 + i);
        a.newEdge("R", vertex("B", 10_000 + i)).set("n", 100 + i).save();
      }
    });
    final String query = """
        MATCH (a:A) WITH a
        MATCH (a)-[:R]->(b) RETURN b.id LIMIT 1""";
    assertThat(explain(query)).contains("InputRows(a)");

    final long scanAlone = readRecordsFor("MATCH (a:A) RETURN a.id LIMIT 1");
    assertThat(scanAlone).isLessThan(5_000);
    assertThat(readRecordsFor(query)).as("records read for one row").isLessThanOrEqualTo(scanAlone + 10);
  }

  /**
   * A conjunct of the WHERE that reads only what the input row holds is decided once per input row, before the walk: the rows it
   * drops are never walked from, as on the steps. The other conjuncts are still decided after the walk.
   */
  @Test
  void aWhereThatReadsOnlyTheInputIsDecidedBeforeTheWalk() {
    database.transaction(() -> {
      for (int i = 0; i < 5_000; i++)
        vertex("A", 1_000 + i).newEdge("R", vertex("B", 10_000 + i)).set("n", 100 + i).save();
    });
    final String scan = "MATCH (a:A) WITH a, a.id AS x RETURN count(x)";
    for (final String query : List.of(//
        "MATCH (a:A) WITH a, a.id AS x MATCH (a)-[:R]->(b) WHERE x = 2 AND b.id > 0 RETURN a.id, b.id",
        "MATCH (a:A) WITH a, a.id AS x MATCH (a)-[:R*1..2]->(b) WHERE x = 2 RETURN a.id, b.id",
        "MATCH (a:A) WITH a, a.id AS x MATCH (a)-[:R]->(b) WHERE a.id = 2 RETURN a.id, b.id")) {
      assertThat(explain(query)).as(query).contains("InputRows(a)");
      final long before = readRecords();
      assertThat(rows(scan)).hasSize(1);
      final long scanAlone = readRecords() - before;
      final long start = readRecords();
      assertThat(rows(query)).as(query).isNotEmpty();
      assertThat(readRecords() - start).as("records read by " + query).isLessThan(scanAlone + 100);
      BothPaths.assertBothPathsAgree(database, query, Map.of());
    }
  }

  /** A hop written from its unbound end is walked from the bound one, which the input row holds, never from a scan (#13621). */
  @Test
  void aHopWrittenFromTheUnboundEndIsWalkedFromTheBoundOne() {
    for (final Pin pin : List.of(FROM_THE_UNBOUND_END, CLOSES_A_CYCLE, TWO_HOPS)) {
      final String explain = explain(pin.query());
      // the plan of the second run, after the scan of the first one
      assertThat(explain.substring(explain.indexOf("clause 2)"))).as(pin.query()).contains("InputRows(a)").contains("Expand")
          .doesNotContain("Scan");
    }
  }

  @Test
  void twoPartsWithBoundNodesExtendOneChain() {
    final String explain = explain(TWO_PARTS_ONE_CHAIN.query());
    assertThat(explain).contains("InputRows(a, c)").doesNotContain("CartesianProduct");
    assertPin(TWO_PARTS_ONE_CHAIN);
    BothPaths.assertBothPathsAgree(database, TWO_PARTS_ONE_CHAIN.query(), Map.of());
  }

  @Test
  void aDistinctReturnThatStartsInsideTheRun() {
    assertThat(explain(DISTINCT_INSIDE_THE_RUN.query())).contains("InputRows(a)");
    assertPin(DISTINCT_INSIDE_THE_RUN);
    BothPaths.assertBothPathsAgree(database, DISTINCT_INSIDE_THE_RUN.query(), Map.of());
  }

  @Test
  void theLabelOfTheBoundNode() {
    for (final Pin pin : List.of(SUBTYPE_LABEL, LABEL_DISJUNCTION, LABEL_OF_A_REACHED_NODE)) {
      assertThat(explain(pin.query())).as(pin.query()).contains("InputRows");
      assertPin(pin);
      BothPaths.assertBothPathsAgree(database, pin.query(), Map.of());
    }
  }

  /** The same over a view, two hops: the walk through the view streams its input rows too, so a LIMIT stops the reading. */
  @Test
  void aLimitAfterTheSegmentStopsTheReadingThroughAView() {
    final long scanAlone = fiveThousandTwoHopChainsUnderAView();
    final String query = """
        MATCH (a:A) WITH a
        MATCH (a)-[:R]->(b)-[:R]->(c) RETURN c.id LIMIT 1""";
    assertThat(readRecordsFor(query)).as("records read for one row").isLessThanOrEqualTo(scanAlone + 10);
    assertThat(explain(query)).contains("InputRows(a)").contains("GAVExpandAll");
  }

  /** A DISTINCT streams its rows, so a LIMIT after it stops the reading through a view as well. */
  @Test
  void aDistinctBeforeALimitStopsTheReadingThroughAView() {
    final long scanAlone = fiveThousandTwoHopChainsUnderAView();
    for (final String query : List.of("""
        MATCH (a:A) WITH a
        MATCH (a)-[:R]->(b)-[:R]->(c) RETURN DISTINCT c.id LIMIT 1""", """
        MATCH (a:A) WITH a
        MATCH (a)-[:R]->(b)-[:R]->(c) WITH DISTINCT c LIMIT 1 RETURN c.id""")) {
      assertThat(readRecordsFor(query)).as(query).isLessThanOrEqualTo(scanAlone + 10);
      assertThat(explain(query)).as(query).contains("InputRows(a)").contains("GAVExpandAll");
    }
  }

  /** Builds 5,000 two-hop chains A->B->B under a ready view; returns the records a one-row label scan of A reads. */
  private long fiveThousandTwoHopChainsUnderAView() {
    database.transaction(() -> {
      for (int i = 0; i < 5_000; i++) {
        final MutableVertex a = vertex("A", 1_000 + i);
        final MutableVertex b = vertex("B", 10_000 + i);
        a.newEdge("R", b).set("n", 100 + i).save();
        b.newEdge("R", vertex("B", 20_000 + i)).set("n", 100 + i).save();
      }
    });
    database.command("sql",
        "CREATE GRAPH ANALYTICAL VIEW v VERTEX TYPES (A, B, C, BC) EDGE TYPES (R, S) PROPERTIES (id) UPDATE MODE OFF");
    assertThat(GraphAnalyticalViewRegistry.get(database, "v").awaitReady(60, TimeUnit.SECONDS)).isTrue();
    final long scanAlone = readRecordsFor("MATCH (a:A) RETURN a.id LIMIT 1");
    assertThat(scanAlone).isLessThan(5_000);
    return scanAlone;
  }

  /** Without a LIMIT after it, the two hops through the view are still walked as one fused chain. */
  @Test
  void twoHopsThroughAViewWithoutALimitAreFused() {
    database.command("sql",
        "CREATE GRAPH ANALYTICAL VIEW v VERTEX TYPES (A, B, C, BC) EDGE TYPES (R, S) PROPERTIES (id) UPDATE MODE OFF");
    assertThat(GraphAnalyticalViewRegistry.get(database, "v").awaitReady(60, TimeUnit.SECONDS)).isTrue();
    // an aggregation between the segment and the LIMIT reads every row of the segment anyway
    final String query = """
        MATCH (a:A) WITH a
        MATCH (a)-[:R]->(b)-[:R]->(c) WITH count(*) AS n RETURN n LIMIT 1""";
    assertThat(explain(query)).contains("InputRows(a)").contains("GAVFusedChain(a)");
    assertPin(new Pin(query, "7"));
  }

  private long readRecordsFor(final String query) {
    final long before = readRecords();
    assertThat(rows(query)).hasSize(1);
    return readRecords() - before;
  }

  /** A RETURN DISTINCT that reads only what the input rows hold runs the MATCH once per input row, to keep the row or not. */
  @Test
  void aReturnDistinctThatReadsOnlyTheInput() {
    final Pin pin = new Pin("""
        MATCH (a:A) WITH a
        MATCH (a)-[:R]->(b) RETURN DISTINCT a.id""", "1", "2", "3");
    assertPin(pin);
    assertThat(explain(pin.query())).contains("InputRows(a)");
    BothPaths.assertBothPathsAgree(database, pin.query(), Map.of());
  }

  /** A CALL body that starts from a node of the outer row is run with that row, as before. */
  @Test
  void aCallBodyThatStartsFromAnImportedNodeStillReturnsItsRows() {
    assertPin(new Pin("""
        MATCH (a:A) WHERE a.id IN [2, 3]
        CALL { WITH a MATCH (a)-[:R]->(b) RETURN b }
        RETURN a.id, b.id""", "2-11", "2-2", "3-1"));
    assertPin(new Pin("""
        MATCH (a:A) WHERE a.id IN [2, 3]
        CALL (a) { MATCH (a)-[:R]->(b) WITH b MATCH (b)-[:R]->(c) RETURN c }
        RETURN a.id, c.id""", "2-2", "2-11", "2-2", "3-10", "3-10", "3-30"));
  }

  private String explain(final String query) {
    try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query)) {
      return rs.getExecutionPlan().get().prettyPrint(0, 2);
    }
  }

  private long readRecords() {
    return ((Number) ((LocalDatabase) database).getStats().get("readRecord")).longValue();
  }

  private static List<Integer> column(final ResultSet resultSet, final String name) {
    final List<Integer> values = new ArrayList<>();
    try (resultSet) {
      while (resultSet.hasNext())
        values.add(resultSet.next().getProperty(name));
    }
    return values;
  }

  void assertPin(final Pin pin) {
    assertThat(rows(pin.query())).as(pin.query()).containsExactlyInAnyOrder(pin.rows());
  }

  /** The rows of a query, each one as its values joined by a dash, in the order of its columns. */
  List<String> rows(final String query) {
    final List<String> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        final StringBuilder line = new StringBuilder();
        for (final String column : row.getPropertyNames()) {
          if (!line.isEmpty())
            line.append('-');
          line.append(row.<Object>getProperty(column));
        }
        rows.add(line.toString());
      }
    }
    return rows;
  }

  private MutableVertex vertex(final String type, final int id) {
    return database.newVertex(type).set("id", id).save();
  }
}
