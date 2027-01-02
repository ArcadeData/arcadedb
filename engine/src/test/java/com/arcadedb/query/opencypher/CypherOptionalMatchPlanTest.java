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
import com.arcadedb.database.Database;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.olap.GraphAnalyticalView;
import com.arcadedb.graph.olap.GraphAnalyticalViewRegistry;
import com.arcadedb.query.opencypher.paths.BothPaths;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@code OPTIONAL MATCH} planned by the optimizer (#15593): a run of its own, whose input rows with no match are handed on with null
 * for the names it binds. The statements are run on both execution paths and compared.
 * <p>
 * The graph: 60 {@code A} with id 0 to 59, {@code v = id % 5}; 60 {@code B} with id 0 to 59; {@code C} extends {@code B}, with ids 100
 * to 104. An {@code A} whose id is a multiple of 3 has no relationship; the others have {@code id % 4} relationships {@code R} to
 * {@code B}, the first of them twice when the id is even; the {@code B} with an odd id have one {@code S} to a {@code C}. One
 * {@code A} has a relationship to itself.
 */
class CypherOptionalMatchPlanTest extends TestHelper {
  private static final int NODES = 60;

  @Override
  protected void beginTest() {
    createGraph(database);
  }

  private static void createGraph(final Database database) {
    for (final String type : new String[] { "A", "B" }) {
      database.command("sql", "CREATE VERTEX TYPE " + type);
      database.command("sql", "CREATE PROPERTY " + type + ".id INTEGER");
      database.command("sql", "CREATE INDEX ON " + type + " (id) UNIQUE");
    }
    database.command("sql", "CREATE VERTEX TYPE C EXTENDS B");
    database.command("sql", "CREATE VERTEX TYPE N");
    database.command("sql", "CREATE EDGE TYPE R");
    database.command("sql", "CREATE EDGE TYPE S");
    database.transaction(() -> {
      final MutableVertex[] as = new MutableVertex[NODES];
      final MutableVertex[] bs = new MutableVertex[NODES];
      final MutableVertex[] cs = new MutableVertex[5];
      for (int i = 0; i < NODES; i++) {
        as[i] = database.newVertex("A").set("id", i).set("v", i % 5).save();
        bs[i] = database.newVertex("B").set("id", i).set("v", i % 7).set("code", i % 10).save();
      }
      for (int i = 0; i < cs.length; i++)
        cs[i] = database.newVertex("C").set("id", 100 + i).set("v", i).save();
      for (int i = 0; i < NODES; i++) {
        if (i % 3 != 0)
          for (int k = 0; k < i % 4; k++) {
            as[i].newEdge("R", bs[(i * 7 + k * 13) % NODES]).set("w", (i + k) % 6).save();
            if (k == 0 && i % 2 == 0)
              as[i].newEdge("R", bs[(i * 7) % NODES]).set("w", 9).save();
          }
        if (i % 2 == 1)
          bs[i].newEdge("S", cs[i % 5]).set("w", i).save();
      }
      as[1].newEdge("R", as[1]).set("w", 1).save();
    });
  }

  @ParameterizedTest
  @ValueSource(strings = {
      // one clause
      "MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b) RETURN a.id, b.id",
      "MATCH (a:A) OPTIONAL MATCH (a)-[r:R]->(b:B) RETURN a.id, r.w, b.id",
      "MATCH (a:A) OPTIONAL MATCH (a)<-[:R]-(b) RETURN a.id, b.id",
      "MATCH (a:A) OPTIONAL MATCH (a)-[r:R]-(b) RETURN a.id, r.w, b.id",
      "MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b)-[:S]->(c:C) RETURN a.id, b.id, c.id",
      "MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b)<-[:R]-(o) RETURN a.id, b.id, o.id",
      "MATCH (a:A) OPTIONAL MATCH (a)-[:R*1..2]->(b) RETURN a.id, b.id",
      "MATCH (a:A) OPTIONAL MATCH (a)-[rs:R*0..2]->(b) RETURN a.id, size(rs), b.id",
      "MATCH (a:A) OPTIONAL MATCH p = (a)-[:R*1..2]->(b) RETURN a.id, length(p), b.id",
      "MATCH (a:A) OPTIONAL MATCH (a)-[r:R {w: 9}]->(b) RETURN a.id, b.id",
      "MATCH (a:A) OPTIONAL MATCH (a)-[r:R WHERE r.w > a.v]->(b) RETURN a.id, r.w, b.id",
      "MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b) RETURN *",
      "MATCH (a:A) OPTIONAL MATCH (a) RETURN a.id",
      "MATCH (a:A) OPTIONAL MATCH (a:B) RETURN a.id",
      // the WHERE decides the match and never the input row
      "MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b) WHERE b.v = 3 RETURN a.id, b.id",
      "MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b) WHERE a.v = 3 RETURN a.id, b.id",
      "MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b) WHERE a.v < b.v AND a.id > 10 RETURN a.id, b.id",
      "MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b) WHERE b.v = 3 OR a.v = 1 RETURN a.id, b.id",
      "MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b) WHERE false RETURN a.id, b.id",
      "MATCH (a:A) WHERE false OPTIONAL MATCH (a)-[:R]->(b) RETURN a.id, b.id",
      "MATCH (a:A) WHERE a.id < 20 OPTIONAL MATCH (a)-[:R]->(b) WHERE EXISTS { (b)-[:S]->() } RETURN a.id, b.id",
      "MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b) WHERE a.v = 1 WITH a, b WHERE b IS NULL RETURN a.id",
      // a pattern with no node of the input
      "MATCH (a:A) OPTIONAL MATCH (b:B {id: a.id + 30}) RETURN a.id, b.id",
      "MATCH (a:A) OPTIONAL MATCH (b:B) WHERE b.code = a.v + 7 RETURN a.id, b.id",
      "MATCH (a:A) WHERE a.id < 5 OPTIONAL MATCH (b:B)-[:S]->(c) WHERE b.v = a.id RETURN a.id, b.id, c.id",
      "MATCH (a:A) WHERE a.id < 5 OPTIONAL MATCH (c:C) RETURN a.id, c.id",
      "MATCH (a:A) WHERE a.id < 5 OPTIONAL MATCH (n:N) RETURN a.id, n",
      "UNWIND [1, 500, null, 2] AS k OPTIONAL MATCH (a:A {id: k}) RETURN k, a.id",
      "UNWIND [1, 500, 2] AS k OPTIONAL MATCH (a:A {id: k})-[:R]->(b) RETURN k, a.id, b.id",
      "MATCH (a:A) OPTIONAL MATCH (b:B) WHERE b.code > a.v + 6 RETURN a.id, b.id",
      // both ends bound
      "MATCH (a:A), (b:B) WHERE a.id < 8 AND b.id < 30 OPTIONAL MATCH (a)-[r:R]->(b) RETURN a.id, b.id, r.w",
      // several clauses
      "MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b) OPTIONAL MATCH (b)-[:S]->(c) RETURN a.id, b.id, c.id",
      "MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b) OPTIONAL MATCH (a)-[r:R]->(o) WHERE r.w = 9 OPTIONAL MATCH (b)-[:S]->(c) "
          + "RETURN a.id, b.id, o.id, c.id",
      "MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b) MATCH (b)-[:S]->(c) RETURN a.id, b.id, c.id",
      "MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b) MATCH (a)-[:R]->(o) RETURN a.id, b.id, o.id",
      "MATCH (a:A) MATCH (a)-[:R]->(b) OPTIONAL MATCH (b)-[:S]->(c) MATCH (o:A {id: a.id}) RETURN a.id, b.id, c.id, o.id",
      "MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b), (b)-[:S]->(c) RETURN a.id, b.id, c.id",
      "MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b) WITH a, b ORDER BY a.id, b.id SKIP 3 LIMIT 20 OPTIONAL MATCH (b)-[:S]->(c) "
          + "RETURN a.id, b.id, c.id",
      // a node that is null, is no node, or has not the label
      "UNWIND [null, 1, 'x', {id: 1}] AS a OPTIONAL MATCH (a)-[:R]->(b) RETURN a, b",
      "MATCH (x) WHERE x.id < 3 OPTIONAL MATCH (x:A)-[:R]->(b) RETURN x.id, b.id",
      // no input row, no match, a clause with no clause before it
      "MATCH (n:N) OPTIONAL MATCH (n)-[:R]->(b) RETURN n, b",
      "MATCH (n:N) OPTIONAL MATCH (n)-[:R]->(b) RETURN count(*), count(b)",
      "OPTIONAL MATCH (a:A) RETURN a.id",
      "OPTIONAL MATCH (n:N) RETURN n",
      "OPTIONAL MATCH (n:N) RETURN count(*), count(n)",
      "OPTIONAL MATCH (a:A) RETURN count(*), count(a)",
      "OPTIONAL MATCH (a:A)-[r:R]->(b:B) WHERE b.v = 3 RETURN a.id, r.w, b.id",
      "OPTIONAL MATCH (a:A)-[r:R]->(b:B) WHERE b.v = 300 RETURN a, r, b",
      "OPTIONAL MATCH (n:N) OPTIONAL MATCH (a:A {id: 1}) RETURN n, a.id",
      "OPTIONAL MATCH (n:N) MATCH (a:A {id: 1}) RETURN n, a.id",
      "OPTIONAL MATCH (n:N) MATCH (n)-[:R]->(b) RETURN n, b",
      "OPTIONAL MATCH (a:A) WHERE a.id > 55 RETURN a.id ORDER BY a.id DESC LIMIT 2",
      "OPTIONAL MATCH (a:A) RETURN DISTINCT a.v",
      // input rows that repeat what the clause reads
      "MATCH (a:A)-[:R]->(b) OPTIONAL MATCH (a)-[r:R]->(o) RETURN a.id, b.id, r.w, o.id",
      "MATCH (a:A)-[:R]->(b) OPTIONAL MATCH (a)-[:R]->(o) WHERE o.v > b.v RETURN a.id, b.id, o.id",
      "MATCH (a:A)-[:R]->(b) OPTIONAL MATCH (a)<-[:R]-(o) RETURN a.id, b.id, o.id",
      "UNWIND [1, 1, 3, 3, 3, 1, null, null, 2] AS k OPTIONAL MATCH (a:A {id: k})-[:R]->(b) RETURN k, a.id, b.id",
      // what reads the rows
      "MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b) RETURN a.v, count(b), count(*), sum(b.v)",
      "MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b) WITH a, collect(b.id) AS bs RETURN a.id, size(bs)",
      "MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b) RETURN DISTINCT a.v, b.v",
      "MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b)-[:S]->(c) RETURN DISTINCT a.id",
      "MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b) RETURN a.id, b.id ORDER BY b.id, a.id LIMIT 7",
      "MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b) RETURN a.id, b.id SKIP 5 LIMIT 7",
      "MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b) RETURN a.id, CASE WHEN b IS NULL THEN 'none' ELSE b.id END",
      "MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b) RETURN a.id AS i, b.id AS j UNION ALL "
          + "MATCH (b:B) OPTIONAL MATCH (b)-[:S]->(c) RETURN b.id AS i, c.id AS j",
      // the body of a subquery
      "MATCH (a:A) CALL (a) { OPTIONAL MATCH (a)-[:R]->(b) RETURN b } RETURN a.id, b.id",
      "MATCH (a:A) CALL (a) { OPTIONAL MATCH (a)-[:R]->(b) RETURN count(b) AS c, count(*) AS n } RETURN a.id, c, n",
      "MATCH (a:A) CALL (a) { MATCH (a)-[:R]->(b) OPTIONAL MATCH (b)-[:S]->(c) RETURN b, c } RETURN a.id, b.id, c.id",
      "MATCH (a:A) CALL (a) { OPTIONAL MATCH (b:B {id: a.id + 30}) RETURN b } RETURN a.id, b.id",
      "MATCH (a:A) CALL (a) { OPTIONAL MATCH (a)-[:R]->(b) RETURN DISTINCT b.v AS v } RETURN a.id, v",
      "MATCH (a:A) RETURN a.id, COLLECT { OPTIONAL MATCH (a)-[:R]->(b) RETURN b.id } AS l",
      "MATCH (a:A) RETURN a.id, COUNT { OPTIONAL MATCH (a)-[:R]->(b) RETURN b } AS l",
      "MATCH (a:A) CALL (a) { OPTIONAL MATCH (a)-[:R]->(b) RETURN b UNION OPTIONAL MATCH (a)<-[:R]-(b) RETURN b } RETURN a.id, b.id"
  })
  void theTwoPathsReturnTheSameRows(final String query) {
    BothPaths.assertBothPathsAgree(database, query, Map.of());
  }

  /** The same through a graph analytical view, whose operators carry the input row on in rows of their own. */
  @ParameterizedTest
  @ValueSource(strings = {
      "MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b) RETURN a.id, b.id",
      "MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b)-[:S]->(c) RETURN a.id, c.id",
      "MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b)-[:S]->(c) RETURN a.id, count(c)",
      "MATCH (a:A) WITH a, a.id AS i OPTIONAL MATCH (a)-[:R]->(b)<-[:R]-(o) WHERE o.v > 2 RETURN i, o.id",
      "MATCH (a:A)-[:R]->(b) OPTIONAL MATCH (a)-[:R]->(o)-[:S]->(c) RETURN a.id, b.id, o.id, c.id",
      "MATCH (a:A), (b:B) WHERE a.id < 8 AND b.id < 30 OPTIONAL MATCH (a)-[:R]->(b)-[:S]->(c) RETURN a.id, b.id, c.id",
      "OPTIONAL MATCH (a:A)-[:R]->(b)-[:S]->(c) RETURN a.id, c.id"
  })
  void theTwoPathsReturnTheSameRowsThroughAView(final String query) {
    database.command("sql",
        "CREATE GRAPH ANALYTICAL VIEW v VERTEX TYPES (A, B, C) EDGE TYPES (R, S) PROPERTIES (id, v) UPDATE MODE OFF");
    final GraphAnalyticalView view = GraphAnalyticalViewRegistry.get(database, "v");
    assertThat(view.awaitReady(60, TimeUnit.SECONDS)).isTrue();

    BothPaths.assertBothPathsAgree(database, query, Map.of());
    assertThat(explain(query)).contains("GAV");
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b) SET a.x = b.id",
      "MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b) SET b.v = 3 RETURN a.id, b.id",
      "MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b) WHERE b.v = 3 SET b.v = 4, a.v = 3 RETURN a.id",
      "MATCH (a:A) OPTIONAL MATCH (a)-[r:R]->(b) DELETE r",
      "MATCH (a:A) WHERE a.id < 9 OPTIONAL MATCH (a)-[r:R]->(b) DELETE r, a",
      "MATCH (a:A) WHERE a.id < 9 OPTIONAL MATCH (a)-[:R]->(b) DETACH DELETE b",
      "MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b) WITH a, b WHERE b IS NULL CREATE (a)-[:R {w: 7}]->(:B {id: 1000 + a.id})",
      "MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b) CREATE (:N {a: a.id, b: b.id})",
      "UNWIND [1, 1, 300, 300] AS k OPTIONAL MATCH (a:A {id: k}) MERGE (n:N {k: k}) SET n.a = a.id",
      "MATCH (a:A) CALL (a) { OPTIONAL MATCH (a)-[:R]->(b) RETURN count(b) AS c } SET a.c = c",
      "MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b) MERGE (n:N {k: a.v}) ON MATCH SET n.b = b.id"
  })
  void theTwoPathsLeaveTheSameGraph(final String query) {
    BothPaths.assertBothPathsWriteAlike(CypherOptionalMatchPlanTest::createGraph, query, Map.of());
  }

  /** The required MATCH of the statement and each OPTIONAL MATCH are runs of their own. */
  @Test
  void eachClauseIsPlannedOnItsOwn() {
    final String plan = explain("MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b) OPTIONAL MATCH (b)-[:S]->(c) MATCH (a)-[:R]->(o) RETURN a, b, c, o");
    assertThat(plan).contains("Using Cost-Based Query Optimizer for runs of MATCH clauses")
        .contains("OPTIMIZED MATCH (physical operators, clause 0)")
        .contains("OPTIMIZED OPTIONAL MATCH (physical operators, clause 1)")
        .contains("OPTIMIZED OPTIONAL MATCH (physical operators, clause 2)")
        .contains("OPTIMIZED MATCH (physical operators, clause 3)");
    assertThat(explain("OPTIONAL MATCH (a:A) RETURN a")).contains("OPTIMIZED OPTIONAL MATCH (physical operators, clause 0)");
  }

  @Test
  void aShapeTheOptimizerRefusesStaysOnTheSteps() {
    // a range the input row bounds is read in the index for each row (#15778)
    assertThat(explain("UNWIND [1, 50, 2] AS k OPTIONAL MATCH (a:A) WHERE a.id > k RETURN k, a.id")).doesNotContain("OPTIMIZED");
  }

  /** Patterns that share no node, with the filter of a relationship, are no such shape any more (#15593). */
  @Test
  void disconnectedPatternsWithARelationshipFilterArePlanned() {
    assertThat(explain("MATCH (a:A) OPTIONAL MATCH (a)-[:R {w: 1}]->(b), (:A)-[:R]->(:B) RETURN b"))
        .contains("OPTIMIZED OPTIONAL MATCH (physical operators, clause 1)");
    assertThat(explain("MATCH (a:A)-[:R {w: 1}]->(b:B), (:A)-[:R]->(:B) OPTIONAL MATCH (b)-[:S]->(c) RETURN a, c"))
        .contains("OPTIMIZED MATCH (physical operators, clause 0)", "OPTIMIZED OPTIONAL MATCH (physical operators, clause 1)");
  }

  /** Nor is a shortest path (#15593). */
  @Test
  void aShortestPathIsPlanned() {
    assertThat(explain("MATCH (a:A) OPTIONAL MATCH p = shortestPath((a)-[:R*]->(b:B)) RETURN b"))
        .contains("OPTIMIZED OPTIONAL MATCH (physical operators, clause 1)").contains("ShortestPathJoin");
    assertThat(explain("MATCH p = shortestPath((a:A)-[:R*]->(b:B)) OPTIONAL MATCH (b)-[:S]->(c) RETURN a, c"))
        .contains("ShortestPathJoin").contains("OPTIMIZED OPTIONAL MATCH (physical operators, clause 1)");
  }

  /** A body that writes after it keeps it off the optimizer no more (#15593). */
  @Test
  void aBodyThatWritesAfterIt() {
    assertThat(explain("MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b) FOREACH (x IN CASE WHEN b IS NULL THEN [1] ELSE [] END | SET a.x = 1)"))
        .contains("OPTIMIZED OPTIONAL MATCH");
  }

  /** The counts and the anti-join that never build a row for the clause are still taken first. */
  @Test
  void theShortcutsOfTheClauseAreStillTaken() {
    assertThat(explain("MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b) WITH a, count(b) AS c RETURN a.id, c")).contains("COUNT EDGES")
        .doesNotContain("OPTIMIZED OPTIONAL MATCH");
    assertThat(explain("MATCH (a:A) OPTIONAL MATCH (a)-[r:R]->() WITH a, r WHERE r IS NULL RETURN a.id"))
        .doesNotContain("OPTIMIZED OPTIONAL MATCH");
  }

  /** The rows come in the order of the input rows, whichever operator the plan is made of and whether the row matched or not. */
  @ParameterizedTest
  @ValueSource(strings = {
      "OPTIONAL MATCH (a)-[:R]->(b)",
      "OPTIONAL MATCH (a)-[:R]->(b)-[:S]->(c)",
      "OPTIONAL MATCH (a)-[:R]-(b) WHERE b.v > 2",
      "OPTIONAL MATCH (a)-[:R*1..2]->(b)",
      "OPTIONAL MATCH (b:B {id: a.id - 20})",
      "OPTIONAL MATCH (b:B {code: a.id - 20})",
      "OPTIONAL MATCH (b:B) WHERE b.code = a.v + 7",
      "OPTIONAL MATCH (c:C) WHERE c.v < a.v",
      "OPTIONAL MATCH (b:B {code: a.v})-[:S]->(c)",
      "OPTIONAL MATCH (a)-[:R]->(b) WHERE false"
  })
  void theRowsKeepTheOrderOfTheInput(final String clause) {
    for (final boolean view : new boolean[] { false, true }) {
      if (view) {
        database.command("sql",
            "CREATE GRAPH ANALYTICAL VIEW v VERTEX TYPES (A, B, C) EDGE TYPES (R, S) PROPERTIES (id, v) UPDATE MODE OFF");
        assertThat(GraphAnalyticalViewRegistry.get(database, "v").awaitReady(60, TimeUnit.SECONDS)).isTrue();
      }
      final String query = "MATCH (a:A) WITH a ORDER BY a.id DESC " + clause + " RETURN a.id AS id";
      assertThat(explain(query)).contains("OPTIMIZED OPTIONAL MATCH");
      final List<Integer> ids = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          ids.add(rs.next().getProperty("id"));
      }
      assertThat(ids).as("%s, view: %s", clause, view).isSortedAccordingTo((x, y) -> y - x);
      assertThat(ids.stream().distinct().count()).isEqualTo(NODES);
    }
  }

  /** Input past what the step hands to one run of the plan, with and without matches, in order and complete. */
  @Test
  void anInputOfManyRows() {
    final int rows = 20_000;
    for (final String key : new String[] { "k", "k % 60", "k % 60 + 1000", "k / 100" }) {
      final String query = "UNWIND range(0, " + (rows - 1) + ") AS k OPTIONAL MATCH (a:A {id: " + key + "}) RETURN k, a.id AS id";
      try (final ResultSet rs = database.query("opencypher", query)) {
        for (long k = 0; k < rows; k++) {
          final Result row = rs.next();
          assertThat(row.<Number>getProperty("k").longValue()).isEqualTo(k);
          final long wanted = switch (key) {
            case "k" -> k;
            case "k % 60" -> k % 60;
            case "k / 100" -> k / 100;
            default -> NODES;
          };
          final Number id = row.getProperty("id");
          if (wanted < NODES)
            assertThat(id.longValue()).isEqualTo(wanted);
          else
            assertThat(id).isNull();
        }
        assertThat(rs.hasNext()).isFalse();
      }
    }
  }

  /** The matches of one input row answer the next ones that hold the same values for what the clause reads. */
  @Test
  void theMatchesOfARepeatedInputRowAreReused() {
    final String profile = profile("MATCH (a:A {id: 11})-[:R]->(b) OPTIONAL MATCH (a)-[:R]->(o) RETURN b.id, o.id");
    assertThat(profile).contains("matches reused per a").contains("reused: 2");
    // b differs on every row, and the clause reads it
    assertThat(profile("MATCH (a:A {id: 11})-[:R]->(b) OPTIONAL MATCH (a)-[:R]->(o) WHERE o.v > b.v RETURN b.id, o.id"))
        .contains("reused: 0");
    // a function that may answer differently each time, and a statement that writes
    assertThat(explain("MATCH (a:A)-[:R]->(b) OPTIONAL MATCH (a)-[:R]->(o) WHERE rand() < 0.5 RETURN b.id, o.id"))
        .doesNotContain("matches reused");
    assertThat(explain("MATCH (a:A)-[:R]->(b) OPTIONAL MATCH (a)-[:R]->(o) SET b.x = o.id")).doesNotContain("matches reused");
  }

  /** Past the matches the step remembers for one row, the rows after it are matched again. */
  @Test
  void aRowWithMoreMatchesThanAreRemembered() {
    database.transaction(() -> {
      final MutableVertex hub = database.newVertex("N").set("k", 1).save();
      for (int i = 0; i < 10_050; i++)
        hub.newEdge("R", database.newVertex("N").set("k", 2).save()).save();
    });
    final String query = "MATCH (n:N {k: 1}) UNWIND [1, 2, 3] AS x OPTIONAL MATCH (n)-[:R]->(o) RETURN x, o";
    final long[] perRow = new long[4];
    try (final ResultSet rs = database.query("opencypher", query)) {
      while (rs.hasNext())
        perRow[rs.next().<Number>getProperty("x").intValue()]++;
    }
    assertThat(perRow).containsExactly(0, 10_050, 10_050, 10_050);
    assertThat(profile(query)).contains("reused: 0");
  }

  /** The rows read behind such a row, the one read ahead of the part included, are not lost when its matches turn out to be too many. */
  @Test
  void theRowsReadBehindARowWithTooManyMatchesAreAnswered() {
    database.transaction(() -> {
      for (int k = 1; k <= 40; k++) {
        final MutableVertex hub = database.newVertex("N").set("k", k).save();
        for (int i = 0; i < (k == 1 ? 10_050 : k % 3); i++)
          hub.newEdge("R", database.newVertex("N").set("k", 0).save()).save();
      }
    });
    final String query = "UNWIND [1] + range(1, 40) AS k MATCH (n:N {k: k}) WITH n, k ORDER BY k OPTIONAL MATCH (n)-[:R]->(o) "
        + "RETURN k, count(o) AS matches, count(*) AS rows ORDER BY k";
    try (final ResultSet rs = database.query("opencypher", query)) {
      for (int k = 1; k <= 40; k++) {
        final Result row = rs.next();
        assertThat(row.<Number>getProperty("k").intValue()).isEqualTo(k);
        final long matches = k == 1 ? 20_100 : k % 3;
        assertThat(row.<Number>getProperty("matches").longValue()).as("k %d", k).isEqualTo(matches);
        assertThat(row.<Number>getProperty("rows").longValue()).as("k %d", k).isEqualTo(Math.max(matches, 1));
      }
      assertThat(rs.hasNext()).isFalse();
    }
  }

  /** The rows held for one run of the plan are bounded: 16, then four times as many up to 4,096. */
  @Test
  void theInputIsGivenToThePlanInParts() {
    assertThat(profile("UNWIND range(0, 19999) AS k OPTIONAL MATCH (a:A {id: k}) RETURN count(a)")).contains("plan runs: 9)");
  }

  /** A clause with no index to use hashes its label once, not once per part of the input. */
  @Test
  void theLabelIsReadOnceForAllTheParts() {
    final String query = "UNWIND range(0, 1999) AS k OPTIONAL MATCH (b:B {code: k}) RETURN count(b)";
    assertThat(profile(query)).contains("ValueHashJoin").contains("plan runs: 5)");
    final long labelled = database.countType("B", true);
    final long before = ((Number) database.getStats().get("readRecord")).longValue();
    try (final ResultSet rs = database.query("opencypher", query)) {
      while (rs.hasNext())
        rs.next();
    }
    assertThat(((Number) database.getStats().get("readRecord")).longValue() - before).isLessThan(3 * labelled);
  }

  /** The nodes and relationships without a name are others in each clause: a clause does not take the ones of a clause before for its own. */
  @Test
  void anAnonymousNodeOfAnEarlierClauseIsNotTheOneOfALaterClause() {
    // the three relationships of A 11, each with each of the three of the later clause
    for (final String query : List.of("MATCH (a:A {id: 11})-[:R]->() OPTIONAL MATCH (a)-[:R*1..1]->() RETURN a.id",
        "MATCH (a:A {id: 11}) OPTIONAL MATCH (a)-[:R]->() OPTIONAL MATCH (a)-[:R*1..1]->() RETURN a.id",
        "MATCH (a:A {id: 11}) OPTIONAL MATCH (a)-[:R]->() MATCH (a)-[:R*1..1]->() RETURN a.id",
        "MATCH (a:A {id: 11})-[:R]->() WITH * MATCH (a)-[:R*1..1]->() RETURN a.id",
        "MATCH (a:A {id: 11})-[:R]->() WITH * MATCH (a)-[:R]->() RETURN a.id"))
      try (final ResultSet rs = database.query("opencypher", query)) {
        assertThat(rs.stream().count()).as(query).isEqualTo(9);
      }
  }

  /** A row is handed out before the input row after it is read: a LIMIT does not meet the error of a row it never asks for. */
  @Test
  void aLimitDoesNotReadTheInputRowAfterIt() {
    try (final ResultSet rs = database.query("opencypher",
        "UNWIND [1, 2, 0] AS k WITH 10 / k AS x OPTIONAL MATCH (a:A {id: x}) RETURN a.id AS id LIMIT 2")) {
      assertThat(rs.stream().map(row -> row.<Number>getProperty("id").intValue()).toList()).containsExactly(10, 5);
    }
  }

  /** The name that numbers the input rows stays inside the step. */
  @Test
  void noRowShowsANameOfTheStep() {
    for (final String query : List.of("MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(b) RETURN *",
        "MATCH (a:A)-[:R]->(b) OPTIONAL MATCH (a)-[:R]->(o) WITH * RETURN *"))
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          assertThat(rs.next().getPropertyNames()).allMatch(name -> name.length() == 1 && !name.isBlank());
      }
  }

  /** An error of an input row fails the statement, also when the plan of the clause needs no input row to know it has no match. */
  @Test
  void anErrorOfAnInputRowIsNotLost() {
    for (final String clause : List.of("OPTIONAL MATCH (a:A {id: x})", "OPTIONAL MATCH (n:N) WHERE n.k = x", "OPTIONAL MATCH (a:A) WHERE false"))
      assertThatThrownBy(() -> {
        try (final ResultSet rs = database.query("opencypher", "UNWIND [1, 0] AS k WITH 1 / k AS x " + clause + " RETURN x")) {
          while (rs.hasNext())
            rs.next();
        }
      }).as(clause).hasStackTraceContaining("by zero");
  }

  private String explain(final String query) {
    try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query)) {
      return rs.getExecutionPlan().get().prettyPrint(0, 2);
    }
  }

  private String profile(final String query) {
    try (final ResultSet rs = database.query("opencypher", "PROFILE " + query)) {
      while (rs.hasNext())
        rs.next();
      return rs.getExecutionPlan().get().prettyPrint(0, 2);
    }
  }
}
