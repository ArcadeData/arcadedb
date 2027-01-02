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
package com.arcadedb.query.opencypher.planner;

import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.query.opencypher.ast.CypherStatement;
import com.arcadedb.query.opencypher.optimizer.OptimizerDecline;
import com.arcadedb.query.opencypher.optimizer.plan.PhysicalPlan;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** The test-only observer of the openCypher plan decisions (#15724). */
class CypherPlanningObserverTest extends TestHelper {
  private final List<String>           events = new ArrayList<>();
  /** A shadow run (#15724) keeps its observer installed for the whole run: restored after each test. */
  private       CypherPlanningObserver previous;

  @BeforeEach
  void graph() {
    database.getSchema().createVertexType("A");
    database.getSchema().createVertexType("B");
    database.getSchema().createEdgeType("R");
    database.transaction(() -> {
      for (int i = 0; i < 3; i++)
        database.newVertex("A").set("id", i).save().newEdge("R", database.newVertex("B").set("id", i).save()).save();
    });
    previous = CypherPlanningObserver.installed();
    CypherPlanningObserver.install(new CypherPlanningObserver() {
      @Override
      public void routed(final DatabaseInternal db, final CypherStatement statement, final Map<String, Object> parameters,
          final String queryText, final LegacyRoute route, final OptimizerDecline decline, final boolean optimizerFailed,
          final PhysicalPlan physicalPlan) {
        events.add("routed:" + route + ":" + decline + ":" + (physicalPlan != null));
      }

      @Override
      public void segmentRouted(final CypherStatement statement, final String queryText, final MatchSegment segment,
          final LegacyRoute route, final OptimizerDecline decline) {
        events.add("segment " + segment.firstClause() + ":" + route + ":" + decline);
      }

      @Override
      public void plannedWithoutGate(final GatelessPlan site, final CypherStatement statement) {
        events.add("gateless:" + site);
      }
    });
  }

  @AfterEach
  void uninstall() {
    CypherPlanningObserver.install(previous);
  }

  @Test
  void hearsAnOptimizedStatement() {
    rows("MATCH (a:A)-[:R]->(b:B) RETURN a");
    assertThat(events).containsExactly("routed:null:null:true");
  }

  @Test
  void hearsTheGateRoute() {
    rows("MATCH (n:A)-[:R {w: 1}]->(m:B), (o:A)-[:R]->(:B) RETURN n");
    assertThat(events).containsExactly("routed:DISCONNECTED_INLINE_RELATIONSHIP_PREDICATE:null:false");
  }

  @Test
  void hearsTheOptimizerDecline() {
    rows("MATCH (a:A) OPTIONAL MATCH (b:B) WHERE b.x > rand() RETURN b");
    assertThat(events).containsExactly("segment 0:null:null", "segment 1:null:NON_DETERMINISTIC_PREDICATE_ON_A_FREE_PART",
        "routed:null:null:true");
  }

  /** A statement planned by its runs of MATCH clauses (#15769): the route of each run, then the plan of the runs, with no route. */
  @Test
  void hearsTheRouteOfEachRunOfMatchClauses() {
    rows("MATCH (a:A) WITH a MATCH (a)-[:R]->(b) WITH b UNWIND [1] AS x MATCH (c:A) RETURN b, c");
    assertThat(events).containsExactly("segment 0:null:null", "segment 2:null:null", "segment 5:null:null", "routed:null:null:true");
  }

  /** None of its runs planned, the statement keeps the gate's route. */
  @Test
  void aStatementWithNoRunPlannedKeepsTheGateRoute() {
    rows("UNWIND [1] AS x MATCH (c:A) WHERE c.x > rand() RETURN c");
    assertThat(events).containsExactly("segment 1:null:NON_DETERMINISTIC_PREDICATE_ON_A_FREE_PART", "routed:MATCH_AFTER_NON_MATCH:null:false");
  }

  /** The runs of a statement that writes are planned too (#15799), up to its first write. */
  @Test
  void hearsTheRouteOfEachRunOfAStatementThatWrites() {
    write("UNWIND [0, 1] AS x MATCH (c:A {id: x}) SET c.w = x WITH c MATCH (c)-[:R]->(d) RETURN d");
    assertThat(events).containsExactly("segment 1:null:null", "segment 4:null:null", "routed:null:null:true");

    events.clear();
    write("MATCH (a:A) WITH a SET a.w = 1");
    assertThat(events).containsExactly("segment 0:null:null", "routed:null:null:true");

    // a DELETE behind a WITH too (#15960)
    events.clear();
    write("UNWIND [0] AS x MATCH (c:A {id: x}) WITH c DETACH DELETE c");
    assertThat(events).containsExactly("segment 1:null:null", "routed:null:null:true");

    // one before a body that writes, and one of a statement with several MERGE (#15593)
    events.clear();
    write("UNWIND [1] AS x MATCH (c:A {id: x}) FOREACH (y IN [c] | SET y.w = x)");
    assertThat(events).containsExactly("segment 1:null:null", "routed:null:null:true");

    events.clear();
    write("MATCH (c:A) MERGE (:A {id: c.id}) MERGE (:B {id: c.id})");
    assertThat(events).containsExactly("segment 0:null:null", "routed:null:null:true");

    // none of its runs planned, the statement keeps the gate's route
    events.clear();
    write("UNWIND [1] AS x MATCH (c:A {id: x})-[:R {w: 1}]->(d:B), (e:A)-[:R]->(:B) SET c.w = x");
    assertThat(events).containsExactly("routed:DISCONNECTED_INLINE_RELATIONSHIP_PREDICATE:null:false");
  }

  /** A range the input row bounds on a property an ordered index covers keeps the steps, which read it in the index (#15778). */
  @Test
  void aRangeFromTheInputRowNamesItsRoute() {
    database.command("sql", "CREATE PROPERTY A.id INTEGER");
    database.command("sql", "CREATE INDEX ON A (id) NOTUNIQUE");
    rows("UNWIND [0, 1] AS x MATCH (c:A) WHERE c.id > x RETURN c");
    assertThat(events).containsExactly("segment 1:RANGE_FROM_THE_INPUT_ROW:null", "routed:MATCH_AFTER_NON_MATCH:null:false");

    // without an ordered index the bound is a filter of the optimizer's join
    events.clear();
    rows("UNWIND [0, 1] AS x MATCH (c:B) WHERE c.id > x RETURN c");
    assertThat(events).containsExactly("segment 1:null:null", "routed:null:null:true");
  }

  /**
   * A part with no node of the input rows whose predicate may answer differently each time keeps the steps, which evaluate it once per
   * candidate of each input row (#15778). A value computed from the row is evaluated once per row by the join.
   */
  @Test
  void aFreePartWithAPredicateThatMayAnswerDifferentlyNamesTheDecline() {
    rows("UNWIND [1, 2] AS x MATCH (c:A) WHERE c.id = toInteger(rand() * 3) RETURN c");
    assertThat(events).containsExactly("segment 1:null:NON_DETERMINISTIC_PREDICATE_ON_A_FREE_PART",
        "routed:MATCH_AFTER_NON_MATCH:null:false");

    events.clear();
    rows("UNWIND [1, 2] AS x MATCH (c:A {id: toInteger(x)}) RETURN c");
    assertThat(events).containsExactly("segment 1:null:null", "routed:null:null:true");

    events.clear();
    rows("UNWIND [1, 2] AS x MATCH (c:A {id: x}) WHERE c.id = x RETURN c");
    assertThat(events).containsExactly("segment 1:null:null", "routed:null:null:true");
  }

  @Test
  void hearsACallBody() {
    rows("MATCH (a:A) CALL { WITH a MATCH (a)-->(b) RETURN b } RETURN b");
    assertThat(events).contains("segment 1:null:null").noneMatch(event -> event.startsWith("gateless"));

    // One that writes too
    events.clear();
    write("MATCH (a:A) CALL { WITH a MATCH (a)-->(b) SET b.seen = true RETURN b } RETURN b");
    assertThat(events).contains("segment 1:null:null").noneMatch(event -> event.startsWith("gateless"));
  }

  @Test
  void hearsAnExistsBody() {
    rows("MATCH (a:A) WHERE COUNT { MATCH (a)-->(b) WITH b WHERE b.id >= 0 RETURN b } > 0 RETURN a");
    assertThat(events).contains("segment 0:null:null").noneMatch(event -> event.startsWith("gateless"));

    // In a statement that writes too
    events.clear();
    write("MATCH (a:A) WHERE COUNT { MATCH (a)-->(b) WITH b WHERE b.id >= 0 RETURN b } > 0 SET a.seen = true");
    assertThat(events).contains("segment 0:null:null").noneMatch(event -> event.startsWith("gateless"));
  }

  @Test
  void hearsEachUnionBranchThroughTheGate() {
    rows("MATCH (a:A) RETURN a.id AS x UNION MATCH (b:B) RETURN b.id AS x");
    assertThat(events).containsExactly("routed:null:null:true", "routed:null:null:true");
  }

  @Test
  void rowsDoNotDependOnTheObserver() {
    final String query = "MATCH (a:A) WHERE EXISTS { MATCH (a)-->() } RETURN a.id AS id ORDER BY id";
    final List<Object> observed = rows(query);
    CypherPlanningObserver.install(null);
    assertThat(rows(query)).isEqualTo(observed).hasSize(3);
  }

  /** Runs a statement that writes, and takes back what it wrote. */
  private void write(final String query) {
    database.begin();
    try {
      database.command("opencypher", query).close();
    } finally {
      database.rollback();
    }
  }

  private List<Object> rows(final String query) {
    final List<Object> rows = new ArrayList<>();
    try (final ResultSet result = database.query("opencypher", query)) {
      while (result.hasNext()) {
        final Result row = result.next();
        rows.add(row.toMap().toString());
      }
    }
    return rows;
  }
}
