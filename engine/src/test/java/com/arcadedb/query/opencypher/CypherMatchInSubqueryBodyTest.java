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
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.olap.GraphAnalyticalViewRegistry;
import com.arcadedb.query.opencypher.ast.CypherStatement;
import com.arcadedb.query.opencypher.executor.CypherExecutionPlan;
import com.arcadedb.query.opencypher.executor.operators.AbstractPhysicalOperator;
import com.arcadedb.query.opencypher.optimizer.OptimizerDecline;
import com.arcadedb.query.opencypher.optimizer.plan.PhysicalPlan;
import com.arcadedb.query.opencypher.parser.Cypher25AntlrParser;
import com.arcadedb.query.opencypher.paths.BothPaths;
import com.arcadedb.query.opencypher.planner.CypherExecutionPlanner;
import com.arcadedb.query.opencypher.planner.CypherPlanningObserver;
import com.arcadedb.query.opencypher.planner.GatelessPlan;
import com.arcadedb.query.opencypher.planner.LegacyRoute;
import com.arcadedb.query.opencypher.planner.MatchSegment;
import com.arcadedb.query.opencypher.planner.SubqueryBodyPlanner;
import com.arcadedb.query.opencypher.query.OpenCypherQueryEngine;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.StringJoiner;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A {@code MATCH} in the body of a {@code CALL { }}, {@code EXISTS { }}, {@code COUNT { }} or {@code COLLECT { }}, which starts from
 * the row of the enclosing statement (#15593). Pinned as literals before the bodies move from the legacy steps to the optimizer. Every
 * pin is a statement that only reads; each expected row is the values of the row joined by a dash, in the order of the RETURN columns,
 * a list sorted.
 * <p>
 * The fixture:
 * <pre>
 * A (id unique index): 1, 2, 3, 4, code the same as id
 * T (id unique index): id and code 1 'a', 2 'b', 3 'c', 5 'x', and 'none' without id and code
 * R:                   A1-&gt;A2 (n 1), A2-&gt;A3 (n 2), A1-&gt;A3 (n 3), A3-&gt;A1 (n 4), A3-&gt;A3 (n 5)
 * L:                   A1-&gt;T 'b' (n 1), A2-&gt;T 'c' (n 2)
 * </pre>
 */
class CypherMatchInSubqueryBodyTest extends TestHelper {

  /** A query and the rows it returns, in any order. */
  record Pin(String query, String... rows) {
    @Override
    public String toString() {
      return query;
    }
  }

  /** Bodies with a run of MATCH clauses the optimizer can plan. */
  static Stream<Pin> planned() {
    return Stream.of(//
        // The four kinds, from a bound node
        new Pin("MATCH (a:A) CALL (a) { MATCH (a)-[:R]->(b) RETURN b.id AS x } RETURN a.id, x", "1-2", "1-3", "2-3", "3-1", "3-3"),
        new Pin("MATCH (a:A) WHERE EXISTS { MATCH (a)-[:R]->(b) WHERE b.id = 3 } RETURN a.id", "1", "2", "3"),
        new Pin("MATCH (a:A) WHERE NOT EXISTS { MATCH (a)-[:L]->(t:T) WHERE t.name = 'b' } RETURN a.id", "2", "3", "4"),
        new Pin("MATCH (a:A) RETURN a.id, COUNT { MATCH (a)-[r:R]->(b) WHERE r.n > 1 AND b.id > 1 } AS c", "1-1", "2-1", "3-1", "4-0"),
        new Pin("MATCH (a:A) RETURN a.id, COLLECT { MATCH (a)-[:R]->(b) RETURN b.id } AS l", "1-[2, 3]", "2-[3]", "3-[1, 3]", "4-[]"),
        // Every way to import into a CALL
        new Pin("MATCH (a:A) CALL { WITH a MATCH (a)-[:R]->(b) RETURN b.id AS x } RETURN a.id, x", "1-2", "1-3", "2-3", "3-1", "3-3"),
        new Pin("MATCH (a:A) CALL (*) { MATCH (a)-[:R]->(b) RETURN b.id AS x } RETURN a.id, x", "1-2", "1-3", "2-3", "3-1", "3-3"),
        new Pin("MATCH (a:A) WHERE a.id < 3 CALL () { MATCH (t:T) WHERE t.id > 2 RETURN t.name AS x } RETURN a.id, x", "1-c", "1-x", "2-c",
            "2-x"),
        new Pin("UNWIND [1, 2] AS a CALL { MATCH (a:T) WHERE a.id = 5 RETURN a.name AS x } RETURN a, x", "1-x", "2-x"),
        // Both ends bound, two hops, a cycle, a variable length, an incoming hop, a self loop
        new Pin("MATCH (a:A), (b:A) WHERE EXISTS { MATCH (a)-[r:R]->(b) WHERE r.n < 4 } RETURN a.id, b.id", "1-2", "2-3", "1-3"),
        new Pin("MATCH (a:A) CALL (a) { MATCH (a)-[:R]->(b)-[:R]->(c) RETURN b.id AS x, c.id AS y } RETURN a.id, x, y", "1-2-3",
            "1-3-1", "1-3-3", "2-3-1", "2-3-3", "3-1-2", "3-1-3", "3-3-1"),
        new Pin("MATCH (a:A) WHERE EXISTS { MATCH (a)-[:R]->(b)-[:R]->(a) WHERE b.id = 3 } RETURN a.id", "1"),
        new Pin("MATCH (a:A) CALL (a) { MATCH (a)-[:R*2..2]->(c) RETURN c.id AS x } RETURN a.id, x", "1-3", "1-1", "1-3", "2-1", "2-3",
            "3-2", "3-3", "3-1"),
        new Pin("MATCH (a:A) RETURN a.id, COLLECT { MATCH (a)<-[:R]-(b) RETURN b.id } AS l", "1-[3]", "2-[1]", "3-[1, 2, 3]", "4-[]"),
        // Looked up by a value of the outer row: indexed, not indexed, by record id, in a list
        new Pin("MATCH (a:A) CALL (a) { MATCH (t:T {id: a.id}) RETURN t.name AS x } RETURN a.id, x", "1-a", "2-b", "3-c"),
        new Pin("MATCH (a:A) CALL (a) { MATCH (t:T {code: a.code}) RETURN t.name AS x } RETURN a.id, x", "1-a", "2-b", "3-c"),
        new Pin("MATCH (a:A) WHERE EXISTS { MATCH (t:T {code: a.code}) WHERE t.name <> 'b' } RETURN a.id", "1", "3"),
        new Pin("UNWIND [2, null, 'z', 5, 2] AS k RETURN k, COLLECT { MATCH (t:T {code: k}) RETURN t.name } AS l", "2-[b]", "null-[]",
            "z-[]", "5-[x]", "2-[b]"),
        new Pin("MATCH (a:A {id: 1}) WITH id(a) AS i CALL (i) { MATCH (n:A) WHERE id(n) = i RETURN n.id AS x } RETURN x", "1"),
        new Pin("UNWIND [[1, 9], [], [5, 3]] AS ids RETURN size(ids), COLLECT { MATCH (t:T) WHERE t.id IN ids RETURN t.name } AS l",
            "2-[a]", "0-[]", "2-[c, x]"),
        // Joined on no equality, and expanded from the node found
        new Pin("MATCH (a:A) RETURN a.id, COUNT { MATCH (t:T) WHERE t.code > a.code } AS c", "1-3", "2-2", "3-1", "4-1"),
        new Pin("MATCH (t:T) WHERE t.id IS NOT NULL CALL (t) { MATCH (a:A {code: t.code})-[:R]->(b) RETURN b.id AS x } RETURN t.name, x",
            "a-2", "a-3", "b-3", "c-1", "c-3"),
        // A predicate on the outer row alone
        new Pin("MATCH (a:A) WHERE EXISTS { MATCH (a)-[:R]->(b) WHERE a.id > 1 } RETURN a.id", "2", "3"),
        // Several runs of MATCH clauses: the outer names stay readable after a WITH of the body, in all but the importing WITH
        new Pin("MATCH (a:A) WHERE EXISTS { MATCH (a)-[:R]->(b) WITH b MATCH (b)-[:R]->(a) RETURN b } RETURN a.id", "1", "3"),
        new Pin("MATCH (a:A) CALL (a) { MATCH (a)-[:R]->(b) WITH b MATCH (b)-[:R]->(a) RETURN b.id AS x } RETURN a.id, x", "1-3", "3-1",
            "3-3"),
        new Pin("MATCH (a:A {id: 1}) CALL { WITH a MATCH (a)-[:R]->(b) WITH b MATCH (b)-[:R]->(a) RETURN b.id AS x, a.id AS y } RETURN x, y",
            "2-3", "3-1", "3-3"),
        new Pin("MATCH (a:A) CALL (a) { UNWIND [1, 2] AS n MATCH (t:T {id: n}) RETURN t.name AS x } RETURN a.id, x", "1-a", "1-b", "2-a",
            "2-b", "3-a", "3-b", "4-a", "4-b"),
        new Pin("MATCH (a:A) RETURN a.id, COLLECT { MATCH (a)-[:R]->(b) WITH max(b.id) AS m MATCH (t:T {code: m}) RETURN t.name } AS l",
            "1-[c]", "2-[c]", "3-[c]", "4-[]"),
        // UNION branches, and bodies in bodies
        new Pin("MATCH (a:A) CALL (a) { MATCH (a)-[:R]->(b) RETURN b.id AS x UNION MATCH (a)-[:L]->(t) RETURN t.id AS x } RETURN a.id, x",
            "1-2", "1-3", "2-3", "3-1", "3-3"),
        new Pin("MATCH (a:A) WHERE EXISTS { MATCH (a)-[:L]->(t) RETURN t UNION ALL MATCH (t:T {id: a.id}) RETURN t } RETURN a.id", "1",
            "2", "3"),
        new Pin("MATCH (a:A) WHERE EXISTS { MATCH (a)-[:R]->(b) WHERE EXISTS { MATCH (b)-[:L]->(t) WHERE t.id > a.id } } RETURN a.id", "1"),
        new Pin("MATCH (a:A) CALL (a) { MATCH (a)-[:R]->(b) CALL (b) { MATCH (b)-[:L]->(t) RETURN t.name AS y } RETURN y } RETURN a.id, y",
            "1-c", "3-b"),
        // A seed value that is no node, or a node of another label, matches nothing
        new Pin("UNWIND [null, 1, 'z', {id: 1}] AS a RETURN COUNT { MATCH (a)-[r:R]->(b) WHERE b.id > 0 } AS c", "0", "0", "0", "0"),
        new Pin("OPTIONAL MATCH (a:A {id: 99}) RETURN COLLECT { MATCH (a)-[:R]->(b) RETURN b.id } AS l", "[]"),
        new Pin("MATCH (a:A) RETURN a.id, COLLECT { MATCH (a:T)-[:R]->(b) RETURN b.id } AS l", "1-[]", "2-[]", "3-[]", "4-[]"),
        new Pin("MATCH (:A {id: 1})-[r:R]->() WITH [r] AS l UNWIND l AS a RETURN COUNT { MATCH (a)-[:R]->(b) WHERE b.id > 0 } AS c", "0", "0"),
        // What the body does with its rows
        new Pin("MATCH (a:A) CALL (a) { MATCH (a)-[:R]->(b) RETURN b.id AS x ORDER BY x DESC LIMIT 1 } RETURN a.id, x", "1-3", "2-3",
            "3-3"),
        new Pin("MATCH (a:A) CALL (a) { MATCH (a)-[:R]->(b) RETURN count(b) AS c, sum(b.id) AS s } RETURN a.id, c, s", "1-2-5", "2-1-3",
            "3-2-4", "4-0-0"),
        new Pin("MATCH (a:A) CALL (a) { MATCH (a)-[:R]->(b) MATCH (b)-[:L]->(t) RETURN DISTINCT t.name AS x } RETURN a.id, x", "1-c", "3-b"),
        new Pin("MATCH (a:A) CALL (a) { OPTIONAL MATCH (a)-[:L]->(t) RETURN t.name AS x } RETURN a.id, x", "1-b", "2-c", "3-null", "4-null"),
        new Pin("MATCH (a:A)-[r:R]->(b) WHERE EXISTS { MATCH (a)-[r]->(c) WHERE c.id = 3 } RETURN a.id, b.id", "1-3", "2-3", "3-3"),
        new Pin("MATCH (a:A) CALL (a) { MATCH (a)-[:R]->(b) RETURN b.id AS x } RETURN a.id, x ORDER BY a.id, x LIMIT 2", "1-2", "1-3"));
  }

  /** Bodies the gate keeps on the steps. */
  static Stream<Pin> onTheSteps() {
    return Stream.of(//
        new Pin("MATCH (a:A) CALL (a) { OPTIONAL MATCH (a)-[:L]->(t:$('T')) RETURN t.name AS x } RETURN a.id, x", "1-b", "2-c", "3-null",
            "4-null"),
        new Pin("MATCH (a:A) RETURN a.id, COLLECT { MATCH (t:T) WHERE t.id > a.id RETURN t.id } AS l", "1-[2, 3, 5]", "2-[3, 5]", "3-[5]",
            "4-[5]"));
  }

  @Override
  protected void beginTest() {
    for (final String type : new String[] { "A", "T" }) {
      database.command("sql", "CREATE VERTEX TYPE " + type);
      database.command("sql", "CREATE PROPERTY " + type + ".id INTEGER");
      database.command("sql", "CREATE INDEX ON " + type + " (id) UNIQUE");
    }
    database.command("sql", "CREATE EDGE TYPE R");
    database.command("sql", "CREATE EDGE TYPE L");
    database.transaction(() -> {
      final MutableVertex[] a = new MutableVertex[5];
      for (int i = 1; i <= 4; i++)
        a[i] = database.newVertex("A").set("id", i).set("code", i).save();
      database.newVertex("T").set("id", 1).set("code", 1).set("name", "a").save();
      final MutableVertex b = database.newVertex("T").set("id", 2).set("code", 2).set("name", "b").save();
      final MutableVertex c = database.newVertex("T").set("id", 3).set("code", 3).set("name", "c").save();
      database.newVertex("T").set("id", 5).set("code", 5).set("name", "x").save();
      database.newVertex("T").set("name", "none").save();
      a[1].newEdge("R", a[2]).set("n", 1).save();
      a[2].newEdge("R", a[3]).set("n", 2).save();
      a[1].newEdge("R", a[3]).set("n", 3).save();
      a[3].newEdge("R", a[1]).set("n", 4).save();
      a[3].newEdge("R", a[3]).set("n", 5).save();
      a[1].newEdge("L", b).set("n", 1).save();
      a[2].newEdge("L", c).set("n", 2).save();
    });
  }

  @ParameterizedTest
  @MethodSource({ "planned", "onTheSteps" })
  void answers(final Pin pin) {
    assertThat(rows(pin.query())).as(pin.query()).containsExactlyInAnyOrder(pin.rows());
    // The second run finds what the first one kept
    assertThat(rows(pin.query())).as(pin.query()).containsExactlyInAnyOrder(pin.rows());
  }

  @ParameterizedTest
  @MethodSource("planned")
  void bothPathsAgree(final Pin pin) {
    BothPaths.assertBothPathsAgree(database, pin.query(), Map.of());
  }

  /** The optimizer plans a run of MATCH clauses of these bodies, whatever plans the statement around them. */
  @ParameterizedTest
  @MethodSource("planned")
  void theOptimizerPlansTheBody(final Pin pin) {
    assertThat(bodyRoutes(pin.query())).as(pin.query()).contains("OPTIMIZER");
  }

  @ParameterizedTest
  @MethodSource("onTheSteps")
  void theBodyStaysOnTheSteps(final Pin pin) {
    assertThat(bodyRoutes(pin.query())).as(pin.query()).isNotEmpty().doesNotContain("OPTIMIZER");
  }

  /** The plan of a body is kept for the next executions of the statement, until the schema changes. */
  @Test
  void theBodyIsPlannedOnceUntilTheSchemaChanges() {
    final String query = "MATCH (a:A) RETURN a.id, COLLECT { MATCH (t:T {code: a.code}) RETURN t.name } AS l";
    final String[] expected = { "1-[a]", "2-[b]", "3-[c]", "4-[]" };
    assertThat(bodyRoutes(query, expected)).containsExactly("OPTIMIZER");
    assertThat(bodyRoutes(query, expected)).isEmpty();
    // The same body text in another statement is another body
    assertThat(bodyRoutes("MATCH (a:A) WHERE a.id > 0 RETURN a.id, COLLECT { MATCH (t:T {code: a.code}) RETURN t.name } AS l", expected))
        .containsExactly("OPTIMIZER");

    database.command("sql", "CREATE PROPERTY T.code INTEGER");
    database.command("sql", "CREATE INDEX ON T (code) NOTUNIQUE");
    assertThat(bodyRoutes(query, expected)).containsExactly("OPTIMIZER");
    assertThat(bodyRoutes(query, expected)).isEmpty();
  }

  /** The body of a statement that writes is planned once too, not once per outer row, and its plan kept. */
  @Test
  void theBodyOfAStatementThatWritesIsPlannedOnce() {
    final String query = "MATCH (a:A) WHERE EXISTS { MATCH (t:T {code: a.code}) } SET a.code = a.id RETURN a.id";
    database.transaction(() -> assertThat(bodyRoutes(query, "1", "2", "3")).containsExactly("OPTIMIZER"));
    database.transaction(() -> assertThat(bodyRoutes(query, "1", "2", "3")).isEmpty());
  }

  /**
   * A lookup with no index reads its label a few times for all the outer rows, not once for each. The outer rows bind a node: the chain
   * of a body that reads a scalar is built again for each row, on the steps too.
   */
  @Test
  void aLookupWithNoIndexDoesNotReadTheLabelForEveryOuterRow() {
    database.command("sql", "CREATE VERTEX TYPE N");
    database.command("sql", "CREATE VERTEX TYPE P");
    database.transaction(() -> {
      for (int i = 0; i < 1_000; i++)
        database.newVertex("N").set("code", i % 500).set("text", "" + i).set("kind", i % 2).save();
      for (int i = 1; i <= 400; i++)
        database.newVertex("P").set("x", i).save();
    });
    for (final String body : new String[] { "MATCH (n:N {code: p.x})", "MATCH (n:N) WHERE n.code = p.x AND n.kind IN [0, 1]",
        "MATCH (n:N) WHERE n.code = p.x AND n.code = p.x + 0" }) {
      final long before = readRecords();
      assertThat(rows("MATCH (p:P) CALL (p) { " + body + " RETURN count(n.text) AS c } RETURN sum(c) AS s")).as(body)
          .containsExactly("800");
      assertThat(readRecords() - before).as(body).isLessThan(20_000);
    }
  }

  /** The table kept for the outer rows answers as the comparison does: other number types, texts, nulls, a key of few values. */
  @Test
  void aKeptTableComparesAsTheStepsDo() {
    database.command("sql", "CREATE VERTEX TYPE N");
    database.command("sql", "CREATE VERTEX TYPE D");
    database.command("sql", "CREATE VERTEX TYPE P");
    database.command("sql", "CREATE PROPERTY D.v STRING");
    database.transaction(() -> {
      for (int i = 0; i < 100; i++) {
        database.newVertex("N").set("v", i).set("few", i % 3).set("some", i % 20).save();
        database.newVertex("D").set("v", "" + i).save();
      }
      database.newVertex("N").set("v", 5.0d).set("few", 1).save();
      database.newVertex("N").set("v", 5.5f).set("few", 1).save();
      database.newVertex("N").set("v", "5").set("few", 1).save();
      database.newVertex("N").set("v", true).save();
      database.newVertex("N").set("v", List.of(1, 2)).save();
      database.newVertex("N").set("v", 9_007_199_254_740_993L).save();
      database.newVertex("N").set("v", 33_554_432).save();
      final Object[] keys = { 1, 5, 5.0d, 5.5d, 5.5f, "5", "5.0", true, "true", List.of(1, 2), 9_007_199_254_740_992L, 9_007_199_254_740_993L,
          Map.of("a", 1), Double.NaN, 5L, 33_554_432f };
      for (int i = 0; i < keys.length; i++)
        database.newVertex("P").set("id", i).set("x", keys[i]).save();
      database.newVertex("P").set("id", keys.length).save();
    });
    for (final String type : new String[] { "N", "D" })
      for (final String key : new String[] { "v", "few", "some" }) {
        final String tail = " RETURN p.id, COUNT { MATCH (n:" + type + " {" + key + ": p.x}) WHERE n.v <> 7 } AS c, "
            + "COLLECT { MATCH (n:" + type + ") WHERE p.x = n." + key + " RETURN n.v } AS l";
        BothPaths.assertBothPathsAgree(database, "MATCH (p:P)" + tail, Map.of());
        // each key alone too: the first run of a body builds no table
        for (int id = 0; id <= 16; id++)
          BothPaths.assertBothPathsAgree(database, "MATCH (p:P {id: $id})" + tail, Map.of("id", id));
      }
  }

  /** Integers and doubles compare with a property declared FLOAT as on the steps, in the first run and on the kept table. */
  @Test
  void aPropertyDeclaredFloatComparesAsTheStepsDo() {
    database.command("sql", "CREATE VERTEX TYPE F");
    database.command("sql", "CREATE PROPERTY F.v FLOAT");
    database.command("sql", "CREATE VERTEX TYPE P");
    database.transaction(() -> {
      for (int i = 0; i < 20; i++)
        database.newVertex("F").set("v", 16_777_210f + i).save();
      database.newVertex("F").set("v", 0.1f).save();
      final Object[] keys = { 16_777_217, 16_777_216L, 16_777_218, 16_777_217.0d, 0.1d, 0.1f, "0.1", 16_777_219 };
      for (int i = 0; i < keys.length; i++)
        database.newVertex("P").set("id", i).set("x", keys[i]).save();
    });
    BothPaths.assertBothPathsAgree(database, "MATCH (p:P) RETURN p.id, COLLECT { MATCH (n:F {v: p.x}) RETURN toString(n.v) } AS l", Map.of());
  }

  /** The row a body starts from is one, whatever the label its nodes are checked for: a join onto it buffers nothing for others. */
  @Test
  void theSeedOfABodyIsPlannedAsOneRow() {
    assertThat(bodyPlan("MATCH (a:A), (t:T) WHERE t.code = a.code RETURN t.name", "a")).contains("ValueHashJoin").contains("[one input row]");
    assertThat(bodyPlan("UNWIND [1, 2] AS x MATCH (a:A), (t:T) WHERE t.code = a.code RETURN t.name", "a")).contains("ValueHashJoin")
        .doesNotContain("[one input row]");
    // every part of the pattern holds a node of the row
    assertThat(bodyPlan("MATCH (a:A)-[:R]->(b) RETURN b.id", "a")).containsPattern("InputRows.*rows=1\\]");
    assertThat(bodyPlan("UNWIND [1, 2] AS x MATCH (a:A)-[:R]->(b) RETURN b.id", "a")).containsPattern("InputRows.*rows=4\\]");
  }

  /** Through a view, the statement may stop reading a body at any row, so its hops are fused only when it reads every row itself. */
  @Test
  void theHopsOfABodyAreFusedOnlyWhenItReadsEveryRow() {
    database.command("sql", "CREATE GRAPH ANALYTICAL VIEW v VERTEX TYPES (A, T) EDGE TYPES (R) UPDATE MODE OFF");
    assertThat(GraphAnalyticalViewRegistry.get(database, "v").awaitReady(60, TimeUnit.SECONDS)).isTrue();
    final String hops = "MATCH (a:A)-[:R]->(b)-[:R]->(c) WHERE c.id > 0 ";
    assertThat(bodyPlan(hops + "RETURN c.id", "a")).contains("GAVExpandAll").doesNotContain("GAVFusedChain");
    assertThat(bodyPlan(hops + "RETURN count(c.id) AS n", "a")).contains("GAVFusedChain");
  }

  /** The plan of the first run of MATCH clauses of a body that starts from a row with the names. */
  private String bodyPlan(final String body, final String... names) {
    final CypherStatement statement = new Cypher25AntlrParser().parse(body);
    final PhysicalPlan plan = SubqueryBodyPlanner.DEFAULT.plan((DatabaseInternal) database, statement, Map.of(), Set.of(names), true, true);
    for (int i = 0; i < statement.getClausesInOrder().size(); i++)
      if (plan.getSegment(i) != null)
        return plan.getSegment(i).explain();
    return "";
  }

  /** What an EXISTS satisfied by its first row left open is closed before its body runs for the next outer row. */
  @Test
  void aBodyLeftHalfReadIsClosedBeforeItRunsAgain() {
    for (final String body : new String[] { "EXISTS { MATCH (t:T) WHERE t.code >= 0 AND a.id > 0 }",
        "EXISTS { MATCH (t:T) WITH t, a WHERE a.id > 0 RETURN t }", "EXISTS { MATCH (t:T) WITH DISTINCT a RETURN a }",
        "EXISTS { MATCH (t:T) WITH t, a LIMIT 1 RETURN t, a }", "EXISTS { MATCH (t:T) UNWIND [1, 2] AS x RETURN x, a }",
        "COUNT { MATCH (t:T) RETURN a.id LIMIT 3 } = 3", "size(COLLECT { MATCH (t:T) WITH t, a LIMIT 3 RETURN a.id }) = 3" }) {
      final OpenRuns root = new OpenRuns();
      final String query = "MATCH (a:A) WHERE " + body + " RETURN a.id";
      final CypherExecutionPlan plan = new CypherExecutionPlanner((DatabaseInternal) database, new Cypher25AntlrParser().parse(query),
          Map.of(), OpenCypherQueryEngine.getExpressionEvaluator(), query).createExecutionPlan(database.getConfiguration())
          .withBodyPlanner(new SubqueryBodyPlanner() {
            @Override
            public PhysicalPlan plan(final DatabaseInternal db, final CypherStatement body, final Map<String, Object> parameters,
                final Set<String> seedNames, final boolean seedsGlobal, final boolean readsViews) {
              root.setChild(planNow(db, body, parameters, seedNames, seedsGlobal, readsViews).getSegment(0).getRootOperator());
              return PhysicalPlan.ofSegments(Map.of(0, new PhysicalPlan(null, null, root, 1, 1)));
            }
          });
      try (final ResultSet rs = plan.execute()) {
        int rows = 0;
        for (; rs.hasNext(); rs.next())
          ++rows;
        assertThat(rows).as(body).isEqualTo(4);
      }
      assertThat(root.opened).as(body).isEqualTo(4);
      assertThat(root.mostOpen).as(body).isEqualTo(1);
    }
  }

  /** Runs the operator it is given, and counts its executions open at a time. */
  private static final class OpenRuns extends AbstractPhysicalOperator {
    private int opened;
    private int open;
    private int mostOpen;

    private OpenRuns() {
      super(1, 1);
    }

    @Override
    public ResultSet execute(final CommandContext context, final int nRecords) {
      final ResultSet rows = child.execute(context, nRecords);
      ++opened;
      mostOpen = Math.max(mostOpen, ++open);
      return new ResultSet() {
        private boolean closed;

        @Override
        public boolean hasNext() {
          return rows.hasNext();
        }

        @Override
        public Result next() {
          return rows.next();
        }

        @Override
        public void close() {
          if (!closed)
            --open;
          closed = true;
          rows.close();
        }
      };
    }

    @Override
    public String getOperatorType() {
      return "OpenRuns";
    }
  }

  /** The parts a count over disconnected patterns is the product of are no bodies: made again for each execution, they keep the steps. */
  @Test
  void thePartsOfADisconnectedCountStayOnTheSteps() {
    for (final String query : new String[] { "MATCH (a:A)-[:R*1..2]->(b), (c:T) RETURN count(*) AS c",
        "MATCH (a:A) WHERE a.id > 1 MATCH (c:T) WHERE c.code > 0 RETURN count(*) AS c",
        "MATCH (a:A)-[:R]->(b) WHERE b.id > a.id MATCH (c:T) RETURN count(*) AS c" }) {
      assertThat(bodyRoutes(query)).as(query).isEmpty();
      BothPaths.assertBothPathsAgree(database, query, Map.of());
    }
  }

  /** A predicate that answers differently each time is asked for every outer row, which a table kept for them would not do. */
  @Test
  void aBodyWithANondeterministicPredicateStaysOnTheSteps() {
    assertThat(bodyPlan("MATCH (a:A), (n) WHERE n.code = a.code AND n.id < rand() RETURN n", "a")).isEmpty();
    assertThat(bodyPlan("MATCH (a:A), (n:T) WHERE n.code = a.code AND n.id < rand() RETURN n", "a")).isEmpty();
  }

  /** A body reads the variable of a list predicate or a comprehension as it reads one of the outer row. */
  @Test
  void aBodyReadsTheVariableOfAListExpression() {
    for (final String query : new String[] { "MATCH (a:A) WHERE any(x IN [a.code, 99] WHERE EXISTS { MATCH (t:T) WHERE t.code = x }) RETURN a.id",
        "MATCH (a:A) RETURN a.id, [x IN [a.code, a.code + 1] | COUNT { MATCH (t:T {code: x}) }] AS l",
        "MATCH (a:A) RETURN a.id, [x IN [a] WHERE EXISTS { MATCH (x)-[:R]->(b) WHERE b.id > x.id } | x.id] AS l" }) {
      assertThat(rows(query)).as(query).isNotEmpty();
      BothPaths.assertBothPathsAgree(database, query, Map.of());
    }
  }

  /** An EXISTS stops at its first row: it does not read the label its body scans. */
  @Test
  void anExistsStopsAtItsFirstRow() {
    database.command("sql", "CREATE VERTEX TYPE N");
    database.transaction(() -> {
      for (int i = 0; i < 5_000; i++)
        database.newVertex("N").set("v", i).save();
    });
    final long before = readRecords();
    assertThat(rows("UNWIND range(1, 100) AS x WITH x WHERE EXISTS { MATCH (n:N) WHERE n.v >= 0 } RETURN count(x) AS c")).containsExactly(
        "100");
    assertThat(readRecords() - before).isLessThan(150_000);
  }

  /** A MATCH of a body that reads nothing of the outer row is read by its first runs only, as on the steps, which keep the scan. */
  @Test
  void aMatchThatReadsNothingOfTheOuterRowIsNotReadAgainForEachOne() {
    database.command("sql", "CREATE VERTEX TYPE Outer1");
    database.command("sql", "CREATE VERTEX TYPE Item");
    database.transaction(() -> {
      for (int i = 0; i < 300; i++) {
        database.newVertex("Item").set("id", i).set("g", i % 10).save();
        if (i < 100)
          database.newVertex("Outer1").set("id", i).set("g", i % 10).save();
      }
    });
    for (final String body : new String[] { "MATCH (n:Item {g: 7}) RETURN n.id AS x", "MATCH (n:Item) RETURN n.g AS x, count(*) AS c",
        "MATCH (n:Item) WHERE n.g > o.g RETURN count(n) AS x", "MATCH (n:Item {g: 70}) RETURN n.id AS x",
        "MATCH (n:Item {g: 7}), (m:Item {g: 8}) RETURN n.id + m.id AS x", "MATCH (n:Item {g: 7}) RETURN n.id AS x ORDER BY x LIMIT 2",
        "MATCH (n:Item) WHERE n.id = o.id OR n.id = o.id + 1 RETURN n.id AS x" }) {
      final String query = "MATCH (o:Outer1) CALL (o) { " + body + " } RETURN o.id, x";
      final long before = readRecords();
      rows(query);
      assertThat(readRecords() - before).as(query).isLessThan(5_000);
      BothPaths.assertBothPathsAgree(database, query, Map.of());
    }
    // a run that stops before the end keeps nothing, and the next one that does not gets every row
    final String stops = "MATCH (o:Outer1) CALL (o) { MATCH (n:Item) WHERE n.id >= 0 RETURN n.id AS x LIMIT 3 } "
        + "WITH o, count(x) AS c WHERE c = 3 RETURN count(o) AS n";
    assertThat(rows(stops)).containsExactly("100");
    BothPaths.assertBothPathsAgree(database, "MATCH (o:Outer1) WHERE EXISTS { MATCH (n:Item) WHERE n.g > o.g } RETURN o.id", Map.of());
  }

  /** What a body keeps for the next outer rows counts against the heap budget of the queries: past it nothing is kept, and the rows stay. */
  @Test
  void whatABodyKeepsIsChargedToTheHeapBudget() {
    database.command("sql", "CREATE VERTEX TYPE Heavy");
    final String text = "x".repeat(2_000);
    database.transaction(() -> {
      for (int i = 0; i < 1_500; i++)
        database.newVertex("Heavy").set("id", i).set("key", text + i).save();
    });
    final long previous = GlobalConfiguration.QUERY_MAX_HEAP_RAM.getValueAsLong();
    for (final String query : new String[] {
        "MATCH (a:Heavy) WHERE a.id < 20 CALL (a) { MATCH (n:Heavy) WHERE n.key = a.key RETURN n.id AS x } RETURN x",
        "MATCH (a:Heavy) WHERE a.id < 20 CALL (a) { MATCH (n:Heavy) WHERE n.id >= 0 RETURN n.key AS k } RETURN count(k) AS x" })
      try {
        long before = readRecords();
        final List<String> rows = rows(query);
        assertThat(readRecords() - before).as("kept: %s", query).isLessThan(8_000);

        GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(1L);
        before = readRecords();
        assertThat(rows(query)).as(query).containsExactlyInAnyOrderElementsOf(rows);
        assertThat(readRecords() - before).as("not kept: %s", query).isGreaterThan(25_000);
      } finally {
        GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(previous);
      }
  }

  /** A body that returns only the distinct ends of a walk of any length visits each node once, and not once per path between the two. */
  @Test
  void theDistinctEndsOfAWalkAreFoundWithoutListingItsPaths() {
    database.command("sql", "CREATE VERTEX TYPE Ladder");
    database.command("sql", "CREATE EDGE TYPE Rung");
    database.transaction(() -> {
      // 14 diamonds in a row: 43 nodes, and 2^14 paths from the first to the last
      MutableVertex from = database.newVertex("Ladder").set("id", 0).save();
      for (int i = 0; i < 14; i++) {
        final MutableVertex to = database.newVertex("Ladder").set("id", 3 * i + 3).save();
        for (int side = 1; side <= 2; side++) {
          final MutableVertex middle = database.newVertex("Ladder").set("id", 3 * i + side).save();
          from.newEdge("Rung", middle).save();
          middle.newEdge("Rung", to).save();
        }
        from = to;
      }
    });
    for (final String query : new String[] { "MATCH (a:Ladder {id: 0}) CALL (a) { MATCH (a)-[:Rung*1..28]->(n) RETURN DISTINCT n } RETURN n.id",
        "MATCH (a:Ladder {id: 0}) CALL (a) { MATCH (a)-[:Rung*1..28]->(n) RETURN count(DISTINCT n) AS c } RETURN c",
        "CALL { MATCH (a:Ladder {id: 0})-[:Rung*1..28]->(n) RETURN DISTINCT n } RETURN n.id",
        "MATCH (a:Ladder {id: 0}) RETURN COLLECT { MATCH (a)-[:Rung*1..28]->(n) RETURN DISTINCT n.id } AS l" }) {
      final long before = readRecords();
      assertThat(rows(query)).as(query).isNotEmpty();
      assertThat(readRecords() - before).as(query).isLessThan(2_000);
      BothPaths.assertBothPathsAgree(database, query, Map.of());
    }
  }

  /**
   * A user without read permission on the type gets the same rows as on the steps, also after a user with it ran the statement and left
   * the plan of its body in the cache.
   */
  @Test
  void aUserWithoutReadPermissionOnTheTypeGetsTheSameRowsAsOnTheSteps() {
    final DatabaseFactory secured = new DatabaseFactory(getDatabasePath() + "-acl").setSecurity(db -> {
    });
    if (secured.exists())
      secured.open().drop();
    final Database restricted = secured.create();
    try {
      for (final String type : List.of("Open", "Plain", "Secret", "SecretPlain")) {
        restricted.command("sql", "CREATE VERTEX TYPE " + type);
        if (!type.endsWith("Plain")) {
          restricted.command("sql", "CREATE PROPERTY " + type + ".id INTEGER");
          restricted.command("sql", "CREATE INDEX ON " + type + " (id) UNIQUE");
        }
      }
      restricted.command("sql", "CREATE EDGE TYPE R");
      restricted.transaction(() -> {
        for (int i = 1; i <= 3; i++) {
          final MutableVertex open = restricted.newVertex("Open").set("id", i).save();
          restricted.newVertex("Plain").set("id", i).save();
          restricted.newVertex("SecretPlain").set("id", i).save();
          open.newEdge("R", restricted.newVertex("Secret").set("id", i).save());
        }
      });
      final List<String> refused = List.of("MATCH (o:Open) RETURN o.id, COLLECT { MATCH (n:Secret {id: o.id}) RETURN n.id } AS l",
          "MATCH (o:Open) RETURN o.id, COLLECT { MATCH (n:SecretPlain {id: o.id}) RETURN n.id } AS l",
          "MATCH (o:Open) WHERE EXISTS { MATCH (n:SecretPlain) WHERE n.id = o.id } RETURN o.id",
          "MATCH (o:Open) WHERE EXISTS { MATCH (n:Secret {id: 9}) WHERE n.id = o.id } RETURN o.id",
          "MATCH (o:Open) CALL (o) { MATCH (o)-[:R]->(n:Secret) RETURN n.id AS id } RETURN id",
          "MATCH (o:Open) RETURN COUNT { MATCH (o)-[:R]->(n:Secret) WHERE n.id > 0 } AS c");
      final List<String> expand = List.of("MATCH (o:Open) CALL (o) { MATCH (o)-[:R]->(n) RETURN n.id AS id } RETURN id",
          "MATCH (o:Open) RETURN COLLECT { MATCH (n {id: o.id}) RETURN n.id } AS l");
      final String answered = "MATCH (o:Open) RETURN COUNT { MATCH (n:Plain {id: o.id}) WHERE n.id > 1 } AS c";
      final List<String> refusedWrites = List.of(
          "MATCH (o:Open) SET o.x = COUNT { MATCH (n:SecretPlain {id: o.id}) WHERE n.id > 0 } RETURN o.x",
          "MATCH (o:Open) CALL (o) { MATCH (o)-[:R]->(n) RETURN n.id AS id } SET o.x = id RETURN id",
          "MATCH (o:Open) CALL (o) { MATCH (n:Secret {id: o.id}) SET n.x = 1 RETURN n.id AS id } RETURN id",
          "MATCH (o:Open) CALL (o) { MATCH (n:SecretPlain {id: o.id}) CREATE (:Plain {id: n.id}) RETURN n.id AS id } RETURN id");
      for (final String query : refused)
        assertThat(rows(restricted, query)).as(query).isNotNull();
      for (final String query : refusedWrites) {
        restricted.begin();
        assertThat(rows(restricted, query)).as(query).hasSize(3);
        restricted.rollback();
      }
      for (final String query : expand)
        assertThat(rows(restricted, query)).as(query).hasSize(3);

      CypherMatchLookupByRowValueTest.deny(restricted, "Secret", "SecretPlain");
      for (final String query : refused) {
        assertThatThrownBy(() -> rows(restricted, query)).as(query).isInstanceOf(SecurityException.class);
        BothPaths.assertBothPathsAgree(restricted, query, Map.of());
      }
      for (final String query : expand) {
        // no label names the type: refused when the plan the other user left in the cache reads it, as on the steps
        assertThatThrownBy(() -> rows(restricted, query)).as(query).isInstanceOf(SecurityException.class);
        BothPaths.assertBothPathsAgree(restricted, query, Map.of());
      }
      for (final String query : refusedWrites) {
        restricted.begin();
        assertThatThrownBy(() -> rows(restricted, query)).as(query).isInstanceOf(SecurityException.class);
        restricted.rollback();
      }
      assertThat(rows(restricted, answered)).containsExactlyInAnyOrder("0", "1", "1");
      BothPaths.assertBothPathsAgree(restricted, answered, Map.of());
    } finally {
      DatabaseContext.INSTANCE.getContext(restricted.getDatabasePath()).setCurrentUser(null);
      restricted.drop();
      secured.close();
    }
  }

  private long readRecords() {
    return ((Number) ((LocalDatabase) database).getStats().get("readRecord")).longValue();
  }

  /** The route of each run of MATCH clauses of a subquery body the statement plans. */
  private List<String> bodyRoutes(final String query, final String... expected) {
    return bodyRoutes(() -> {
      final List<String> rows = rows(query);
      if (expected.length > 0)
        assertThat(rows).as(query).containsExactlyInAnyOrder(expected);
    });
  }

  /** The route of each run of MATCH clauses of a subquery body the thread plans while it runs the statement. */
  static List<String> bodyRoutes(final Runnable statement) {
    final List<String> routes = new ArrayList<>();
    final CypherPlanningObserver before = CypherPlanningObserver.installed();
    final Thread thread = Thread.currentThread();
    CypherPlanningObserver.install(new CypherPlanningObserver() {
      @Override
      public void routed(final DatabaseInternal database, final CypherStatement statement, final Map<String, Object> parameters,
          final String queryText, final LegacyRoute route, final OptimizerDecline decline, final boolean optimizerFailed,
          final PhysicalPlan physicalPlan) {
      }

      @Override
      public void segmentRouted(final CypherStatement statement, final String queryText, final MatchSegment segment,
          final LegacyRoute route, final OptimizerDecline decline) {
        if (segment.seeded() && Thread.currentThread() == thread)
          routes.add(route != null ? route.name() : decline != null ? decline.name() : "OPTIMIZER");
      }

      @Override
      public void plannedWithoutGate(final GatelessPlan site, final CypherStatement statement) {
      }
    });
    try {
      statement.run();
    } finally {
      CypherPlanningObserver.install(before);
    }
    return routes;
  }

  /** An error of a body is the error of the statement, not an empty answer. */
  @Test
  void anErrorInTheBodyFailsTheStatement() {
    assertThatThrownBy(
            () -> rows("MATCH (a:A) WHERE EXISTS { MATCH (a)-[:R]->(b) WHERE b.id / 0 > 1 } RETURN a.id"))
        .hasMessageContaining("zero");
  }

  List<String> rows(final String query) {
    return rows(database, query);
  }

  private static List<String> rows(final Database database, final String query) {
    final List<String> rows = new ArrayList<>();
    try (final ResultSet rs = database.command("opencypher", query)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        final StringJoiner line = new StringJoiner("-");
        for (final String name : row.getPropertyNames())
          line.add(row.getProperty(name) instanceof List<?> list ? list.stream().map(String::valueOf).sorted().toList().toString() :
              String.valueOf(row.<Object>getProperty(name)));
        rows.add(line.toString());
      }
    }
    return rows;
  }
}
