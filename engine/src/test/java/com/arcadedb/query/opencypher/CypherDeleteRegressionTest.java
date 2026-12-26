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
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for what an openCypher DELETE removes and the graph it leaves: expression targets, a node deleted
 * together with all its relationships, and sequential DELETE/SET statements that must leave a consistent graph.
 *
 * Each nested class holds the regression tests of one GitHub issue, named in its Javadoc.
 */
class CypherDeleteRegressionTest {
  /**
   * Regression tests for GitHub issue #12259: an openCypher {@code DELETE} target that is not a plain
   * {@code name(.key|[index])*} chain was resolved from its source text, which found no variable for {@code [a][0]} or
   * {@code [a, b]} and silently deleted nothing. Such a target is now evaluated from its parsed expression.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class DeleteExpressionTarget extends TestHelper {
    private static final String MATCH = "MATCH (a:V)-[r:F]->(b:V) ";

    @BeforeEach
    void createGraph() {
      database.getSchema().createVertexType("V");
      database.getSchema().createEdgeType("F");
      database.transaction(() -> database.command("opencypher", "CREATE (:V {k:0})-[:F]->(:V {k:1}), (:V {k:2})-[:F]->(:V {k:3})").close());
    }

    // Regression: #12259
    @Test
    void indexedListLiteralDeletesTheElement() {
      run(MATCH + "DETACH DELETE [a][0]");
      assertThat(nodes()).isEqualTo(2L);
      assertThat(keysLeft()).isEqualTo("[1, 3]");
    }

    // Regression: #12259
    @Test
    void indexedListLiteralOfAFunctionDeletesTheElement() {
      run(MATCH + "DETACH DELETE [startNode(r)][0]");
      assertThat(nodes()).isEqualTo(2L);
      assertThat(keysLeft()).isEqualTo("[1, 3]");
    }

    // Regression: #12259
    /** A list target deletes its elements, the same as the list-variable form {@code WITH [a, b] AS l DETACH DELETE l}. */
    @Test
    void listLiteralDeletesEveryElementLikeAListVariable() {
      run(MATCH + "DETACH DELETE [a, b]");
      assertThat(nodes()).isEqualTo(0L);

      createGraphAgain();
      run(MATCH + "DETACH DELETE [startNode(r), endNode(r)]");
      assertThat(nodes()).isEqualTo(0L);

      createGraphAgain();
      run(MATCH + "WITH [a, b] AS l DETACH DELETE l");
      assertThat(nodes()).isEqualTo(0L);
    }

    // Regression: #12259
    @Test
    void listLiteralOfRelationshipsDeletesThem() {
      run(MATCH + "DELETE [r]");
      assertThat(relationships()).isEqualTo(0L);
      assertThat(nodes()).isEqualTo(4L);
    }

    // Regression: #12259
    @Test
    void parenthesizedVariableIsDeleted() {
      run(MATCH + "DETACH DELETE (a)");
      assertThat(nodes()).isEqualTo(2L);
      assertThat(keysLeft()).isEqualTo("[1, 3]");
    }

    // Regression: #12259
    /** The text resolver read the index as a literal integer: a variable index threw a NumberFormatException. */
    @Test
    void listIndexedByAVariableDeletesTheElement() {
      run(MATCH + "WITH a, b, [a, b] AS l, 1 AS i DETACH DELETE l[i]");
      assertThat(nodes()).isEqualTo(2L);
      assertThat(keysLeft()).isEqualTo("[0, 2]");
    }

    // Regression: #12259
    @Test
    void caseAndCoalesceTargetsAreEvaluated() {
      run(MATCH + "DETACH DELETE CASE WHEN a.k = 0 THEN a ELSE b END");
      assertThat(keysLeft()).isEqualTo("[1, 2]");

      createGraphAgain();
      run(MATCH + "DETACH DELETE coalesce(null, b)");
      assertThat(keysLeft()).isEqualTo("[0, 2]");
    }

    // Regression: #12259
    /**
     * The parser hands the target text over with its whitespace stripped, so a CASE that reads no property is one identifier as text
     * ({@code CASEWHENtrueTHENaELSEbEND}): the target is told apart on its parsed expression, never on that text.
     */
    @Test
    void caseWhoseTextLooksLikeAnIdentifierIsEvaluated() {
      run(MATCH + "DETACH DELETE CASE WHEN true THEN a ELSE b END");
      assertThat(keysLeft()).isEqualTo("[1, 3]");
    }

    // Regression: #12259
    /** Every variable an expression target reads has to be in scope, as a plain variable target does. */
    @Test
    void undefinedVariableInsideAnExpressionTargetIsRefused() {
      assertThatThrownBy(() -> run(MATCH + "DETACH DELETE [a, missing]")).isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("missing");
      assertThatThrownBy(() -> run(MATCH + "DETACH DELETE (missing)")).isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("missing");
      assertThat(nodes()).isEqualTo(4L);
    }

    // Regression: #12259
    /** What the text resolver already read keeps working: a variable, a map key, a literal and a parameter index. */
    @Test
    void chainedTargetsStillWork() {
      run(MATCH + "WITH a, {n: b} AS m DETACH DELETE a, m.n");
      assertThat(nodes()).isEqualTo(0L);

      createGraphAgain();
      database.transaction(() -> database.command("opencypher", MATCH + "WITH [a, b] AS l DETACH DELETE l[$i]", "i", 0).close());
      assertThat(keysLeft()).isEqualTo("[1, 3]");
    }

    // Regression: #12259
    /** A target that cannot be a node, relationship or path is still refused before anything runs. */
    @Test
    void scalarTargetsAreStillRefused() {
      assertThatThrownBy(() -> run(MATCH + "DELETE 1 + 1")).isInstanceOf(CommandParsingException.class);
      assertThatThrownBy(() -> run(MATCH + "DELETE a:V")).isInstanceOf(CommandParsingException.class);
      assertThatThrownBy(() -> run(MATCH + "DELETE (true OR false)")).isInstanceOf(CommandParsingException.class);
      assertThat(nodes()).isEqualTo(4L);
    }

    private void createGraphAgain() {
      database.transaction(() -> {
        database.command("opencypher", "MATCH (n) DETACH DELETE n").close();
        database.command("opencypher", "CREATE (:V {k:0})-[:F]->(:V {k:1}), (:V {k:2})-[:F]->(:V {k:3})").close();
      });
    }

    private void run(final String cypher) {
      database.transaction(() -> database.command("opencypher", cypher).close());
    }

    private long nodes() {
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:V) RETURN count(n) AS c")) {
        return ((Number) rs.next().getProperty("c")).longValue();
      }
    }

    private long relationships() {
      try (final ResultSet rs = database.query("opencypher", "MATCH ()-[r:F]->() RETURN count(r) AS c")) {
        return ((Number) rs.next().getProperty("c")).longValue();
      }
    }

    private String keysLeft() {
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:V) WITH n ORDER BY n.k RETURN collect(n.k) AS k")) {
        return rs.next().getProperty("k").toString();
      }
    }
  }

  /**
   * {@code MATCH (n)-[r]-() DELETE r, n} deletes a node bound to several relationships: the DeleteConnectedNode check runs once
   * every row is processed, not per row (#8997).
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class DeleteNodeAndAllItsRelationships extends TestHelper {

    @BeforeEach
    void load() {
      database.transaction(() -> database.command("opencypher", """
          CREATE (n:N {id: 1}), (n)-[:R]->(:N {id: 2}), (n)-[:R]->(:N {id: 3}),
                 (m:N {id: 4}), (m)-[:R]->(:N {id: 5})""").close());
    }

    private List<String> remaining() {
      final List<String> out = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (n:N) OPTIONAL MATCH (n)-[r]->() RETURN n.id AS id, count(r) AS out ORDER BY id")) {
        while (rs.hasNext()) {
          final var r = rs.next();
          out.add(r.<Object>getProperty("id") + ":" + r.<Object>getProperty("out"));
        }
      }
      return out;
    }

    // Regression: #8997
    @Test
    void deleteRelationshipsAndNodeWithTwoRelationships() {
      database.transaction(() -> database.command("opencypher", "MATCH (n:N {id: 4})-[r]-() DELETE r, n").close());
      database.transaction(() -> database.command("opencypher", "MATCH (n:N {id: 1})-[r]-() DELETE r, n").close());
      assertThat(remaining()).containsExactly("2:0", "3:0", "5:0");
    }

    // Regression: #8997
    @Test
    void deleteWithOptionalMatch() {
      database.transaction(() -> database.command("opencypher", "MATCH (n:N {id: 1}) OPTIONAL MATCH (n)-[r]-() DELETE n, r").close());
      assertThat(remaining()).containsExactly("2:0", "3:0", "4:1", "5:0");
    }

    // Regression: #8997
    @Test
    void nodeStillConnectedAfterEveryRowStillFails() {
      assertThatThrownBy(() -> database.transaction(() -> database.command("opencypher", "MATCH (n:N {id: 1})-[r]-() DELETE n").close()))
          .hasMessageContaining("DeleteConnectedNode")
          .isInstanceOf(CommandExecutionException.class);
      assertThat(remaining()).containsExactly("1:2", "2:0", "3:0", "4:1", "5:0");
    }

    // Regression: #8997
    @Test
    void selfLoopAndSharedNode() {
      database.transaction(() -> database.command("opencypher", "CREATE (x:S {id: 9})-[:L]->(x), (x)-[:L]->(:S {id: 10})").close());
      database.transaction(() -> database.command("opencypher", "MATCH (n:S {id: 9})-[r]-() DELETE r, n").close());
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:S) RETURN n.id AS id")) {
        assertThat(rs.stream().map(r -> r.<Object>getProperty("id")).toList()).containsExactly(10);
      }
    }

    // Regression: #8997
    @Test
    void sameIsolatedNodeBoundInTwoRows() {
      database.transaction(() -> database.command("opencypher", "CREATE (:I {id: 1}), (:I {id: 2})").close());
      database.transaction(() -> database.command("opencypher", "MATCH (a:I), (b:I) DELETE a, b").close());
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:I) RETURN count(n) AS c")) {
        assertThat(rs.next().<Number>getProperty("c").longValue()).isZero();
      }
    }

    // Regression: #8997
    @Test
    void unidirectionalEdgeType() {
      database.getSchema().createVertexType("U");
      database.getSchema().buildEdgeType().withName("UE").withBidirectional(false).create();
      database.transaction(() -> database.command("opencypher", "CREATE (u:U {id: 1})-[:UE]->(:U {id: 2}), (u)-[:UE]->(:U {id: 3})").close());
      database.transaction(() -> database.command("opencypher", "MATCH (n:U {id: 1})-[r]-() DELETE r, n").close());
      try (final ResultSet rs = database.query("opencypher", "MATCH (n:U) RETURN n.id AS id ORDER BY id")) {
        assertThat(rs.stream().map(r -> r.<Object>getProperty("id")).toList()).containsExactly(2, 3);
      }
    }

    // Regression: #8997
    @Test
    void insideAnOpenTransactionTheNodeIsDeletedWhenTheStatementEnds() {
      database.begin();
      database.command("opencypher", "MATCH (n:N {id: 1})-[r]-() DELETE r, n").close();
      database.commit();
      assertThat(remaining()).containsExactly("2:0", "3:0", "4:1", "5:0");
    }

    // Regression: #8997
    @Test
    void failingStatementWithoutAnOuterTransactionDeletesNothing() {
      // node 1 also has an edge of another type that the pattern does not match, so it is still connected at the end
      database.getSchema().createEdgeType("OTHER");
      database.transaction(() -> database.command("opencypher", "MATCH (a:N {id: 1}), (b:N {id: 5}) CREATE (a)-[:OTHER]->(b)").close());

      assertThatThrownBy(() -> database.command("opencypher", "MATCH (n:N {id: 1})-[r:R]->() DELETE r, n").close())
          .isInstanceOf(CommandExecutionException.class).hasMessageContaining("DeleteConnectedNode");
      assertThat(remaining()).containsExactly("1:3", "2:0", "3:0", "4:1", "5:0");
    }

    // Regression: #8997
    @Test
    void limitDownstreamStillAppliesTheWholeDelete() {
      database.command("opencypher", "MATCH (n:N {id: 1})-[r]-() DELETE r, n RETURN 1 AS one LIMIT 1").close();
      // the DELETE consumes its whole input before a downstream LIMIT can stop it
      assertThat(remaining()).containsExactly("2:0", "3:0", "4:1", "5:0");
    }

    // Regression: #8997
    @Test
    void failingStatementWithReturnLeavesTheGraphUnchanged() {
      database.getSchema().createEdgeType("OTHER");
      database.transaction(() -> database.command("opencypher", "MATCH (a:N {id: 1}), (b:N {id: 5}) CREATE (a)-[:OTHER]->(b)").close());

      assertThatThrownBy(() -> {
        try (final ResultSet rs = database.command("opencypher", "MATCH (n:N {id: 1})-[r:R]->() DELETE r, n RETURN 1 AS one")) {
          while (rs.hasNext())
            rs.next();
        }
      }).isInstanceOf(CommandExecutionException.class).hasMessageContaining("DeleteConnectedNode");
      assertThat(remaining()).containsExactly("1:3", "2:0", "3:0", "4:1", "5:0");
    }

    // Regression: #8997
    @Test
    void foreachDeleteOfNodeWithSeveralRelationships() {
      database.transaction(() -> database.command("opencypher",
          "MATCH (n:N {id: 1})-[r]-() WITH n, collect(r) AS rs FOREACH (x IN rs | DELETE x) DELETE n").close());
      assertThat(remaining()).containsExactly("2:0", "3:0", "4:1", "5:0");
    }

    // Regression: #8997
    @Test
    void limitOverManyRowsStillAppliesTheWholeDelete() {
      database.transaction(() -> database.command("opencypher",
          "CREATE (h:H {id: 1}) WITH h UNWIND range(1, 500) AS i CREATE (h)-[:R]->(:Leaf {id: i})").close());

      // 500 rows, far more than one batch: the DELETE still consumes its input before the LIMIT can stop it
      database.command("opencypher", "MATCH (n:H)-[r:R]-() DELETE r, n RETURN 1 AS one LIMIT 1").close();

      try (final ResultSet rs = database.query("opencypher", "MATCH (:H)-[r:R]->() RETURN count(r) AS c")) {
        assertThat(rs.next().<Number>getProperty("c").longValue()).isZero();
      }
    }

    // Regression: #8997
    @Test
    void booleanAndStringScalarsIntoTypedListsStayConsistent() {
      database.command("sql", "CREATE VERTEX TYPE Flags");
      database.command("sql", "CREATE PROPERTY Flags.bools LIST OF BOOLEAN");
      database.command("sql", "CREATE PROPERTY Flags.strs LIST OF STRING");
      database.transaction(() -> database.command("opencypher", "CREATE (:Flags {bools: true, strs: 'x'})").close());
      try (final ResultSet rs = database.query("sql", "SELECT bools, strs FROM Flags")) {
        final var r = rs.next();
        assertThat(r.<List<Object>>getProperty("bools")).containsExactly(true);
        assertThat(r.<List<Object>>getProperty("strs")).containsExactly("x");
      }
    }
  }

  /**
   * Regression test for GitHub issue #5097.
   * Sequential Cypher write statements (DELETE, SET) executed each in its own transaction
   * (mimicking the HTTP /api/v1/command autocommit boundary) must leave a consistent graph
   * state. The reporter observed intermittent impossible states (nodes vanishing, label
   * BugU -> U, SET updates not applied) after only DELETE + SET + SET.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class SequentialDeleteSet {
    private static final String DB_PATH = "./target/databases/cypher-issue-5097";
    private Database database;

    @BeforeEach
    void setUp() {
      final DatabaseFactory factory = new DatabaseFactory(DB_PATH);
      if (factory.exists())
        factory.open().drop();
      database = factory.create();
    }

    @AfterEach
    void tearDown() {
      if (database != null && database.isOpen())
        database.drop();
      final File dir = new File(DB_PATH);
      if (dir.exists())
        deleteRecursively(dir);
    }

    private static void deleteRecursively(final File f) {
      final File[] children = f.listFiles();
      if (children != null)
        for (final File c : children)
          deleteRecursively(c);
      f.delete();
    }

    // Round-robin set of single-thread executors: each command runs on a rotating worker thread,
    // still strictly serial (submit().get()), mimicking Undertow's pooled worker threads that serve
    // sequential keep-alive requests on ever-changing threads while reusing the shared cached plan.
    private ExecutorService[] pool;
    private final AtomicInteger threadPicker = new AtomicInteger();

    /** Runs a cypher command in its own transaction, like the HTTP handler autocommit boundary. */
    private List<Result> cmd(final String cypher) {
      final List<Result> out = new ArrayList<>();
      final Runnable body = () -> database.transaction(() -> {
        try (final ResultSet rs = database.command("cypher", cypher)) {
          while (rs.hasNext())
            out.add(rs.next());
        }
      });
      if (pool == null)
        body.run();
      else {
        try {
          pool[threadPicker.getAndIncrement() % pool.length].submit(body).get();
        } catch (final Exception e) {
          throw new RuntimeException(e);
        }
      }
      return out;
    }

    // Regression: #5097
    @Test
    void sequentialDeleteSetKeepsConsistentState() {
      runLoop(200);
    }

    // Regression: #5097
    @Test
    void deleteManyEdgesWhileMatchingDoesNotCorrupt() {
      final int hubs = 3;
      final int fanout = 500;

      // Build: hub active vertices each with `fanout` FRIEND edges to distinct inactive targets.
      cmd("MATCH (n) DETACH DELETE n");
      final StringBuilder create = new StringBuilder();
      for (int h = 0; h < hubs; h++) {
        create.setLength(0);
        // Create the hub then fan out its edges in a single statement batch.
        cmd("CREATE (a:BugU {id:" + (h * 1000) + ", active:true})");
        for (int i = 0; i < fanout; i++) {
          cmd("MATCH (a:BugU {id:" + (h * 1000) + ", active:true}) "
              + "CREATE (a)-[:FRIEND]->(:BugU {id:" + (h * 1000 + i + 1) + ", active:false})");
        }
      }

      final long edgesBefore = ((Number) cmd("MATCH ()-[r:FRIEND]->() RETURN count(r) AS cnt").get(0).getProperty("cnt")).longValue();
      assertThat(edgesBefore).isEqualTo((long) hubs * fanout);

      // The reporter's exact delete pattern, now over many edges per source vertex: the lazy edge
      // iterator in MatchRelationshipStep is advanced while DeleteStep removes edges from the same list.
      cmd("MATCH (a:BugU {active:true})-[r:FRIEND]->(b:BugU {active:false}) DELETE r");

      final long edgesAfter = ((Number) cmd("MATCH ()-[r:FRIEND]->() RETURN count(r) AS cnt").get(0).getProperty("cnt")).longValue();
      final long nodesAfter = ((Number) cmd("MATCH (n:BugU) RETURN count(n) AS cnt").get(0).getProperty("cnt")).longValue();

      assertThat(edgesAfter).as("all FRIEND edges must be deleted").isEqualTo(0L);
      assertThat(nodesAfter).as("no vertex may be lost").isEqualTo((long) hubs * (fanout + 1));
    }

    // Regression: #5097
    @Test
    void sequentialDeleteSetAcrossRotatingWorkerThreads() throws Exception {
      // Mimic the HTTP server: sequential requests served by a rotating pool of worker threads that
      // all reuse the shared, never-invalidated cached PhysicalPlan.
      pool = new ExecutorService[8];
      for (int i = 0; i < pool.length; i++)
        pool[i] = Executors.newSingleThreadExecutor();
      try {
        runLoop(300);
      } finally {
        for (final ExecutorService es : pool)
          es.shutdownNow();
        pool = null;
      }
    }

    private void runLoop(final int iterations) {
      final List<String> failures = new ArrayList<>();

      for (int loop = 0; loop < iterations; loop++) {
        // Setup
        cmd("MATCH (n) DETACH DELETE n");
        cmd("CREATE (a:BugU {id:1, active:true}), (b:BugU {id:2, active:false}), "
            + "(c:BugU {id:3, active:true}), (d:BugU {id:4, active:false}), "
            + "(a)-[:FRIEND]->(b), (c)-[:FRIEND]->(d)");

        // Verify setup
        final long setupNodes = (long) ((Number) cmd("MATCH (n:BugU) RETURN count(n) AS cnt").get(0).getProperty("cnt")).longValue();
        final long setupEdges = (long) ((Number) cmd("MATCH ()-[r:FRIEND]->() RETURN count(r) AS cnt").get(0).getProperty("cnt")).longValue();
        assertThat(setupNodes).as("setup nodes at loop %d", loop).isEqualTo(4L);
        assertThat(setupEdges).as("setup edges at loop %d", loop).isEqualTo(2L);

        // Test phase - only DELETE and SET, no CREATE
        cmd("MATCH (a:BugU {active:true})-[r:FRIEND]->(b:BugU {active:false}) DELETE r");
        cmd("MATCH (u:BugU {active:true}) SET u.flagged = true");
        cmd("MATCH (u:BugU {active:false}) SET u.active = true");

        // Verify final state
        final long postNodes = ((Number) cmd("MATCH (n:BugU) RETURN count(n) AS cnt").get(0).getProperty("cnt")).longValue();
        final long postEdges = ((Number) cmd("MATCH ()-[r:FRIEND]->() RETURN count(r) AS cnt").get(0).getProperty("cnt")).longValue();

        if (postNodes != 4 || postEdges != 0) {
          final List<Result> dump = cmd("MATCH (n) RETURN labels(n) AS labels, n.id AS id, n.active AS active, n.flagged AS flagged ORDER BY id");
          final StringBuilder sb = new StringBuilder();
          for (final Result r : dump)
            sb.append("\n    ").append(r.toJSON());
          failures.add(String.format("loop=%d nodes=%d edges=%d dump:%s", loop, postNodes, postEdges, sb));
        }
      }

      assertThat(failures).as("impossible states observed: %s", failures).isEmpty();
    }
  }
}
