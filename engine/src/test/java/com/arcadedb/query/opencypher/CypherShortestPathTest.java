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
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.ast.BooleanExpression;
import com.arcadedb.query.opencypher.ast.Direction;
import com.arcadedb.query.opencypher.ast.NodePattern;
import com.arcadedb.query.opencypher.ast.RelationshipPattern;
import com.arcadedb.query.opencypher.ast.ShortestPathPattern;
import com.arcadedb.query.opencypher.executor.steps.ShortestPathStep;
import com.arcadedb.query.opencypher.traversal.TraversalPath;
import com.arcadedb.query.sql.executor.AbstractExecutionStep;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.InternalResultSet;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import org.assertj.core.util.Throwables;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * shortestPath and allShortestPaths: unbound endpoints, streaming, parallel edges and WHERE predicates on the path.
 * <p>
 * Each nested class holds the regression tests of the GitHub issue its name carries.
 */
class CypherShortestPathTest {
  /**
   * Regression test for GitHub issue #5496.
   * <p>
   * {@code shortestPath()} in expression position, {@code RETURN shortestPath(...)}, computes between
   * two vertices that are already bound in the current row. When an endpoint was not bound it returned
   * {@code null}, which is indistinguishable from "no path exists", and when an endpoint carried no
   * variable at all it raised a bare {@code IllegalArgumentException}. Both now raise a
   * {@link CommandExecutionException} naming the offending endpoint and pointing at the {@code MATCH}
   * spelling.
   * <p>
   * The expression form deliberately does not search for an unbound endpoint. The {@code MATCH} form
   * does, but only because the planner binds the endpoint with a node scan first and then computes one
   * path per candidate, which multiplies rows. An expression yields a single value per row and cannot
   * reproduce that, so the two spellings answer different questions and the unsupported one fails loudly.
   * <p>
   * A variable bound to {@code null}, e.g. by a non-matching {@code OPTIONAL MATCH}, is a different
   * case: null propagates as it does everywhere else in Cypher, so it must not raise.
   */
  @Nested
  class Issue5496ShortestPathExpressionUnboundEndpoint {
    private Database database;

    @BeforeEach
    void setUp() {
      database = new DatabaseFactory("./target/databases/issue-5496-shortestpath-expr-unbound").create();
      database.transaction(() -> {
        database.command("opencypher", "CREATE (a:A {v:1}), (b:A {v:10}), (d:A {v:2})");
        database.command("opencypher", "MATCH (a:A {v:1}), (b:A {v:10}), (d:A {v:2}) "
            + "CREATE (a)-[:E {tag:'ok'}]->(b), (b)-[:E {tag:'ok'}]->(d)");
      });
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    private List<Integer> pathValues(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        assertThat(rs.hasNext()).as("query returned no row: %s", query).isTrue();
        final List<Object> list = rs.next().getProperty("vs");
        final List<Integer> values = new ArrayList<>();
        if (list != null)
          for (final Object o : list)
            values.add(o == null ? null : ((Number) o).intValue());
        return values;
      }
    }

    /** Drains the result set so the expression is actually evaluated, then returns the rows. */
    private List<Result> rows(final String query) {
      final List<Result> all = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          all.add(rs.next());
      }
      return all;
    }

    // ---------------------------------------------------------------- unbound endpoints must raise

    @Test
    void unboundTargetVariableRaisesInsteadOfReturningNull() {
      assertThatThrownBy(() -> rows("MATCH (a:A {v:1}) RETURN shortestPath((a)-[*]->(x:A)) AS p"))
          .isInstanceOf(CommandExecutionException.class)
          .hasMessageContaining("x")
          .hasMessageContaining("MATCH");
    }

    @Test
    void unboundSourceVariableRaisesInsteadOfReturningNull() {
      assertThatThrownBy(() -> rows("MATCH (d:A {v:2}) RETURN shortestPath((x:A)-[*]->(d)) AS p"))
          .isInstanceOf(CommandExecutionException.class)
          .hasMessageContaining("x")
          .hasMessageContaining("MATCH");
    }

    @Test
    void anonymousTargetRaisesTheSameExceptionType() {
      assertThatThrownBy(() -> rows("MATCH (a:A {v:1}) RETURN shortestPath((a)-[*]->(:A)) AS p"))
          .isInstanceOf(CommandExecutionException.class)
          .hasMessageContaining("MATCH");
    }

    @Test
    void anonymousSourceRaisesTheSameExceptionType() {
      assertThatThrownBy(() -> rows("MATCH (d:A {v:2}) RETURN shortestPath((:A)-[*]->(d)) AS p"))
          .isInstanceOf(CommandExecutionException.class)
          .hasMessageContaining("MATCH");
    }

    @Test
    void allShortestPathsExpressionRaisesForAnUnboundEndpoint() {
      assertThatThrownBy(() -> rows("MATCH (a:A {v:1}) RETURN allShortestPaths((a)-[*]->(x:A)) AS p"))
          .isInstanceOf(CommandExecutionException.class)
          .hasMessageContaining("MATCH");
    }

    @Test
    void theMessageNamesTheOffendingVariableAndTheWorkingSpelling() {
      assertThatThrownBy(() -> rows("MATCH (a:A {v:1}) RETURN shortestPath((a)-[*]->(x:A)) AS p"))
          .isInstanceOf(CommandExecutionException.class)
          .hasMessageContaining("shortestPath")
          .hasMessageContaining("x")
          .hasMessageContaining("MATCH p = shortestPath");
    }

    // ---------------------------------------------------------------- null propagation must NOT raise

    @Test
    void anEndpointBoundToNullStillPropagatesAsNull() {
      // The OPTIONAL MATCH does not match, so z is bound to null. Cypher propagates null through the
      // expression rather than failing, and that must not be confused with an unbound variable.
      final List<Result> result = rows(
          "MATCH (a:A {v:1}) OPTIONAL MATCH (z:DoesNotExist) RETURN shortestPath((a)-[*]->(z)) AS p");
      assertThat(result).hasSize(1);
      assertThat((Object) result.get(0).getProperty("p")).isNull();
    }

    // ---------------------------------------------------------------- controls that must keep working

    @Test
    void boundEndpointsStillComputeThePath() {
      assertThat(pathValues("MATCH (a:A {v:1}), (d:A {v:2}) "
          + "RETURN [n IN nodes(shortestPath((a)-[*]->(d))) | n.v] AS vs")).containsExactly(1, 10, 2);
    }

    @Test
    void boundEndpointsWithAnInlineRelationshipWhereStillWork() {
      // Guards the #5481 edge-constraint path in the expression form.
      assertThat(pathValues("MATCH (a:A {v:1}), (d:A {v:2}) "
          + "RETURN [n IN nodes(shortestPath((a)-[r:E* WHERE r.tag = 'ok']->(d))) | n.v] AS vs"))
          .containsExactly(1, 10, 2);
    }

    @Test
    void boundEndpointsWithAnUnsatisfiableRelationshipWhereStillReturnNull() {
      // A genuine "no path" answer stays null: that is what the raised error must not be confused with.
      final List<Result> result = rows("MATCH (a:A {v:1}), (d:A {v:2}) "
          + "RETURN shortestPath((a)-[r:E* WHERE r.tag = 'nope']->(d)) AS p");
      assertThat(result).hasSize(1);
      assertThat((Object) result.get(0).getProperty("p")).isNull();
    }

    @Test
    void theMatchSpellingStillResolvesAnUnboundEndpoint() {
      // The MATCH form is unaffected: the planner binds x with a scan and emits one row per candidate. The candidate that
      // is a itself has only the zero-length path, which [*] (at least one hop) does not accept, so it has no row
      // (issue #11913).
      final List<Result> result = rows(
          "MATCH p = shortestPath((a:A {v:1})-[*]->(x:A)) RETURN x.v AS xv ORDER BY xv");
      assertThat(result).hasSize(2);
      final List<Integer> targets = new ArrayList<>();
      for (final Result r : result) {
        final Number n = r.getProperty("xv");
        targets.add(n == null ? null : n.intValue());
      }
      assertThat(targets).containsExactly(2, 10);
    }
  }

  /**
   * Issue #9123: {@code MATCH p = allShortestPaths(...)} collected every path before it emitted the first row. With parallel
   * relationships the path count is the product of the parallel relationships per hop, so a LIMIT (or any consumer that stops
   * reading) had to wait for, and hold in memory, millions of paths. The paths are now produced on demand.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class Issue9123AllShortestPathsStreaming extends TestHelper {

    // 12 hops of 4 parallel relationships: 4^12 = 16.7M co-shortest paths between the two ends
    private static final int HOPS = 12;

    @Override
    public void beginTest() {
      database.getSchema().createVertexType("Chain");
      database.getSchema().createEdgeType("P");
      database.transaction(() -> {
        MutableVertex previous = database.newVertex("Chain").set("id", 0).save();
        for (int i = 1; i <= HOPS; i++) {
          final MutableVertex next = database.newVertex("Chain").set("id", i).save();
          for (int k = 0; k < 4; k++)
            previous.newEdge("P", next, "eid", i * 10 + k);
          previous = next;
        }
      });
    }

    private int rows(final String query) {
      int n = 0;
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext()) {
          final TraversalPath path = rs.next().getProperty("p");
          assertThat(path.length()).isEqualTo(HOPS);
          ++n;
        }
      }
      return n;
    }

    // @Timeout is a hang detector here: materializing 16.7M paths does not return in any reasonable time or fits no heap
    @Test
    @Timeout(60)
    void limitStopsTheEnumerationOfAnUnconstrainedPattern() {
      assertThat(rows("MATCH (a:Chain {id: 0}), (b:Chain {id: " + HOPS + "}) MATCH p = allShortestPaths((a)-[:P*]->(b)) RETURN p LIMIT 5"))
          .isEqualTo(5);
    }

    @Test
    @Timeout(60)
    void limitStopsTheEnumerationOfAConstrainedPattern() {
      assertThat(rows("MATCH (a:Chain {id: 0}), (b:Chain {id: " + HOPS
          + "}) MATCH p = allShortestPaths((a)-[r:P* WHERE r.eid > 0]->(b)) RETURN p LIMIT 5")).isEqualTo(5);
    }

    @Test
    @Timeout(60)
    void streamedPathsAreDistinctAndWalkTheChainInOrder() {
      final Set<List<Object>> seen = new HashSet<>();
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (a:Chain {id: 0}), (b:Chain {id: " + HOPS + "}) MATCH p = allShortestPaths((a)-[:P*]->(b)) "
              + "RETURN [r IN relationships(p) | r.eid] AS eids LIMIT 2000")) {
        while (rs.hasNext()) {
          final List<Object> eids = List.copyOf(rs.next().<List<?>>getProperty("eids"));
          assertThat(eids).hasSize(HOPS);
          for (int i = 0; i < HOPS; i++)
            assertThat(((Number) eids.get(i)).intValue() / 10).as("hop %d", i).isEqualTo(i + 1);
          assertThat(seen.add(eids)).as("%s repeated", eids).isTrue();
        }
      }
      assertThat(seen).hasSize(2000);
    }

    // The enumeration is lazy: a write clause after the match must not see (or change) paths that are not resolved yet
    @Test
    @Timeout(60)
    void aWriteClauseAfterTheMatchDoesNotDisturbTheEnumeration() {
      database.getSchema().createVertexType("Small");
      database.getSchema().createEdgeType("S");
      database.transaction(() -> {
        final MutableVertex a = database.newVertex("Small").set("id", 0).save();
        final MutableVertex b = database.newVertex("Small").set("id", 1).save();
        for (int k = 0; k < 5; k++)
          a.newEdge("S", b, "eid", k);
      });
      database.transaction(() -> database.command("opencypher",
          "MATCH (a:Small {id: 0}), (b:Small {id: 1}) MATCH p = allShortestPaths((a)-[:S*]->(b)) "
              + "WITH relationships(p)[0] AS r DELETE r").close());
      try (final ResultSet rs = database.query("opencypher", "MATCH ()-[r:S]->() RETURN count(r) AS c")) {
        assertThat(rs.next().<Number>getProperty("c").longValue()).isZero();
      }
    }
  }

  /**
   * Regression test for https://github.com/ArcadeData/arcadedb/issues/8995
   * <p>
   * {@code allShortestPaths()} must return one path per distinct co-shortest path, and two parallel
   * relationships between the same pair of nodes make two distinct paths. The unconstrained layered BFS
   * recorded the parent VERTEX once per relationship and rebuilt each hop with the first relationship it
   * found between the two vertices, so the right number of rows came back but every row walked the same
   * relationship: {@code [11, 20]} twice instead of {@code [10, 20]} and {@code [11, 20]}.
   * <p>
   * Every evaluator of the pattern is exercised: the MATCH form directed, undirected, type-filtered, over a
   * unidirectional edge type and with an inline edge filter (the edge-aware BFS, which was already right and
   * stays a control), and the {@code RETURN allShortestPaths(...)} expression form, which used to answer
   * with a single path whatever the graph held.
   */
  @Nested
  class AllShortestPathsParallelEdges extends TestHelper {

    private void createIssueGraph() {
      database.transaction(() -> database.command("opencypher", """
          CREATE (a:N {id: 1}), (b:N {id: 2}), (c:N {id: 3}),
                 (a)-[:R {eid: 10}]->(b), (a)-[:R {eid: 11}]->(b), (b)-[:R {eid: 20}]->(c)"""));
    }

    // Regression: #8995
    @Test
    void directedAllShortestPathsReturnsOnePathPerParallelRelationship() {
      createIssueGraph();
      assertThat(eidLists("MATCH p = allShortestPaths((a:N {id: 1})-[*]->(c:N {id: 3})) "
          + "RETURN [r IN relationships(p) | r.eid] AS rels"))
          .containsExactlyInAnyOrder(List.of(10, 20), List.of(11, 20));
    }

    // Regression: #8995
    @Test
    void undirectedAllShortestPathsReturnsOnePathPerParallelRelationship() {
      createIssueGraph();
      assertThat(eidLists("MATCH p = allShortestPaths((a:N {id: 1})-[*]-(c:N {id: 3})) "
          + "RETURN [r IN relationships(p) | r.eid] AS rels"))
          .containsExactlyInAnyOrder(List.of(10, 20), List.of(11, 20));
    }

    // Regression: #8995
    @Test
    void everyRowIsADistinctPath() {
      createIssueGraph();
      try (final ResultSet rs = database.query("opencypher",
          "MATCH p = allShortestPaths((a:N {id: 1})-[*]->(c:N {id: 3})) RETURN count(DISTINCT p) AS distinctPaths, count(*) AS rows")) {
        final Result row = rs.next();
        assertThat(row.<Number>getProperty("distinctPaths").longValue()).isEqualTo(2L);
        assertThat(row.<Number>getProperty("rows").longValue()).isEqualTo(2L);
      }
    }

    // Regression: #8995
    @Test
    void fixedLengthControlAgreesWithAllShortestPaths() {
      createIssueGraph();
      assertThat(eidLists("MATCH p = (a:N {id: 1})-[*2]->(c:N {id: 3}) RETURN [r IN relationships(p) | r.eid] AS rels"))
          .containsExactlyInAnyOrder(List.of(10, 20), List.of(11, 20));
    }

    // Regression: #8995
    @Test
    void parallelRelationshipsOnEveryHopMultiplyThePaths() {
      // Two parallel relationships on each of two hops: 2 x 2 = 4 distinct paths, including the hop into the target.
      database.transaction(() -> database.command("opencypher", """
          CREATE (a:N {id: 1}), (b:N {id: 2}), (c:N {id: 3}),
                 (a)-[:R {eid: 10}]->(b), (a)-[:R {eid: 11}]->(b),
                 (b)-[:R {eid: 20}]->(c), (b)-[:R {eid: 21}]->(c)"""));
      assertThat(eidLists("MATCH p = allShortestPaths((a:N {id: 1})-[*]->(c:N {id: 3})) "
          + "RETURN [r IN relationships(p) | r.eid] AS rels"))
          .containsExactlyInAnyOrder(List.of(10, 20), List.of(10, 21), List.of(11, 20), List.of(11, 21));
    }

    // Regression: #8995
    @Test
    void undirectedPatternCountsRelationshipsPointingEitherWay() {
      // a -> b, a -> b and b -> a: an undirected pattern walks all three, a directed one only the first two.
      database.transaction(() -> database.command("opencypher", """
          CREATE (a:N {id: 1}), (b:N {id: 2}), (c:N {id: 3}),
                 (a)-[:R {eid: 10}]->(b), (a)-[:R {eid: 11}]->(b), (b)-[:R {eid: 12}]->(a),
                 (b)-[:R {eid: 20}]->(c)"""));
      assertThat(eidLists("MATCH p = allShortestPaths((a:N {id: 1})-[*]-(c:N {id: 3})) "
          + "RETURN [r IN relationships(p) | r.eid] AS rels"))
          .containsExactlyInAnyOrder(List.of(10, 20), List.of(11, 20), List.of(12, 20));
      assertThat(eidLists("MATCH p = allShortestPaths((a:N {id: 1})-[*]->(c:N {id: 3})) "
          + "RETURN [r IN relationships(p) | r.eid] AS rels"))
          .containsExactlyInAnyOrder(List.of(10, 20), List.of(11, 20));
    }

    // Regression: #8995
    @Test
    void typeFilterKeepsOnlyParallelRelationshipsOfTheDeclaredTypes() {
      database.transaction(() -> database.command("opencypher", """
          CREATE (a:N {id: 1}), (b:N {id: 2}), (c:N {id: 3}),
                 (a)-[:R {eid: 10}]->(b), (a)-[:S {eid: 15}]->(b), (b)-[:R {eid: 20}]->(c)"""));
      assertThat(eidLists("MATCH p = allShortestPaths((a:N {id: 1})-[:R*]->(c:N {id: 3})) "
          + "RETURN [r IN relationships(p) | r.eid] AS rels"))
          .containsExactly(List.of(10, 20));
      assertThat(eidLists("MATCH p = allShortestPaths((a:N {id: 1})-[:R|S*]->(c:N {id: 3})) "
          + "RETURN [r IN relationships(p) | r.eid] AS rels"))
          .containsExactlyInAnyOrder(List.of(10, 20), List.of(15, 20));
    }

    // Regression: #8995
    @Test
    void parallelRelationshipsOfAUnidirectionalTypeAreFoundFromTheTargetSide() {
      // A unidirectional edge type stores no incoming side, so walking (t)<-[:U*]-(q) reaches the edges
      // through the query's incoming-edge lookup (issue #8625); both parallel edges must still be told apart.
      database.getSchema().createVertexType("Q");
      database.getSchema().createVertexType("T");
      database.getSchema().buildEdgeType().withName("U").withBidirectional(false).create();
      database.transaction(() -> {
        final MutableVertex q = database.newVertex("Q").set("id", 1).save();
        final MutableVertex t = database.newVertex("T").set("id", 2).save();
        q.newEdge("U", t, "eid", 30);
        q.newEdge("U", t, "eid", 31);
      });
      assertThat(eidLists("MATCH (t:T {id: 2}), (q:Q {id: 1}) MATCH p = allShortestPaths((t)<-[:U*]-(q)) "
          + "RETURN [r IN relationships(p) | r.eid] AS rels"))
          .containsExactlyInAnyOrder(List.of(30), List.of(31));
      assertThat(eidLists("MATCH (t:T {id: 2}), (q:Q {id: 1}) MATCH p = allShortestPaths((q)-[:U*]->(t)) "
          + "RETURN [r IN relationships(p) | r.eid] AS rels"))
          .containsExactlyInAnyOrder(List.of(30), List.of(31));
      assertThat(expressionEidLists("MATCH (t:T {id: 2}), (q:Q {id: 1}) RETURN allShortestPaths((t)<-[:U*]-(q)) AS ps"))
          .containsExactlyInAnyOrder(List.of(30), List.of(31));
      assertThat(expressionEidLists("MATCH (t:T {id: 2}), (q:Q {id: 1}) RETURN allShortestPaths((t)-[:U*]-(q)) AS ps"))
          .containsExactlyInAnyOrder(List.of(30), List.of(31));
    }

    // Regression: #8995
    @Test
    void inlineEdgeFilterFormStillReturnsOnePathPerParallelRelationship() {
      // Control: the edge-aware BFS behind an inline WHERE always tracked the relationship it walked.
      createIssueGraph();
      assertThat(eidLists("MATCH p = allShortestPaths((a:N {id: 1})-[r:R* WHERE r.eid > 0]->(c:N {id: 3})) "
          + "RETURN [x IN relationships(p) | x.eid] AS rels"))
          .containsExactlyInAnyOrder(List.of(10, 20), List.of(11, 20));
    }

    // Regression: #8995
    @Test
    void expressionFormReturnsEveryCoShortestPath() {
      createIssueGraph();
      assertThat(expressionEidLists("MATCH (a:N {id: 1}), (c:N {id: 3}) RETURN allShortestPaths((a)-[*]->(c)) AS ps"))
          .containsExactlyInAnyOrder(List.of(10, 20), List.of(11, 20));
      assertThat(expressionEidLists("MATCH (a:N {id: 1}), (c:N {id: 3}) RETURN allShortestPaths((a)-[*]-(c)) AS ps"))
          .containsExactlyInAnyOrder(List.of(10, 20), List.of(11, 20));
    }

    // Regression: #8995
    @Test
    void expressionFormWithAnInlineEdgeFilterReturnsEveryCoShortestPath() {
      createIssueGraph();
      assertThat(expressionEidLists(
          "MATCH (a:N {id: 1}), (c:N {id: 3}) RETURN allShortestPaths((a)-[r:R* WHERE r.eid > 0]->(c)) AS ps"))
          .containsExactlyInAnyOrder(List.of(10, 20), List.of(11, 20));
    }

    // Regression: #8995
    @Test
    void expressionFormReturnsCoShortestPathsThroughDistinctVertices() {
      // Not only parallel relationships: two co-shortest paths through different middle vertices.
      database.transaction(() -> database.command("opencypher", """
          CREATE (a:N {id: 1}), (b1:N {id: 2}), (b2:N {id: 4}), (c:N {id: 3}),
                 (a)-[:R {eid: 10}]->(b1), (b1)-[:R {eid: 20}]->(c),
                 (a)-[:R {eid: 11}]->(b2), (b2)-[:R {eid: 21}]->(c)"""));
      assertThat(expressionEidLists("MATCH (a:N {id: 1}), (c:N {id: 3}) RETURN allShortestPaths((a)-[*]->(c)) AS ps"))
          .containsExactlyInAnyOrder(List.of(10, 20), List.of(11, 21));
    }

    // Regression: #8995
    @Test
    void hopBoundsStillApplyOverParallelRelationships() {
      createIssueGraph();
      assertThat(eidLists("MATCH p = allShortestPaths((a:N {id: 1})-[*2..3]->(c:N {id: 3})) "
          + "RETURN [r IN relationships(p) | r.eid] AS rels"))
          .containsExactlyInAnyOrder(List.of(10, 20), List.of(11, 20));
      assertThat(eidLists("MATCH p = allShortestPaths((a:N {id: 1})-[*..1]->(c:N {id: 3})) "
          + "RETURN [r IN relationships(p) | r.eid] AS rels"))
          .as("the shortest paths are 2 hops, so a 1-hop bound yields nothing")
          .isEmpty();
      assertThat(expressionEidLists("MATCH (a:N {id: 1}), (c:N {id: 3}) RETURN allShortestPaths((a)-[*..1]->(c)) AS ps"))
          .isEmpty();
    }

    // Regression: #8995
    @Test
    void expressionFormAnswersTheSelfPairByTheMinimum() {
      createIssueGraph();
      // The zero-length path answers only a minimum of zero; [*] declares at least one hop (issues #7017, #11913)
      try (final ResultSet rs = database.query("opencypher", "MATCH (a:N {id: 1}) RETURN allShortestPaths((a)-[*0..]-(a)) AS ps")) {
        final List<?> paths = rs.next().getProperty("ps");
        assertThat(paths).hasSize(1);
        assertThat(((TraversalPath) paths.get(0)).getVertices()).hasSize(1);
      }
      try (final ResultSet rs = database.query("opencypher", "MATCH (a:N {id: 1}) RETURN allShortestPaths((a)-[*]-(a)) AS ps")) {
        assertThat(rs.next().<List<?>>getProperty("ps")).isEmpty();
      }
    }

    // Regression: #8995
    @Test
    void coShortestPathsThroughDistinctVerticesAndParallelRelationshipsCombine() {
      // A diamond with a parallel pair on one side: 2 + 1 = 3 paths, the target having two parents.
      database.transaction(() -> database.command("opencypher", """
          CREATE (a:N {id: 1}), (b1:N {id: 2}), (b2:N {id: 4}), (c:N {id: 3}),
                 (a)-[:R {eid: 10}]->(b1), (a)-[:R {eid: 11}]->(b1), (b1)-[:R {eid: 20}]->(c),
                 (a)-[:R {eid: 12}]->(b2), (b2)-[:R {eid: 21}]->(c)"""));
      final List<List<Object>> expected = List.of(List.of(10, 20), List.of(11, 20), List.of(12, 21));
      assertThat(eidLists("MATCH p = allShortestPaths((a:N {id: 1})-[*]->(c:N {id: 3})) "
          + "RETURN [r IN relationships(p) | r.eid] AS rels"))
          .containsExactlyInAnyOrderElementsOf(expected);
      assertThat(eidLists("MATCH p = allShortestPaths((a:N {id: 1})-[*]-(c:N {id: 3})) "
          + "RETURN [r IN relationships(p) | r.eid] AS rels"))
          .containsExactlyInAnyOrderElementsOf(expected);
      assertThat(expressionEidLists("MATCH (a:N {id: 1}), (c:N {id: 3}) RETURN allShortestPaths((a)-[*]->(c)) AS ps"))
          .containsExactlyInAnyOrderElementsOf(expected);
    }

    // Regression: #8995
    @Test
    @Timeout(120)
    void theCommandTimeoutStopsThePathEnumerationNotOnlyTheSearch() {
      // 12 hops of 4 parallel relationships: the BFS touches 13 vertices, the enumeration 4^12 = 16.7M paths. The MATCH
      // form streams them (issue #9123), so the step's per-row check stops it; the RETURN expression has to build the whole
      // list, so only a check inside the back-tracking walk can stop that one. Without them the query runs out of memory or
      // never returns.
      final int hops = 12;
      database.getSchema().createVertexType("Chain");
      database.getSchema().createEdgeType("P");
      database.transaction(() -> {
        MutableVertex previous = database.newVertex("Chain").set("id", 0).save();
        for (int i = 1; i <= hops; i++) {
          final MutableVertex next = database.newVertex("Chain").set("id", i).save();
          for (int k = 0; k < 4; k++)
            previous.newEdge("P", next, "w", 1);
          previous = next;
        }
      });

      // 100 ms: generous enough that a cold JIT or a GC pause cannot spend it inside the 13-vertex BFS or planning, and
      // still orders of magnitude short of enumerating 16.7M paths. The stack-trace assertions naming the enumeration
      // ARE the point of the test: they tell this guard apart from the BFS one right before it.
      database.getConfiguration().setValue(GlobalConfiguration.COMMAND_TIMEOUT, 100L);
      try {
        final String target = "MATCH (a:Chain {id: 0}), (b:Chain {id: " + hops + "}) ";
        // The check per path, or the one inside the walk: whichever comes first once the time is over
        final Consumer<Throwable> enumerating = e -> assertThat(Throwables.getStackTrace(e)).containsPattern("ShortestPathJoin\\$1\\.next|PathEnumerator");
        assertThatThrownBy(() -> countRows(target + "MATCH p = allShortestPaths((a)-[:P*]->(b)) RETURN p"))
            .hasStackTraceContaining(GlobalConfiguration.COMMAND_TIMEOUT.getKey())
            .satisfies(enumerating);
        assertThatThrownBy(() -> countRows(target + "MATCH p = allShortestPaths((a)-[r:P* WHERE r.w > 0]->(b)) RETURN p"))
            .hasStackTraceContaining(GlobalConfiguration.COMMAND_TIMEOUT.getKey())
            .satisfies(enumerating);
        assertThatThrownBy(() -> countRows(target + "RETURN size(allShortestPaths((a)-[:P*]->(b))) AS n"))
            .hasStackTraceContaining(GlobalConfiguration.COMMAND_TIMEOUT.getKey())
            .hasStackTraceContaining("PathEnumerator");
      } finally {
        database.getConfiguration().setValue(GlobalConfiguration.COMMAND_TIMEOUT, 0L);
      }
    }

    private long countRows(final String query) {
      long n = 0;
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext()) {
          rs.next();
          ++n;
        }
      }
      return n;
    }

    private List<List<Object>> eidLists(final String query) {
      final List<List<Object>> out = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          out.add(new ArrayList<>(rs.next().<List<?>>getProperty("rels")));
      }
      return out;
    }

    private List<List<Object>> expressionEidLists(final String query) {
      final List<List<Object>> out = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        assertThat(rs.hasNext()).isTrue();
        final List<?> paths = rs.next().getProperty("ps");
        for (final Object path : paths) {
          final List<Object> eids = new ArrayList<>();
          for (final Edge edge : ((TraversalPath) path).getEdges())
            eids.add(edge.get("eid"));
          out.add(eids);
        }
        assertThat(rs.hasNext()).isFalse();
      }
      return out;
    }
  }

  /**
   * Regression test for https://github.com/ArcadeData/arcadedb/issues/13574: a {@code WHERE} predicate on the path variable of a
   * {@code shortestPath()} / {@code allShortestPaths()} pattern restricts the paths the search may answer (Neo4j answers the
   * shortest path that satisfies it), instead of filtering the one path the search found first.
   *
   * @author robfrank (ro.franchini@gmail.com)
   */
  @Nested
  class ShortestPathWherePredicate extends TestHelper {
    private static final String ISSUE_QUERY = """
        MATCH p = shortestPath((:Person {name:'K'})-[*]-(:Person {name:'A'}))
        WHERE any(n IN nodes(p) WHERE n.title = $m)
        RETURN [n IN nodes(p) | coalesce(n.name, n.title)] AS names""";

    @Override
    protected void beginTest() {
      database.getSchema().createVertexType("Person");
      database.getSchema().createVertexType("Movie");
      database.getSchema().createEdgeType("R");
      database.transaction(() -> database.command("opencypher", """
          CREATE (k:Person {name:'K'})-[:R]->(m1:Movie {title:'M1'})<-[:R]-(a:Person {name:'A'}),
                 (k)-[:R]->(m2:Movie {title:'M2'})<-[:R]-(a),
                 (k)-[:R]->(x:Movie {title:'X'})-[:R]->(m3:Movie {title:'M3'})-[:R]->(a)"""));
    }

    // Regression: #13574
    @Test
    void bothTiedShortestPathsAreFoundByTheirPredicate() {
      assertThat(namesOf(ISSUE_QUERY, Map.of("m", "M1"))).containsExactly(List.of("K", "M1", "A"));
      assertThat(namesOf(ISSUE_QUERY, Map.of("m", "M2"))).containsExactly(List.of("K", "M2", "A"));
    }

    // Regression: #13574
    @Test
    void sizeOfListComprehensionPredicateIsHonouredToo() {
      final String query = """
          MATCH p = shortestPath((p1:Person {name:'K'})-[*]-(p2:Person {name:'A'}))
          WHERE size([n IN nodes(p) WHERE n.title = $m]) > 0
          RETURN [n IN nodes(p) | coalesce(n.name, n.title)] AS names""";
      assertThat(namesOf(query, Map.of("m", "M1"))).containsExactly(List.of("K", "M1", "A"));
      assertThat(namesOf(query, Map.of("m", "M2"))).containsExactly(List.of("K", "M2", "A"));
    }

    // Regression: #13574
    @Test
    void predicateForcesALongerShortestPath() {
      // No path of length 2 goes through M3: the shortest that does is K-X-M3-A, of length 3
      assertThat(namesOf(ISSUE_QUERY, Map.of("m", "M3"))).containsExactly(List.of("K", "X", "M3", "A"));
    }

    // Regression: #13574
    @Test
    void allShortestPathsAnswersEveryPassingPathOfTheFirstLengthThatHasOne() {
      final String query = """
          MATCH p = allShortestPaths((:Person {name:'K'})-[*]-(:Person {name:'A'}))
          WHERE none(n IN nodes(p) WHERE coalesce(n.title, '') IN ['M1', 'M2'])
          RETURN [n IN nodes(p) | coalesce(n.name, n.title)] AS names""";
      assertThat(namesOf(query, Map.of())).containsExactly(List.of("K", "X", "M3", "A"));

      final String twoOfThree = """
          MATCH p = allShortestPaths((:Person {name:'K'})-[*]-(:Person {name:'A'}))
          WHERE length(p) >= 2 AND none(n IN nodes(p) WHERE coalesce(n.title, '') = 'X')
          RETURN [n IN nodes(p) | coalesce(n.name, n.title)] AS names""";
      assertThat(namesOf(twoOfThree, Map.of())).containsExactlyInAnyOrder(List.of("K", "M1", "A"), List.of("K", "M2", "A"));
    }

    // Regression: #13574
    @Test
    void predicateThatRejectsEveryPathAnswersNoRow() {
      assertThat(namesOf(ISSUE_QUERY, Map.of("m", "nope"))).isEmpty();

      final String all = """
          MATCH p = allShortestPaths((:Person {name:'K'})-[*]-(:Person {name:'A'}))
          WHERE any(n IN nodes(p) WHERE n.title = 'nope')
          RETURN p""";
      assertThat(namesOf(all.replace("RETURN p", "RETURN [n IN nodes(p) | n.name] AS names"), Map.of())).isEmpty();
    }

    // Regression: #13574
    @Test
    void hopUpperBoundStillBoundsThePredicateSearch() {
      final String query = """
          MATCH p = shortestPath((:Person {name:'K'})-[*..2]-(:Person {name:'A'}))
          WHERE any(n IN nodes(p) WHERE n.title = $m)
          RETURN [n IN nodes(p) | coalesce(n.name, n.title)] AS names""";
      assertThat(namesOf(query, Map.of("m", "M3"))).isEmpty();
      assertThat(namesOf(query, Map.of("m", "M1"))).containsExactly(List.of("K", "M1", "A"));
    }

    // Regression: #13574
    @Test
    void directionAndPredicateOnBoundEndpoints() {
      // Directed K->A: K-M1-A and K-M2-A walk M1/M2->A against the arrows, so the only directed path is K-X-M3-A
      final String directed = """
          MATCH (k:Person {name:'K'}), (a:Person {name:'A'})
          MATCH p = shortestPath((k)-[:R*]->(a))
          WHERE any(n IN nodes(p) WHERE n.title = 'M3')
          RETURN [n IN nodes(p) | coalesce(n.name, n.title)] AS names""";
      assertThat(namesOf(directed, Map.of())).containsExactly(List.of("K", "X", "M3", "A"));

      final String predicateOnPathAndEndpoint = """
          MATCH (k:Person {name:'K'}), (a:Person {name:'A'})
          MATCH p = shortestPath((k)-[:R*]-(a))
          WHERE a.name = 'A' AND any(r IN relationships(p) WHERE startNode(r).title = 'X')
          RETURN [n IN nodes(p) | coalesce(n.name, n.title)] AS names""";
      assertThat(namesOf(predicateOnPathAndEndpoint, Map.of())).containsExactly(List.of("K", "X", "M3", "A"));
    }

    // Regression: #13574
    @Test
    void directedShortestPathWithoutPredicate() {
      final String directed = """
          MATCH (k:Person {name:'K'}), (a:Person {name:'A'})
          MATCH p = shortestPath((k)-[:R*]->(a))
          RETURN [n IN nodes(p) | coalesce(n.name, n.title)] AS names""";
      assertThat(namesOf(directed, Map.of())).containsExactly(List.of("K", "X", "M3", "A"));
    }

    // Regression: #13574
    @Test
    void predicateCombinesWithInlineRelationshipConstraint() {
      database.transaction(() -> database.command("opencypher", "MATCH ()-[r:R]->(:Movie {title:'M1'}) SET r.blocked = true"));
      final String query = """
          MATCH p = shortestPath((:Person {name:'K'})-[r:R* WHERE r.blocked IS NULL]-(:Person {name:'A'}))
          WHERE any(n IN nodes(p) WHERE n.title IN [$m, 'M3'])
          RETURN [n IN nodes(p) | coalesce(n.name, n.title)] AS names""";
      // Both M1 relationships are refused by the inline WHERE, so the predicate falls through to the longer M3 path
      assertThat(namesOf(query, Map.of("m", "M1"))).containsExactly(List.of("K", "X", "M3", "A"));
    }

    // Regression: #13574
    @Test
    void optionalMatchKeepsTheRowWithANullPathWhenNoPathPasses() {
      final String query = """
          MATCH (k:Person {name:'K'}), (a:Person {name:'A'})
          OPTIONAL MATCH p = shortestPath((k)-[*]-(a))
          WHERE any(n IN nodes(p) WHERE n.title = $m)
          RETURN k.name AS k, [n IN nodes(p) | coalesce(n.name, n.title)] AS names""";
      try (final ResultSet rs = database.query("opencypher", query, Map.of("m", "M1"))) {
        assertThat(rs.hasNext()).isTrue();
        assertThat(rs.next().<List<String>>getProperty("names")).containsExactly("K", "M1", "A");
        assertThat(rs.hasNext()).isFalse();
      }
      try (final ResultSet rs = database.query("opencypher", query, Map.of("m", "nope"))) {
        assertThat(rs.hasNext()).isTrue();
        final Result row = rs.next();
        assertThat(row.<String>getProperty("k")).isEqualTo("K");
        assertThat(row.<Object>getProperty("names")).isNull();
        assertThat(rs.hasNext()).isFalse();
      }
    }

    // Regression: #13574
    @Test
    void undirectedSelfLoopIsOneRelationshipNotTwoPaths() {
      database.transaction(() -> database.command("opencypher", "MATCH (m:Movie {title:'M1'}) CREATE (m)-[:R]->(m)"));
      final String query = """
          MATCH p = allShortestPaths((:Person {name:'K'})-[*]-(:Person {name:'A'}))
          WHERE length(p) = 3 AND any(n IN nodes(p) WHERE n.title = 'M1')
          RETURN [n IN nodes(p) | coalesce(n.name, n.title)] AS names""";
      assertThat(namesOf(query, Map.of())).containsExactly(List.of("K", "M1", "M1", "A"));
    }

    // Regression: #13574
    @Test
    void limitStopsTheLazySearch() {
      final String query = """
          MATCH p = allShortestPaths((:Person {name:'K'})-[*]-(:Person {name:'A'}))
          WHERE length(p) = 2
          RETURN [n IN nodes(p) | coalesce(n.name, n.title)] AS names LIMIT 1""";
      assertThat(namesOf(query, Map.of())).hasSize(1);
    }

    // Regression: #13574
    @Test
    void stepEvaluatesThePredicateOnlyForThePathsItIsAskedFor() {
      // Two passing paths of length 2 (through M1 and through M2): pulling one row must evaluate the predicate on one candidate only
      final int[] evaluations = new int[1];
      final BooleanExpression countingPredicate = new BooleanExpression() {
        @Override
        public boolean evaluate(final Result result, final CommandContext context) {
          evaluations[0]++;
          return true;
        }

        @Override
        public String getText() {
          return "counting";
        }
      };

      database.transaction(() -> {
        final BasicCommandContext context = new BasicCommandContext();
        context.setDatabase(database);

        final Vertex k = database.query("opencypher", "MATCH (k:Person {name:'K'}) RETURN k").next().getProperty("k");
        final Vertex a = database.query("opencypher", "MATCH (a:Person {name:'A'}) RETURN a").next().getProperty("a");
        final AbstractExecutionStep input = oneRowStep(context, k, a);

        final ShortestPathPattern pattern = new ShortestPathPattern(
            List.of(new NodePattern("k", null, null), new NodePattern("a", null, null)),
            List.of(new RelationshipPattern(null, List.of("R"), Direction.BOTH, null, 1, 2)), "p", true);
        final ShortestPathStep step = new ShortestPathStep("k", "a", "p", pattern, countingPredicate, context);
        step.setPrevious(input);

        final ResultSet rs = step.syncPull(context, 1);
        assertThat(rs.hasNext()).isTrue();
        assertThat(rs.next().<Object>getProperty("p")).isNotNull();
        assertThat(evaluations[0]).isEqualTo(1);

        // shortestPath() stops after its first passing path, even when the consumer keeps reading
        evaluations[0] = 0;
        final ShortestPathPattern single = new ShortestPathPattern(pattern.getNodes(), pattern.getRelationships(), "p", false);
        final ShortestPathStep singleStep = new ShortestPathStep("k", "a", "p", single, countingPredicate, context);
        singleStep.setPrevious(oneRowStep(context, k, a));
        final ResultSet all = singleStep.syncPull(context, 100);
        int rows = 0;
        while (all.hasNext()) {
          all.next();
          rows++;
        }
        assertThat(rows).isEqualTo(1);
        assertThat(evaluations[0]).isEqualTo(1);
      });
    }

    // Regression: #13574
    @Test
    void withoutPredicateTheShortestPathIsUnchanged() {
      final String query = """
          MATCH p = shortestPath((:Person {name:'K'})-[*]-(:Person {name:'A'}))
          RETURN length(p) AS len""";
      try (final ResultSet rs = database.query("opencypher", query)) {
        assertThat(rs.hasNext()).isTrue();
        assertThat(rs.next().<Number>getProperty("len").intValue()).isEqualTo(2);
        assertThat(rs.hasNext()).isFalse();
      }
    }

    private static AbstractExecutionStep oneRowStep(final CommandContext context, final Vertex k, final Vertex a) {
      return new AbstractExecutionStep(context) {
        private boolean done;

        @Override
        public ResultSet syncPull(final CommandContext ctx, final int nRecords) {
          final InternalResultSet rs = new InternalResultSet();
          if (!done) {
            done = true;
            rs.add(new ResultInternal().setProperty("k", k).setProperty("a", a));
          }
          return rs;
        }
      };
    }

    private List<List<String>> namesOf(final String query, final Map<String, Object> params) {
      final List<List<String>> rows = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query, params)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          rows.add(row.getProperty("names"));
        }
      }
      return rows;
    }
  }

  // Regression: #13944
  /**
   * Issue #13944: the variable of a variable-length relationship pattern in {@code shortestPath()} / {@code allShortestPaths()}
   * is the list of the relationships of the path found, in path order. It was left unbound (null). The expected answers were read
   * from a live Neo4j 5.26.33.
   */
  @Nested
  class ShortestPathRelationshipVariable extends TestHelper {
    @Override
    protected void beginTest() {
      database.transaction(() -> database.command("opencypher", """
          CREATE (a:SPR {n: 'A'})-[:R {w: 1}]->(m:SPR {n: 'M'})-[:R {w: 2}]->(b:SPR {n: 'B'}),
                 (a)-[:R {w: 9}]->(x:SPR {n: 'X'})-[:R {w: 8}]->(b)"""));
    }

    @Test
    void theVariableIsTheListOfTheRelationshipsOfTheShortestPath() {
      assertThat(value("MATCH p = shortestPath((a:SPR {n: 'A'})-[r:R*]->(b:SPR {n: 'B'})) RETURN size(r) AS v")).isEqualTo(2L);
      assertThat(value("MATCH p = shortestPath((a:SPR {n: 'A'})-[r*..5]->(b:SPR {n: 'B'})) RETURN size(r) AS v")).isEqualTo(2L);
      assertThat(value("MATCH p = shortestPath((a:SPR {n: 'A'})-[r:R*]-(b:SPR {n: 'B'})) RETURN size(r) AS v")).isEqualTo(2L);
    }

    @Test
    void theListIsInPathOrderAndHoldsTheRelationshipsOfThePath() {
      final Object weights = value("MATCH p = shortestPath((a:SPR {n: 'A'})-[r:R*]->(b:SPR {n: 'B'})) RETURN [x IN r | toInteger(x.w)] AS v");
      assertThat(weights).isIn(List.of(1L, 2L), List.of(9L, 8L));
      assertThat(value("MATCH p = shortestPath((a:SPR {n: 'A'})-[r:R*]->(b:SPR {n: 'B'})) RETURN [x IN r | type(x)] AS v"))
          .isEqualTo(List.of("R", "R"));
      // the relationships of the list are those of the path
      assertThat(value("MATCH p = shortestPath((a:SPR {n: 'A'})-[r:R*]->(b:SPR {n: 'B'})) RETURN r = relationships(p) AS v"))
          .isEqualTo(true);
    }

    @Test
    void aLaterClauseAndAFilterSeeTheVariable() {
      assertThat(value("MATCH p = shortestPath((a:SPR {n: 'A'})-[r:R*]->(b:SPR {n: 'B'})) WHERE size(r) = 2 RETURN count(*) AS v"))
          .isEqualTo(1L);
      assertThat(value("MATCH p = shortestPath((a:SPR {n: 'A'})-[r:R*]->(b:SPR {n: 'B'})) WITH r WHERE size(r) = 3 RETURN count(*) AS v"))
          .isEqualTo(0L);
      // the WITH carries the list: a size that matches keeps the row, so the 0 above is not the answer of a lost variable
      assertThat(value("MATCH p = shortestPath((a:SPR {n: 'A'})-[r:R*]->(b:SPR {n: 'B'})) WITH r WHERE size(r) = 2 RETURN size(r) AS v"))
          .isEqualTo(2L);
    }

    @Test
    void everyPathOfAllShortestPathsBindsItsOwnList() {
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (a:SPR {n: 'A'}), (b:SPR {n: 'B'}) MATCH p = allShortestPaths((a)-[r:R*]->(b)) RETURN [x IN r | toInteger(x.w)] AS w ORDER BY w[0]")) {
        assertThat(rs.stream().map(row -> row.<List<Object>>getProperty("w")).toList())
            .containsExactly(List.of(1L, 2L), List.of(9L, 8L));
      }
    }

    /**
     * A WHERE conjunct that reads the relationship variable limits the search, as one on the path variable does (#13574): the shortest path
     * whose relationships pass, not the first shortest path tested afterwards.
     */
    @Test
    void aPredicateOnTheRelationshipVariableRestrictsTheSearch() {
      database.transaction(() -> database.command("opencypher", """
          MATCH (a:SPR {n: 'A'}), (b:SPR {n: 'B'}) CREATE (a)-[:R {w: 1}]->(:SPR {n: 'D1'})-[:R {w: 1}]->(:SPR {n: 'D2'})-[:R {w: 1}]->(b)"""));
      // the 2-hop paths through M and X carry w = 1/2 and 9/8, the new 3-hop path through D1 and D2 carries w = 1/1/1: all relationships
      // at w = 1 is only the 3-hop path, all of them below 5 is the 2-hop path through M
      assertThat(value("MATCH p = shortestPath((a:SPR {n: 'A'})-[r:R*]->(b:SPR {n: 'B'})) WHERE all(x IN r WHERE toInteger(x.w) = 1) "
          + "RETURN size(r) AS v")).isEqualTo(3L);
      assertThat(value("MATCH p = shortestPath((a:SPR {n: 'A'})-[r:R*]->(b:SPR {n: 'B'})) WHERE all(x IN r WHERE toInteger(x.w) < 5) "
          + "RETURN size(r) AS v")).isEqualTo(2L);
      // without a path variable
      assertThat(value("MATCH (a:SPR {n: 'A'}), (b:SPR {n: 'B'}) MATCH shortestPath((a)-[r:R*]->(b)) WHERE all(x IN r WHERE toInteger(x.w) = 1) "
          + "RETURN size(r) AS v")).isEqualTo(3L);
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (a:SPR {n: 'A'}), (b:SPR {n: 'B'}) MATCH p = allShortestPaths((a)-[r:R*]->(b)) WHERE all(x IN r WHERE toInteger(x.w) = 1) RETURN size(r) AS n")) {
        assertThat(rs.stream().map(row -> row.<Number>getProperty("n").longValue()).toList()).containsExactly(3L);
      }
    }

    /**
     * A relationship variable bound before cannot be declared again by shortestPath(): the step would replace the bound list with the
     * relationships of the path it found instead of being constrained by it. Neo4j refuses it with "Variable `r` already declared".
     */
    @Test
    void aRelationshipVariableBoundBeforeIsRefused() {
      assertThatThrownBy(() -> value("MATCH (a:SPR {n: 'A'})-[r:R*2]->(b:SPR {n: 'B'}) WITH a, b, r "
          + "MATCH p = shortestPath((a)-[r:R*]->(b)) RETURN size(r) AS v")).isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("VariableAlreadyBound").hasMessageContaining("'r'");
      assertThatThrownBy(() -> value("MATCH (a:SPR {n: 'A'})-[r:R*2]->(b:SPR {n: 'B'}) "
          + "MATCH p = allShortestPaths((a)-[r:R*]->(b)) RETURN size(r) AS v")).isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("VariableAlreadyBound");
      assertThatThrownBy(() -> value("MATCH (a:SPR {n: 'A'})-[r:R*2]->(b:SPR {n: 'B'}), "
          + "p = shortestPath((a)-[r:R*]->(b)) RETURN size(r) AS v")).isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("VariableAlreadyBound");
      // an OPTIONAL MATCH is refused too, not answered with a row of nulls for a clause that cannot match (issue #13867)
      assertThatThrownBy(() -> value("OPTIONAL MATCH (a:SPR {n: 'A'})-[r:R*2]->(b:SPR {n: 'B'}), "
          + "p = allShortestPaths((a)-[r:R*]->(b)) RETURN size(r) AS v")).isInstanceOf(CommandParsingException.class)
          .hasMessageContaining("VariableAlreadyBound");
      // a name the WITH dropped is free again
      assertThat(value("MATCH (a:SPR {n: 'A'})-[r:R*2]->(b:SPR {n: 'B'}) WITH DISTINCT a, b "
          + "MATCH p = shortestPath((a)-[r:R*]->(b)) RETURN size(r) AS v")).isEqualTo(2L);
    }

    private Object value(final String query) {
      try (final ResultSet rs = database.query("opencypher", query, Map.of())) {
        return rs.next().getProperty("v");
      }
    }
  }

  // Regression: #14827
  /**
   * Regression test for https://github.com/ArcadeData/arcadedb/issues/14827: a {@code WHERE} conjunct on a {@code shortestPath()} /
   * {@code allShortestPaths()} path that reads the graph (an {@code EXISTS} or {@code COUNT} subquery, a pattern predicate, a pattern
   * comprehension) restricts the search in a read-only statement, as a graph-independent one does since #13574, instead of filtering
   * the one path the search found.
   * <p>
   * Graph: 0-A->1-A->2-A->3, 0-B->2, 1-B->0. The unconstrained shortest path from 0 to 3 is [0,2,3]; the shortest ones through
   * node 1 have length 3. Expected values are Neo4j 5.26's.
   */
  @Nested
  class ShortestPathGraphReadingPredicate extends TestHelper {
    private static final String SHORTEST = "MATCH (a:SpN {id:0}), (b:SpN {id:3}) MATCH p = shortestPath((a)-[*]-(b)) ";
    private static final String ALL      = "MATCH (a:SpN {id:0}), (b:SpN {id:3}) MATCH p = allShortestPaths((a)-[*]-(b)) ";
    private static final String RETURN   = " RETURN [x IN nodes(p) | x.id] AS ids";

    @Override
    protected void beginTest() {
      database.transaction(() -> {
        database.command("opencypher", "CREATE (:SpN {id:0}), (:SpN {id:1}), (:SpN {id:2}), (:SpN {id:3})");
        database.command("opencypher", "MATCH (a:SpN {id:0}), (b:SpN {id:1}) CREATE (a)-[:A]->(b)");
        database.command("opencypher", "MATCH (a:SpN {id:1}), (b:SpN {id:2}) CREATE (a)-[:A]->(b)");
        database.command("opencypher", "MATCH (a:SpN {id:0}), (b:SpN {id:2}) CREATE (a)-[:B]->(b)");
        database.command("opencypher", "MATCH (a:SpN {id:2}), (b:SpN {id:3}) CREATE (a)-[:A]->(b)");
        database.command("opencypher", "MATCH (a:SpN {id:1}), (b:SpN {id:0}) CREATE (a)-[:B]->(b)");
      });
    }

    @Test
    void graphIndependentControl() {
      assertThat(idsOf(SHORTEST + "WHERE [x IN nodes(p) WHERE x.id = 1] <> []" + RETURN)).containsExactly(List.of(0, 1, 2, 3));
    }

    @Test
    void existsSubqueryRestrictsTheSearch() {
      assertThat(idsOf(SHORTEST + "WHERE EXISTS { MATCH (q:SpN {id:1}) WHERE q IN nodes(p) }" + RETURN))
          .containsExactly(List.of(0, 1, 2, 3));
    }

    @Test
    void countSubqueryReadingAnEndpointRestrictsTheSearch() {
      assertThat(idsOf(SHORTEST + "WHERE COUNT { MATCH (q)-[:B]->(a) WHERE q IN nodes(p) } > 0" + RETURN))
          .containsExactly(List.of(0, 1, 2, 3));
    }

    @Test
    void patternPredicateInsideAQuantifierRestrictsTheSearch() {
      assertThat(idsOf(SHORTEST + "WHERE any(q IN nodes(p) WHERE (q)-[:B]->(a))" + RETURN)).containsExactly(List.of(0, 1, 2, 3));
    }

    @Test
    void patternComprehensionRestrictsTheSearch() {
      assertThat(idsOf(SHORTEST + "WHERE size([(q)-[:B]->(a) WHERE q IN nodes(p) | q]) > 0" + RETURN))
          .containsExactly(List.of(0, 1, 2, 3));
    }

    @Test
    void allShortestPathsWithExistsAnswersEveryPassingPathOfTheFirstLength() {
      // Length 3 through node 1: 0-1-2-3 over the A edge, and 0-1-2-3 again where 0-1 is walked over the B edge 1->0
      final List<List<Integer>> rows = idsOf(ALL + "WHERE EXISTS { MATCH (q:SpN {id:1}) WHERE q IN nodes(p) }" + RETURN);
      assertThat(rows).hasSize(2);
      assertThat(rows).allMatch(ids -> ids.equals(List.of(0, 1, 2, 3)));
    }

    @Test
    void subqueryThatHoldsOnTheShortestPathKeepsIt() {
      assertThat(idsOf(SHORTEST + "WHERE EXISTS { MATCH (q:SpN {id:2}) WHERE q IN nodes(p) }" + RETURN))
          .containsExactly(List.of(0, 2, 3));
    }

    @Test
    void subqueryThatRejectsEveryPathAnswersNoRow() {
      assertThat(idsOf(SHORTEST + "WHERE EXISTS { MATCH (q:SpN {id:99}) WHERE q IN nodes(p) }" + RETURN)).isEmpty();
    }

    @Test
    void subqueryReadingAVariableTheClauseBindsAfterTheSearchStillWorks() {
      // c is bound by the pattern after the shortestPath() one, so the conjunct is decided after the search, on the shortest path
      final String query = """
          MATCH (a:SpN {id:0}), (b:SpN {id:3})
          MATCH p = shortestPath((a)-[*]-(b)), (c:SpN {id:2})
          WHERE EXISTS { MATCH (c) WHERE c IN nodes(p) }
          RETURN [x IN nodes(p) | x.id] AS ids""";
      assertThat(idsOf(query)).containsExactly(List.of(0, 2, 3));
    }

    @Test
    void subqueryLocalNameThatALaterClauseAlsoBindsStillRestrictsTheSearch() {
      // x is local to the EXISTS body: the x the MATCH after the WITH binds is not in scope of this WHERE
      final String query = """
          MATCH (a:SpN {id:0}), (b:SpN {id:3})
          MATCH p = shortestPath((a)-[*]-(b))
          WHERE EXISTS { MATCH (x:SpN {id:1}) WHERE x IN nodes(p) }
          WITH p
          MATCH (x:SpN {id:0})
          RETURN [n IN nodes(p) | n.id] AS ids""";
      assertThat(idsOf(query)).containsExactly(List.of(0, 1, 2, 3));
    }

    private List<List<Integer>> idsOf(final String query) {
      final List<List<Integer>> rows = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          final List<Integer> ids = new ArrayList<>();
          for (final Object id : row.<List<?>>getProperty("ids"))
            ids.add(((Number) id).intValue());
          rows.add(ids);
        }
      }
      return rows;
    }
  }
}
