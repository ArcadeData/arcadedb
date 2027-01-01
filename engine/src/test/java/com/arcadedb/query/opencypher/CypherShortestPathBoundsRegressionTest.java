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
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.opencypher.traversal.TraversalPath;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression tests for the hop bounds of {@code shortestPath()} / {@code allShortestPaths()}: {@code *min..max} honoured by every
 * evaluator, and the zero-length path between the same node answered only when the pattern allows a minimum of zero.
 *
 * Each nested class holds the regression tests of one GitHub issue, with the description of the bug on the class and the issue number above each test.
 */
class CypherShortestPathBoundsRegressionTest {
  /**
   * Regression test for https://github.com/ArcadeData/arcadedb/issues/7009
   * <p>
   * {@code shortestPath()} and {@code allShortestPaths()} must honour the {@code *min..max} hop bounds
   * declared on the pattern relationship. They used to be parsed and then dropped, so
   * {@code shortestPath((s)-[:LINK*..2]-(e))} happily returned a 4-hop path and answered exactly like the
   * unbounded {@code [:LINK*]} spelling.
   * <p>
   * The four evaluators that had to be fixed are all exercised here, because a fix in one is invisible to
   * the others: the unconstrained {@code MATCH p = shortestPath(...)} path (which delegates to
   * {@code SQLFunctionShortestPath}), the unconstrained {@code allShortestPaths()} layered BFS, the
   * edge-aware BFS both take when the relationship carries an inline property map or WHERE, and the
   * {@code RETURN shortestPath(...)} expression form.
   */
  @Nested
  class ShortestPathHopBounds extends TestHelper {
    @Override
    protected void beginTest() {
      database.getSchema().createVertexType("N").createProperty("k", Type.STRING);
      database.getSchema().createEdgeType("LINK");

      // Graph (every LINK carries w=1, so an inline {w: 1} filter changes the evaluator without changing
      // reachability):
      //
      //   a -> n1 -> n2 -> n3 -> b        the only a..b path is 4 hops
      //   c -> d1 -> f, c -> d2 -> f      two co-shortest 2-hop c..f paths
      //   g -> h                          a single 1-hop path
      database.transaction(() -> {
        final MutableVertex a = node("a");
        final MutableVertex n1 = node("n1");
        final MutableVertex n2 = node("n2");
        final MutableVertex n3 = node("n3");
        final MutableVertex b = node("b");
        link(a, n1);
        link(n1, n2);
        link(n2, n3);
        link(n3, b);

        final MutableVertex c = node("c");
        final MutableVertex d1 = node("d1");
        final MutableVertex d2 = node("d2");
        final MutableVertex f = node("f");
        link(c, d1);
        link(d1, f);
        link(c, d2);
        link(d2, f);

        link(node("g"), node("h"));
      });
    }

    private MutableVertex node(final String key) {
      return database.newVertex("N").set("k", key).save();
    }

    private void link(final MutableVertex from, final MutableVertex to) {
      from.newEdge("LINK", to, true, new Object[] { "w", 1 }).save();
    }

    // ---------------------------------------------------------------------------------------------
    // shortestPath(), unconstrained relationship (SQLFunctionShortestPath path)
    // ---------------------------------------------------------------------------------------------

    // Regression: #7009
    @Test
    void shortestPathRejectsAPathLongerThanTheMaxHopBound() {
      assertThat(lengths("MATCH (s:N {k:'a'}), (e:N {k:'b'}), p = shortestPath((s)-[:LINK*..2]-(e)) RETURN length(p) AS len"))
          .as("the only a..b path is 4 hops, so [:LINK*..2] must return nothing")
          .isEmpty();
    }

    // Regression: #7009
    @Test
    void shortestPathUnboundedControlStillReturnsTheFourHopPath() {
      assertThat(lengths("MATCH (s:N {k:'a'}), (e:N {k:'b'}), p = shortestPath((s)-[:LINK*]-(e)) RETURN length(p) AS len"))
          .as("control: the unbounded spelling still finds the 4-hop path")
          .containsExactly(4);
    }

    // Regression: #7009
    @Test
    void shortestPathAcceptsAPathThatFitsTheMaxHopBound() {
      assertThat(lengths("MATCH (s:N {k:'a'}), (e:N {k:'b'}), p = shortestPath((s)-[:LINK*..4]-(e)) RETURN length(p) AS len"))
          .as("a bound wide enough for the 4-hop path must not suppress it")
          .containsExactly(4);
      assertThat(lengths("MATCH (s:N {k:'a'}), (e:N {k:'b'}), p = shortestPath((s)-[:LINK*..3]-(e)) RETURN length(p) AS len"))
          .as("one hop short of the only path is still no path")
          .isEmpty();
    }

    // Regression: #7009
    @Test
    void shortestPathRejectsAPathShorterThanTheMinHopBound() {
      assertThat(lengths("MATCH (s:N {k:'g'}), (e:N {k:'h'}), p = shortestPath((s)-[:LINK*3..]-(e)) RETURN length(p) AS len"))
          .as("the only g..h path is 1 hop, so [:LINK*3..] must return nothing")
          .isEmpty();
      assertThat(lengths("MATCH (s:N {k:'g'}), (e:N {k:'h'}), p = shortestPath((s)-[:LINK*]-(e)) RETURN length(p) AS len"))
          .as("control: the unbounded spelling still finds the 1-hop path")
          .containsExactly(1);
    }

    // Regression: #7009
    @Test
    void shortestPathHonoursAnExactHopCount() {
      assertThat(lengths("MATCH (s:N {k:'c'}), (e:N {k:'f'}), p = shortestPath((s)-[:LINK*2]-(e)) RETURN length(p) AS len"))
          .as("[:LINK*2] matches the 2-hop c..f path")
          .containsExactly(2);
      assertThat(lengths("MATCH (s:N {k:'c'}), (e:N {k:'f'}), p = shortestPath((s)-[:LINK*3]-(e)) RETURN length(p) AS len"))
          .as("[:LINK*3] does not, because the shortest c..f path is 2 hops")
          .isEmpty();
    }

    // ---------------------------------------------------------------------------------------------
    // allShortestPaths(), unconstrained relationship (layered BFS path)
    // ---------------------------------------------------------------------------------------------

    // Regression: #7009
    @Test
    void allShortestPathsRejectsPathsLongerThanTheMaxHopBound() {
      assertThat(lengths("MATCH (s:N {k:'a'}), (e:N {k:'b'}), p = allShortestPaths((s)-[:LINK*..2]-(e)) RETURN length(p) AS len"))
          .as("the only a..b path is 4 hops, so [:LINK*..2] must return nothing")
          .isEmpty();
      assertThat(lengths("MATCH (s:N {k:'a'}), (e:N {k:'b'}), p = allShortestPaths((s)-[:LINK*]-(e)) RETURN length(p) AS len"))
          .as("control: the unbounded spelling still finds the 4-hop path")
          .containsExactly(4);
    }

    // Regression: #7009
    @Test
    void allShortestPathsKeepsEveryCoShortestPathThatFitsTheBound() {
      assertThat(lengths("MATCH (s:N {k:'c'}), (e:N {k:'f'}), p = allShortestPaths((s)-[:LINK*..2]-(e)) RETURN length(p) AS len"))
          .as("both 2-hop c..f paths fit a bound of 2")
          .containsExactly(2, 2);
      assertThat(lengths("MATCH (s:N {k:'c'}), (e:N {k:'f'}), p = allShortestPaths((s)-[:LINK*..1]-(e)) RETURN length(p) AS len"))
          .as("neither fits a bound of 1")
          .isEmpty();
    }

    // Regression: #7009
    @Test
    void allShortestPathsRejectsPathsShorterThanTheMinHopBound() {
      assertThat(lengths("MATCH (s:N {k:'g'}), (e:N {k:'h'}), p = allShortestPaths((s)-[:LINK*3..]-(e)) RETURN length(p) AS len"))
          .as("the only g..h path is 1 hop, so [:LINK*3..] must return nothing")
          .isEmpty();
    }

    // ---------------------------------------------------------------------------------------------
    // Edge-aware BFS (an inline property map routes both forms away from SQLFunctionShortestPath)
    // ---------------------------------------------------------------------------------------------

    // Regression: #7009
    @Test
    void shortestPathWithAnInlineEdgeFilterAlsoHonoursTheMaxHopBound() {
      assertThat(lengths(
          "MATCH (s:N {k:'a'}), (e:N {k:'b'}), p = shortestPath((s)-[:LINK*..2 {w: 1}]-(e)) RETURN length(p) AS len"))
          .as("the edge-aware BFS must apply the bound too")
          .isEmpty();
      assertThat(lengths(
          "MATCH (s:N {k:'a'}), (e:N {k:'b'}), p = shortestPath((s)-[:LINK* {w: 1}]-(e)) RETURN length(p) AS len"))
          .as("control: every LINK carries w=1, so the unbounded filtered form still finds the 4-hop path")
          .containsExactly(4);
    }

    // Regression: #7009
    @Test
    void allShortestPathsWithAnInlineEdgeFilterAlsoHonoursTheMaxHopBound() {
      assertThat(lengths(
          "MATCH (s:N {k:'a'}), (e:N {k:'b'}), p = allShortestPaths((s)-[:LINK*..2 {w: 1}]-(e)) RETURN length(p) AS len"))
          .isEmpty();
      assertThat(lengths(
          "MATCH (s:N {k:'c'}), (e:N {k:'f'}), p = allShortestPaths((s)-[:LINK*..2 {w: 1}]-(e)) RETURN length(p) AS len"))
          .as("control: both filtered co-shortest paths fit a bound of 2")
          .containsExactly(2, 2);
    }

    // Regression: #7009
    @Test
    void shortestPathWithAnInlineEdgeWhereAlsoHonoursTheMinHopBound() {
      assertThat(lengths(
          "MATCH (s:N {k:'g'}), (e:N {k:'h'}), p = shortestPath((s)-[r:LINK*3.. WHERE r.w = 1]-(e)) RETURN length(p) AS len"))
          .isEmpty();
      assertThat(lengths(
          "MATCH (s:N {k:'g'}), (e:N {k:'h'}), p = shortestPath((s)-[r:LINK* WHERE r.w = 1]-(e)) RETURN length(p) AS len"))
          .as("control: the unbounded filtered form still finds the 1-hop path")
          .containsExactly(1);
    }

    // ---------------------------------------------------------------------------------------------
    // Expression form: RETURN shortestPath(...)
    // ---------------------------------------------------------------------------------------------

    // Regression: #7009
    @Test
    void shortestPathExpressionHonoursTheMaxHopBound() {
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (s:N {k:'a'}), (e:N {k:'b'}) RETURN shortestPath((s)-[:LINK*..2]-(e)) AS p")) {
        assertThat(rs.hasNext()).isTrue();
        assertThat(rs.next().<Object>getProperty("p"))
            .as("a 4-hop path does not satisfy [:LINK*..2], so the expression yields null")
            .isNull();
      }

      try (final ResultSet rs = database.query("opencypher",
          "MATCH (s:N {k:'a'}), (e:N {k:'b'}) RETURN shortestPath((s)-[:LINK*]-(e)) AS p")) {
        assertThat(rs.hasNext()).isTrue();
        final Object path = rs.next().getProperty("p");
        assertThat(path).as("control: the unbounded expression form still finds the path").isInstanceOf(TraversalPath.class);
        // 5 vertices joined by 4 edges.
        assertThat(((TraversalPath) path).length()).isEqualTo(4);
      }
    }

    // Regression: #7009
    @Test
    void shortestPathExpressionWithAnInlineEdgeFilterHonoursTheMaxHopBound() {
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (s:N {k:'a'}), (e:N {k:'b'}) RETURN shortestPath((s)-[:LINK*..2 {w: 1}]-(e)) AS p")) {
        assertThat(rs.hasNext()).isTrue();
        assertThat(rs.next().<Object>getProperty("p")).isNull();
      }
    }

    // Regression: #7009
    @Test
    void allShortestPathsExpressionHonoursTheMaxHopBound() {
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (s:N {k:'a'}), (e:N {k:'b'}) RETURN allShortestPaths((s)-[:LINK*..2]-(e)) AS p")) {
        assertThat(rs.hasNext()).isTrue();
        assertThat(rs.next().<List<?>>getProperty("p"))
            .as("no path satisfies the bound, so the expression yields an empty list")
            .isEmpty();
      }
    }

    // ---------------------------------------------------------------------------------------------
    // Shapes that must keep working exactly as before
    // ---------------------------------------------------------------------------------------------

    // Regression: #7009
    @Test
    void aRelationshipWrittenWithoutAQuantifierIsASingleHop() {
      // A plain -[:LINK]- inside shortestPath() parses, and it declares one hop: getEffectiveMinHops() and
      // getEffectiveMaxHops() both answer 1 for it, exactly as they do for ExpandPathStep and VarLengthExpand
      // elsewhere in the engine. Before issue #7009 every shortestPath() traversal ran unbounded, so this
      // shape searched for a path of any length; it is bounded now, and this pins that deliberately.
      assertThat(lengths("MATCH (s:N {k:'g'}), (e:N {k:'h'}), p = shortestPath((s)-[:LINK]-(e)) RETURN length(p) AS len"))
          .as("g -> h is a direct edge, which is what a single-hop pattern asks for")
          .containsExactly(1);
      assertThat(lengths("MATCH (s:N {k:'c'}), (e:N {k:'f'}), p = shortestPath((s)-[:LINK]-(e)) RETURN length(p) AS len"))
          .as("the shortest c..f path is 2 hops, so a single-hop pattern matches nothing")
          .isEmpty();
      assertThat(lengths("MATCH (s:N {k:'c'}), (e:N {k:'f'}), p = allShortestPaths((s)-[:LINK]-(e)) RETURN length(p) AS len"))
          .as("allShortestPaths() reads the same pattern the same way")
          .isEmpty();
    }

    // Regression: #7009
    @Test
    void aZeroLengthSelfPathAnswersOnlyAMinimumOfZero() {
      // Endpoints resolving to the same vertex have the zero-length path as their only shortest path. [*] carries an
      // implicit minimum of one hop, so it has no answer for that pair; a written minimum of zero keeps it - see
      // ShortestPathSelfPathBounds (issues #7017, #11913).
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (s:N {k:'a'}), (e:N {k:'a'}), p = shortestPath((s)-[:LINK*]-(e)) RETURN length(p) AS len")) {
        assertThat(rs.hasNext()).isFalse();
      }
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (s:N {k:'a'}), (e:N {k:'a'}), p = shortestPath((s)-[:LINK*0..]-(e)) RETURN length(p) AS len")) {
        assertThat(rs.hasNext()).isTrue();
        assertThat(rs.next().<Number>getProperty("len").intValue()).isZero();
      }
    }

    // Regression: #7009
    @Test
    void theMatchFormStillPlansAsAShortestPathStep() {
      // The optimizer declines every ShortestPathPattern and falls back to the traditional plan, so the
      // bound has exactly one evaluator to reach. Pin that, otherwise a future optimizer capability could
      // route these queries past the fix without any test noticing.
      try (final ResultSet rs = database.query("opencypher",
          "EXPLAIN MATCH (s:N {k:'a'}), (e:N {k:'b'}), p = shortestPath((s)-[:LINK*..2]-(e)) RETURN p")) {
        assertThat(rs.hasNext()).isTrue();
        assertThat(rs.next().<Object>getProperty("executionPlanAsString").toString()).contains("SHORTEST PATH");
      }
    }

    private List<Integer> lengths(final String query) {
      final List<Integer> lengths = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          final Number len = row.getProperty("len");
          lengths.add(len == null ? null : len.intValue());
        }
      }
      return lengths;
    }
  }

  /**
   * Regression test for https://github.com/ArcadeData/arcadedb/issues/7017, the shape issue #7009 left
   * outside its bound check on purpose.
   * <p>
   * When both endpoints of a {@code shortestPath()} resolve to the SAME vertex, the answer is the
   * zero-length path, and every evaluator produced it before consulting the {@code *min..max} bounds - so
   * {@code shortestPath((a)-[:LINK*3..5]-(a))} answered with a path of length 0, which is not in [3, 5],
   * and a declared minimum was silently unenforceable for exactly this one endpoint pair.
   * <p>
   * The rule, implemented by {@code ShortestPathSearch.HopBounds.accepts(0)} for every evaluator: the zero-length path answers
   * only a pattern whose minimum is zero ({@code [*0..]}). Zero hops is not in the declared range of any other pattern, so it
   * has no answer for that pair, and the pattern is NOT re-interpreted as a request for the shortest cycle back to the
   * source - the same substitution the bound check already refuses for distinct endpoints, where a shortest path below the
   * declared minimum yields no row rather than a longer one that would fit.
   * <p>
   * Issue #7017 first kept the zero-length path for a minimum of one hop ({@code [*]}, {@code [*1..]}, an unquantified
   * relationship), on the belief that Neo4j answers those with it; Neo4j 5 refuses them instead ("The shortest path algorithm
   * does not work when the start and end nodes are the same"), and a path shorter than the declared minimum is not an
   * answer, so issue #11913 applies the minimum to them too.
   * <p>
   * The graph deliberately contains a 3-hop cycle through {@code a} and a self loop on {@code d}, so the "no answer" cases
   * below are choosing not to return a cycle that exists rather than failing to find one.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class ShortestPathSelfPathBounds extends TestHelper {
    @Override
    protected void beginTest() {
      database.getSchema().createVertexType("N").createProperty("k", Type.STRING);
      database.getSchema().createEdgeType("LINK");

      // a -> b -> c -> a : a 3-hop cycle through every one of its vertices. Every LINK carries w=1, so an
      // inline {w: 1} filter routes the query to the edge-aware BFS without changing reachability.
      // d -> d : a real one-hop self loop, so the zero-length answer can be told apart from "found nothing".
      database.transaction(() -> {
        final MutableVertex a = node("a");
        final MutableVertex b = node("b");
        final MutableVertex c = node("c");
        link(a, b);
        link(b, c);
        link(c, a);

        final MutableVertex d = node("d");
        link(d, d);
      });
    }

    private MutableVertex node(final String key) {
      return database.newVertex("N").set("k", key).save();
    }

    private void link(final MutableVertex from, final MutableVertex to) {
      from.newEdge("LINK", to, true, new Object[] { "w", 1 }).save();
    }

    // ---------------------------------------------------------------------------------------------
    // shortestPath(), MATCH form
    // ---------------------------------------------------------------------------------------------

    // Regression: #7017
    @Test
    void aMinimumAboveOneHopRejectsTheZeroLengthSelfPath() {
      assertThat(selfLengths("MATCH (s:N {k:'a'}), (e:N {k:'a'}), p = shortestPath((s)-[:LINK*3..5]-(e)) RETURN length(p) AS len"))
          .as("a zero-length path is not in [3, 5], and the 3-hop cycle is not a shortest path answer either")
          .isEmpty();
      assertThat(selfLengths("MATCH (s:N {k:'a'}), (e:N {k:'a'}), p = shortestPath((s)-[:LINK*2..]-(e)) RETURN length(p) AS len"))
          .as("two hops is above the minimum, and the 3-hop cycle is not answered instead")
          .isEmpty();
    }

    // Regression: #7017
    @Test
    void anImplicitOrExplicitMinimumOfOneRejectsTheZeroLengthSelfPath() {
      assertThat(selfLengths("MATCH (s:N {k:'a'}), (e:N {k:'a'}), p = shortestPath((s)-[:LINK*]-(e)) RETURN length(p) AS len"))
          .as("[*] is lowered to minHops = 1, and a zero-length path is shorter than that (issue #11913)")
          .isEmpty();
      assertThat(selfLengths("MATCH (s:N {k:'a'}), (e:N {k:'a'}), p = shortestPath((s)-[:LINK*1..]-(e)) RETURN length(p) AS len"))
          .as("an explicitly written [*1..] is the same pattern as [*], so it must answer identically")
          .isEmpty();
      assertThat(selfLengths("MATCH (s:N {k:'a'}), (e:N {k:'a'}), p = shortestPath((s)-[:LINK*0..]-(e)) RETURN length(p) AS len"))
          .as("a minimum of zero admits the zero-length path outright")
          .containsExactly(0);
    }

    // Regression: #7017
    @Test
    void anExactQuantifierAnswersByItsMinimumLikeAnyOther() {
      // An upper bound cannot exclude a zero-length path - it is at least zero hops long - so a quantifier is decided by
      // its minimum alone.
      assertThat(selfLengths("MATCH (s:N {k:'a'}), (e:N {k:'a'}), p = shortestPath((s)-[:LINK*1..1]-(e)) RETURN length(p) AS len"))
          .isEmpty();
      assertThat(selfLengths("MATCH (s:N {k:'a'}), (e:N {k:'a'}), p = shortestPath((s)-[:LINK]-(e)) RETURN length(p) AS len"))
          .as("an unquantified relationship declares the same single hop (issue #7009), so it answers the same")
          .isEmpty();
      assertThat(selfLengths("MATCH (s:N {k:'a'}), (e:N {k:'a'}), p = shortestPath((s)-[:LINK*2..2]-(e)) RETURN length(p) AS len"))
          .as("a minimum of two rejects it, upper bound or not")
          .isEmpty();
      assertThat(selfLengths("MATCH (s:N {k:'a'}), (e:N {k:'a'}), p = shortestPath((s)-[:LINK*0..1]-(e)) RETURN length(p) AS len"))
          .as("a minimum of zero admits it, upper bound or not")
          .containsExactly(0);
    }

    // Regression: #7017
    @Test
    void aRealSelfLoopIsNotAnsweredInstead() {
      // d carries a one-hop LINK to itself, so a 1-hop path from d to d exists. It is a cycle back to the source, not the
      // shortest path between the endpoints, so the patterns that reject the zero-length path have no answer rather than
      // that loop; a minimum of zero still answers the zero-length path, which is the shorter one.
      assertThat(selfLengths("MATCH (s:N {k:'d'}), (e:N {k:'d'}), p = shortestPath((s)-[:LINK]-(e)) RETURN length(p) AS len"))
          .isEmpty();
      assertThat(selfLengths("MATCH (s:N {k:'d'}), (e:N {k:'d'}), p = shortestPath((s)-[:LINK*]-(e)) RETURN length(p) AS len"))
          .isEmpty();
      assertThat(selfLengths("MATCH (s:N {k:'d'}), (e:N {k:'d'}), p = shortestPath((s)-[:LINK*2..]-(e)) RETURN length(p) AS len"))
          .isEmpty();
      assertThat(selfLengths("MATCH (s:N {k:'d'}), (e:N {k:'d'}), p = shortestPath((s)-[:LINK*0..]-(e)) RETURN length(p) AS len"))
          .containsExactly(0);
    }

    // Regression: #7017
    @Test
    void theExplainedPatternKeepsTheSpellingItWasWrittenIn() {
      // [*] is lowered to minHops = 1 internally; EXPLAIN must not render the commonest pattern of all as
      // "*1..", a spelling nobody writes it by.
      assertThat(explain("MATCH (s:N {k:'a'}), (e:N {k:'b'}), p = shortestPath((s)-[:LINK*]-(e)) RETURN p"))
          .contains("[:LINK*]");
      assertThat(explain("MATCH (s:N {k:'a'}), (e:N {k:'b'}), p = shortestPath((s)-[:LINK*2..3]-(e)) RETURN p"))
          .as("a pattern that really carries bounds still shows them")
          .contains("[:LINK*2..3]");
      assertThat(explain("MATCH (s:N {k:'a'}), (e:N {k:'b'}), p = shortestPath((s)-[:LINK*0..]-(e)) RETURN p"))
          .as("a written zero minimum is a different pattern from [*] - the one that admits the zero-length "
              + "path outright - so it keeps its lower bound on show")
          .contains("[:LINK*0..]");
      assertThat(explain("MATCH (s:N {k:'a'}), (e:N {k:'b'}), p = shortestPath((s)-[:LINK]-(e)) RETURN p"))
          .as("and one with no quantifier shows none")
          .contains("[:LINK]");
    }

    // Regression: #7017
    @Test
    void distinctEndpointsAreUnaffected() {
      assertThat(selfLengths("MATCH (s:N {k:'a'}), (e:N {k:'b'}), p = shortestPath((s)-[:LINK*]-(e)) RETURN length(p) AS len"))
          .as("control: the self-path rule must not touch a genuine two-endpoint search")
          .containsExactly(1);
    }

    // ---------------------------------------------------------------------------------------------
    // allShortestPaths(), MATCH form (layered BFS)
    // ---------------------------------------------------------------------------------------------

    // Regression: #7017
    @Test
    void allShortestPathsAppliesTheSameSelfPathRule() {
      assertThat(selfLengths(
          "MATCH (s:N {k:'a'}), (e:N {k:'a'}), p = allShortestPaths((s)-[:LINK*3..5]-(e)) RETURN length(p) AS len"))
          .isEmpty();
      assertThat(selfLengths(
          "MATCH (s:N {k:'a'}), (e:N {k:'a'}), p = allShortestPaths((s)-[:LINK*]-(e)) RETURN length(p) AS len"))
          .as("[*] declares at least one hop (issue #11913)")
          .isEmpty();
      assertThat(selfLengths(
          "MATCH (s:N {k:'a'}), (e:N {k:'a'}), p = allShortestPaths((s)-[:LINK*0..]-(e)) RETURN length(p) AS len"))
          .as("control: a minimum of zero still yields the single zero-length path")
          .containsExactly(0);
    }

    // ---------------------------------------------------------------------------------------------
    // Edge-aware BFS (an inline property map / WHERE routes both forms away from SQLFunctionShortestPath)
    // ---------------------------------------------------------------------------------------------

    // Regression: #7017
    @Test
    void theEdgeAwareBfsAppliesTheSameSelfPathRule() {
      assertThat(selfLengths(
          "MATCH (s:N {k:'a'}), (e:N {k:'a'}), p = shortestPath((s)-[:LINK*3..5 {w: 1}]-(e)) RETURN length(p) AS len"))
          .isEmpty();
      assertThat(selfLengths(
          "MATCH (s:N {k:'a'}), (e:N {k:'a'}), p = shortestPath((s)-[r:LINK* WHERE r.w = 1]-(e)) RETURN length(p) AS len"))
          .isEmpty();
      assertThat(selfLengths(
          "MATCH (s:N {k:'a'}), (e:N {k:'a'}), p = shortestPath((s)-[r:LINK*0.. WHERE r.w = 1]-(e)) RETURN length(p) AS len"))
          .as("control: a minimum of zero answers zero-length through the filtered BFS too")
          .containsExactly(0);
      assertThat(selfLengths(
          "MATCH (s:N {k:'a'}), (e:N {k:'a'}), p = allShortestPaths((s)-[:LINK*3..5 {w: 1}]-(e)) RETURN length(p) AS len"))
          .isEmpty();
      assertThat(selfLengths(
          "MATCH (s:N {k:'a'}), (e:N {k:'a'}), p = allShortestPaths((s)-[:LINK* {w: 1}]-(e)) RETURN length(p) AS len"))
          .isEmpty();
      assertThat(selfLengths(
          "MATCH (s:N {k:'a'}), (e:N {k:'a'}), p = allShortestPaths((s)-[:LINK*0.. {w: 1}]-(e)) RETURN length(p) AS len"))
          .containsExactly(0);
    }

    // ---------------------------------------------------------------------------------------------
    // Expression form: RETURN shortestPath(...)
    // ---------------------------------------------------------------------------------------------

    // Regression: #7017
    @Test
    void theExpressionFormAppliesTheSameSelfPathRule() {
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (s:N {k:'a'}), (e:N {k:'a'}) RETURN shortestPath((s)-[:LINK*3..5]-(e)) AS p")) {
        assertThat(rs.hasNext()).isTrue();
        assertThat(rs.next().<Object>getProperty("p"))
            .as("the zero-length path does not satisfy [3, 5], so the expression yields null")
            .isNull();
      }

      try (final ResultSet rs = database.query("opencypher",
          "MATCH (s:N {k:'a'}), (e:N {k:'a'}) RETURN shortestPath((s)-[:LINK*]-(e)) AS p")) {
        assertThat(rs.hasNext()).isTrue();
        assertThat(rs.next().<Object>getProperty("p"))
            .as("[*] declares at least one hop, so the expression yields null (issue #11913)")
            .isNull();
      }

      try (final ResultSet rs = database.query("opencypher",
          "MATCH (s:N {k:'a'}), (e:N {k:'a'}) RETURN shortestPath((s)-[:LINK*0..]-(e)) AS p")) {
        assertThat(rs.hasNext()).isTrue();
        assertThat(rs.next().<TraversalPath>getProperty("p").getVertices())
            .as("control: a minimum of zero yields the one-vertex, zero-length path")
            .hasSize(1);
      }
    }

    // Regression: #7017
    @Test
    void theAllShortestPathsExpressionFormAppliesTheSameSelfPathRule() {
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (s:N {k:'a'}), (e:N {k:'a'}) RETURN allShortestPaths((s)-[:LINK*3..5]-(e)) AS p")) {
        assertThat(rs.hasNext()).isTrue();
        assertThat(rs.next().<List<?>>getProperty("p")).isEmpty();
      }
    }

    private String explain(final String query) {
      try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query)) {
        assertThat(rs.hasNext()).isTrue();
        return rs.next().<Object>getProperty("executionPlanAsString").toString();
      }
    }

    private List<Integer> selfLengths(final String query) {
      final List<Integer> lengths = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          final Number len = row.getProperty("len");
          lengths.add(len == null ? null : len.intValue());
        }
      }
      return lengths;
    }
  }

  /**
   * Issue #11913: {@code shortestPath()} / {@code allShortestPaths()} whose endpoints are the same node answered the
   * zero-length path also when the pattern declares at least one hop ({@code [*]}, {@code [*1..]}, an unquantified
   * relationship), a path shorter than the pattern allows. The zero-length path now answers only a minimum of zero; any other
   * pattern has no row for that pair (a null / empty list in the expression form), whichever evaluator runs it.
   * <p>
   * Graph: 0 -> 1 -> 2 -> 0 (a cycle), 3 -> 3 (a self loop) and 3 -> 4; every relationship carries w = 1.
   *
   * @author lvca (l.garulli@arcadedata.com)
   */
  @Nested
  class ShortestPathSameNode extends TestHelper {

    @Override
    protected void beginTest() {
      database.transaction(() -> database.command("opencypher", """
          UNWIND range(0, 4) AS i CREATE (:V {k: i})
          WITH count(*) AS nodes
          UNWIND [[0, 1], [1, 2], [2, 0], [3, 3], [3, 4]] AS e
          MATCH (a:V {k: e[0]}), (b:V {k: e[1]})
          CREATE (a)-[:E {w: 1}]->(b)"""));
    }

    // Regression: #11913
    @Test
    void aMinimumOfOneHasNoAnswerForTheSameNode() {
      assertThat(lengths("MATCH p = shortestPath((a:V {k: 3})-[:E*1..]->(b:V {k: 3})) RETURN length(p) AS l")).isEmpty();
      assertThat(lengths("MATCH (a:V {k: 3}) MATCH p = shortestPath((a)-[:E*]->(a)) RETURN length(p) AS l")).isEmpty();
      assertThat(lengths("MATCH p = shortestPath((a:V {k: 3})-[:E*1..]->(b:V)) WHERE b.k = 3 RETURN length(p) AS l")).isEmpty();
      assertThat(lengths("MATCH (a:V {k: 3}) MATCH p = shortestPath((a)-[:E]->(a)) RETURN length(p) AS l")).isEmpty();
      assertThat(lengths("MATCH (a:V {k: 0}) MATCH p = shortestPath((a)-[:E*]-(a)) RETURN length(p) AS l")).isEmpty();
      assertThat(lengths("MATCH p = shortestPath((a:V {k: 3})-[:E*2..]->(b:V {k: 3})) RETURN length(p) AS l")).isEmpty();
    }

    // Regression: #11913
    @Test
    void aMinimumOfZeroKeepsTheZeroLengthPath() {
      assertThat(lengths("MATCH p = shortestPath((a:V {k: 3})-[:E*0..]->(b:V {k: 3})) RETURN length(p) AS l")).containsExactly(0);
      assertThat(lengths("MATCH (a:V {k: 0}) MATCH p = shortestPath((a)-[:E*0..2]->(a)) RETURN length(p) AS l")).containsExactly(0);
      assertThat(lengths("MATCH p = allShortestPaths((a:V {k: 0})-[:E*0..]->(b:V {k: 0})) RETURN length(p) AS l"))
          .containsExactly(0);
    }

    // Regression: #11913
    @Test
    void allShortestPathsAppliesTheMinimum() {
      assertThat(lengths("MATCH p = allShortestPaths((a:V {k: 0})-[:E*1..]->(b:V {k: 0})) RETURN length(p) AS l")).isEmpty();
      assertThat(lengths("MATCH p = allShortestPaths((a:V {k: 3})-[:E*]->(b:V {k: 3})) RETURN length(p) AS l")).isEmpty();
    }

    // Regression: #11913
    /** An inline property map or WHERE routes both forms to the edge-aware BFS. */
    @Test
    void theEdgeAwareSearchAppliesTheMinimum() {
      assertThat(lengths("MATCH (a:V {k: 3}) MATCH p = shortestPath((a)-[:E* {w: 1}]->(a)) RETURN length(p) AS l")).isEmpty();
      assertThat(lengths("MATCH (a:V {k: 3}) MATCH p = shortestPath((a)-[r:E* WHERE r.w = 1]->(a)) RETURN length(p) AS l"))
          .isEmpty();
      assertThat(lengths("MATCH (a:V {k: 3}) MATCH p = allShortestPaths((a)-[:E* {w: 1}]->(a)) RETURN length(p) AS l")).isEmpty();
      assertThat(lengths("MATCH (a:V {k: 3}) MATCH p = shortestPath((a)-[:E*0.. {w: 1}]->(a)) RETURN length(p) AS l"))
          .containsExactly(0);
      assertThat(lengths("MATCH (a:V {k: 3}) MATCH p = allShortestPaths((a)-[:E*0.. {w: 1}]->(a)) RETURN length(p) AS l"))
          .containsExactly(0);
    }

    // Regression: #11913
    @Test
    void theExpressionFormAppliesTheMinimum() {
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (a:V {k: 3}) RETURN shortestPath((a)-[:E*]->(a)) AS p, allShortestPaths((a)-[:E*]->(a)) AS ps, "
              + "shortestPath((a)-[:E* {w: 1}]->(a)) AS pf, length(shortestPath((a)-[:E*0..]->(a))) AS l0")) {
        final Result row = rs.next();
        assertThat(row.<Object>getProperty("p")).isNull();
        assertThat(row.<List<?>>getProperty("ps")).isEmpty();
        assertThat(row.<Object>getProperty("pf")).isNull();
        assertThat(row.<Number>getProperty("l0").intValue()).isZero();
      }
    }

    // Regression: #11913
    /** Every pair of a cartesian product: the rows where both endpoints are the same node are the ones with no answer. */
    @Test
    void aCartesianProductDropsOnlyTheSameNodePairs() {
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (a:V), (b:V) MATCH p = shortestPath((a)-[:E*]->(b)) RETURN a.k AS a, b.k AS b, length(p) AS l")) {
        final List<Result> rows = rs.stream().toList();
        // 0, 1 and 2 reach each other (6 pairs), 3 reaches 4
        assertThat(rows).hasSize(7);
        for (final Result row : rows) {
          assertThat(row.<Number>getProperty("a").intValue()).isNotEqualTo(row.<Number>getProperty("b").intValue());
          assertThat(row.<Number>getProperty("l").intValue()).isPositive();
        }
      }
    }

    private List<Integer> lengths(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        return rs.stream().map(r -> r.<Number>getProperty("l").intValue()).toList();
      }
    }
  }
}
