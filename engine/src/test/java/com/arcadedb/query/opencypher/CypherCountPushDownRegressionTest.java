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
import com.arcadedb.graph.GraphTraversalProviderRegistry;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.olap.GraphAnalyticalView;
import com.arcadedb.query.opencypher.ast.AllReduceExpression;
import com.arcadedb.query.opencypher.ast.ArithmeticExpression;
import com.arcadedb.query.opencypher.ast.BooleanCoercionExpression;
import com.arcadedb.query.opencypher.ast.BooleanExpression;
import com.arcadedb.query.opencypher.ast.BooleanWrapperExpression;
import com.arcadedb.query.opencypher.ast.CaseAlternative;
import com.arcadedb.query.opencypher.ast.CaseExpression;
import com.arcadedb.query.opencypher.ast.ChainedPropertyAccessExpression;
import com.arcadedb.query.opencypher.ast.ClauseEntry;
import com.arcadedb.query.opencypher.ast.CollectExpression;
import com.arcadedb.query.opencypher.ast.ComparisonExpression;
import com.arcadedb.query.opencypher.ast.ComparisonExpressionWrapper;
import com.arcadedb.query.opencypher.ast.CypherReferencedVariables;
import com.arcadedb.query.opencypher.ast.CypherStatement;
import com.arcadedb.query.opencypher.ast.CypherTypeName;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.FunctionCallExpression;
import com.arcadedb.query.opencypher.ast.InExpression;
import com.arcadedb.query.opencypher.ast.IsNormalizedExpression;
import com.arcadedb.query.opencypher.ast.IsNullExpression;
import com.arcadedb.query.opencypher.ast.IsTypedExpression;
import com.arcadedb.query.opencypher.ast.LabelCheckExpression;
import com.arcadedb.query.opencypher.ast.ListComprehensionExpression;
import com.arcadedb.query.opencypher.ast.ListExpression;
import com.arcadedb.query.opencypher.ast.ListIndexExpression;
import com.arcadedb.query.opencypher.ast.ListPredicateExpression;
import com.arcadedb.query.opencypher.ast.ListSliceExpression;
import com.arcadedb.query.opencypher.ast.LiteralExpression;
import com.arcadedb.query.opencypher.ast.LogicalExpression;
import com.arcadedb.query.opencypher.ast.MapExpression;
import com.arcadedb.query.opencypher.ast.MapProjectionExpression;
import com.arcadedb.query.opencypher.ast.NodePattern;
import com.arcadedb.query.opencypher.ast.PathPattern;
import com.arcadedb.query.opencypher.ast.PatternComprehensionExpression;
import com.arcadedb.query.opencypher.ast.PatternPredicateExpression;
import com.arcadedb.query.opencypher.ast.ReduceExpression;
import com.arcadedb.query.opencypher.ast.RegexExpression;
import com.arcadedb.query.opencypher.ast.ShortestPathExpression;
import com.arcadedb.query.opencypher.ast.StringMatchExpression;
import com.arcadedb.query.opencypher.ast.TernaryLogicalExpression;
import com.arcadedb.query.opencypher.ast.VariableExpression;
import com.arcadedb.query.opencypher.parser.Cypher25AntlrParser;
import com.arcadedb.query.opencypher.parser.CypherExpressionWalker;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.net.URISyntaxException;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.text.Normalizer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression tests for the count shortcuts: correlated and uncorrelated {@code COUNT { }} / {@code COLLECT { }} bodies keep the
 * count push-downs, the grouped one-hop count honours an inline relationship predicate and keeps the clauses between the MATCH
 * and the RETURN, a pattern whose two ends are the same variable counts self-loops, and COUNT EDGES RETURN groups by value.
 *
 * Each nested class holds the regression tests of one GitHub issue, with the description of the bug on the class and the issue number above each test.
 */
class CypherCountPushDownRegressionTest {
  /**
   * Regression tests for issue #5758: a <b>correlated</b> {@code COUNT { }} / {@code COLLECT { }} body lost both count
   * push-downs and materialized one row per edge per outer row, where the bound anchor makes the same count an
   * O(degree) read of the adjacency arrays.
   * <p>
   * #5686 restored the push-downs for a body that reads none of the seeded names, and #5737 extended that to
   * {@code COUNT { }} bodies. Neither helped the ordinary shape - "each person and how many people they know" - because
   * a body reading the seeded name was refused wholesale. What that guard is really protecting against is a body that
   * reads a seeded name at a position the operator cannot start from: seeding the chain from the bound RID instead of
   * from a label's bucket set answers exactly the same question, and answers it from one anchor rather than from every
   * vertex carrying the label.
   * <p>
   * The plan choice is measured rather than timed, the way {@code CypherCountPushDownPreconditionsIssue5715Test} and
   * {@code CypherCountPushDownRegressionTest.UncorrelatedSubqueryCountPushDown} measure it: a {@code readRecord} delta from
   * {@code database.getStats()}. The ordinary pipeline reads one record per matched row, a seeded push-down reads the
   * anchor's adjacency and nothing else, so the delta separates the two plans without a wall clock.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class CorrelatedCountPushDown extends TestHelper {
    /** Wide enough that "one read per matched row" and "one read per anchor" cannot be confused. */
    private static final int FANOUT = 200;

    @Override
    protected void beginTest() {
      // One hub with FANOUT outgoing edges, and one sink with FANOUT incoming ones: the two ends of a chain.
      database.command("opencypher", "CREATE (:Hub {k: 1})");
      database.command("opencypher", "MATCH (h:Hub) UNWIND range(1, " + FANOUT + ") AS i CREATE (h)-[:LINKS]->(:Leaf {k: i})");
      database.command("opencypher", "CREATE (:Sink {k: 1})");
      database.command("opencypher", "MATCH (s:Sink) UNWIND range(1, " + FANOUT + ") AS i CREATE (:Src {k: i})-[:PTS]->(s)");
      // A second hop of a different type, so a two-hop chain can be pushed down: the chain detector refuses a repeated
      // edge type without an inequality, so `-[:LINKS]->()-[:LINKS]->()` would never reach the seeded walk.
      database.command("opencypher", "MATCH (l:Leaf), (s:Sink) WHERE l.k <= 3 CREATE (l)-[:TAGS]->(s)");

      // A tiny chain for the correctness cases, kept apart from the wide fixture so the counts are readable.
      database.command("opencypher", "CREATE (q1:Q {k: 1})-[:LINKS]->(q2:Q {k: 2})-[:LINKS]->(q3:Q {k: 3})");
      // A vertex of another label, to check that a label written on the seeded anchor still filters.
      database.command("opencypher", "CREATE (:Other {k: 1})");
    }

    // ===================================================================================================
    // 1. the gap this closes: a correlated body keeps the push-down, seeded from the bound anchor
    // ===================================================================================================

    // Regression: #5758
    /**
     * The issue's headline query. {@code COUNT { }} over a body whose only correlation is the anchor of the chain now
     * costs the anchor's adjacency instead of one record per edge.
     */
    @Test
    void aCountBodyAnchoredOnTheSeededVariableIsPushedDown() {
      final String pushedDown = "MATCH (h:Hub) RETURN COUNT { (h)-[:LINKS]->(:Leaf) } AS c";
      // The same count over the same edges, made unpushable by a predicate the operators cannot honor. It is the
      // control for what the ordinary pipeline costs on this fixture.
      final String ordinary = "MATCH (h:Hub) RETURN COUNT { MATCH (h)-[:LINKS]->(x:Leaf) WHERE x.k > 0 } AS c";

      assertThat(countsOf(pushedDown)).containsExactly((long) FANOUT);
      assertThat(countsOf(ordinary)).containsExactly((long) FANOUT);

      final long ordinaryReads = recordsReadBy(ordinary);
      assertThat(ordinaryReads).as("the control has to actually materialize the rows").isGreaterThanOrEqualTo(FANOUT);
      assertThat(recordsReadBy(pushedDown)).as(pushedDown).isLessThan(ordinaryReads / 10);
    }

    // Regression: #5758
    /** The same gap through {@code COLLECT { }}, where the body spells the count out itself. */
    @Test
    void aCollectBodyAnchoredOnTheSeededVariableIsPushedDown() {
      final String pushedDown = "MATCH (h:Hub) RETURN COLLECT { MATCH (h)-[:LINKS]->(x:Leaf) RETURN count(*) } AS c";
      final String ordinary = "MATCH (h:Hub) RETURN COLLECT { MATCH (h)-[:LINKS]->(x:Leaf) WHERE x.k > 0 RETURN count(*) } AS c";

      assertThat(collectOfLongs(pushedDown)).containsExactly((long) FANOUT);
      assertThat(collectOfLongs(ordinary)).containsExactly((long) FANOUT);

      final long ordinaryReads = recordsReadBy(ordinary);
      assertThat(ordinaryReads).as("the control has to actually materialize the rows").isGreaterThanOrEqualTo(FANOUT);
      assertThat(recordsReadBy(pushedDown)).as(pushedDown).isLessThan(ordinaryReads / 10);
    }

    // Regression: #5758
    /** And through a scoped {@code CALL (v) { }}, the third door onto the same plan. */
    @Test
    void aScopedCallBodyAnchoredOnTheImportedVariableIsPushedDown() {
      final String pushedDown = "MATCH (h:Hub) CALL (h) { MATCH (h)-[:LINKS]->(x:Leaf) RETURN count(*) AS c } RETURN c";
      final String ordinary =
          "MATCH (h:Hub) CALL (h) { MATCH (h)-[:LINKS]->(x:Leaf) WHERE x.k > 0 RETURN count(*) AS c } RETURN c";

      assertThat(countsOf(pushedDown)).containsExactly((long) FANOUT);
      assertThat(countsOf(ordinary)).containsExactly((long) FANOUT);

      final long ordinaryReads = recordsReadBy(ordinary);
      assertThat(ordinaryReads).as("the control has to actually materialize the rows").isGreaterThanOrEqualTo(FANOUT);
      assertThat(recordsReadBy(pushedDown)).as(pushedDown).isLessThan(ordinaryReads / 10);
    }

    // Regression: #5758
    /**
     * The anchor does not have to be written first. {@code COUNT { (:Src)-[:PTS]->(s) }} - "how many point at me" - is
     * the same chain walked the other way, and the seeded end is the one the walk starts from.
     */
    @Test
    void aBodyWhoseSeededVariableIsTheChainsFarEndIsPushedDown() {
      final String pushedDown = "MATCH (s:Sink) RETURN COUNT { (:Src)-[:PTS]->(s) } AS c";
      final String ordinary = "MATCH (s:Sink) RETURN COUNT { MATCH (x:Src)-[:PTS]->(s) WHERE x.k > 0 } AS c";

      assertThat(countsOf(pushedDown)).containsExactly((long) FANOUT);
      assertThat(countsOf(ordinary)).containsExactly((long) FANOUT);

      final long ordinaryReads = recordsReadBy(ordinary);
      assertThat(ordinaryReads).as("the control has to actually materialize the rows").isGreaterThanOrEqualTo(FANOUT);
      assertThat(recordsReadBy(pushedDown)).as(pushedDown).isLessThan(ordinaryReads / 10);
    }

    // ===================================================================================================
    // 2. the answers, which are the whole point of not answering from the global count
    // ===================================================================================================

    // Regression: #5758
    /** A seeded anchor counts that anchor's paths, never the graph's. Both spellings, one and two hops. */
    @Test
    void aSeededChainCountsOnlyThePathsOutOfTheBoundAnchor() {
      assertThat(collectOfLongs("MATCH (q:Q {k: 1}) RETURN COLLECT { MATCH (q)-[:LINKS]->(x:Q) RETURN count(*) } AS c"))
          .containsExactly(1L);
      assertThat(collectOfLongs("MATCH (q:Q {k: 2}) RETURN COLLECT { MATCH (q)-[:LINKS]->(x:Q) RETURN count(*) } AS c"))
          .containsExactly(1L);
      assertThat(collectOfLongs("MATCH (q:Q {k: 3}) RETURN COLLECT { MATCH (q)-[:LINKS]->(x:Q) RETURN count(*) } AS c"))
          .containsExactly(0L);

      // Every Q at once, so a plan answering from the global count would give 2 to each of the three rows.
      assertThat(countsOf("MATCH (q:Q) RETURN COUNT { (q)-[:LINKS]->(:Q) } AS c ORDER BY c"))
          .containsExactly(0L, 1L, 1L);
      assertThat(countsOf("MATCH (q:Q) RETURN COUNT { (q)-[:LINKS]->(:Q)-[:LINKS]->(:Q) } AS c ORDER BY c"))
          .containsExactly(0L, 0L, 1L);
      assertThat(countsOf("MATCH (q:Q) RETURN COUNT { (:Q)-[:LINKS]->(q) } AS c ORDER BY c"))
          .containsExactly(0L, 1L, 1L);
    }

    // Regression: #5758
    /**
     * A label written on the seeded anchor is a filter on the bound vertex, not a set to enumerate: the same body under
     * an anchor of another label has to answer 0 rather than the count over the label it names.
     */
    @Test
    void aLabelOnTheSeededAnchorFiltersTheBoundVertex() {
      assertThat(countsOf("MATCH (n:Other) RETURN COUNT { (n:Q)-[:LINKS]->(:Q) } AS c")).containsExactly(0L);
      assertThat(countsOf("MATCH (n:Q {k: 1}) RETURN COUNT { (n:Q)-[:LINKS]->(:Q) } AS c")).containsExactly(1L);
      assertThat(countsOf("MATCH (n:Q {k: 1}) RETURN COUNT { (n:NoSuchLabel)-[:LINKS]->(:Q) } AS c")).containsExactly(0L);
    }

    // Regression: #5758
    /**
     * Two hops from a seeded anchor, walked forwards and backwards. Only the last hop of a seeded walk is counted
     * rather than expanded, so a two-hop chain is the shortest one that exercises the frontier in between.
     * <p>
     * The saving asserted here is only "no worse than the pipeline it replaced". Without a CSR provider the walk
     * expands its intermediate frontier by reading records, exactly as the pipeline would; what it saves there is the
     * materialization, not the reads. The read gap of the one-hop cases above reappears at two hops on the CSR arrays,
     * where the frontier costs no record read at all - which is what the {@code GraphAnalyticalView} section covers.
     */
    @Test
    void aTwoHopSeededChainIsCountedFromBothEnds() {
      final String forwards = "MATCH (h:Hub) RETURN COUNT { (h)-[:LINKS]->(:Leaf)-[:TAGS]->(:Sink) } AS c";
      final String backwards = "MATCH (s:Sink) RETURN COUNT { (:Hub)-[:LINKS]->(:Leaf)-[:TAGS]->(s) } AS c";
      final String ordinary = "MATCH (h:Hub) RETURN COUNT { MATCH (h)-[:LINKS]->(x:Leaf)-[:TAGS]->(:Sink) "
          + "WHERE x.k > 0 } AS c";

      assertThat(countsOf(forwards)).containsExactly(3L);
      assertThat(countsOf(backwards)).containsExactly(3L);
      assertThat(countsOf(ordinary)).containsExactly(3L);

      // A middle hop that matches nothing still collapses the whole chain.
      assertThat(countsOf("MATCH (h:Hub) RETURN COUNT { (h)-[:LINKS]->(:Q)-[:TAGS]->(:Sink) } AS c")).containsExactly(0L);

      final long ordinaryReads = recordsReadBy(ordinary);
      assertThat(ordinaryReads).as("the control has to actually materialize the rows").isGreaterThanOrEqualTo(FANOUT);
      assertThat(recordsReadBy(forwards)).as(forwards).isLessThanOrEqualTo(ordinaryReads);
    }

    // Regression: #5758
    /** A label on the far end still filters, and an absent one still matches nothing. */
    @Test
    void aLabelOnTheFarEndOfASeededChainStillFilters() {
      assertThat(countsOf("MATCH (h:Hub) RETURN COUNT { (h)-[:LINKS]->(:Leaf) } AS c")).containsExactly((long) FANOUT);
      assertThat(countsOf("MATCH (h:Hub) RETURN COUNT { (h)-[:LINKS]->(:Q) } AS c")).containsExactly(0L);
      assertThat(countsOf("MATCH (h:Hub) RETURN COUNT { (h)-[:LINKS]->(:NoSuchLabel) } AS c")).containsExactly(0L);
      assertThat(countsOf("MATCH (h:Hub) RETURN COUNT { (h)-[:NOSUCHTYPE]->(:Leaf) } AS c")).containsExactly(0L);
    }

    // Regression: #5758
    /** An undirected hop out of a seeded anchor counts both ways, as the ordinary pipeline does. */
    @Test
    void anUndirectedSeededHopCountsBothDirections() {
      assertThat(countsOf("MATCH (q:Q) RETURN COUNT { (q)-[:LINKS]-(:Q) } AS c ORDER BY c"))
          .containsExactly(1L, 1L, 2L);
    }

    // ===================================================================================================
    // 3. what stays on the ordinary pipeline, because the anchor set is not one the operator can seed
    // ===================================================================================================

    // Regression: #5758
    /**
     * The seeded name has to be at one end of the chain and at one position only. A body binding it at both ends is a
     * self-loop constraint the propagation does not enforce, and one binding it in the middle has two anchor sets.
     */
    @Test
    void aSeededNameThatIsNotASingleEndOfTheChainIsNotPushedDown() {
      // Both ends: only the self-loop paths match, and there are none.
      assertThat(countsOf("MATCH (q:Q) RETURN COUNT { (q)-[:LINKS]->(q) } AS c ORDER BY c"))
          .containsExactly(0L, 0L, 0L);
      // The middle of a two-hop chain.
      assertThat(countsOf("MATCH (q:Q) RETURN COUNT { (:Q)-[:LINKS]->(q)-[:LINKS]->(:Q) } AS c ORDER BY c"))
          .containsExactly(0L, 0L, 1L);
    }

    // Regression: #5758
    /** Two seeded names read by one body leave two anchors to start from, so the body keeps the ordinary pipeline. */
    @Test
    void aBodyReadingTwoSeededNamesIsNotPushedDown() {
      assertThat(countsOf("MATCH (a:Q {k: 1}), (b:Q {k: 2}) RETURN COUNT { (a)-[:LINKS]->(b) } AS c"))
          .containsExactly(1L);
      assertThat(countsOf("MATCH (a:Q {k: 1}), (b:Q {k: 3}) RETURN COUNT { (a)-[:LINKS]->(b) } AS c"))
          .containsExactly(0L);
    }

    // Regression: #5758
    /** A seeded name read only outside the pattern names no anchor position, so nothing is seeded from it. */
    @Test
    void aSeededNameReadOnlyOutsideThePatternIsNotPushedDown() {
      assertThat(collectOfLongs("MATCH (q:Q {k: 1}) RETURN COLLECT { MATCH (x:Q)-[:LINKS]->(y:Q) WHERE x.k = q.k "
          + "RETURN count(*) } AS c")).containsExactly(1L);
    }

    // Regression: #5758
    /**
     * A seeded push-down reads the value the <b>outer</b> row bound, so a body able to bind names for itself would
     * break it. None can reach it: the detectors are only asked about a body made of nothing but {@code MATCH} and
     * {@code RETURN}, which leaves out the two clauses that bind - {@code UNWIND} and {@code WITH}.
     * <p>
     * The {@code UNWIND} below is what makes this an assertion rather than a restatement: it multiplies the body's rows
     * by two, so a plan that answered from the chain alone would say 1 where the pipeline says 2.
     */
    @Test
    void aBodyThatCouldBindNamesOfItsOwnNeverReachesTheSeededPushDown() {
      assertThat(countsOf("MATCH (q:Q {k: 1}) RETURN COUNT { UNWIND [1, 2] AS z MATCH (q)-[:LINKS]->(x:Q) RETURN x } AS c"))
          .containsExactly(2L);
      assertThat(countsOf("MATCH (q:Q {k: 1}) RETURN COUNT { MATCH (q)-[:LINKS]->(x:Q) WITH x AS y RETURN y } AS c"))
          .containsExactly(1L);
    }

    // Regression: #5758
    /** A bound value that is not a vertex matches no node pattern, whichever plan answers it. */
    @Test
    void aSeededNameBoundToANonVertexMatchesNothing() {
      // bound through a property, a kind known only at run time: an UNWIND over literals is refused when the statement is parsed (#14193)
      assertThat(countsOf("MATCH (q:Q) WHERE q.k < 3 WITH q.k AS p RETURN COUNT { (p)-[:LINKS]->(:Q) } AS c"))
          .containsExactly(0L, 0L);
    }

    // Regression: #5758
    /**
     * The guard #5674 put there in the first place, restated for the shape that still needs it: an uncorrelated body
     * under a correlated query is answered by the global count, a correlated one never is.
     */
    @Test
    void anUncorrelatedBodyIsStillAnsweredByTheGlobalCount() {
      assertThat(countsOf("MATCH (q:Q) RETURN COUNT { (:Q)-[:LINKS]->(:Q) } AS c"))
          .containsExactly(2L, 2L, 2L);
      assertThat(collectOfLongs("MATCH (q:Q) RETURN COLLECT { MATCH (a:Q)-[:LINKS]->(b:Q) RETURN count(*) } AS c"))
          .containsExactly(2L, 2L, 2L);
    }

    // Regression: #5758
    /** The type-count push-down is not seedable, and a body correlated through it still answers per anchor. */
    @Test
    void aSeededSingleNodeBodyIsNotAnsweredByTheTypeCounter() {
      assertThat(collectOfLongs("MATCH (q:Q {k: 1}) RETURN COLLECT { MATCH (q:Q) RETURN count(q) } AS c"))
          .containsExactly(1L);
      assertThat(countsOf("MATCH (q:Q {k: 1}) RETURN COUNT { MATCH (q:Q) } AS c")).containsExactly(1L);
      assertThat(countsOf("MATCH (n:Other) RETURN COUNT { MATCH (n:Q) } AS c")).containsExactly(0L);
    }

    // ===================================================================================================
    // 4. the same answers off the CSR arrays, which is the branch the fast path is for
    // ===================================================================================================

    // Regression: #5758
    /**
     * {@code CSRCountStep} picks {@code execute} over {@code executeOLTP} on whether a provider covers the edge types,
     * and a plain unit-test database has none - so every case above runs the OLTP walk and the seeded CSR walk would go
     * untested. A {@link GraphAnalyticalView} over the fixture supplies one, and the answers have to be the same ones.
     */
    @Test
    void theSeededChainAnswersTheSameOffTheCsrArrays() {
      final GraphAnalyticalView view = GraphAnalyticalView.builder(database)
          .withName("issue5758-view")
          .withVertexTypes("Hub", "Leaf", "Sink", "Src", "Q", "Other")
          .withEdgeTypes("LINKS", "PTS", "TAGS")
          .build();
      try {
        // The condition CSRCountStep itself branches on: without this the assertions below would re-test the OLTP walk.
        assertThat(GraphTraversalProviderRegistry.findProvider(database, "LINKS"))
            .as("the view has to be the provider the count step finds").isNotNull();
        assertThat(GraphTraversalProviderRegistry.findProvider(database, "PTS")).isNotNull();

        assertThat(countsOf("MATCH (h:Hub) RETURN COUNT { (h)-[:LINKS]->(:Leaf) } AS c")).containsExactly((long) FANOUT);
        // No label on the far end: the hop is counted by degree rather than filtered neighbour by neighbour.
        assertThat(countsOf("MATCH (h:Hub) RETURN COUNT { (h)-[:LINKS]->() } AS c")).containsExactly((long) FANOUT);
        assertThat(countsOf("MATCH (h:Hub) RETURN COUNT { (h)-[:LINKS]->(:Q) } AS c")).containsExactly(0L);
        assertThat(countsOf("MATCH (s:Sink) RETURN COUNT { (:Src)-[:PTS]->(s) } AS c")).containsExactly((long) FANOUT);

        assertThat(countsOf("MATCH (q:Q) RETURN COUNT { (q)-[:LINKS]->(:Q) } AS c ORDER BY c"))
            .containsExactly(0L, 1L, 1L);
        assertThat(countsOf("MATCH (q:Q) RETURN COUNT { (q)-[:LINKS]->(:Q)-[:LINKS]->(:Q) } AS c ORDER BY c"))
            .containsExactly(0L, 0L, 1L);
        assertThat(countsOf("MATCH (q:Q) RETURN COUNT { (:Q)-[:LINKS]->(q) } AS c ORDER BY c"))
            .containsExactly(0L, 1L, 1L);
        assertThat(countsOf("MATCH (q:Q) RETURN COUNT { (q)-[:LINKS]-(:Q) } AS c ORDER BY c"))
            .containsExactly(1L, 1L, 2L);

        assertThat(countsOf("MATCH (n:Other) RETURN COUNT { (n:Q)-[:LINKS]->(:Q) } AS c")).containsExactly(0L);
        assertThat(collectOfLongs("MATCH (h:Hub) RETURN COLLECT { MATCH (h)-[:LINKS]->(x:Leaf) RETURN count(*) } AS c"))
            .containsExactly((long) FANOUT);

        // Two hops, which is where the seeded walk expands a frontier rather than counting a degree.
        assertThat(countsOf("MATCH (h:Hub) RETURN COUNT { (h)-[:LINKS]->(:Leaf)-[:TAGS]->(:Sink) } AS c"))
            .containsExactly(3L);
        assertThat(countsOf("MATCH (s:Sink) RETURN COUNT { (:Hub)-[:LINKS]->(:Leaf)-[:TAGS]->(s) } AS c"))
            .containsExactly(3L);
        assertThat(countsOf("MATCH (h:Hub) RETURN COUNT { (h)-[:LINKS]->(:Q)-[:TAGS]->(:Sink) } AS c"))
            .containsExactly(0L);
      } finally {
        view.drop();
      }
    }

    // ===================================================================================================
    // helpers
    // ===================================================================================================

    /** The {@code c} column of every row, as longs. */
    private List<Long> countsOf(final String query) {
      final List<Long> values = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          values.add(((Number) rs.next().getProperty("c")).longValue());
      }
      return values;
    }

    /** Every element of every {@code c} list, as longs. */
    private List<Long> collectOfLongs(final String query) {
      final List<Long> values = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          for (final Object value : (List<Object>) row.getProperty("c"))
            values.add(((Number) value).longValue());
        }
      }
      return values;
    }

    /** The records the query materialized: the anchor's adjacency alone when a seeded push-down answered it. */
    private long recordsReadBy(final String query) {
      final long before = readRecords();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          rs.next().getPropertyNames();
      }
      return readRecords() - before;
    }

    private long readRecords() {
      return ((Number) database.getStats().get("readRecord")).longValue();
    }
  }

  /**
   * Regression tests for issue #5686: an uncorrelated {@code COUNT { }} / {@code COLLECT { }} body, or a scoped
   * {@code CALL (v) { }} body, written inside a correlated outer query lost the two count push-downs and paid a full
   * count once per outer row.
   * <p>
   * The guard that cost it was introduced by #5674 and is necessary: both push-downs answer from the schema and the CSR
   * arrays and never look at the incoming rows, so a body counting {@code MATCH (n)-[:KNOWS]->(m)} with {@code n}
   * already bound would be answered with the count over every {@code n} in the graph. What was too coarse is the
   * question it asked - whether the seed row <b>carries</b> a variable, rather than whether the body <b>reads</b> one.
   * <p>
   * The cost is measured rather than timed: a push-down answers a count from the cached type counter or the CSR arrays
   * and reads no record at all, so {@code readRecord} in the database statistics separates the two plans exactly.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class UncorrelatedSubqueryCountPushDown extends TestHelper {
    private static final int BIG = 300;

    /** One body per push-down: the O(1) {@code Type.count()} one, and the CSR chain one at one hop and at two. */
    private static final List<String> PUSHED_DOWN_BODIES = List.of(
        "MATCH (m:Big) RETURN count(m)",
        "MATCH (a:Q)-[:LINKS]->(b:Q) RETURN count(*)",
        "MATCH (a:Q)-[:LINKS]->(b:Q)-[:LINKS]->(c:Q) RETURN count(*)");

    @Override
    protected void beginTest() {
      database.command("opencypher", "CREATE (:P {name: 'a'}), (:P {name: 'b'})");
      database.command("opencypher", "UNWIND range(1, " + BIG + ") AS i CREATE (:Big {k: i})");
      // A chain the CSR count push-down can propagate through, and the fixture the correlation guard needs.
      database.command("opencypher", "CREATE (q1:Q {k: 1})-[:LINKS]->(q2:Q {k: 2})-[:LINKS]->(q3:Q {k: 3})");
    }

    // ===================================================================================================
    // 1. the gap this closes: an uncorrelated body keeps the push-down under a correlated outer query
    // ===================================================================================================

    // Regression: #5686
    /**
     * The issue's case. The body names only {@code m}; the outer row carries only {@code n}. Answering it from the
     * cached type counter is the same answer, and it is what the identical body gets when written with no outer row.
     */
    @Test
    void anUncorrelatedBodyKeepsTheTypeCountPushDownUnderACorrelatedQuery() {
      final long uncorrelated = recordsReadBy("RETURN COLLECT { MATCH (m:Big) RETURN count(m) } AS c");
      assertThat(uncorrelated).as("the same body with no outer row is answered by the push-down").isZero();

      assertThat(collectOfLongs("MATCH (n:P) RETURN COLLECT { MATCH (m:Big) RETURN count(m) } AS c"))
          .containsExactly((long) BIG, (long) BIG);
      // Two P rows are read by the outer MATCH; not one of the 300 Big vertices is.
      assertThat(recordsReadBy("MATCH (n:P) RETURN COLLECT { MATCH (m:Big) RETURN count(m) } AS c"))
          .isLessThan(BIG);
    }

    // Regression: #5686
    /** The same gap through the other door: a {@code CALL (n) { }} imports {@code n} and the body never reads it. */
    @Test
    void aScopedCallBodyThatImportsAVariableItNeverReadsKeepsThePushDown() {
      final String query = "MATCH (n:P) CALL (n) { MATCH (m:Big) RETURN count(m) AS c } RETURN n.name AS name, c";

      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          assertThat(((Number) rs.next().getProperty("c")).longValue()).isEqualTo(BIG);
      }
      assertThat(recordsReadBy(query)).isLessThan(BIG);
    }

    // Regression: #5686
    /** The case that never lost it - a {@code CALL { }} importing nothing - kept as the control it is. */
    @Test
    void aCallBodyImportingNothingStillKeepsThePushDown() {
      assertThat(recordsReadBy("MATCH (n:P) CALL { MATCH (m:Big) RETURN count(m) AS c } RETURN n.name AS name, c"))
          .isLessThan(BIG);
    }

    // ===================================================================================================
    // 2. the guard that must not regress: a correlated body is never answered by the global count
    // ===================================================================================================

    // Regression: #5686
    /**
     * The test #5674 left behind, restated here because this change is the one that could break it: {@code q} is bound
     * to one vertex, so the body's count is that vertex's outgoing edges, not the graph's.
     */
    @Test
    void aCorrelatedBodyIsStillNotAnsweredByTheGlobalCount() {
      assertThat(collectOfLongs("MATCH (q:Q {k: 1}) RETURN COLLECT { MATCH (q)-[:LINKS]->(x:Q) RETURN count(*) } AS c"))
          .containsExactly(1L);
      assertThat(collectOfLongs("RETURN COLLECT { MATCH (a:Q)-[:LINKS]->(b:Q) RETURN count(*) } AS c"))
          .containsExactly(2L);
    }

    // Regression: #5686
    /** A body counting its own type, correlated only through a node the outer row already bound. */
    @Test
    void aBodyWhoseCountedVariableIsTheSeededOneIsStillCorrelated() {
      assertThat(collectOfLongs("MATCH (q:Q {k: 1}) RETURN COLLECT { MATCH (q:Q) RETURN count(q) } AS c"))
          .containsExactly(1L);
    }

    // Regression: #5686
    /** And one correlated through a scoped CALL rather than through an expression body. */
    @Test
    void aScopedCallBodyThatReadsTheImportedVariableIsStillCorrelated() {
      try (final ResultSet rs = database.query("opencypher",
          "MATCH (q:Q {k: 1}) CALL (q) { MATCH (q)-[:LINKS]->(x:Q) RETURN count(*) AS c } RETURN c")) {
        assertThat(((Number) rs.next().getProperty("c")).longValue()).isEqualTo(1L);
        assertThat(rs.hasNext()).isFalse();
      }
    }

    // ===================================================================================================
    // 3. the collector the gate is built on
    // ===================================================================================================

    // Regression: #5686
    /** Every variable a pattern binds is a reference: written under an outer name, it <i>is</i> the outer one. */
    @Test
    void everyVariableAPatternBindsIsCollected() {
      assertThat(namesOf("MATCH p = (a:Q)-[r:LINKS]->(b:Q) RETURN count(a)"))
          .containsExactlyInAnyOrder("p", "a", "r", "b");
    }

    // Regression: #5686
    /**
     * A name read only through a property, only in a predicate, only in the projection, or only inside a body nested
     * one level further down is still read. Each is written where the engine writes it - as the body of an expression
     * under an outer {@code MATCH (n:P)} - because that is the only position where an outer name is in scope.
     */
    @Test
    void aNameReadOutsideThePatternIsCollected() {
      assertThat(namesOfBody("MATCH (m:Big) WHERE m.k = n.k RETURN count(m)")).contains("n");
      assertThat(namesOfBody("MATCH (m:Big) RETURN n.name")).contains("n");
      assertThat(namesOfBody("MATCH (m:Big) RETURN COUNT { MATCH (x:Big) WHERE x.k = n.k }")).contains("n");
      assertThat(namesOfBody("MATCH (m:Big) WHERE EXISTS { MATCH (n)-[:LINKS]->(:Q) } RETURN count(m)")).contains("n");
    }

    // Regression: #5686
    /** A body naming nothing the seed carries is not correlated, whichever way the two sets are disjoint. */
    @Test
    void aDisjointBodyDoesNotReferenceTheSeededNames() {
      final CypherReferencedVariables referenced = referencedBy("MATCH (m:Big) RETURN count(m)");
      assertThat(referenced.isComplete()).isTrue();
      assertThat(referenced.referencesAny(Set.of("n"))).isFalse();
      assertThat(referenced.referencesAny(Set.of("m"))).isTrue();
      assertThat(referenced.referencesAny(Set.of())).isFalse();
    }

    // Regression: #5686
    /**
     * Anything outside the modelled shape answers "referenced", so the caller loses the optimization rather than the
     * correctness. Each of these is a clause or a projection the walk either does not reach or cannot read a name out
     * of, and none of them can appear in a statement the push-downs accept.
     */
    @Test
    void anUnmodelledShapeIsIncompleteAndReferencesEverything() {
      for (final String query : List.of(
          "MATCH (m:Big) RETURN *",
          "MATCH (m:Big) WITH * RETURN count(m)",
          "MATCH (m:Big) SET m.k = 1 RETURN count(m)",
          "MATCH (m:Big) DELETE m",
          "MATCH (m:Big) REMOVE m.k RETURN count(m)",
          "CREATE (m:Big) RETURN count(m)",
          "MERGE (m:Big {k: 1}) RETURN count(m)",
          "MATCH (m:Big) FOREACH (i IN [1] | SET m.k = i) RETURN count(m)",
          "MATCH (m:Big) CALL { MATCH (x:Big) RETURN count(x) AS c } RETURN c",
          "MATCH (m:Big) CALL db.ping() YIELD success RETURN success")) {
        final CypherReferencedVariables referenced = referencedBy(query);
        assertThat(referenced.isComplete()).as(query).isFalse();
        assertThat(referenced.referencesAny(Set.of("anything"))).as(query).isTrue();
      }
    }

    // Regression: #5686
    /**
     * The one omission this design cannot make loud on its own. An expression or predicate type added to the AST and
     * not classified in {@link CypherReferencedVariables} makes every statement containing it incomplete - which loses
     * the push-down silently and everywhere, breaking nothing that would fail. So the package is walked and every
     * concrete type in it is required to be classified.
     */
    @Test
    void everyExpressionTypeInTheAstIsClassifiedByTheCollector() {
      final List<Class<?>> unclassified = new ArrayList<>();
      for (final Class<?> type : astExpressionTypes())
        if (!CypherReferencedVariables.classifies(type))
          unclassified.add(type);

      assertThat(unclassified)
          .as("classify these in CypherReferencedVariables: a name-carrying arm of Collector.visit, or one of the "
              + "NAMELESS sets when the walk already reaches everything inside them")
          .isEmpty();
    }

    // Regression: #5686
    /**
     * The second, subtler way to be wrong, and the only one that puts a <b>wrong count</b> back on the table.
     * <p>
     * Classifying a type as nameless says two things at once: it carries no name of its own, <i>and</i> the walk
     * reaches everything inside it. The first is visible at the declaration; the second lives in a different file, in
     * {@code CypherExpressionWalker}'s switch. A composite added to a NAMELESS set with no arm on that switch is read
     * as a leaf: the walk never descends, an outer name inside it is never collected, {@code isComplete()} stays
     * {@code true}, and the push-down is applied to a body that is correlated after all. The classification guard
     * above cannot see it - the type <i>is</i> classified.
     * <p>
     * So each composite is built here around a planted variable and walked. A type in a NAMELESS set with no walker
     * arm fails as loudly as an unclassified one, and a composite added with no fixture fails for want of one.
     */
    @Test
    void everyNamelessCompositeIsOneTheWalkerDescendsInto() {
      final Map<Class<?>, Object> fixtures = plantedFixtures();

      final List<Class<?>> missingFixture = new ArrayList<>();
      final List<Class<?>> notDescendedInto = new ArrayList<>();
      for (final Class<?> type : astExpressionTypes()) {
        if (!CypherReferencedVariables.classifies(type) || !nestsAnExpression(type, new HashSet<>()))
          continue;

        final Object fixture = fixtures.get(type);
        if (fixture == null) {
          missingFixture.add(type);
          continue;
        }
        if (!collectPlanted(fixture))
          notDescendedInto.add(type);
      }

      assertThat(missingFixture)
          .as("these nest an expression and are classified, so build one here around planted() and walk it")
          .isEmpty();
      assertThat(notDescendedInto)
          .as("the walk did not reach inside these: add an arm for each to CypherExpressionWalker, or they will hide "
              + "an outer name and the push-down will answer a correlated body")
          .isEmpty();
    }

    // Regression: #5686
    /**
     * The tie the issue asks to be asserted rather than assumed. The collector claims completeness for a shape wider
     * than the one the push-downs accept - {@code isMatchReturnOnlyStatement()} plus a {@code RETURN} of exactly one
     * count item - and nothing in the code says the second is inside the first. Every body the push-downs answer is
     * asserted here to be both: made of nothing but {@code MATCH} and {@code RETURN}, and modelled.
     */
    @Test
    void everyBodyThePushDownsAnswerIsOneTheCollectorModels() {
      for (final String body : PUSHED_DOWN_BODIES) {
        final CypherStatement statement = parse(body);
        for (final ClauseEntry entry : statement.getClausesInOrder())
          assertThat(entry.getType()).as(body)
              .isIn(ClauseEntry.ClauseType.MATCH, ClauseEntry.ClauseType.RETURN);
        assertThat(referencedBy(body).isComplete()).as(body).isTrue();
      }
    }

    // Regression: #5686
    /**
     * And what that buys, measured: a body reading nothing the seed carries costs, per outer row, no more than the
     * identical body costs written with no outer row at all. Before this change the seed row alone took the push-down
     * away, and the body paid a full count once per outer row - 300 records read per row for the first of these.
     * <p>
     * The first outer row pays exactly that cost; a later one may pay less, because a statement that cannot write runs the
     * body again on the step chain it built for the first row, whose scan of the label already holds its records (issue
     * #12136).
     */
    @Test
    void anUncorrelatedBodyCostsPerRowWhatItCostsWithNoOuterRow() {
      final long outerAlone = recordsReadBy("MATCH (n:P) RETURN n.name AS c");
      final long outerRows = 2;

      for (final String body : PUSHED_DOWN_BODIES) {
        final long alone = recordsReadBy("RETURN COLLECT { " + body + " } AS c");
        final String correlated = "MATCH (n:P) RETURN COLLECT { " + body + " } AS c";
        assertThat(recordsReadBy(correlated)).as(correlated)
            .isBetween(outerAlone + alone, outerAlone + outerRows * alone);
      }
    }

    // ===================================================================================================
    // helpers
    // ===================================================================================================

    private static CypherStatement parse(final String query) {
      return new Cypher25AntlrParser().parse(query);
    }

    private static final String PLANTED = "plantedOuterVariable";

    private static Expression planted() {
      return new VariableExpression(PLANTED);
    }

    private static Expression literal() {
      return new LiteralExpression(1L, "1");
    }

    /** A pattern whose only node binds the planted name, for the composites that hold a pattern rather than a child. */
    private static PathPattern plantedPattern() {
      return new PathPattern(new NodePattern(PLANTED, List.of(), Map.of()));
    }

    /**
     * One instance per composite type, each carrying {@link #planted()} somewhere the walk is supposed to reach.
     * Where the type accepts several children, the planted one is put in the first, so a partial arm that walks only
     * some of them still fails.
     */
    private static Map<Class<?>, Object> plantedFixtures() {
      final Map<Class<?>, Object> fixtures = new HashMap<>();

      fixtures.put(AllReduceExpression.class,
          new AllReduceExpression("acc", planted(), "i", literal(), literal(), literal(), "all"));
      fixtures.put(ArithmeticExpression.class,
          new ArithmeticExpression(planted(), ArithmeticExpression.Operator.ADD, literal()));
      fixtures.put(BooleanWrapperExpression.class, new BooleanWrapperExpression(new BooleanCoercionExpression(planted())));
      fixtures.put(CaseExpression.class,
          new CaseExpression(planted(), List.of(new CaseAlternative(literal(), literal())), literal()));
      fixtures.put(ChainedPropertyAccessExpression.class, new ChainedPropertyAccessExpression(planted(), "v"));
      fixtures.put(ComparisonExpressionWrapper.class,
          new ComparisonExpressionWrapper(planted(), ComparisonExpression.Operator.EQUALS, literal()));
      fixtures.put(FunctionCallExpression.class, new FunctionCallExpression("abs", List.of(planted()), false));
      fixtures.put(ListComprehensionExpression.class,
          new ListComprehensionExpression("x", planted(), null, null, "[x IN p]"));
      fixtures.put(ListExpression.class, new ListExpression(List.of(planted()), "[p]"));
      fixtures.put(ListIndexExpression.class, new ListIndexExpression(planted(), literal()));
      fixtures.put(ListPredicateExpression.class,
          new ListPredicateExpression(ListPredicateExpression.PredicateType.ALL, "x", planted(), null, "all(x IN p)"));
      fixtures.put(ListSliceExpression.class, new ListSliceExpression(planted(), null, null));
      fixtures.put(MapExpression.class, new MapExpression(Map.of("k", planted()), "{k: p}"));
      // Both name-carrying and composite: the collector reads its base variable, and the walk still has to reach the
      // expressions of its elements. The base is deliberately some other name, so only the descent can find the plant.
      fixtures.put(MapProjectionExpression.class, new MapProjectionExpression("base",
          List.of(new MapProjectionExpression.ProjectionElement("k", planted())), "base{k: p}"));
      fixtures.put(PatternComprehensionExpression.class,
          new PatternComprehensionExpression(null, plantedPattern(), null, literal(), "[(p) | 1]"));
      fixtures.put(ReduceExpression.class,
          new ReduceExpression("acc", planted(), "i", literal(), literal(), "reduce"));
      fixtures.put(ShortestPathExpression.class, new ShortestPathExpression(plantedPattern(), false, "shortestPath"));
      fixtures.put(TernaryLogicalExpression.class,
          new TernaryLogicalExpression(TernaryLogicalExpression.Operator.AND, planted(), literal()));

      fixtures.put(BooleanCoercionExpression.class, new BooleanCoercionExpression(planted()));
      fixtures.put(ComparisonExpression.class,
          new ComparisonExpression(planted(), ComparisonExpression.Operator.EQUALS, literal()));
      fixtures.put(InExpression.class, new InExpression(planted(), List.of(literal())));
      fixtures.put(IsNullExpression.class, new IsNullExpression(planted(), false));
      fixtures.put(IsTypedExpression.class, new IsTypedExpression(planted(), new CypherTypeName("STRING", null, false, false), false));
      fixtures.put(IsNormalizedExpression.class, new IsNormalizedExpression(planted(), Normalizer.Form.NFC, false));
      fixtures.put(LabelCheckExpression.class, new LabelCheckExpression(planted(), "L", "p:L"));
      fixtures.put(LogicalExpression.class, new LogicalExpression(LogicalExpression.Operator.AND,
          new BooleanCoercionExpression(planted()), new BooleanCoercionExpression(literal())));
      fixtures.put(PatternPredicateExpression.class, new PatternPredicateExpression(plantedPattern(), false));
      fixtures.put(RegexExpression.class, new RegexExpression(planted(), literal()));
      fixtures.put(StringMatchExpression.class,
          new StringMatchExpression(planted(), literal(), StringMatchExpression.MatchType.CONTAINS));

      return fixtures;
    }

    /** Walks one fixture the way the collector does, and reports whether the planted name was reached. */
    private static boolean collectPlanted(final Object fixture) {
      final Set<String> found = new HashSet<>();
      final CypherExpressionWalker.Visitor visitor = new CypherExpressionWalker.Visitor() {
        @Override
        public void visit(final Expression expression) {
          if (expression instanceof VariableExpression variable)
            found.add(variable.getVariableName());
        }

        @Override
        public void visitPattern(final PathPattern pattern) {
          for (final NodePattern node : pattern.getNodes())
            found.add(node.getVariable());
        }
      };

      if (fixture instanceof Expression expression)
        CypherExpressionWalker.walk(expression, visitor);
      else
        CypherExpressionWalker.walk((BooleanExpression) fixture, visitor);

      return found.contains(PLANTED);
    }

    /**
     * Whether {@code type} holds an expression, a predicate or a pattern anywhere in its fields - directly, inside a
     * collection, or through a helper of the AST such as {@code CaseAlternative}. A type that holds none is a leaf and
     * needs no arm on the walker.
     * <p>
     * It reads declared types, so an expression stashed in a raw {@code Object} field is invisible to it and the type
     * would be taken for a leaf. That is the one blind spot in this guard. The single place the AST does that today -
     * inline pattern properties, held as {@code Map<String, Object>} - the collector refuses to reason about at all
     * ({@code getPropertiesParameterName} and the explicit incompleteness in {@code visitPattern}), so nothing
     * currently relies on the gap being closed.
     */
    private static boolean nestsAnExpression(final Class<?> type, final Set<Class<?>> visited) {
      if (!visited.add(type))
        return false;

      for (final Field field : type.getDeclaredFields())
        if (!Modifier.isStatic(field.getModifiers()) && holdsAnExpression(field.getGenericType(), visited))
          return true;
      return false;
    }

    private static boolean holdsAnExpression(final Type type, final Set<Class<?>> visited) {
      if (type instanceof ParameterizedType parameterized) {
        for (final Type argument : parameterized.getActualTypeArguments())
          if (holdsAnExpression(argument, visited))
            return true;
        return false;
      }

      if (!(type instanceof Class<?> raw))
        return false;
      if (Expression.class.isAssignableFrom(raw) || BooleanExpression.class.isAssignableFrom(raw)
          || PathPattern.class.isAssignableFrom(raw))
        return true;

      // A helper of the AST - CaseAlternative, say - carrying expressions of its own.
      return raw.getPackageName().equals(Expression.class.getPackageName()) && nestsAnExpression(raw, visited);
    }

    /**
     * Every concrete {@link Expression} or {@link BooleanExpression} the AST package declares, read off the compiled
     * classes rather than off a list that would go stale exactly when it matters.
     * <p>
     * Scoped to that one package, which is where all of them live today. A subtype introduced elsewhere would escape
     * both this and the classification guard, so it would have to be added here by hand.
     */
    private static List<Class<?>> astExpressionTypes() {
      final String packageName = Expression.class.getPackageName();
      // Located from the interface's own class file rather than from the package name: a test class sharing the
      // package would otherwise resolve the directory to target/test-classes, which holds none of these.
      final URL anchor = Expression.class.getResource("Expression.class");
      assertThat(anchor).as("the AST package has to be readable to be walked").isNotNull();
      assertThat(anchor.getProtocol()).as("this walk reads compiled classes from a directory").isEqualTo("file");

      final List<Class<?>> types = new ArrayList<>();
      try (final Stream<Path> files = Files.list(Path.of(anchor.toURI()).getParent())) {
        for (final Path file : files.toList()) {
          final String fileName = file.getFileName().toString();
          if (!fileName.endsWith(".class"))
            continue;

          final Class<?> type = Class.forName(packageName + "." + fileName.substring(0, fileName.length() - 6));
          if (type.isInterface() || Modifier.isAbstract(type.getModifiers()))
            continue;
          if (Expression.class.isAssignableFrom(type) || BooleanExpression.class.isAssignableFrom(type))
            types.add(type);
        }
      } catch (final IOException | URISyntaxException | ClassNotFoundException e) {
        // Not a condition to assert on: the package could not be read at all, so no guard ran.
        throw new IllegalStateException("the AST package could not be walked, so nothing was guarded", e);
      }

      assertThat(types).as("the walk found no expression type, so it is not walking what it thinks").isNotEmpty();
      return types;
    }

    private static CypherReferencedVariables referencedBy(final String query) {
      return CypherReferencedVariables.of(parse(query));
    }

    private static Set<String> namesOf(final String query) {
      final CypherReferencedVariables referenced = referencedBy(query);
      assertThat(referenced.isComplete()).as(query).isTrue();
      return referenced.getNames();
    }

    /**
     * The names of {@code body} as the engine sees it: parsed as the body of an expression under an outer
     * {@code MATCH (n:P)}, which is what puts {@code n} in scope, and read back off the parsed subquery.
     */
    private static Set<String> namesOfBody(final String body) {
      final CypherStatement outer = parse("MATCH (n:P) RETURN COLLECT { " + body + " } AS c");
      final Expression projected = outer.getReturnClause().getReturnItems().get(0).getExpression();
      final CypherStatement parsedBody = ((CollectExpression) projected).getParsedSubquery();
      assertThat(parsedBody).as(body).isNotNull();

      final CypherReferencedVariables referenced = CypherReferencedVariables.of(parsedBody);
      assertThat(referenced.isComplete()).as(body).isTrue();
      return referenced.getNames();
    }

    /** The records the query materialized: zero when a count was answered from the counter or the CSR arrays. */
    private long recordsReadBy(final String query) {
      final long before = readRecords();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          rs.next();
      }
      return readRecords() - before;
    }

    private long readRecords() {
      return ((Number) database.getStats().get("readRecord")).longValue();
    }

    private List<Long> collectOfLongs(final String query) {
      final List<Long> values = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          for (final Object value : (List<Object>) row.getProperty("c"))
            values.add(((Number) value).longValue());
        }
      }
      return values;
    }
  }

  /**
   * Regression tests for #11584: a grouped one-hop count whose relationship carries an inline predicate,
   * {@code MATCH (a)-[r:R WHERE r.w = 1]->(b) RETURN a.k, count(b)}, was answered by the per-node count shortcut, which
   * counts every edge of the anchor and drops the predicate. Each answer is checked against the same question written
   * with a MATCH-level WHERE, which the shortcut does not claim.
   */
  @Nested
  class GroupedCountInlineRelWhere extends TestHelper {

    @Override
    protected void beginTest() {
      database.transaction(() -> database.command("opencypher",
          "CREATE (a:A {k: 1}), (b1:B {k: 2}), (b2:B {k: 3}), (c:A {k: 4}), (b3:B {k: 5}), "
              + "(a)-[:R {w: 1}]->(b1), (a)-[:R {w: 2}]->(b2), (c)-[:R {w: 1}]->(b3), (b1)-[:R {w: 1}]->(a)"));
    }

    private Map<Long, Long> grouped(final String query) {
      final Map<Long, Long> out = new TreeMap<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext()) {
          final Result r = rs.next();
          out.put(((Number) r.getProperty("k")).longValue(), ((Number) r.getProperty("n")).longValue());
        }
      }
      return out;
    }

    // Regression: #11584
    @Test
    void countOfTheCountedNode() {
      final Map<Long, Long> expected = grouped("MATCH (a:A)-[r:R]->(b) WHERE r.w = 1 RETURN a.k AS k, count(b) AS n");
      assertThat(expected).isEqualTo(Map.of(1L, 1L, 4L, 1L));
      assertThat(grouped("MATCH (a:A)-[r:R WHERE r.w = 1]->(b) RETURN a.k AS k, count(b) AS n")).isEqualTo(expected);
    }

    // Regression: #11584
    @Test
    void countStar() {
      assertThat(grouped("MATCH (a:A)-[r:R WHERE r.w = 1]->(b) RETURN a.k AS k, count(*) AS n"))
          .isEqualTo(Map.of(1L, 1L, 4L, 1L));
    }

    // Regression: #11584
    @Test
    void countFromTheTargetSideAndBothDirections() {
      assertThat(grouped("MATCH (b)<-[r:R WHERE r.w = 2]-(a:A) RETURN a.k AS k, count(b) AS n")).isEqualTo(Map.of(1L, 1L));
      assertThat(grouped("MATCH (a:A)-[r:R WHERE r.w = 1]-(b) RETURN a.k AS k, count(b) AS n")).isEqualTo(Map.of(1L, 2L, 4L, 1L));
    }

    // Regression: #11584
    @Test
    void predicateThatMatchesNothing() {
      assertThat(grouped("MATCH (a:A)-[r:R WHERE r.w = 99]->(b) RETURN a.k AS k, count(b) AS n")).isEmpty();
    }
  }

  /**
   * Regression tests for #12705: the COUNT EDGES RETURN shortcut keyed its groups by the raw value, so a list stored as a
   * primitive array and the same number held as INTEGER and DOUBLE answered the same key on several rows. GROUP BY and
   * Neo4j answer one row per key.
   */
  @Nested
  class CountEdgesReturnGroupKey extends TestHelper {

    @Override
    protected void beginTest() {
      database.getSchema().createVertexType("Grp");
      database.getSchema().createVertexType("Tgt");
      database.getSchema().createEdgeType("R");
      database.transaction(() -> {
        database.command("opencypher", "UNWIND $rows AS row CREATE (:Grp {id: row.id, l: row.l, k: row.k})",
            Map.of("rows", List.of(Map.of("id", 1, "l", List.of(3), "k", 1), Map.of("id", 2, "l", List.of(3), "k", 1))));
        database.command("opencypher", "CREATE (:Grp {id: 3, l: [3], k: 1}), (:Grp {id: 4, l: [3], k: 1.0})");
        database.newVertex("Grp").set("id", 5).set("l", new long[] { 3L }).set("k", 1).save();
        database.command("opencypher", "CREATE (:Tgt {id: 10})");
        database.command("opencypher", "MATCH (c:Grp), (a:Tgt) CREATE (c)-[:R]->(a)");
      });
    }

    private List<Result> run(final String query) {
      try (final ResultSet plan = database.query("opencypher", "EXPLAIN " + query)) {
        assertThat(plan.getExecutionPlan().get().prettyPrint(0, 2)).contains("COUNT EDGES RETURN");
      }
      final List<Result> rows = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          rows.add(rs.next());
      }
      return rows;
    }

    // Regression: #12705
    @Test
    void listKeyStoredAsArrayAndAsListIsOneGroup() {
      final List<Result> rows = run("MATCH (n:Grp)-[r]-(m:Tgt) RETURN n.l AS g, count(*) AS c");
      assertThat(rows).hasSize(1);
      assertThat(((Number) rows.getFirst().getProperty("c")).longValue()).isEqualTo(5L);
    }

    // Regression: #12705
    @Test
    void integerAndDoubleKeyIsOneGroupReportingTheFirstSeenKey() {
      final List<Result> rows = run("MATCH (n:Grp)-[r]-(m:Tgt) RETURN n.k AS g, count(*) AS c");
      assertThat(rows).hasSize(1);
      assertThat(((Number) rows.getFirst().getProperty("c")).longValue()).isEqualTo(5L);
      assertThat((Object) rows.getFirst().getProperty("g")).isEqualTo(1);
    }

    // Regression: #12705
    @Test
    void missingKeyIsOneNullGroup() {
      final List<Result> rows = run("MATCH (n:Grp)-[r]-(m:Tgt) RETURN n.missing AS g, count(*) AS c");
      assertThat(rows).hasSize(1);
      assertThat((Object) rows.getFirst().getProperty("g")).isNull();
      assertThat(((Number) rows.getFirst().getProperty("c")).longValue()).isEqualTo(5L);
    }

    // Regression: #12705
    @Test
    void twoKeysAreOneGroup() {
      final List<Result> rows = run("MATCH (n:Grp)-[r]-(m:Tgt) RETURN n.l AS g, n.k AS g2, count(*) AS c");
      assertThat(rows).hasSize(1);
      assertThat(((Number) rows.getFirst().getProperty("c")).longValue()).isEqualTo(5L);
    }
  }

  /**
   * Regression tests for #14150: the grouped one-hop count shortcut ({@code MATCH (a)-[:T]->(b) RETURN a.k, count(*)}) replaced
   * the whole step chain, so a SET, REMOVE, CREATE, MERGE, FOREACH or CALL between the MATCH and the RETURN was never run, and a
   * CALL that changed the number of rows did not change the count. The answers are those of Neo4j 5.26.
   *
   * @author lvca (l.garulli@arcadedata.com)
   */
  @Nested
  class GroupedCountKeepsClauses extends TestHelper {

    @Override
    protected void beginTest() {
      database.getSchema().createVertexType("P");
      database.getSchema().createVertexType("Z");
      database.getSchema().createVertexType("H");
      database.getSchema().createVertexType("L");
      database.getSchema().createEdgeType("KNOWS");
      database.getSchema().createEdgeType("HAS");
      database.transaction(() -> database.command("opencypher",
          "CREATE (a:P {id: 1, v: 0}), (b:P {id: 2, v: 0}), (c:P {id: 3, v: 0}), (a)-[:KNOWS]->(b), (b)-[:KNOWS]->(c), (c)-[:KNOWS]->(a)"));
    }

    private List<Result> rows(final String query) {
      final List<Result> rows = new ArrayList<>();
      database.transaction(() -> {
        try (final ResultSet rs = database.command("opencypher", query)) {
          while (rs.hasNext())
            rows.add(rs.next());
        }
      });
      return rows;
    }

    private long count(final String query) {
      final List<Result> rows = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          rows.add(rs.next());
      }
      return ((Number) rows.getFirst().getProperty("c")).longValue();
    }

    private void assertEveryNodeCountedOnce(final List<Result> rows, final long expected) {
      assertThat(rows).hasSize(3);
      for (final Result row : rows)
        assertThat(((Number) row.getProperty("c")).longValue()).isEqualTo(expected);
    }

    // Regression: #14150
    @Test
    void plainGroupedCountStillUsesTheShortcut() {
      final String query = "MATCH (n:P)-[:KNOWS]->(m) RETURN n.id AS i, count(*) AS c";
      try (final ResultSet plan = database.query("opencypher", "EXPLAIN " + query)) {
        assertThat(plan.getExecutionPlan().get().prettyPrint(0, 2)).contains("COUNT EDGES RETURN");
      }
      assertEveryNodeCountedOnce(rows(query), 1L);
    }

    // Regression: #14150
    @Test
    void setIsApplied() {
      assertEveryNodeCountedOnce(rows("MATCH (n:P)-[:KNOWS]->(m) SET n.v = 5 RETURN n.id AS i, count(*) AS c"), 1L);
      assertThat(count("MATCH (n:P) WHERE n.v = 5 RETURN count(*) AS c")).isEqualTo(3L);
    }

    // Regression: #14150
    @Test
    void setIsAppliedWhenTheTargetIsCounted() {
      assertEveryNodeCountedOnce(rows("MATCH (n:P)-[:KNOWS]->(m) SET n.v = 5 RETURN n.id AS i, count(m) AS c"), 1L);
      assertThat(count("MATCH (n:P) WHERE n.v = 5 RETURN count(*) AS c")).isEqualTo(3L);
    }

    // Regression: #14150
    @Test
    void removeIsApplied() {
      assertEveryNodeCountedOnce(rows("MATCH (n:P)-[:KNOWS]->(m) REMOVE n.v RETURN n.id AS i, count(*) AS c"), 1L);
      assertThat(count("MATCH (n:P) WHERE n.v IS NULL RETURN count(*) AS c")).isEqualTo(3L);
    }

    // Regression: #14150
    @Test
    void labelWriteIsApplied() {
      assertEveryNodeCountedOnce(rows("MATCH (n:P)-[:KNOWS]->(m) SET n:X RETURN n.id AS i, count(*) AS c"), 1L);
      assertThat(count("MATCH (n:X) RETURN count(*) AS c")).isEqualTo(3L);
    }

    // Regression: #14150
    @Test
    void createIsApplied() {
      assertEveryNodeCountedOnce(rows("MATCH (n:P)-[:KNOWS]->(m) CREATE (:Z) RETURN n.id AS i, count(*) AS c"), 1L);
      assertThat(count("MATCH (z:Z) RETURN count(*) AS c")).isEqualTo(3L);
    }

    // Regression: #14150
    @Test
    void mergeIsApplied() {
      assertEveryNodeCountedOnce(rows("MATCH (n:P)-[:KNOWS]->(m) MERGE (:Z {k: 1}) RETURN n.id AS i, count(*) AS c"), 1L);
      assertThat(count("MATCH (z:Z) RETURN count(*) AS c")).isEqualTo(1L);
    }

    // Regression: #14150
    @Test
    void foreachIsApplied() {
      assertEveryNodeCountedOnce(
          rows("MATCH (n:P)-[:KNOWS]->(m) FOREACH (x IN [1] | CREATE (:Z)) RETURN n.id AS i, count(*) AS c"), 1L);
      assertThat(count("MATCH (z:Z) RETURN count(*) AS c")).isEqualTo(3L);
    }

    // Regression: #14150
    @Test
    void detachDeleteIsApplied() {
      // a hub with three leaves: the leaves are deleted by the clause between the MATCH and the RETURN, and the hub is still counted per leaf
      database.transaction(
          () -> database.command("opencypher", "CREATE (h:H {id: 1}), (h)-[:HAS]->(:L), (h)-[:HAS]->(:L), (h)-[:HAS]->(:L)"));

      final List<Result> rows = rows("MATCH (h:H)-[:HAS]->(l) DETACH DELETE l RETURN h.id AS i, count(*) AS c");
      assertThat(rows).hasSize(1);
      assertThat(((Number) rows.getFirst().getProperty("c")).longValue()).isEqualTo(3L);
      assertThat(count("MATCH (l:L) RETURN count(l) AS c")).isEqualTo(0L);
    }

    // Regression: #14150
    @Test
    void reversedPatternKeepsTheClause() {
      // the anchor is the target of the relationship here (the source has no variable): the shortcut counts the other side, and
      // declines for the clause all the same
      try (final ResultSet plan = database.query("opencypher", "EXPLAIN MATCH (:P)<-[:KNOWS]-(n:P) RETURN n.id AS i, count(*) AS c")) {
        assertThat(plan.getExecutionPlan().get().prettyPrint(0, 2)).contains("COUNT EDGES RETURN");
      }
      assertEveryNodeCountedOnce(rows("MATCH (:P)<-[:KNOWS]-(n:P) SET n.v = 5 RETURN n.id AS i, count(*) AS c"), 1L);
      assertThat(count("MATCH (n:P) WHERE n.v = 5 RETURN count(*) AS c")).isEqualTo(3L);
    }

    // Regression: #14150
    @Test
    void writingSubqueryIsApplied() {
      assertEveryNodeCountedOnce(rows("MATCH (n:P)-[:KNOWS]->(m) CALL (n) { SET n.v = 7 } RETURN n.id AS i, count(*) AS c"), 1L);
      assertThat(count("MATCH (n:P) WHERE n.v = 7 RETURN count(*) AS c")).isEqualTo(3L);
    }

    // Regression: #14150
    @Test
    void subqueryMultiplyingRowsMultipliesTheCount() {
      assertEveryNodeCountedOnce(
          rows("MATCH (n:P)-[:KNOWS]->(m) CALL { UNWIND [1, 2] AS x RETURN x } RETURN n.id AS i, count(*) AS c"), 2L);
      assertEveryNodeCountedOnce(
          rows("MATCH (n:P)-[:KNOWS]->(m) CALL { UNWIND [1, 2] AS x RETURN x } RETURN n.id AS i, count(m) AS c"), 2L);
    }

    // Regression: #14150
    @Test
    void subqueryAnsweringNoRowDropsTheRows() {
      assertThat(rows("MATCH (n:P)-[:KNOWS]->(m) CALL (n) { WITH n WHERE false RETURN 1 AS x } RETURN n.id AS i, count(*) AS c"))
          .isEmpty();
    }
  }

  /**
   * Regression tests for #10182: a single hop whose two ends are the SAME node variable, grouped by a key of that node
   * and counted with count(*), was answered by the per-node count shortcut, which counts every edge of the node. The
   * pattern asks for the edges that close on the node, its self-loops. Each answer is checked against the same question
   * asked through {@code WITH}, which the shortcut does not claim.
   */
  @Nested
  class GroupedCountRepeatedVariable extends TestHelper {

    @Override
    protected void beginTest() {
      database.getSchema().createVertexType("N");
      database.getSchema().createEdgeType("R");
      database.transaction(() -> {
        final MutableVertex v0 = database.newVertex("N").set("id", 0L).save();
        final MutableVertex v1 = database.newVertex("N").set("id", 1L).save();
        final MutableVertex v2 = database.newVertex("N").set("id", 2L).save();
        v0.newEdge("R", v0); // self-loop
        v0.newEdge("R", v1);
        v1.newEdge("R", v2);
        v2.newEdge("R", v2); // self-loop
      });
    }

    private Map<Long, Long> grouped(final String query) {
      final Map<Long, Long> out = new TreeMap<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext()) {
          final Result r = rs.next();
          out.put(((Number) r.getProperty("id")).longValue(), ((Number) r.getProperty("n")).longValue());
        }
      }
      return out;
    }

    // Regression: #10182
    @Test
    void outgoingSelfLoopsPerNode() {
      assertThat(grouped("MATCH (a:N)-[:R]->(a) RETURN a.id AS id, count(*) AS n")).isEqualTo(Map.of(0L, 1L, 2L, 1L));
    }

    // Regression: #10182
    @Test
    void incomingSelfLoopsPerNode() {
      assertThat(grouped("MATCH (a:N)<-[:R]-(a) RETURN a.id AS id, count(*) AS n")).isEqualTo(Map.of(0L, 1L, 2L, 1L));
    }

    // Regression: #10182
    @Test
    void countOfTheRepeatedVariableAndUntypedRelationship() {
      assertThat(grouped("MATCH (a:N)-[:R]->(a) RETURN a.id AS id, count(a) AS n")).isEqualTo(Map.of(0L, 1L, 2L, 1L));
      assertThat(grouped("MATCH (a:N)-[]->(a) RETURN a.id AS id, count(*) AS n")).isEqualTo(Map.of(0L, 1L, 2L, 1L));
    }

    // Regression: #10182
    @Test
    void everyFormAgreesWithTheRecordPath() {
      final String[] patterns = { "(a:N)-[:R]->(a)", "(a:N)<-[:R]-(a)", "(a:N)-[:R]-(a)", "(a)-[:R]->(a)", "(a:N)-[]->(a)" };
      for (final String pattern : patterns)
        assertThat(grouped("MATCH " + pattern + " RETURN a.id AS id, count(*) AS n")).as(pattern)
            .isEqualTo(grouped("MATCH " + pattern + " WITH a RETURN a.id AS id, count(*) AS n"));
    }

    // Regression: #10182
    @Test
    void twoVariablesStillUseTheShortcutAndCountEveryEdge() {
      assertThat(grouped("MATCH (a:N)-[:R]->(b) RETURN a.id AS id, count(*) AS n")).isEqualTo(Map.of(0L, 2L, 1L, 1L, 2L, 1L));
      final String plan = database.query("opencypher", "EXPLAIN MATCH (a:N)-[:R]->(b) RETURN a.id AS id, count(*) AS n")
          .getExecutionPlan().get().prettyPrint(0, 2);
      assertThat(plan).contains("COUNT EDGES RETURN");
    }
  }

  /**
   * Regression tests for #8941: the count push-down read a chain whose two ends are the SAME node variable as if they
   * were two variables, so {@code MATCH (x)-[:K]->(x) RETURN count(*)} counted every K edge instead of the self-loops.
   * Each count is checked against the same question asked through {@code WITH}, which the push-down does not claim.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class CountPushDownRepeatedVariable extends TestHelper {

    @Override
    protected void beginTest() {
      database.getSchema().createVertexType("V");
      database.getSchema().createEdgeType("K");
      database.transaction(() -> {
        final MutableVertex a = database.newVertex("V").set("name", "a").save();
        final MutableVertex b = database.newVertex("V").set("name", "b").save();
        a.newEdge("K", b);
        b.newEdge("K", a);
        a.newEdge("K", a); // the only self-loop
      });
    }

    private long count(final String query) {
      return ((Number) database.query("opencypher", query).next().getProperty("n")).longValue();
    }

    // Regression: #8941
    @Test
    void directedSelfLoopCountsOnlySelfLoops() {
      assertThat(count("MATCH (x:V)-[:K]->(x) RETURN count(*) AS n")).isEqualTo(1);
      assertThat(count("MATCH (x:V)-[:K]->(x) WITH x RETURN count(*) AS n")).isEqualTo(1);
    }

    // Regression: #8941
    @Test
    void undirectedSelfLoopMatchesOnce() {
      assertThat(count("MATCH (x:V)-[:K]-(x) RETURN count(*) AS n")).isEqualTo(1);
      assertThat(count("MATCH (x:V)-[:K]-(x) WITH x RETURN count(*) AS n")).isEqualTo(1);
    }

    // Regression: #8941
    @Test
    void repeatedVariableInALongerChain() {
      // x=a,y=b and x=b,y=a; x=a,y=a would need the self-loop twice, which relationship uniqueness forbids
      assertThat(count("MATCH (x:V)-[:K]->(y:V)-[:K]->(x) RETURN count(*) AS n")).isEqualTo(
          count("MATCH (x:V)-[:K]->(y:V)-[:K]->(x) WITH x RETURN count(*) AS n"));
      assertThat(count("MATCH (x:V)-[:K]->(y:V)-[:K]->(x) RETURN count(*) AS n")).isEqualTo(2);
    }

    // Regression: #8941
    @Test
    void everyShapeAgreesWithTheRecordPath() {
      final String[] patterns = { "(x:V)-[:K]->(y:V)-[:K]->(y)", "(x:V)-[:K]->(x)-[:K]->(y:V)", "(x)-[:K]->(y)<-[:K]-(x)", "(x)-[:K]->(x)<-[:K]-(y)",
          "(x:V)-[:K]->(y:V)-[:K]->(z:V)-[:K]->(x)", "(x:V)<-[:K]-(x)", "(x)-[:K]-(y)-[:K]-(x)", "(x:V)-[:K]->(x)-[:K]->(x)" };
      for (final String pattern : patterns)
        assertThat(count("MATCH " + pattern + " RETURN count(*) AS n")).as(pattern)
            .isEqualTo(count("MATCH " + pattern + " WITH 1 AS one RETURN count(*) AS n"));
    }

    // Regression: #8941
    @Test
    void starDetectorDeclinesARepeatedVariable() {
      // the labelled self-loop is what the star (degree product) detector claimed before the fix
      final String[] patterns = { "(c:V)-[:K]->(c)", "(c:V)-[:K]->(y)<-[:K]-(c)", "(c:V)-[:K]->(y)-[:K]->(y)", "(c:V)-[:K]->(y), (c)-[:K]->(y)" };
      for (final String pattern : patterns) {
        assertThat(database.query("opencypher", "EXPLAIN MATCH " + pattern + " RETURN count(*) AS n").getExecutionPlan().get().prettyPrint(0, 2))
            .as(pattern).doesNotContain("COUNT STAR JOIN");
        assertThat(count("MATCH " + pattern + " RETURN count(*) AS n")).as(pattern)
            .isEqualTo(count("MATCH " + pattern + " WITH 1 AS one RETURN count(*) AS n"));
      }
    }

    // Regression: #8941
    @Test
    void distinctVariablesStillUseThePushDown() {
      assertThat(count("MATCH (x:V)-[:K]->(y:V) RETURN count(*) AS n")).isEqualTo(3);
      assertThat(database.query("opencypher", "EXPLAIN MATCH (x:V)-[:K]->(y:V) RETURN count(*) AS n").getExecutionPlan().get().prettyPrint(0, 2))
          .contains("COUNT CHAIN PATHS");
    }
  }
}
