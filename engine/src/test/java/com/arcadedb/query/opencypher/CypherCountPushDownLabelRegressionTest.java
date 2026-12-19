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
import com.arcadedb.graph.olap.GraphAnalyticalViewRegistry;
import com.arcadedb.query.opencypher.executor.steps.CSRCountUtils;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.utility.IntHashSet;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression tests for the labels the count push-down operators honour: every label of a node, unlabelled anchors, the
 * labels, inline properties and dynamic labels of star nodes, a label written only inside OPTIONAL MATCH, the counted node
 * of an OPTIONAL MATCH count, and a label naming no type under a Graph Analytical View. Each count is checked against the
 * row pipeline.
 *
 * Each nested class holds the regression tests of one GitHub issue, named in its Javadoc.
 */
class CypherCountPushDownLabelRegressionTest {
  /**
   * Regression tests for item 2 of issue #6322: five more count push-down detectors read only the first of a
   * node's labels.
   * <p>
   * {@code (a:A:B)} keeps what carries both and {@code (a:A|B)} keeps what carries either, so
   * {@code getLabels().get(0)} turns each of them into {@code (a:A)}, which is neither. #6304 fixed this for the
   * pair-join detector by declining the push-down; the four detectors here do the same, and each one is checked
   * against the row count the ordinary materialization pipeline produces for the same pattern rather than against
   * a number transcribed from what the operator used to answer.
   * <p>
   * {@code nodeLabelsAreTypeDisjoint} is the fifth, and the odd one out: it is a proof rather than a filter. The
   * caller uses it to conclude that two hops of a pattern cannot be the same physical edge and, on the strength of
   * that, skips the per-hop edge tracking Cypher's relationship-uniqueness rule needs. Reading only the first
   * label of a disjunction proves the wrong thing in the direction that drops matches - and, as the pair of
   * assertions in {@link #aDisjunctionIsOnlyDisjointWhenEveryAlternativeIs()} shows, made the answer depend on
   * which of the two labels the query happened to write first.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class CountPushDownLabel extends TestHelper {

    @Override
    protected void beginTest() {
      // Written in Cypher rather than through the schema API because :Post:Draft is what creates the composite
      // type Draft~Post - the vertex that carries both labels, and the only one a conjunction pattern may count.
      database.command("opencypher", "CREATE (:Author {k:'a1'}), (:Author {k:'a2'})");
      database.command("opencypher", "CREATE (:Post {k:'p1'})");
      database.command("opencypher", "CREATE (:Post:Draft {k:'p2'})");
      database.command("opencypher", "CREATE (:Topic {k:'t1'}), (:Topic {k:'t2'})");

      database.command("opencypher", "MATCH (a:Author {k:'a1'}), (p:Post {k:'p1'}) CREATE (a)-[:WROTE]->(p)");
      database.command("opencypher", "MATCH (a:Author {k:'a1'}), (p:Post {k:'p2'}) CREATE (a)-[:WROTE]->(p)");
      database.command("opencypher", "MATCH (a:Author {k:'a2'}), (p:Post {k:'p1'}) CREATE (a)-[:WROTE]->(p)");
      database.command("opencypher", "MATCH (p:Post {k:'p1'}), (t:Topic {k:'t1'}) CREATE (p)-[:TAGGED]->(t)");
      database.command("opencypher", "MATCH (p:Post {k:'p2'}), (t:Topic {k:'t1'}) CREATE (p)-[:TAGGED]->(t)");

      // A self-loop is the only shape in which one physical edge can serve two same-typed, same-direction hops
      // of a path, which is what makes a skipped uniqueness check observable.
      database.command("opencypher", "MATCH (t:Topic {k:'t1'}) CREATE (t)-[:RELATED]->(t)");
      database.command("opencypher", "MATCH (t:Topic {k:'t1'}) CREATE (t)-[:OTHER]->(t)");
    }

    // ===================================================================================================
    // the four detectors that key an operator on one label per node
    // ===================================================================================================

    // Regression: #6322
    /**
     * {@code tryOptimizeMatchCountReturn}: the counted node's label becomes the step's target-type filter. The
     * reference is the same grouped count computed through {@code WITH}, which the push-down does not claim.
     */
    @Test
    void theCountedNodesLabelSetDeclinesTheEdgeCountPushDown() {
      final String query = "MATCH (a:Author)-[:WROTE]->(p:Post:Draft) RETURN a.k AS k, count(p) AS c";
      // Only a1 wrote the one post that is a Draft; a2 wrote only p1, so a2 contributes no row at all.
      assertThat(groupCountsOf(query)).containsExactly("a1=1");
      assertThat(groupCountsOf(query)).isEqualTo(groupCountsOf(
          "MATCH (a:Author)-[:WROTE]->(p:Post:Draft) WITH a.k AS k, count(p) AS c RETURN k, c"));
    }

    // Regression: #6322
    /**
     * The push-down the test above declines, on the single-label pattern where it is claimed, filters by the
     * label the way the pattern means it: a vertex written as {@code (:Post:Draft)} carries the composite type
     * {@code Draft~Post}, which extends {@code Post}, so {@code (p:Post)} matches it. The filter compared type
     * names for equality and read the type's own buckets rather than its polymorphic ones, so it counted a
     * strictly smaller set than the pattern asked for - the mirror image of the over-counts above.
     */
    @Test
    void theEdgeCountPushDownMatchesLabelsPolymorphically() {
      final String query = "MATCH (a:Author)-[:WROTE]->(p:Post) RETURN a.k AS k, count(p) AS c";
      assertThat(groupCountsOf(query)).containsExactlyInAnyOrder("a1=2", "a2=1");
      assertThat(groupCountsOf(query)).containsExactlyInAnyOrderElementsOf(groupCountsOf(
          "MATCH (a:Author)-[:WROTE]->(p:Post) WITH a.k AS k, count(p) AS c RETURN k, c"));
    }

    // Regression: #6322
    /** {@code tryDetectChainCountStar}: one label per hop in the chain's label array. */
    @Test
    void aChainHopsLabelSetDeclinesTheChainCountPushDown() {
      final String query = "MATCH (a:Author)-[:WROTE]->(p:Post:Draft)-[:TAGGED]->(t:Topic) RETURN count(*) AS c";
      assertThat(explainOf(query)).doesNotContain("COUNT CHAIN PATHS");
      assertThat(scalarOf(query)).isEqualTo(rowCountOf(
          "MATCH (a:Author)-[:WROTE]->(p:Post:Draft)-[:TAGGED]->(t:Topic) RETURN a")).isEqualTo(1);

      final String single = "MATCH (a:Author)-[:WROTE]->(p:Post)-[:TAGGED]->(t:Topic) RETURN count(*) AS c";
      assertThat(explainOf(single)).contains("COUNT CHAIN PATHS");
      assertThat(scalarOf(single)).isEqualTo(3);
    }

    // Regression: #6322
    /** {@code tryDetectAntiJoinChainCountStar}: the same label array, on the chain the anti-join filters. */
    @Test
    void aChainHopsLabelSetDeclinesTheAntiJoinCountPushDown() {
      final String query = "MATCH (a:Author)-[:WROTE]->(p:Post:Draft)-[:TAGGED]->(t:Topic)"
          + " WHERE NOT (a)-[:FOLLOWS]-(t) RETURN count(*) AS c";
      assertThat(explainOf(query)).doesNotContain("COUNT ANTI-JOIN CHAIN");
      assertThat(scalarOf(query)).isEqualTo(1);
    }

    // Regression: #6322
    /**
     * {@code tryDetectStarCountStar}: the central variable's label is the type the operator enumerates.
     * <p>
     * The contrasting {@code single} query below leaves both arms unlabelled on purpose: an arm endpoint's own
     * label is a separate defect (issue #6337, fixed after this test was written) that declines the push-down
     * regardless of what the central variable's label set looks like, so this comparison keeps that variable out
     * of the case being tested here.
     */
    @Test
    void theCentralVariablesLabelSetDeclinesTheStarCountPushDown() {
      final String query = "MATCH (p:Post:Draft)<-[:WROTE]-(:Author), (p)-[:TAGGED]->(:Topic) RETURN count(*) AS c";
      assertThat(explainOf(query)).doesNotContain("COUNT STAR JOIN");
      assertThat(scalarOf(query)).isEqualTo(1);

      final String single = "MATCH (p:Post)<-[:WROTE]-(), (p)-[:TAGGED]->() RETURN count(*) AS c";
      assertThat(explainOf(single)).contains("COUNT STAR JOIN");
      assertThat(scalarOf(single)).isEqualTo(3);
    }

    // Regression: #6322
    /**
     * The central variable is written once per arm, and the operator enumerates one type of central node, so two
     * arms naming different types cannot both be honoured by it.
     * <p>
     * The arms are left unlabelled on purpose, for the same reason as {@code single} above: a labelled arm
     * endpoint declines the push-down on its own (issue #6337), which would make this test pass even if the
     * central-label-conflict check it is named for stopped working.
     */
    @Test
    void conflictingCentralLabelsDeclineTheStarCountPushDown() {
      final String query = "MATCH (p:Post)<-[:WROTE]-(), (p:Draft)-[:TAGGED]->() RETURN count(*) AS c";
      assertThat(explainOf(query)).doesNotContain("COUNT STAR JOIN");
      assertThat(scalarOf(query)).isEqualTo(1);
    }

    // ===================================================================================================
    // the fifth: a disjointness proof that has to hold for every alternative
    // ===================================================================================================

    // Regression: #6322
    /**
     * {@code (x:Author|Topic)-[:RELATED]->(y:Topic)-[:RELATED]->(z)} has two hops of the same edge type. They are
     * proven to be different edges only if no vertex can be both the first hop's source and the second hop's
     * source, and t1 - a Topic with a RELATED self-loop - can be both. Reading {@code Author} alone proved a
     * disjointness that is not there, so the uniqueness check was skipped and the one self-loop was walked twice.
     * <p>
     * The second assertion is the same query with the two alternatives written the other way round. It always
     * answered 0; that the first spelling did not is what makes this a defect rather than a policy.
     */
    @Test
    void aDisjunctionIsOnlyDisjointWhenEveryAlternativeIs() {
      assertThat(rowCountOf("MATCH (x:Author|Topic)-[:RELATED]->(y:Topic)-[:RELATED]->(z) RETURN x")).isEqualTo(0);
      assertThat(rowCountOf("MATCH (x:Topic|Author)-[:RELATED]->(y:Topic)-[:RELATED]->(z) RETURN x")).isEqualTo(0);
    }

    // Regression: #6322
    /** Two hops of different edge types share no edge, so nothing about them changes: the self-loop pair matches. */
    @Test
    void distinctEdgeTypesAreUnaffected() {
      assertThat(rowCountOf("MATCH (x:Author|Topic)-[:RELATED]->(y:Topic)-[:OTHER]->(z) RETURN x")).isEqualTo(1);
    }

    // ===================================================================================================
    // helpers
    // ===================================================================================================

    /** The single {@code c} value of a one-row query. */
    private long scalarOf(final String query) {
      final List<Long> values = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          values.add(((Number) rs.next().getProperty("c")).longValue());
      }
      assertThat(values).as(query).hasSize(1);
      return values.getFirst();
    }

    /** The {@code k=c} pairs of a grouped count, as strings, so an assertion reads as the query does. */
    private List<String> groupCountsOf(final String query) {
      final List<String> groups = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext()) {
          final var row = rs.next();
          groups.add(row.getProperty("k") + "=" + ((Number) row.getProperty("c")).longValue());
        }
      }
      return groups;
    }

    private int rowCountOf(final String query) {
      int count = 0;
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext()) {
          rs.next();
          count++;
        }
      }
      return count;
    }

    /** The rendered execution plan of {@code EXPLAIN <query>}. */
    private String explainOf(final String query) {
      try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query)) {
        assertThat(rs.hasNext()).as(query).isTrue();
        return rs.next().getProperty("executionPlanAsString");
      }
    }
  }

  /**
   * Regression tests for issue #5757, the follow-up to #5715.
   * <p>
   * Two things, both of them about a label that is not there:
   * <ol>
   *   <li><b>An unlabelled anchor.</b> Every count-push-down operator walks out from one position of the pattern.
   *   {@code MATCH ()-[:TYPE]->() RETURN count(*)} labels none of them, which used to leave the operators with no set
   *   to enumerate; #5715 fixed the wrong answer that produced by declining to build the operator at all, so the
   *   cheapest question there is to ask a graph was the one shape the fast path could not serve. The two chain
   *   operators now read the absent label for what it means - <b>every vertex</b> - on both the CSR and the OLTP
   *   path.</li>
   *   <li><b>The overload that caused it.</b> {@code CSRCountUtils.buildValidBuckets} returned {@code null} both for
   *   "no label was given" and for "the label matches nothing", and its callers disagreed about which one they held.
   *   The two answers are now distinguishable: {@code null} is no filter, an empty set is a filter that keeps
   *   nothing.</li>
   * </ol>
   * Every count here is cross-checked against the row count of the same pattern projected without an aggregate, which
   * is the ordinary materialization pipeline answering the same question. The chains deliberately use a distinct edge
   * type per hop so that relationship isomorphism - which the push-downs do not model and the pipeline does - cannot
   * make the two disagree for an unrelated reason.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class CountPushDownUnlabelledAnchor extends TestHelper {

    @Override
    protected void beginTest() {
      database.transaction(() -> {
        database.getSchema().createVertexType("Hub");
        database.getSchema().createVertexType("Leaf");
        database.getSchema().createVertexType("Idle");
        database.getSchema().createEdgeType("LINKS");
        database.getSchema().createEdgeType("BOND");
        database.getSchema().createEdgeType("WIRE");

        // Two labels carry edges, so an unlabelled anchor has to reach beyond any single type.
        final MutableVertex h1 = database.newVertex("Hub").set("k", "h1").save();
        final MutableVertex h2 = database.newVertex("Hub").set("k", "h2").save();
        final MutableVertex l1 = database.newVertex("Leaf").set("k", "l1").save();
        final MutableVertex l2 = database.newVertex("Leaf").set("k", "l2").save();
        final MutableVertex l3 = database.newVertex("Leaf").set("k", "l3").save();

        // Vertices with no edge at all: seeding "every vertex" must not turn them into rows.
        for (int i = 1; i <= 4; i++)
          database.newVertex("Idle").set("k", "i" + i).save();

        h1.newEdge("LINKS", l1).save();
        h1.newEdge("LINKS", l2).save();
        h2.newEdge("LINKS", l1).save();
        l1.newEdge("LINKS", h2).save();
        l3.newEdge("LINKS", h1).save();

        l1.newEdge("BOND", h1).save();
        l2.newEdge("BOND", h2).save();
        h2.newEdge("BOND", l3).save();

        h1.newEdge("WIRE", h2).save();
        l3.newEdge("WIRE", l1).save();
        h2.newEdge("WIRE", h1).save();
      });
    }

    // ===================================================================================================
    // 1. an unlabelled anchor is served by the push-down, and answers what the pipeline answers
    // ===================================================================================================

    // Regression: #5757
    /**
     * {@code MATCH ()-[:TYPE]->() RETURN count(*)} - "how many edges of this type are there" - is exactly the question
     * the CSR operators exist for, and #5715 left it as the one shape they declined.
     */
    @Test
    void anUnlabelledAnchorIsClaimedByTheChainPushDown() {
      // with no label on either end it is the number of LINKS edges, which the edge count reads off the totals (issue #9600)
      assertThat(explainOf("MATCH (a)-[:LINKS]->(b) RETURN count(*) AS c")).contains("COUNT EDGES");
      assertThat(explainOf("MATCH (a)-[:LINKS]->(b:Leaf) RETURN count(*) AS c")).contains("COUNT CHAIN");
      assertThat(explainOf("MATCH ()-[:LINKS]->() RETURN count(*) AS c")).contains("COUNT EDGES");
    }

    // Regression: #5757
    /** One hop, in every direction, with the label on neither end, on one end, or on both. */
    @Test
    void aSingleHopWithAnUnlabelledAnchorCountsEveryEdge() {
      assertPushedDownCountMatchesThePipeline("MATCH (a)-[:LINKS]->(b)", 5);
      assertPushedDownCountMatchesThePipeline("MATCH (a)<-[:LINKS]-(b)", 5);
      assertPushedDownCountMatchesThePipeline("MATCH (a)-[:LINKS]-(b)", 10);

      assertPushedDownCountMatchesThePipeline("MATCH (a)-[:LINKS]->(b:Leaf)", 3);
      assertPushedDownCountMatchesThePipeline("MATCH (a)-[:LINKS]->(b:Hub)", 2);

      // The labelled shapes the operator always served, unchanged.
      assertPushedDownCountMatchesThePipeline("MATCH (a:Hub)-[:LINKS]->(b)", 3);
      assertPushedDownCountMatchesThePipeline("MATCH (a:Hub)-[:LINKS]->(b:Leaf)", 3);
      assertPushedDownCountMatchesThePipeline("MATCH (a:Leaf)-[:LINKS]->(b:Hub)", 2);
    }

    // Regression: #5757
    /** A multi-hop chain: the anchor seeding is one step, every hop after it has to propagate from all of them. */
    @Test
    void aMultiHopChainWithAnUnlabelledAnchorCountsEveryPath() {
      assertPushedDownCountMatchesThePipeline("MATCH (a)-[:LINKS]->(b)-[:BOND]->(c)", 4);
      assertPushedDownCountMatchesThePipeline("MATCH (a)-[:LINKS]->(b)-[:BOND]->(c)-[:WIRE]->(d)", 4);
      // A label further along the chain still filters, and the unlabelled anchor still starts everywhere.
      assertPushedDownCountMatchesThePipeline("MATCH (a)-[:LINKS]->(b:Leaf)-[:BOND]->(c)", 3);
    }

    // Regression: #5757
    /**
     * With an inequality the operator subtracts the paths whose two ends are the same vertex, and that subtraction
     * walks out from the inequality's earlier position - the unlabelled anchor again. Three of the four 3-hop paths
     * here close on themselves, so a subtraction that enumerated nothing would answer 4 instead of 1.
     */
    @Test
    void anInequalityOverAnUnlabelledAnchorSubtractsTheClosedPaths() {
      assertPushedDownCountMatchesThePipeline("MATCH (a)-[:LINKS]->(b)-[:BOND]->(c) WHERE a <> c", 3);
      assertPushedDownCountMatchesThePipeline("MATCH (a)-[:LINKS]->(b)-[:BOND]->(c)-[:WIRE]->(d) WHERE a <> d", 1);
    }

    // Regression: #5757
    /** The anti-join operator anchors the same way, and had the same {@code anchorLabel == null} reading. */
    @Test
    void anAntiJoinOverAnUnlabelledAnchorCountsEveryPath() {
      assertPushedDownCountMatchesThePipeline(
          "MATCH (a)-[:LINKS]->(b)-[:BOND]->(c) WHERE NOT (a)-[:WIRE]->(c)", 2);
      assertPushedDownCountMatchesThePipeline(
          "MATCH (a)-[:LINKS]->(b)-[:BOND]->(c) WHERE NOT (a)-[:WIRE]->(c) AND a <> c", 1);
    }

    // Regression: #5757
    /**
     * The same answers off the CSR arrays. A view registered for the database moves every one of these from the OLTP
     * branch of the operator to the dense-propagation one, which is where the "seed every node" reading of an absent
     * anchor label lives.
     */
    @Test
    void theCsrPathAgreesWithTheOltpPathOnEveryUnlabelledShape() {
      final List<String> patterns = List.of(
          "MATCH (a)-[:LINKS]->(b)",
          "MATCH (a)<-[:LINKS]-(b)",
          "MATCH (a)-[:LINKS]-(b)",
          "MATCH (a)-[:LINKS]->(b:Leaf)",
          "MATCH (a)-[:LINKS]->(b)-[:BOND]->(c)",
          "MATCH (a)-[:LINKS]->(b)-[:BOND]->(c)-[:WIRE]->(d)",
          "MATCH (a)-[:LINKS]->(b)-[:BOND]->(c) WHERE a <> c",
          "MATCH (a)-[:LINKS]->(b)-[:BOND]->(c)-[:WIRE]->(d) WHERE a <> d",
          "MATCH (a)-[:LINKS]->(b)-[:BOND]->(c) WHERE NOT (a)-[:WIRE]->(c)",
          "MATCH (a)-[:LINKS]->(b)-[:BOND]->(c) WHERE NOT (a)-[:WIRE]->(c) AND a <> c");

      final List<Long> withoutView = new ArrayList<>();
      for (final String pattern : patterns)
        withoutView.add(scalarOf(pattern + " RETURN count(*) AS c"));

      final GraphAnalyticalView view = GraphAnalyticalView.builder(database)
          .withName("everything")
          .withVertexTypes("Hub", "Leaf", "Idle")
          .withEdgeTypes("LINKS", "BOND", "WIRE")
          .build();
      try {
        // Without a ready provider covering the edge types, every assertion below would re-run the OLTP path and
        // compare it against itself.
        assertThat(GraphTraversalProviderRegistry.awaitAll(database, 30, TimeUnit.SECONDS)).isTrue();
        assertThat(GraphTraversalProviderRegistry.findProvider(database, "LINKS", "BOND", "WIRE")).isNotNull();

        for (int i = 0; i < patterns.size(); i++)
          assertThat(scalarOf(patterns.get(i) + " RETURN count(*) AS c")).as(patterns.get(i)).isEqualTo(withoutView.get(i));
      } finally {
        view.drop();
      }
    }

    // Regression: #5757
    /**
     * "Every vertex" is a claim about the graph, not about a view. A view built over one vertex type accelerates a
     * walk anchored on a label it holds, but it cannot enumerate the anchors of an unlabelled one: its node domain is
     * a subset of them. The operator falls back to the OLTP path rather than counting the subset.
     */
    @Test
    void aViewThatHoldsSomeOfTheVerticesDoesNotAnswerAnUnlabelledAnchor() {
      final GraphAnalyticalView partial = GraphAnalyticalView.builder(database)
          .withName("hubs-only")
          .withVertexTypes("Hub")
          .withEdgeTypes("LINKS")
          .build();
      try {
        assertThat(GraphTraversalProviderRegistry.awaitAll(database, 30, TimeUnit.SECONDS)).isTrue();
        // The view covers the edge type but not every vertex type: the registry no longer hands it to a walk (#9301),
        // and the count below is answered from the records.
        assertThat(GraphTraversalProviderRegistry.findProvider(database, "LINKS")).isNull();
        assertThat(GraphTraversalProviderRegistry.findProviderAllowingPartialVertexCoverage(database, "LINKS")).isNotNull();

        // No LINKS edge joins two Hubs, so a view holding only Hubs would count 0 for a pattern with five matches.
        assertThat(scalarOf("MATCH (a)-[:LINKS]->(b) RETURN count(*) AS c")).isEqualTo(5L);
      } finally {
        partial.drop();
      }
    }

    // Regression: #5757
    /** Idle vertices carry no edge of any type: seeding every vertex must not turn them into rows. */
    @Test
    void verticesWithNoEdgeContributeNothing() {
      assertThat(rowCountOf("MATCH (i:Idle) RETURN i.k AS c")).isEqualTo(4);
      assertPushedDownCountMatchesThePipeline("MATCH (a)-[:LINKS]->(b)", 5);
    }

    // ===================================================================================================
    // 2. the helper no longer says "no filter" and "matches nothing" with the same null
    // ===================================================================================================

    // Regression: #5757
    /**
     * The contract every operator here now reads. The two cases are separated at the source rather than at each of the
     * dozen sites that consume it, which is what stops the class of bug rather than the two instances of it #5715
     * found.
     */
    @Test
    void buildValidBucketsSeparatesNoFilterFromMatchesNothing() {
      // No label given: nothing to filter on.
      assertThat(CSRCountUtils.buildValidBuckets(database, null)).isNull();

      // A label no type declares: a filter that keeps nothing. Not null - that would read as "no filter".
      final IntHashSet undeclared = CSRCountUtils.buildValidBuckets(database, "NoSuchLabel");
      assertThat(undeclared).isNotNull();
      assertThat(undeclared.isEmpty()).isTrue();

      // A declared label: its own buckets.
      final IntHashSet hub = CSRCountUtils.buildValidBuckets(database, "Hub");
      assertThat(hub).isNotNull();
      assertThat(hub.isEmpty()).isFalse();
      for (final int bucketId : database.getSchema().getType("Hub").getBucketIds(true))
        assertThat(hub.contains(bucketId)).isTrue();
      assertThat(hub.contains(database.getSchema().getType("Leaf").getBucketIds(true).get(0))).isFalse();
    }

    // Regression: #5757
    /**
     * And the consumer side of it: an empty set zeroes every count instead of being waved through as "no filter",
     * which is the shape of the second wrong answer #5715 found.
     */
    @Test
    void filterByBucketsKeepsNothingForAnEmptySet() {
      final int[] bucketIds = { 3, 4, 5 };

      final long[] noFilter = { 7L, 8L, 9L };
      CSRCountUtils.filterByBuckets(bucketIds, noFilter, null);
      assertThat(noFilter).containsExactly(7L, 8L, 9L);

      final long[] matchesNothing = { 7L, 8L, 9L };
      CSRCountUtils.filterByBuckets(bucketIds, matchesNothing, new IntHashSet());
      assertThat(matchesNothing).containsExactly(0L, 0L, 0L);

      final IntHashSet onlyFour = new IntHashSet();
      onlyFour.add(4);
      final long[] filtered = { 7L, 8L, 9L };
      CSRCountUtils.filterByBuckets(bucketIds, filtered, onlyFour);
      assertThat(filtered).containsExactly(0L, 8L, 0L);
    }

    // Regression: #5757
    /** A label the schema does not declare keeps answering 0, whichever end of the pattern carries it. */
    @Test
    void anUndeclaredLabelStillMatchesNothing() {
      assertPushedDownCountMatchesThePipeline("MATCH (a)-[:LINKS]->(b:NoSuchLabel)", 0);
      assertPushedDownCountMatchesThePipeline("MATCH (a:NoSuchLabel)-[:LINKS]->(b)", 0);
      assertPushedDownCountMatchesThePipeline("MATCH (a)-[:LINKS]->(b:NoSuchLabel)-[:BOND]->(c)", 0);
      assertPushedDownCountMatchesThePipeline("MATCH (a)-[:LINKS]->(b:Idle)", 0);
    }

    // ===================================================================================================
    // helpers
    // ===================================================================================================

    /**
     * Asserts the pushed-down count of the pattern, the row count the ordinary pipeline produces for the same pattern,
     * and the expected value all agree. The pipeline reference is what makes the expected number more than a
     * transcription of what the operator currently does.
     */
    private void assertPushedDownCountMatchesThePipeline(final String matchClause, final long expected) {
      assertThat(scalarOf(matchClause + " RETURN count(*) AS c")).as(matchClause).isEqualTo(expected);
      assertThat(rowCountOf(matchClause + " RETURN a")).as(matchClause + " (pipeline)").isEqualTo((int) expected);
    }

    /** The single {@code c} value of a one-row query. */
    private long scalarOf(final String query) {
      final List<Long> values = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          values.add(((Number) rs.next().getProperty("c")).longValue());
      }
      assertThat(values).as(query).hasSize(1);
      return values.get(0);
    }

    /** The rendered execution plan of {@code EXPLAIN <query>}. */
    private String explainOf(final String query) {
      try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query)) {
        assertThat(rs.hasNext()).as(query).isTrue();
        return rs.next().getProperty("executionPlanAsString");
      }
    }

    /** How many rows the query produced, whatever they hold. */
    private int rowCountOf(final String query) {
      int rows = 0;
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext()) {
          rs.next();
          rows++;
        }
      }
      return rows;
    }
  }

  /**
   * Regression tests for issue #6337: {@code tryDetectStarCountStar} reads only the central variable's label and
   * carried nothing for an arm's far endpoint, so {@code (p)<-[:WROTE]-(:Author)} and {@code (p)<-[:WROTE]-()}
   * produced the same operator and the same, over-counted, answer. The first fix declined the push-down whenever a
   * non-central node carried a label, which was correct but sent LSQB Q4/Q7 (every endpoint labelled) to full pattern
   * matching (0.01s to 5-12s on SF1). {@code DegreeProductOp.Arm} now carries a label per hop and the operator enforces
   * it, on the CSR paths (a label the edge type already implies costs nothing, one that filters gets a filtered degree)
   * and on the OLTP paths. These tests keep the original over-count scenario as the ground truth: the push-down is used
   * AND the answer is the materialized pipeline's.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class StarCountArmLabel extends TestHelper {

    @Override
    protected void beginTest() {
      database.command("opencypher", "CREATE (:Author {k:'a1'})");
      database.command("opencypher", "CREATE (:Bot {k:'b1'})");
      database.command("opencypher", "CREATE (:Post {k:'p1'})");
      database.command("opencypher", "CREATE (:Topic {k:'t1'})");

      database.command("opencypher", "MATCH (a:Author {k:'a1'}), (p:Post {k:'p1'}) CREATE (a)-[:WROTE]->(p)");
      database.command("opencypher", "MATCH (b:Bot {k:'b1'}), (p:Post {k:'p1'}) CREATE (b)-[:WROTE]->(p)");
      database.command("opencypher", "MATCH (p:Post {k:'p1'}), (t:Topic {k:'t1'}) CREATE (p)-[:TAGGED]->(t)");
    }

    // Regression: #6337
    /**
     * Only {@code a1} is an {@code Author}; {@code b1} is a {@code Bot}. The degree product used to count the
     * in-degree of {@code WROTE} on {@code p1} - which is 2, one Author and one Bot - and multiply it by the
     * {@code TAGGED} out-degree, giving 2 regardless of the {@code :Author} label on the arm. The materialized
     * pipeline is ground truth: only the Author-authored, Topic-tagged post exists once.
     */
    @Test
    void aLabelledArmEndpointIsEnforcedByTheStarCountPushDown() {
      final String labelled = "MATCH (p:Post)<-[:WROTE]-(:Author), (p)-[:TAGGED]->(:Topic) RETURN count(*) AS c";
      assertThat(explainOf(labelled)).contains("COUNT STAR JOIN");
      assertThat(scalarOf(labelled)).isEqualTo(1);
      assertThat(scalarOf(labelled)).isEqualTo(rowCountOf(
          "MATCH (p:Post)<-[:WROTE]-(a:Author), (p)-[:TAGGED]->(t:Topic) RETURN p"));
    }

    // Regression: #6337
    /**
     * When no arm carries a label at all, the push-down still applies and still counts both {@code WROTE} arms.
     */
    @Test
    void starCountPushDownStillAppliesWhenNoArmCarriesALabel() {
      final String unlabelled = "MATCH (p:Post)<-[:WROTE]-(), (p)-[:TAGGED]->() RETURN count(*) AS c";
      assertThat(explainOf(unlabelled)).contains("COUNT STAR JOIN");
      assertThat(scalarOf(unlabelled)).isEqualTo(2);
    }

    // Regression: #6337
    /** A label on an interior node of a multi-hop arm is enforced hop by hop. */
    @Test
    void aLabelledInteriorArmNodeIsEnforcedByTheStarCountPushDown() {
      database.command("opencypher", "CREATE (:Bad {k:'x1'})");
      database.command("opencypher", "MATCH (b:Bad {k:'x1'}), (p:Post {k:'p1'}) CREATE (b)-[:VIA]->(p)");
      database.command("opencypher", "MATCH (a:Author {k:'a1'}), (b:Bad {k:'x1'}) CREATE (a)-[:LINK]->(b)");

      final String query = "MATCH (p:Post)<-[:VIA]-(:Bad)<-[:LINK]-(:Author), (p)-[:TAGGED]->(:Topic) RETURN count(*) AS c";
      assertThat(explainOf(query)).contains("COUNT STAR JOIN");
      assertThat(scalarOf(query)).isEqualTo(rowCountOf(
          "MATCH (p:Post)<-[:VIA]-(x:Bad)<-[:LINK]-(a:Author), (p)-[:TAGGED]->(t:Topic) RETURN p"));
    }

    // Regression: #6337
    /**
     * The other three tests all put the central variable at position 0 or the last position of its path
     * pattern, which builds a single {@code Arm} via {@code buildArmForward}/{@code buildArmBackward}. When the
     * central variable sits in the <em>interior</em> of a pattern instead, {@code tryDetectStarCountStar} splits
     * it into a {@code leftArm} and a {@code rightArm} from the same pattern - a third construction path the
     * label-decline loop has to cover too, since it runs once per pattern before that split, not once per arm.
     */
    @Test
    void aLabelledEndpointIsEnforcedWhenTheCentralNodeIsInterior() {
      database.command("opencypher", "CREATE (:Extra {k:'e1'})");
      database.command("opencypher", "MATCH (p:Post {k:'p1'}), (e:Extra {k:'e1'}) CREATE (p)-[:VIA]->(e)");

      // p sits between (:Author) and (:Topic) in the first pattern, so this one PathPattern alone yields both
      // a leftArm (back to :Author) and a rightArm (forward to :Topic); the second pattern only supplies p's
      // second occurrence so it counts as the central variable at all.
      final String query = "MATCH (:Author)-[:WROTE]->(p:Post)-[:TAGGED]->(:Topic), (p)-[:VIA]->() RETURN count(*) AS c";
      assertThat(explainOf(query)).contains("COUNT STAR JOIN");
      assertThat(scalarOf(query)).isEqualTo(rowCountOf(
          "MATCH (a:Author)-[:WROTE]->(p:Post)-[:TAGGED]->(t:Topic), (p)-[:VIA]->(e) RETURN p"));
    }

    // Regression: #6337
    /**
     * The same scenarios on a Graph Analytical View, the path LSQB takes. The {@code WROTE} label really filters (a Bot
     * writes the post too), so the arm gets a filtered degree; the {@code TAGGED} label is implied (only Posts tag Topics
     * here) and keeps the plain degree. Both have to give the materialized pipeline's answer.
     */
    @Test
    void labelledArmsAreEnforcedOnTheCsrPathToo() {
      createView();
      final String filtering = "MATCH (p:Post)<-[:WROTE]-(:Author), (p)-[:TAGGED]->(:Topic) RETURN count(*) AS c";
      assertThat(explainOf(filtering)).contains("COUNT STAR JOIN");
      assertThat(scalarOf(filtering)).isEqualTo(1);

      final String implied = "MATCH (p:Post)-[:TAGGED]->(:Topic), (p)<-[:WROTE]-() RETURN count(*) AS c";
      assertThat(explainOf(implied)).contains("COUNT STAR JOIN");
      assertThat(scalarOf(implied)).isEqualTo(rowCountOf("MATCH (p:Post)-[:TAGGED]->(t:Topic), (p)<-[:WROTE]-(w) RETURN p"));

      final String optional = "MATCH (p:Post)-[:TAGGED]->(:Topic) OPTIONAL MATCH (p)<-[:WROTE]-(:Author) RETURN count(*) AS c";
      assertThat(scalarOf(optional)).isEqualTo(rowCountOf("MATCH (p:Post)-[:TAGGED]->(t:Topic) OPTIONAL MATCH (p)<-[:WROTE]-(a:Author) RETURN p"));

      final String bots = "MATCH (p:Post)-[:TAGGED]->(:Topic), (p)<-[:WROTE]-(:Bot) RETURN count(*) AS c";
      assertThat(scalarOf(bots)).isEqualTo(1);

      final String none = "MATCH (p:Post)-[:TAGGED]->(:Topic), (p)<-[:WROTE]-(:Topic) RETURN count(*) AS c";
      assertThat(scalarOf(none)).isZero();
    }

    // Regression: #6337
    /** A label the schema does not know matches nothing (a mandatory arm) or leaves the optional row alone. */
    @Test
    void anUnknownEndpointLabelMatchesNothing() {
      createView();
      assertThat(scalarOf("MATCH (p:Post)-[:TAGGED]->(:Topic), (p)<-[:WROTE]-(:Ghost) RETURN count(*) AS c")).isZero();
      assertThat(scalarOf("MATCH (p:Post)-[:TAGGED]->(:Topic) OPTIONAL MATCH (p)<-[:WROTE]-(:Ghost) RETURN count(*) AS c")).isEqualTo(1);
    }

    private void createView() {
      database.command("sql", "CREATE GRAPH ANALYTICAL VIEW gav6337 VERTEX TYPES (Author, Bot, Post, Topic) "
          + "EDGE TYPES (WROTE, TAGGED)");
      final var view = com.arcadedb.graph.olap.GraphAnalyticalViewRegistry.get(database, "gav6337");
      final long deadline = System.currentTimeMillis() + 60_000;
      while (!view.isReady() && System.currentTimeMillis() < deadline)
        Thread.onSpinWait();
      assertThat(view.isReady()).isTrue();
    }

    // ===================================================================================================
    // helpers
    // ===================================================================================================

    private long scalarOf(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        assertThat(rs.hasNext()).as(query).isTrue();
        return ((Number) rs.next().getProperty("c")).longValue();
      }
    }

    private int rowCountOf(final String query) {
      int count = 0;
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext()) {
          rs.next();
          count++;
        }
      }
      return count;
    }

    private String explainOf(final String query) {
      try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query)) {
        assertThat(rs.hasNext()).as(query).isTrue();
        return rs.next().getProperty("executionPlanAsString");
      }
    }
  }

  /**
   * Regression tests for issue #12726: the COUNT STAR JOIN push-down took a label written on the central variable
   * only inside an OPTIONAL MATCH as the type of central node to enumerate, so it counted the B nodes instead of
   * every row the mandatory MATCH produces. Each count is checked against the row pipeline for the same pattern.
   */
  @Nested
  class OptionalLabelCountStar extends TestHelper {

    @Override
    protected void beginTest() {
      database.getSchema().createEdgeType("R");
      database.command("opencypher", "CREATE (:C {id: 0}), (:C {id: 1}), (:B {id: 2})");
    }

    // Regression: #12726
    @Test
    void anOptionalOnlyLabelDoesNotFilterTheCentralNode() {
      assertCountMatchesRows("MATCH (n0) OPTIONAL MATCH (n0:B)-[:R]->(n1)", 3);
      assertThat(single("MATCH (n0) OPTIONAL MATCH (n0:B)-[:R]->(n1) RETURN count(n0) AS c")).isEqualTo(3L);
    }

    // Regression: #12726
    @Test
    void anOptionalWhereLabelDoesNotFilterTheCentralNode() {
      assertCountMatchesRows("MATCH (n0) OPTIONAL MATCH (n0)-[:R]->(n1) WHERE n0:B", 3);
    }

    // Regression: #12726
    @Test
    void aLabelRepeatedFromTheMandatoryClauseKeepsThePushDown() {
      final String query = "MATCH (n0:B) OPTIONAL MATCH (n0:B)-[:R]->(n1)";
      assertCountMatchesRows(query, 1);
      assertThat(explainOf(query + " RETURN count(*) AS c")).contains("COUNT STAR JOIN");
    }

    // Regression: #12726
    @Test
    void aLabelConflictingWithTheMandatoryClause() {
      assertCountMatchesRows("MATCH (n0:C) OPTIONAL MATCH (n0:B)-[:R]->(n1)", 2);
    }

    // Regression: #12726
    @Test
    void withEdges() {
      database.transaction(() -> database.command("opencypher",
          "MATCH (b:B), (c:C) CREATE (b)-[:R]->(c)"));
      assertCountMatchesRows("MATCH (n0) OPTIONAL MATCH (n0:B)-[:R]->(n1)", 4);
      assertCountMatchesRows("MATCH (n0) OPTIONAL MATCH (n0)-[:R]->(n1) WHERE n0:B", 4);
      assertCountMatchesRows("MATCH (n0:B) OPTIONAL MATCH (n0:B)-[:R]->(n1)", 2);
      assertCountMatchesRows("MATCH (n0:C) OPTIONAL MATCH (n0:B)-[:R]->(n1)", 2);
    }

    // Regression: #12726
    /**
     * The degree product scores an OPTIONAL arm as max(1, degree) per central vertex, which only stands for the rows when
     * a mandatory clause bound the central node BEFORE the OPTIONAL clause. A leading OPTIONAL clause binds it itself, and
     * the mandatory clause after it keeps only the rows it reached, wherever the label is written.
     */
    @Test
    void aLeadingOptionalClauseIsNotAnOptionalArm() {
      database.getSchema().createEdgeType("S");
      database.getSchema().createEdgeType("T");
      database.transaction(() -> database.command("opencypher",
          "CREATE (a:A)-[:S]->(b1:B), (b2:B), (b1)-[:T]->(:C), (b2)-[:T]->(:C)"));

      assertCountMatchesRows("OPTIONAL MATCH (x:A)-[:S]->(y:B) MATCH (y)-[:T]->(z)", "x, y, z", 1);
      assertCountMatchesRows("OPTIONAL MATCH (x:A)-[:S]->(y) MATCH (y:B)-[:T]->(z)", "x, y, z", 1);
      assertCountMatchesRows("OPTIONAL MATCH (x)-[:S]->(y:B) MATCH (y:B)-[:T]->(z)", "x, y, z", 1);
      // no S edge leaves a C node: the leading OPTIONAL clause yields one row with y null, which the MATCH then drops
      assertCountMatchesRows("OPTIONAL MATCH (x:C)-[:S]->(y:B) MATCH (y:B)-[:T]->(z)", "x, y, z", 0);
    }

    // Regression: #12726
    @Test
    void aLeadingOptionalLabelMissingFromTheSchemaCountsNothing() {
      database.getSchema().createEdgeType("S");
      database.transaction(() -> database.command("opencypher", "CREATE (:A)-[:S]->(:B)"));

      assertCountMatchesRows("OPTIONAL MATCH (x:Nope) MATCH (x)-[:S]->(b:B)", "x, b", 0);
    }

    // Regression: #12726
    /** An inline WHERE on the central node of an OPTIONAL clause decides whether that arm matched, never whether the row exists. */
    @Test
    void anInlineWhereOnTheOptionalCentralNodeIsAConditionOfTheArm() {
      database.transaction(() -> database.command("opencypher", "MATCH (b:B), (c:C) CREATE (b)-[:R]->(c)"));

      assertCountMatchesRows("MATCH (n0:B) OPTIONAL MATCH (n0:B WHERE n0.id = 99)-[:R]->(n1)", 1);
      assertCountMatchesRows("MATCH (n0:B) OPTIONAL MATCH (n0:B WHERE n0.id = 2)-[:R]->(n1)", 2);
    }

    private void assertCountMatchesRows(final String pattern, final long expected) {
      assertCountMatchesRows(pattern, "n0, n1", expected);
    }

    private void assertCountMatchesRows(final String pattern, final String projection, final long expected) {
      assertThat(single(pattern + " RETURN count(*) AS c")).as(pattern).isEqualTo(expected);
      long rows = 0;
      try (final ResultSet rs = database.query("opencypher", pattern + " RETURN " + projection)) {
        while (rs.hasNext()) {
          rs.next();
          rows++;
        }
      }
      assertThat(rows).as(pattern).isEqualTo(expected);
    }

    private long single(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        return ((Number) rs.next().getProperty("c")).longValue();
      }
    }

    private String explainOf(final String query) {
      try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query)) {
        assertThat(rs.hasNext()).as(query).isTrue();
        return rs.next().getProperty("executionPlanAsString");
      }
    }
  }

  /**
   * Regression tests for #11583: {@code OPTIONAL MATCH (bound)-[:T]-(counted) WITH keys, count(counted)} and its chained
   * form over two OPTIONAL MATCH clauses were answered by counting the edges of the given types, whatever was at their
   * other end: a label on the counted or intermediate node, a label written as {@code WHERE c:Chunk}, a label re-stated on
   * the bound node and an inline relationship {@code WHERE} were all dropped. The counted node's label (and the chained
   * form's intermediate label) is now applied by the count; the other filters keep the statement on the general plan. Each
   * statement is checked with and without a Graph Analytical View, which the count reads when it maps the vertex.
   */
  @Nested
  class OptionalMatchCountLabels extends TestHelper {

    /** Statement, expected count of the only Entity / Record row, whether the count rewrite still answers it. */
    private static final Object[][] CASES = {
        { "MATCH (e:Entity) OPTIONAL MATCH (e)<-[:MENTIONS]-(c:Chunk) WITH e, count(c) AS occ RETURN occ", 1L, true },
        { "MATCH (e:Entity) OPTIONAL MATCH (c:Chunk)-[:MENTIONS]->(e) WITH e, count(c) AS occ RETURN occ", 1L, true },
        { "MATCH (e:Entity) OPTIONAL MATCH (e)-[:MENTIONS]-(c:Chunk) WITH e, count(c) AS occ RETURN occ", 1L, true },
        { "MATCH (e:Entity) OPTIONAL MATCH (e)<-[:MENTIONS]-(c) WHERE c:Chunk WITH e, count(c) AS occ RETURN occ", 1L, true },
        { "MATCH (e:Entity) OPTIONAL MATCH (e)<-[:MENTIONS]-(c:Nope) WITH e, count(c) AS occ RETURN occ", 0L, true },
        { "MATCH (e:Entity) OPTIONAL MATCH (e)<-[:MENTIONS]-(c) WITH e, count(c) AS occ RETURN occ", 2L, true },
        { "MATCH (e:Entity) OPTIONAL MATCH (e)<-[m:MENTIONS WHERE m.w = 1]-(c) WITH e, count(c) AS occ RETURN occ", 1L, false },
        { "MATCH (e:Entity) OPTIONAL MATCH (e:Archived)<-[:MENTIONS]-(c) WITH e, count(c) AS occ RETURN occ", 0L, false },
        { "MATCH (e:Entity) OPTIONAL MATCH (e)<-[:MENTIONS]-(c:Chunk|Note) WITH e, count(c) AS occ RETURN occ", 2L, false },
        { "MATCH (e:Entity) OPTIONAL MATCH (e)<-[:MENTIONS]-(c WHERE c.id = 3) WITH e, count(c) AS occ RETURN occ", 1L, false },
        // chained: the intermediate label of the first hop and the target label of the second
        { "MATCH (r:Record) OPTIONAL MATCH (r)<-[:OF_RECORD]-(c:Chunk) OPTIONAL MATCH (c)-[:MENTIONS]->(e:Entity) "
            + "WITH r, count(e) AS occ RETURN occ", 1L, true },
        { "MATCH (r:Record) OPTIONAL MATCH (r)<-[:OF_RECORD]-(c) OPTIONAL MATCH (c)-[:MENTIONS]->(e:Entity) "
            + "WITH r, count(e) AS occ RETURN occ", 2L, true },
        { "MATCH (r:Record) OPTIONAL MATCH (r)<-[:OF_RECORD]-(c:Chunk) OPTIONAL MATCH (c)-[:MENTIONS]->(e) "
            + "WITH r, count(e) AS occ RETURN occ", 2L, true },
        { "MATCH (r:Record) OPTIONAL MATCH (r)<-[:OF_RECORD]-(c) OPTIONAL MATCH (c)-[:MENTIONS]->(e) "
            + "WITH r, count(e) AS occ RETURN occ", 3L, true },
        { "MATCH (r:Record) OPTIONAL MATCH (r)<-[:OF_RECORD]-(c) OPTIONAL MATCH (c:Chunk)-[:MENTIONS]->(e) "
            + "WITH r, count(e) AS occ RETURN occ", 2L, false },
        { "MATCH (r:Record) OPTIONAL MATCH (r)<-[:OF_RECORD]-(c) OPTIONAL MATCH (c)-[m:MENTIONS WHERE m.w = 2]->(e) "
            + "WITH r, count(e) AS occ RETURN occ", 1L, false } };

    @Override
    protected void beginTest() {
      database.transaction(() -> database.command("opencypher", """
          CREATE (e:Entity {id: 1}), (c:Chunk {id: 2}), (n:Note {id: 3}), (r:Record {id: 4}),
                 (c)-[:MENTIONS {w: 1}]->(e), (n)-[:MENTIONS {w: 2}]->(e),
                 (c)-[:OF_RECORD]->(r), (n)-[:OF_RECORD]->(r), (c)-[:MENTIONS]->(:Topic {id: 5})"""));
    }

    // Regression: #11583
    @Test
    void countsApplyTheLabelsAndPredicatesOfThePattern() {
      for (final Object[] testCase : CASES) {
        final String query = (String) testCase[0];
        assertThat(count(query)).as(query).isEqualTo(testCase[1]);
        assertThat(plan(query).contains("COUNT EDGES OPTIMIZATION") || plan(query).contains("COUNT CHAINED EDGES OPTIMIZATION"))
            .as("rewritten: %s", query).isEqualTo(testCase[2]);
      }
    }

    // Regression: #11583
    @Test
    void countsApplyTheLabelsThroughAGraphAnalyticalView() {
      database.command("sql", "CREATE GRAPH ANALYTICAL VIEW gav11583");
      final GraphAnalyticalView view = GraphAnalyticalViewRegistry.get(database, "gav11583");
      final long deadline = System.currentTimeMillis() + 60_000;
      while (!view.isReady() && System.currentTimeMillis() < deadline)
        Thread.onSpinWait();
      assertThat(view.isReady()).isTrue();

      for (final Object[] testCase : CASES) {
        final String query = (String) testCase[0];
        assertThat(count(query)).as("with a view: %s", query).isEqualTo(testCase[1]);
      }
    }

    // Regression: #11583
    @Test
    void sameCountsAsTheAggregationInReturn() {
      for (final Object[] testCase : CASES) {
        final String query = ((String) testCase[0]).replace(" WITH e, count(c) AS occ RETURN occ", " RETURN count(c) AS occ")
            .replace(" WITH r, count(e) AS occ RETURN occ", " RETURN count(e) AS occ");
        assertThat(query).doesNotContain("WITH");
        assertThat(count(query)).as(query).isEqualTo(testCase[1]);
      }
    }

    // Regression: #11583
    /** Undirected self loop on a vertex that carries the counted label: one relationship, counted once on each labelled path. */
    @Test
    void anUndirectedSelfLoopOnALabelledEndIsCountedOnce() {
      database.transaction(() -> database.command("opencypher",
          "CREATE (s:Loopy {id: 10}), (s)-[:LOOPS]->(s), (s)-[:LOOPS]->(:Chunk {id: 11})"));
      final Object[][] cases = {
          { "MATCH (e:Loopy) OPTIONAL MATCH (e)-[:LOOPS]-(c:Loopy) WITH e, count(c) AS occ RETURN occ", 1L },
          { "MATCH (e:Loopy) OPTIONAL MATCH (e)-[:LOOPS]-(c:Chunk) WITH e, count(c) AS occ RETURN occ", 1L },
          { "MATCH (e:Loopy) OPTIONAL MATCH (e)-[:LOOPS]-(c) WITH e, count(c) AS occ RETURN occ", 2L } };
      checkWithAndWithoutView(cases, "gav11583loop");
    }

    // Regression: #11583
    /** A subtype-labelled neighbour counts for the parent label, and a unidirectional edge type counts on its incoming side. */
    @Test
    void aSubtypeNeighbourAndAUnidirectionalEdgeTypeAreCounted() {
      database.command("sql", "CREATE VERTEX TYPE SubChunk EXTENDS Chunk");
      database.command("sql", "CREATE EDGE TYPE Uni UNIDIRECTIONAL");
      database.transaction(() -> {
        database.command("opencypher", "CREATE (t:Target {id: 20}), (:SubChunk {id: 21})-[:MENTIONS]->(t), "
            + "(:Chunk {id: 22})-[:MENTIONS]->(t), (:Note {id: 23})-[:MENTIONS]->(t)");
        database.command("opencypher", "CREATE (t:Target2 {id: 30}), (:Chunk {id: 31})-[:Uni]->(t), (:Note {id: 32})-[:Uni]->(t)");
      });
      final Object[][] cases = {
          { "MATCH (t:Target) OPTIONAL MATCH (t)<-[:MENTIONS]-(c:Chunk) WITH t, count(c) AS occ RETURN occ", 2L },
          { "MATCH (t:Target) OPTIONAL MATCH (t)<-[:MENTIONS]-(c:SubChunk) WITH t, count(c) AS occ RETURN occ", 1L },
          { "MATCH (t:Target) OPTIONAL MATCH (t)-[:MENTIONS]-(c:Chunk) WITH t, count(c) AS occ RETURN occ", 2L },
          { "MATCH (t:Target2) OPTIONAL MATCH (t)<-[:Uni]-(c:Chunk) WITH t, count(c) AS occ RETURN occ", 1L },
          { "MATCH (t:Target2) OPTIONAL MATCH (t)-[:Uni]-(c:Chunk) WITH t, count(c) AS occ RETURN occ", 1L },
          { "MATCH (t:Target2) OPTIONAL MATCH (t)<-[:Uni]-(c) WITH t, count(c) AS occ RETURN occ", 2L } };
      checkWithAndWithoutView(cases, "gav11583sub");
    }

    private void checkWithAndWithoutView(final Object[][] cases, final String viewName) {
      for (final Object[] testCase : cases)
        assertThat(count((String) testCase[0])).as((String) testCase[0]).isEqualTo(testCase[1]);

      database.command("sql", "CREATE GRAPH ANALYTICAL VIEW " + viewName);
      final GraphAnalyticalView view = GraphAnalyticalViewRegistry.get(database, viewName);
      final long deadline = System.currentTimeMillis() + 60_000;
      while (!view.isReady() && System.currentTimeMillis() < deadline)
        Thread.onSpinWait();
      assertThat(view.isReady()).isTrue();

      for (final Object[] testCase : cases)
        assertThat(count((String) testCase[0])).as("with a view: %s", testCase[0]).isEqualTo(testCase[1]);
    }

    private long count(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        return rs.next().<Number>getProperty("occ").longValue();
      }
    }

    private String plan(final String query) {
      try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query)) {
        return rs.getExecutionPlan().get().prettyPrint(0, 2);
      }
    }
  }

  /**
   * Regression tests for #11599: with a Graph Analytical View over the anchor, a grouped one-hop count whose counted node
   * carries a label that names no type, {@code MATCH (a:A)-[:R]->(b:Nope) RETURN a.id, count(b)}, failed with
   * "Type with name 'Nope' was not found". A label no type carries matches no node, so the statement returns no rows, as
   * it does without the view.
   */
  @Nested
  class GAVGroupedCountUnknownLabel extends TestHelper {

    private static final String[] QUERIES = {
        "MATCH (a:A)-[:R]->(b:Nope) RETURN a.id AS k, count(b) AS c",
        "MATCH (a:A)-[:R]->(b:Nope) RETURN a.id AS k, count(*) AS c",
        "MATCH (b:Nope)<-[:R]-(a:A) RETURN a.id AS k, a.id + 1 AS k2, count(b) AS c" };

    @Override
    protected void beginTest() {
      database.transaction(() -> database.command("opencypher", "CREATE (:A {id: 1})-[:R]->(:A {id: 2})"));
    }

    // Regression: #11599
    @Test
    void unknownCountedLabelReturnsNoRowsWithTheView() {
      for (final String query : QUERIES)
        assertThat(rows(query)).as(query).isEmpty();

      createView();

      for (final String query : QUERIES) {
        assertThat(plan(query)).as(query).contains("COUNT EDGES RETURN");
        assertThat(rows(query)).as(query).isEmpty();
      }
    }

    // Regression: #11599
    @Test
    void knownCountedLabelStillCountedWithTheView() {
      createView();
      assertThat(rows("MATCH (a:A)-[:R]->(b:A) RETURN a.id AS k, count(b) AS c")).containsExactly(Map.of("k", 1L, "c", 1L));
    }

    private void createView() {
      database.command("sql", "CREATE GRAPH ANALYTICAL VIEW gav11599");
      final GraphAnalyticalView view = GraphAnalyticalViewRegistry.get(database, "gav11599");
      final long deadline = System.currentTimeMillis() + 60_000;
      while (!view.isReady() && System.currentTimeMillis() < deadline)
        Thread.onSpinWait();
      assertThat(view.isReady()).isTrue();
    }

    private String plan(final String query) {
      try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query)) {
        return rs.getExecutionPlan().get().prettyPrint(0, 2);
      }
    }

    private List<Map<String, Object>> rows(final String query) {
      final List<Map<String, Object>> out = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext()) {
          final Result r = rs.next();
          out.add(Map.of("k", r.<Number>getProperty("k").longValue(), "c", r.<Number>getProperty("c").longValue()));
        }
      }
      return out;
    }
  }

  /**
   * Regression tests for issue #6431: {@code tryDetectStarCountStar}'s two node-label decline checks
   * - the central-variable one (issue #6322) and the arm-endpoint one (issue #6337) - gated only on
   * {@code node.hasLabels()}. Neither checked {@code node.hasProperties()} or {@code node.hasDynamicLabels()},
   * so an inline property filter (e.g. {@code {status:'active'}}) or a dynamic label on the central variable
   * or an arm node was silently dropped, exactly the same over-count class as #6337 fixed for plain labels -
   * {@code DegreeProductOp.Arm} has no way to check either.
   * <p>
   * In practice the top-level {@code hasInlineNodePropertyOrDynamicLabel()} guard in
   * {@code tryOptimizeCountStar} (added for issue #5071, which predates #6337) already declines the whole
   * push-down before any detector - including the star one - runs, whenever any node in the statement carries
   * an inline property or a dynamic label. So the silent over-count this issue describes is not reachable on
   * current {@code main}: these tests pass before and after the {@code tryDetectStarCountStar} change. The
   * change adds the same {@code hasProperties()}/{@code hasDynamicLabels()} decline directly to
   * {@code tryDetectStarCountStar} anyway (matching the pair-join and chain-hop detectors, which check both
   * at their own level rather than relying solely on the outer guard), so the detector stays correct on its
   * own if the outer guard's scope or placement ever changes.
   * <p>
   * Since issue #9595 an inline property map of constants is no longer something the operator cannot check: the star
   * count applies it per vertex, on the central node and on an arm endpoint, so those two shapes keep the push-down and
   * are pinned here to the same answers. A dynamic label is still declined.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class StarCountProperty extends TestHelper {

    @Override
    protected void beginTest() {
      database.command("opencypher", "CREATE (:Author {k:'a1', status:'active'})");
      database.command("opencypher", "CREATE (:Author {k:'a2', status:'inactive'})");
      database.command("opencypher", "CREATE (:Post {k:'p1', status:'published'})");
      database.command("opencypher", "CREATE (:Post {k:'p2', status:'draft'})");
      database.command("opencypher", "CREATE (:Topic {k:'t1'})");

      // p1 is written by the INACTIVE author; p2 is written by the ACTIVE author.
      database.command("opencypher", "MATCH (a:Author {k:'a2'}), (p:Post {k:'p1'}) CREATE (a)-[:WROTE]->(p)");
      database.command("opencypher", "MATCH (a:Author {k:'a1'}), (p:Post {k:'p2'}) CREATE (a)-[:WROTE]->(p)");
      database.command("opencypher", "MATCH (p:Post {k:'p1'}), (t:Topic {k:'t1'}) CREATE (p)-[:TAGGED]->(t)");
      database.command("opencypher", "MATCH (p:Post {k:'p2'}), (t:Topic {k:'t1'}) CREATE (p)-[:TAGGED]->(t)");
    }

    // Regression: #6431
    /**
     * Only {@code a1} is an active Author; {@code a2}, who wrote the tagged post {@code p1}, is inactive. The
     * degree product counted the in-degree of {@code WROTE} on each tagged Post - 1 for both p1 and p2 - with no way
     * to check the {@code status} property on the arm endpoint, so it would have over-counted p1 too. Since issue #9595
     * it checks it, once per author.
     */
    @Test
    void aPropertyFilteredArmEndpointIsAppliedByTheStarCount() {
      final String query = "MATCH (p:Post)<-[:WROTE]-(a:Author {status:'active'}), (p)-[:TAGGED]->(:Topic) RETURN count(*) AS c";
      assertThat(explainOf(query)).contains("COUNT STAR JOIN").contains("{status: active}");
      assertThat(scalarOf(query)).isEqualTo(1);
      assertThat(scalarOf(query)).isEqualTo(rowCountOf(
          "MATCH (p:Post)<-[:WROTE]-(a:Author {status:'active'}), (p)-[:TAGGED]->(t:Topic) RETURN p"));
    }

    // Regression: #6431
    /**
     * The same gap on the central variable itself: only {@code p1} is published, but the degree product enumerated
     * every {@code Post} that is the central variable's label, with no way to check the {@code status} property filter
     * written directly on it. Since issue #9595 it checks it on each central node.
     */
    @Test
    void aPropertyFilteredCentralVariableIsAppliedByTheStarCount() {
      final String query = "MATCH (p:Post {status:'published'})<-[:WROTE]-(:Author), (p)-[:TAGGED]->(:Topic) RETURN count(*) AS c";
      assertThat(explainOf(query)).contains("COUNT STAR JOIN").contains("central: Post {status: published}");
      assertThat(scalarOf(query)).isEqualTo(1);
      assertThat(scalarOf(query)).isEqualTo(rowCountOf(
          "MATCH (p:Post {status:'published'})<-[:WROTE]-(a:Author), (p)-[:TAGGED]->(t:Topic) RETURN p"));
    }

    // Regression: #6431
    /** A dynamic label on an arm endpoint is just as unenforceable by the degree product as a static one. */
    @Test
    void aDynamicallyLabelledArmEndpointDeclinesTheStarCountPushDown() {
      final String query = "MATCH (p:Post)<-[:WROTE]-(:$($armLabel)), (p)-[:TAGGED]->(:Topic) RETURN count(*) AS c";
      final Map<String, Object> params = Map.of("armLabel", "Author");
      assertThat(explainOf(query, params)).doesNotContain("COUNT STAR JOIN");
      assertThat(scalarOf(query, params)).isEqualTo(2);
      assertThat(scalarOf(query, params)).isEqualTo(rowCountOf(
          "MATCH (p:Post)<-[:WROTE]-(a:Author), (p)-[:TAGGED]->(t:Topic) RETURN p"));
    }

    // Regression: #6431
    /** A dynamic label on the central variable is just as unenforceable by the degree product as a static one. */
    @Test
    void aDynamicallyLabelledCentralVariableDeclinesTheStarCountPushDown() {
      final String query = "MATCH (p:$($centralLabel))<-[:WROTE]-(:Author), (p)-[:TAGGED]->(:Topic) RETURN count(*) AS c";
      final Map<String, Object> params = Map.of("centralLabel", "Post");
      assertThat(explainOf(query, params)).doesNotContain("COUNT STAR JOIN");
      assertThat(scalarOf(query, params)).isEqualTo(2);
      assertThat(scalarOf(query, params)).isEqualTo(rowCountOf(
          "MATCH (p:Post)<-[:WROTE]-(a:Author), (p)-[:TAGGED]->(t:Topic) RETURN p"));
    }

    // ===================================================================================================
    // helpers
    // ===================================================================================================

    private long scalarOf(final String query) {
      return scalarOf(query, Map.of());
    }

    private long scalarOf(final String query, final Map<String, Object> params) {
      try (final ResultSet rs = database.query("opencypher", query, params)) {
        assertThat(rs.hasNext()).as(query).isTrue();
        return ((Number) rs.next().getProperty("c")).longValue();
      }
    }

    private int rowCountOf(final String query) {
      int count = 0;
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext()) {
          rs.next();
          count++;
        }
      }
      return count;
    }

    private String explainOf(final String query) {
      return explainOf(query, Map.of());
    }

    private String explainOf(final String query, final Map<String, Object> params) {
      try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query, params)) {
        assertThat(rs.hasNext()).as(query).isTrue();
        return rs.next().getProperty("executionPlanAsString");
      }
    }
  }
}
