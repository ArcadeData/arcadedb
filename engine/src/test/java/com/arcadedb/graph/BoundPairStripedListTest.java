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
package com.arcadedb.graph;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.RID;
import com.arcadedb.engine.PageManager;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link GraphEngine#getEdgesConnectedTo} on a striped super-node list (#5156) reads only the stripe of each generation
 * that can hold the far end (issue #14851). The edges to one neighbour sit in one stripe per generation, but both the
 * race that picks the shorter end and the walk itself loaded the head of every stripe on every probe, so a Cypher
 * {@code EXISTS { (hub)-[:R]->(leaf) }} paid the hub's stripe count once per row.
 * <p>
 * The cost tests compare a hub striped over 2 stripes with one striped over 32: before the fix the probe loaded one
 * chain head per stripe, 30 more pages on the wider hub; after it the two read the same pages. The 2 pages of slack in
 * their assertions are for where the two hubs' records and chunks happen to fall, never for a stripe: widening it would
 * hide the defect it is there to catch, so a red run means something reads more, not that the bound is tight.
 */
class BoundPairStripedListTest extends TestHelper {
  private static final int DEGREE = 2_000;

  /** Hub to leaf: the race reads the hub's list, the walk the leaf's. */
  @Test
  void probeCostDoesNotGrowWithTheStripeCount() {
    final RID[] narrow = stripedHubWithLeaf("H2", 2);
    final RID[] wide = stripedHubWithLeaf("H32", 32);
    for (final Vertex.DIRECTION direction : new Vertex.DIRECTION[] { Vertex.DIRECTION.OUT, Vertex.DIRECTION.BOTH }) {
      final long narrowPages = probePages(narrow[0], direction, narrow[1], 1);
      final long widePages = probePages(wide[0], direction, wide[1], 1);
      assertThat(widePages).as("%s: pages read probing a hub over 32 stripes, against %d over 2 stripes", direction, narrowPages)
          .isLessThanOrEqualTo(narrowPages + 2);
    }
  }

  /**
   * Two striped hubs: the race steps both lists before the walk reads one. It used to step each whole list, opening the head
   * of every stripe of both; it now counts the neighbour's stripe of each generation, what the walk reads, so the cost does
   * not grow with the stripe count of either hub.
   */
  @Test
  void probeCostBetweenTwoStripedHubsDoesNotGrowWithTheStripeCount() {
    final RID[] narrow = twoStripedHubs("P2", 2);
    final RID[] wide = twoStripedHubs("P32", 32);
    for (final Vertex.DIRECTION direction : new Vertex.DIRECTION[] { Vertex.DIRECTION.OUT, Vertex.DIRECTION.BOTH }) {
      final long narrowPages = probePages(narrow[0], direction, narrow[1], 1);
      final long widePages = probePages(wide[0], direction, wide[1], 1);
      assertThat(widePages).as("%s: pages read probing between two hubs over 32 stripes, against %d over 2 stripes", direction,
          narrowPages).isLessThanOrEqualTo(narrowPages + 2);
    }
  }

  /** A self loop is read off the hub itself, so this is the walk of the striped list, with no race to shorten it. */
  @Test
  void walkOfTheStripedSourceCostDoesNotGrowWithTheStripeCount() {
    final RID[] narrow = stripedHubWithLeaf("H2", 2);
    final RID[] wide = stripedHubWithLeaf("H32", 32);
    for (final Vertex.DIRECTION direction : new Vertex.DIRECTION[] { Vertex.DIRECTION.OUT, Vertex.DIRECTION.IN }) {
      final long narrowPages = probePages(narrow[0], direction, narrow[0], 1);
      final long widePages = probePages(wide[0], direction, wide[0], 1);
      assertThat(widePages).as("%s: pages read walking a hub over 32 stripes, against %d over 2 stripes", direction, narrowPages)
          .isLessThanOrEqualTo(narrowPages + 2);
    }
  }

  /**
   * Two striped hubs joined before and after their promotion, by parallel edges of both directions, lightweight ones
   * among them: every generation of both lists holds part of the pair. Each probe returns what a walk of the named end's
   * whole list keeps, from both ends, in every direction.
   */
  @Test
  void answersAsTheWalkBetweenTwoStripedHubs() {
    database.getConfiguration().setValue(GlobalConfiguration.GRAPH_SUPERNODE_THRESHOLD, 100);
    database.command("sql", "CREATE VERTEX TYPE N");
    database.command("sql", "CREATE EDGE TYPE T");
    database.command("sql", "CREATE EDGE TYPE L LIGHTWEIGHT");
    final RID[] ends = new RID[2];
    database.transaction(() -> {
      final MutableVertex a = database.newVertex("N").save();
      final MutableVertex b = database.newVertex("N").save();
      a.newEdge("T", b, "p", 0);
      b.newEdge("T", a, "p", 1);
      a.newEdge("L", b);
      for (int i = 0; i < DEGREE; i++) {
        final MutableVertex filler = database.newVertex("N").save();
        a.newEdge("T", filler);
        filler.newEdge("T", a);
        b.newEdge("T", filler);
        filler.newEdge("T", b);
      }
      a.newEdge("T", b, "p", 2);
      a.newEdge("T", b, "p", 3);
      b.newEdge("T", a, "p", 4);
      a.newEdge("L", b);
      ends[0] = a.getIdentity();
      ends[1] = b.getIdentity();
    });

    database.transaction(() -> {
      final VertexInternal a = (VertexInternal) ends[0].asVertex();
      final VertexInternal b = (VertexInternal) ends[1].asVertex();
      for (final Vertex.DIRECTION d : new Vertex.DIRECTION[] { Vertex.DIRECTION.OUT, Vertex.DIRECTION.IN })
        assertThat(engine().getEdgeHeadChunk(a, d)).as("a %s", d).isInstanceOf(StripedEdgeList.class);
      assertSameAsWalk(a, b);
      assertSameAsWalk(b, a);

      // INSIDE THE TRANSACTION THAT ADDS IT, THE NEW EDGE IS FOUND FROM EITHER END
      a.modify().newEdge("T", b, "p", 5);
      assertThat(drain(engine().getEdgesConnectedTo(a, Vertex.DIRECTION.OUT, b, "T"))).hasSize(4);
      assertThat(drain(engine().getEdgesConnectedTo(b, Vertex.DIRECTION.IN, a, "T"))).hasSize(4);
      assertSameAsWalk(a, b);
      assertSameAsWalk(b, a);
    });
  }

  /** The Cypher existential subquery goes through the probe, and answers the same written from either end. */
  @Test
  void cypherExistsSubqueryOnAStripedHub() {
    database.getConfiguration().setValue(GlobalConfiguration.GRAPH_SUPERNODE_THRESHOLD, 100);
    database.command("sql", "CREATE VERTEX TYPE H");
    database.command("sql", "CREATE VERTEX TYPE M");
    database.command("sql", "CREATE EDGE TYPE R");
    database.transaction(() -> {
      database.command("opencypher", "CREATE (:H)");
      database.command("opencypher", "MATCH (h:H) UNWIND range(0, 499) AS i CREATE (h)-[:R]->(:M {k: i})");
      database.command("opencypher", "UNWIND range(0, 9) AS i CREATE (:M {k: -1})");
    });
    assertThat(count("MATCH (h:H) MATCH (m:M) WHERE EXISTS { (h)-[:R]->(m) } RETURN count(*) AS c")).isEqualTo(500L);
    assertThat(count("MATCH (h:H) MATCH (m:M) WHERE EXISTS { (m)<-[:R]-(h) } RETURN count(*) AS c")).isEqualTo(500L);
    assertThat(count("MATCH (h:H) MATCH (m:M) WHERE EXISTS { MATCH (m)-[:R]->(h) } RETURN count(*) AS c")).isEqualTo(0L);
    assertThat(count("MATCH (h:H) MATCH (m:M) WHERE NOT EXISTS { (h)-[:R]->(m) } RETURN count(*) AS c")).isEqualTo(10L);
    assertThat(count("MATCH (h:H) MATCH (m:M) WHERE EXISTS { (h)-[:R]-(m) } RETURN count(*) AS c")).isEqualTo(500L);
  }

  /**
   * A hub of vertex type {@code type} (the stripe pool is per vertex type) promoted over {@code stripes} stripes, with a
   * leaf joined after the promotion and a self loop, so both sit in one stripe of the newest generation.
   */
  private RID[] stripedHubWithLeaf(final String type, final int stripes) {
    database.getConfiguration().setValue(GlobalConfiguration.GRAPH_SUPERNODE_THRESHOLD, 100);
    database.getConfiguration().setValue(GlobalConfiguration.GRAPH_SUPERNODE_STRIPES, stripes);
    if (!database.getSchema().existsType("N"))
      database.command("sql", "CREATE VERTEX TYPE N");
    if (!database.getSchema().existsType("T"))
      database.command("sql", "CREATE EDGE TYPE T");
    database.command("sql", "CREATE VERTEX TYPE " + type);
    final RID[] ends = new RID[2];
    database.transaction(() -> {
      final MutableVertex hub = database.newVertex(type).save();
      final MutableVertex leaf = database.newVertex("N").save();
      for (int i = 0; i < DEGREE; i++) {
        final MutableVertex filler = database.newVertex("N").save();
        hub.newEdge("T", filler);
        filler.newEdge("T", hub);
      }
      hub.newEdge("T", leaf);
      hub.newEdge("T", hub);
      ends[0] = hub.getIdentity();
      ends[1] = leaf.getIdentity();
    });
    database.transaction(() -> {
      final EdgeLinkedList out = engine().getEdgeHeadChunk((VertexInternal) ends[0].asVertex(), Vertex.DIRECTION.OUT);
      assertThat(out).as("the hub must be a promoted super-node").isInstanceOf(StripedEdgeList.class);
    });
    return ends;
  }

  /**
   * Two hubs of vertex type {@code type} promoted over {@code stripes} stripes on both sides, joined by one edge written
   * after the promotion. Returns the source and the target of that edge.
   */
  private RID[] twoStripedHubs(final String type, final int stripes) {
    database.getConfiguration().setValue(GlobalConfiguration.GRAPH_SUPERNODE_THRESHOLD, 100);
    database.getConfiguration().setValue(GlobalConfiguration.GRAPH_SUPERNODE_STRIPES, stripes);
    if (!database.getSchema().existsType("N"))
      database.command("sql", "CREATE VERTEX TYPE N");
    if (!database.getSchema().existsType("T"))
      database.command("sql", "CREATE EDGE TYPE T");
    database.command("sql", "CREATE VERTEX TYPE " + type);
    final RID[] ends = new RID[2];
    database.transaction(() -> {
      final MutableVertex a = database.newVertex(type).save();
      final MutableVertex b = database.newVertex(type).save();
      for (int i = 0; i < DEGREE; i++) {
        final MutableVertex filler = database.newVertex("N").save();
        a.newEdge("T", filler);
        filler.newEdge("T", a);
        b.newEdge("T", filler);
        filler.newEdge("T", b);
      }
      a.newEdge("T", b);
      ends[0] = a.getIdentity();
      ends[1] = b.getIdentity();
    });
    database.transaction(() -> {
      for (final RID end : ends)
        for (final Vertex.DIRECTION d : new Vertex.DIRECTION[] { Vertex.DIRECTION.OUT, Vertex.DIRECTION.IN })
          assertThat(engine().getEdgeHeadChunk((VertexInternal) end.asVertex(), d)).as("%s %s must be striped", end, d)
              .isInstanceOf(StripedEdgeList.class);
    });
    return ends;
  }

  /** The page-cache lookups of one drained probe, after a warm-up probe. */
  private long probePages(final RID from, final Vertex.DIRECTION direction, final RID to, final int expected) {
    final PageManager pageManager = ((DatabaseInternal) database).getPageManager();
    final long[] pages = new long[1];
    for (int round = 0; round < 2; round++) {
      final int r = round;
      database.transaction(() -> {
        final VertexInternal source = (VertexInternal) from.asVertex();
        final PageManager.PPageManagerStats before = pageManager.getStats();
        final int found = drain(engine().getEdgesConnectedTo(source, direction, to, "T")).size();
        final PageManager.PPageManagerStats after = pageManager.getStats();
        assertThat(found).as("%s %s %s", from, direction, to).isEqualTo(expected);
        if (r == 1)
          pages[0] = after.cacheHits + after.cacheMiss - before.cacheHits - before.cacheMiss;
      });
    }
    return pages[0];
  }

  private void assertSameAsWalk(final VertexInternal from, final VertexInternal to) {
    final String[][] typeFilters = { {}, { "T" }, { "L" } };
    for (final String[] types : typeFilters)
      for (final Vertex.DIRECTION direction : Vertex.DIRECTION.values())
        assertThat(describe(engine().getEdgesConnectedTo(from, direction, to, types)))
            .as("%s %s %s types %s", from.getIdentity(), direction, to.getIdentity(), List.of(types))
            .containsExactlyInAnyOrderElementsOf(walk(from, direction, to.getIdentity(), types));
  }

  /** Every edge of the vertex's whole list(s), kept when its far end is the target. */
  private static List<String> walk(final Vertex vertex, final Vertex.DIRECTION direction, final RID target, final String[] types) {
    final List<String> result = new ArrayList<>();
    final RID self = vertex.getIdentity();
    for (final Edge edge : vertex.getEdges(direction, types)) {
      final boolean reaches = switch (direction) {
        case OUT -> edge.getIn().equals(target);
        case IN -> edge.getOut().equals(target);
        case BOTH -> (edge.getOut().equals(self) && edge.getIn().equals(target)) || (edge.getIn().equals(self) && edge.getOut()
            .equals(target));
      };
      if (reaches)
        result.add(describe(edge));
    }
    return result;
  }

  private static List<String> describe(final Iterator<Edge> edges) {
    final List<String> result = new ArrayList<>();
    while (edges.hasNext())
      result.add(describe(edges.next()));
    return result;
  }

  private static String describe(final Edge edge) {
    return edge.getTypeName() + " " + edge.getIdentity() + " " + edge.getOut() + "->" + edge.getIn() + " " + edge.get("p");
  }

  private static List<Edge> drain(final Iterator<Edge> edges) {
    final List<Edge> result = new ArrayList<>();
    while (edges.hasNext())
      result.add(edges.next());
    return result;
  }

  private long count(final String query) {
    try (final ResultSet rs = database.query("opencypher", query)) {
      return ((Number) rs.next().getProperty("c")).longValue();
    }
  }

  private GraphEngine engine() {
    return ((DatabaseInternal) database).getGraphEngine();
  }
}
