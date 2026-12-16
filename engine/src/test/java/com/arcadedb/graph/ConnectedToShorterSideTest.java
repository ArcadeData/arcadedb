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

import java.util.function.BiConsumer;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link GraphEngine#isVertexConnectedTo} answers off whichever end of the pair holds the shorter edge list (issue
 * #14851), as {@link GraphEngine#getEdgesConnectedTo} does since issue #11699. It used to walk the list of the vertex it
 * was called on, so a Cypher pattern predicate {@code WHERE (hub)-[:R]->(leaf)} walked the hub's list once per row.
 * <p>
 * The answers are checked against the walk of the named end's own lists, from both ends, for the three overloads, every
 * direction, edge type filters (a sub type included, the filter is polymorphic), lightweight edges, parallel edges, a
 * self loop, a unidirectional type (stored on its source only, so only the named end can answer) and a striped list.
 */
class ConnectedToShorterSideTest extends TestHelper {
  private static final int FILLERS       = 200;
  // EVERY LIST OF THE PAIR STAYS SHORTER THAN THE 64 ENTRIES OF THE HEAD START (GraphEngine.BOUND_PAIR_HEAD_START)
  private static final int SHORT_FILLERS = 12;

  @Test
  void answersAsTheWalkOfTheNamedEnd() {
    assertSameAsWalk(buildPair(FILLERS, false));
  }

  @Test
  void answersAsTheWalkOfTheNamedEndOnAStripedList() {
    database.getConfiguration().setValue(GlobalConfiguration.GRAPH_SUPERNODE_THRESHOLD, 100);
    assertSameAsWalk(buildPair(2_000, false));
  }

  /** A unidirectional type is in the schema: its incoming side is stored nowhere, so the named end answers alone. */
  @Test
  void answersAsTheWalkOfTheNamedEndWithAUnidirectionalType() {
    assertSameAsWalk(buildPair(FILLERS, true));
  }

  /** Every list shorter than the head start: the probe answers from the entries it steps there, type filter included. */
  @Test
  void answersAsTheWalkOfTheNamedEndOnListsShorterThanTheHeadStart() {
    assertSameAsWalk(buildPair(SHORT_FILLERS, false));
  }

  /**
   * A list shorter than the head start is read once, as before the race: the head start steps the entries the walk of the
   * named end would read, so it answers on the way rather than stepping the list and walking it again. The probe for a
   * vertex the list does not hold reads the whole list, the worst case; it costs the page lookups of the plain walk.
   */
  @Test
  void aListShorterThanTheHeadStartIsReadOnce() {
    // ONE CLASSIC CHAIN, SPREAD OVER SEVERAL CHUNKS: A SECOND WALK WOULD LOOK EVERY ONE OF THEM UP AGAIN
    database.getConfiguration().setValue(GlobalConfiguration.GRAPH_SUPERNODE_THRESHOLD, 0);
    database.command("sql", "CREATE VERTEX TYPE N");
    database.command("sql", "CREATE EDGE TYPE T");
    final RID[] ends = new RID[2];
    database.transaction(() -> {
      final MutableVertex leaf = database.newVertex("N").save();
      final MutableVertex stranger = database.newVertex("N").save();
      for (int i = 0; i < 60; i++)
        leaf.newEdge("T", database.newVertex("N").save());
      stranger.newEdge("T", database.newVertex("N").save());
      ends[0] = leaf.getIdentity();
      ends[1] = stranger.getIdentity();
    });

    final long walk = pagesOf(ends, (leaf, stranger) -> assertThat(
        engine().getEdgeHeadChunk(leaf, Vertex.DIRECTION.OUT).containsVertex(stranger.getIdentity(), null)).isFalse());
    final long probe = pagesOf(ends,
        (leaf, stranger) -> assertThat(engine().isVertexConnectedTo(leaf, stranger, Vertex.DIRECTION.OUT, "T")).isFalse());
    assertThat(walk).as("the premise: the list spans more than one chunk").isGreaterThan(2);
    assertThat(probe).as("page lookups of the probe of a short list, against %d for the plain walk of it", walk)
        .isLessThanOrEqualTo(walk);
  }

  /** Inside the transaction that writes it, the edge just added is found from either end. */
  @Test
  void seesTheEdgesTheTransactionAdds() {
    final RID[] ends = buildPair(FILLERS, false);
    database.transaction(() -> {
      final VertexInternal hub = (VertexInternal) ends[0].asVertex();
      final VertexInternal other = (VertexInternal) database.newVertex("N").save();
      assertThat(engine().isVertexConnectedTo(hub, other, Vertex.DIRECTION.OUT, "T")).isFalse();
      hub.modify().newEdge("T", other);
      // THE HUB HANDLE WAS TAKEN BEFORE THE APPEND: THE ENGINE READS THE INSTANCES THE TRANSACTION HOLDS
      assertThat(engine().isVertexConnectedTo(hub, other, Vertex.DIRECTION.OUT, "T")).isTrue();
      assertThat(engine().isVertexConnectedTo(hub, other, Vertex.DIRECTION.OUT)).isTrue();
      assertThat(engine().isVertexConnectedTo(hub, other)).isTrue();
      assertThat(engine().isVertexConnectedTo((VertexInternal) other, hub, Vertex.DIRECTION.IN, "T")).isTrue();
    });
  }

  /**
   * The cost is the shorter list's, whatever the longer one holds: the pages read to probe a hub of 32,000 edges are
   * the pages read for a hub of 2,000. Before the fix the hub's whole list was walked, about 30 more chunk pages.
   */
  @Test
  void costDoesNotGrowWithTheLongerList() {
    // ONE CLASSIC CHAIN PER LIST: A STRIPED SUPER-NODE LIST ADDS A CONSTANT PER STRIPE THAT WOULD BLUR THE COMPARISON
    database.getConfiguration().setValue(GlobalConfiguration.GRAPH_SUPERNODE_THRESHOLD, 0);
    database.command("sql", "CREATE VERTEX TYPE N");
    database.command("sql", "CREATE EDGE TYPE T");
    final RID[] small = hubWithLeaf(2_000);
    final RID[] large = hubWithLeaf(32_000);

    for (final Vertex.DIRECTION direction : new Vertex.DIRECTION[] { Vertex.DIRECTION.OUT, Vertex.DIRECTION.BOTH }) {
      final long smallPages = probePages(small, direction);
      final long largePages = probePages(large, direction);
      // +2: THE TWO HUBS' RECORDS AND HEAD CHUNKS NEED NOT FALL ON PAGES LOOKED UP THE SAME NUMBER OF TIMES. THE DEFECT COST
      // ABOUT 30 PAGES HERE, SO THE SLACK NEVER HIDES IT: DO NOT WIDEN IT TO MAKE A RUN GREEN, FIND WHAT READS MORE
      assertThat(largePages).as("%s: pages read probing a 32,000-edge hub, against %d for a 2,000-edge one", direction,
          smallPages).isLessThanOrEqualTo(smallPages + 2);
    }
  }

  /** The Cypher pattern predicate goes through the same probe, and answers the same from either end. */
  @Test
  void cypherPatternPredicateFromEitherEnd() {
    database.getConfiguration().setValue(GlobalConfiguration.GRAPH_SUPERNODE_THRESHOLD, 100);
    database.command("sql", "CREATE VERTEX TYPE H");
    database.command("sql", "CREATE VERTEX TYPE M");
    database.command("sql", "CREATE EDGE TYPE R");
    database.transaction(() -> {
      database.command("opencypher", "CREATE (:H)");
      database.command("opencypher", "MATCH (h:H) UNWIND range(0, 499) AS i CREATE (h)-[:R]->(:M {k: i})");
      database.command("opencypher", "UNWIND range(0, 9) AS i CREATE (:M {k: -1})");
    });
    assertThat(count("MATCH (h:H) MATCH (m:M) WHERE (h)-[:R]->(m) RETURN count(*) AS c")).isEqualTo(500L);
    assertThat(count("MATCH (h:H) MATCH (m:M) WHERE (m)<-[:R]-(h) RETURN count(*) AS c")).isEqualTo(500L);
    assertThat(count("MATCH (h:H) MATCH (m:M) WHERE (h)<-[:R]-(m) RETURN count(*) AS c")).isEqualTo(0L);
    assertThat(count("MATCH (h:H) MATCH (m:M) WHERE NOT (h)-[:R]->(m) RETURN count(*) AS c")).isEqualTo(10L);
    assertThat(count("MATCH (h:H) MATCH (m:M) WHERE (h)-[:R]-(m) RETURN count(*) AS c")).isEqualTo(500L);
  }

  /**
   * Hub and leaf joined by parallel and opposite edges of several types, a sub type and lightweight twins, plus a self
   * loop on the hub, every list well past the head start.
   */
  private RID[] buildPair(final int fillers, final boolean withUnidirectional) {
    database.command("sql", "CREATE VERTEX TYPE N");
    database.command("sql", "CREATE EDGE TYPE T");
    database.command("sql", "CREATE EDGE TYPE T2 EXTENDS T");
    database.command("sql", "CREATE EDGE TYPE S");
    database.command("sql", "CREATE EDGE TYPE L LIGHTWEIGHT");
    if (withUnidirectional)
      database.command("sql", "CREATE EDGE TYPE U UNIDIRECTIONAL");
    final RID[] ends = new RID[3];
    database.transaction(() -> {
      final MutableVertex hub = database.newVertex("N").save();
      final MutableVertex leaf = database.newVertex("N").save();
      final MutableVertex stranger = database.newVertex("N").save();
      for (int i = 0; i < fillers; i++) {
        final MutableVertex filler = database.newVertex("N").save();
        hub.newEdge(i % 2 == 0 ? "T" : "L", filler);
        filler.newEdge("T", hub);
        // THE LEAF'S LISTS GROW PAST THE HEAD START TOO, SO THE RACE RUNS FROM BOTH ENDS
        if (i < 100) {
          leaf.newEdge("S", filler);
          filler.newEdge("S", leaf);
        }
        if (withUnidirectional)
          hub.newEdge("U", filler);
      }
      hub.newEdge("T2", leaf);
      hub.newEdge("L", leaf);
      hub.newEdge("L", leaf);
      leaf.newEdge("S", hub);
      hub.newEdge("T", hub);
      if (withUnidirectional)
        leaf.newEdge("U", hub);
      ends[0] = hub.getIdentity();
      ends[1] = leaf.getIdentity();
      ends[2] = stranger.getIdentity();
    });
    return ends;
  }

  private void assertSameAsWalk(final RID[] ends) {
    final String[] types = database.getSchema().existsType("U") ? new String[] { "T", "T2", "S", "L", "U" } : new String[] { "T", "T2",
        "S", "L" };
    database.transaction(() -> {
      final VertexInternal hub = (VertexInternal) ends[0].asVertex();
      final VertexInternal leaf = (VertexInternal) ends[1].asVertex();
      final VertexInternal stranger = (VertexInternal) ends[2].asVertex();
      final VertexInternal[][] pairs = { { hub, leaf }, { leaf, hub }, { hub, hub }, { leaf, leaf }, { hub, stranger },
          { stranger, hub } };
      for (final VertexInternal[] pair : pairs) {
        final RID target = pair[1].getIdentity();
        assertThat(engine().isVertexConnectedTo(pair[0], pair[1])).as("%s BOTH %s", pair[0].getIdentity(), target)
            .isEqualTo(walk(pair[0], Vertex.DIRECTION.BOTH, target, null));
        for (final Vertex.DIRECTION direction : Vertex.DIRECTION.values()) {
          assertThat(engine().isVertexConnectedTo(pair[0], pair[1], direction)).as("%s %s %s", pair[0].getIdentity(), direction,
              target).isEqualTo(walk(pair[0], direction, target, null));
          for (final String type : types)
            assertThat(engine().isVertexConnectedTo(pair[0], pair[1], direction, type)).as("%s %s %s type %s",
                pair[0].getIdentity(), direction, target, type).isEqualTo(walk(pair[0], direction, target, type));
        }
      }
    });
  }

  /** The walk the probe replaces: every edge the vertex stores, kept when its far end is the target and its type fits. */
  private static boolean walk(final Vertex vertex, final Vertex.DIRECTION direction, final RID target, final String type) {
    final RID self = vertex.getIdentity();
    for (final Edge edge : vertex.getEdges(direction)) {
      if (type != null && !edge.getType().instanceOf(type))
        continue;
      final boolean reaches = switch (direction) {
        case OUT -> edge.getIn().equals(target);
        case IN -> edge.getOut().equals(target);
        case BOTH -> (edge.getOut().equals(self) && edge.getIn().equals(target)) || (edge.getIn().equals(self) && edge.getOut()
            .equals(target));
      };
      if (reaches)
        return true;
    }
    return false;
  }

  private RID[] hubWithLeaf(final int degree) {
    final RID[] ends = new RID[2];
    database.transaction(() -> {
      final MutableVertex hub = database.newVertex("N").save();
      final MutableVertex leaf = database.newVertex("N").save();
      hub.newEdge("T", leaf);
      for (int i = 0; i < degree; i++)
        hub.newEdge("T", database.newVertex("N").save());
      ends[0] = hub.getIdentity();
      ends[1] = leaf.getIdentity();
    });
    return ends;
  }

  /** The page-cache lookups of one probe from the hub towards its leaf, after a warm-up probe. */
  private long probePages(final RID[] ends, final Vertex.DIRECTION direction) {
    final PageManager pageManager = ((DatabaseInternal) database).getPageManager();
    final long[] pages = new long[1];
    for (int round = 0; round < 2; round++) {
      final int r = round;
      database.transaction(() -> {
        final VertexInternal hub = (VertexInternal) ends[0].asVertex();
        final VertexInternal leaf = (VertexInternal) ends[1].asVertex();
        final PageManager.PPageManagerStats before = pageManager.getStats();
        assertThat(engine().isVertexConnectedTo(hub, leaf, direction, "T")).isTrue();
        final PageManager.PPageManagerStats after = pageManager.getStats();
        if (r == 1)
          pages[0] = after.cacheHits + after.cacheMiss - before.cacheHits - before.cacheMiss;
      });
    }
    return pages[0];
  }

  /** The page-cache lookups of {@code probe} on the two vertices of {@code ends}, after a warm-up run of it. */
  private long pagesOf(final RID[] ends, final BiConsumer<VertexInternal, VertexInternal> probe) {
    final PageManager pageManager = ((DatabaseInternal) database).getPageManager();
    final long[] pages = new long[1];
    for (int round = 0; round < 2; round++) {
      final int r = round;
      database.transaction(() -> {
        final VertexInternal first = (VertexInternal) ends[0].asVertex();
        final VertexInternal second = (VertexInternal) ends[1].asVertex();
        final PageManager.PPageManagerStats before = pageManager.getStats();
        probe.accept(first, second);
        final PageManager.PPageManagerStats after = pageManager.getStats();
        if (r == 1)
          pages[0] = after.cacheHits + after.cacheMiss - before.cacheHits - before.cacheMiss;
      });
    }
    return pages[0];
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
