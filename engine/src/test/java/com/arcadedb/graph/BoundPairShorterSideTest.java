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
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link GraphEngine#getEdgesConnectedTo} reads the edges joining two bound vertices off whichever end has the shorter
 * edge list (issue #11699). It used to walk the list of the vertex it was called on, so the same question about one
 * edge cost the degree of a hub or one entry depending only on which end the caller named first.
 * <p>
 * The answers are checked against the walk the method replaces (every edge of the vertex, kept when its far end is the
 * target), from both ends and in every direction: parallel edges, a self loop, both directions, the type filter,
 * lightweight twins, a unidirectional type (whose incoming side no vertex stores, so only the source end can answer) and
 * a striped super-node list.
 */
class BoundPairShorterSideTest extends TestHelper {
  private static final int FILLERS       = 200;
  // EVERY LIST OF THE PAIR STAYS SHORTER THAN THE 64 ENTRIES OF THE HEAD START (GraphEngine.BOUND_PAIR_HEAD_START)
  private static final int SHORT_FILLERS = 12;

  @Test
  void readsThePairOffTheShorterList() {
    database.command("sql", "CREATE VERTEX TYPE N");
    database.command("sql", "CREATE EDGE TYPE L LIGHTWEIGHT");
    final RID[] ends = new RID[2];
    database.transaction(() -> {
      final MutableVertex hub = database.newVertex("N").save();
      final MutableVertex leaf = database.newVertex("N").save();
      for (int i = 0; i < FILLERS; i++)
        hub.newEdge("L", database.newVertex("N").save());
      hub.newEdge("L", leaf);
      ends[0] = hub.getIdentity();
      ends[1] = leaf.getIdentity();
    });

    database.transaction(() -> {
      final VertexInternal hub = (VertexInternal) ends[0].asVertex();
      final VertexInternal leaf = (VertexInternal) ends[1].asVertex();
      final RID leafList = leaf.getInEdgesHeadChunk();

      // A LIGHTWEIGHT EDGE REMEMBERS THE LIST ENTRY IT WAS READ FROM: ASKED FROM THE HUB, IT COMES OFF THE LEAF'S LIST
      for (final Edge edge : drain(engine().getEdgesConnectedTo(hub, Vertex.DIRECTION.OUT, leaf, "L"))) {
        assertThat(((LightEdgeRID) edge.getIdentity()).getOriginSegment()).isEqualTo(leafList);
        assertThat(edge.getOut()).isEqualTo(ends[0]);
        assertThat(edge.getIn()).isEqualTo(ends[1]);
      }
      for (final Edge edge : drain(engine().getEdgesConnectedTo(leaf, Vertex.DIRECTION.IN, hub, "L")))
        assertThat(((LightEdgeRID) edge.getIdentity()).getOriginSegment()).isEqualTo(leafList);
    });
  }

  /**
   * The cost is the shorter list's, whatever the longer one holds: the pages read to answer the probe from a hub of
   * 32,000 edges are the pages read from a hub of 2,000. Before the fix the hub's whole list was walked, so the larger
   * hub read about 30 more chunk pages.
   */
  @Test
  void costDoesNotGrowWithTheLongerList() {
    // ONE CLASSIC CHAIN PER LIST: A STRIPED SUPER-NODE LIST ADDS A CONSTANT PER STRIPE THAT WOULD BLUR THE COMPARISON
    database.getConfiguration().setValue(GlobalConfiguration.GRAPH_SUPERNODE_THRESHOLD, 0);
    database.command("sql", "CREATE VERTEX TYPE N");
    database.command("sql", "CREATE EDGE TYPE T");
    final RID[] small = hubWithLeaf(2_000);
    final RID[] large = hubWithLeaf(32_000);

    final long smallPages = probePages(small);
    final long largePages = probePages(large);
    assertThat(largePages).as("pages read probing a 32,000-edge hub, against %d for a 2,000-edge one", smallPages)
        .isLessThanOrEqualTo(smallPages + 2);
  }

  /**
   * The probe is made from the end that is already the shorter one, and that list is longer than the head start: the
   * race runs out on the named end first and the walk goes back over it. The cost stays a small multiple of the
   * named end's own list, whatever the other end holds.
   */
  @Test
  void costDoesNotGrowWithTheLongerListWhenTheNamedEndIsTheShorterOne() {
    database.getConfiguration().setValue(GlobalConfiguration.GRAPH_SUPERNODE_THRESHOLD, 0);
    database.command("sql", "CREATE VERTEX TYPE N");
    database.command("sql", "CREATE EDGE TYPE T");
    final RID[] small = leafWithOwnEdgesTowardHub(2_000);
    final RID[] large = leafWithOwnEdgesTowardHub(32_000);

    final long smallPages = probeFromLeaf(small);
    final long largePages = probeFromLeaf(large);
    assertThat(largePages).as("pages read probing from the shorter end towards a 32,000-edge hub, against %d for a 2,000-edge one",
        smallPages).isLessThanOrEqualTo(smallPages + 2);
  }

  private RID[] leafWithOwnEdgesTowardHub(final int hubDegree) {
    final RID[] ends = new RID[2];
    database.transaction(() -> {
      final MutableVertex hub = database.newVertex("N").save();
      final MutableVertex leaf = database.newVertex("N").save();
      // THE LEAF'S OUTGOING LIST HOLDS MORE THAN THE HEAD START, THE HUB'S INCOMING LIST FAR MORE
      for (int i = 0; i < 100; i++)
        leaf.newEdge("T", database.newVertex("N").save());
      leaf.newEdge("T", hub);
      for (int i = 0; i < hubDegree; i++)
        database.newVertex("N").save().newEdge("T", hub);
      ends[0] = hub.getIdentity();
      ends[1] = leaf.getIdentity();
    });
    return ends;
  }

  private long probeFromLeaf(final RID[] ends) {
    final PageManager pageManager = ((DatabaseInternal) database).getPageManager();
    final long[] pages = new long[1];
    for (int round = 0; round < 2; round++) {
      final int r = round;
      database.transaction(() -> {
        final VertexInternal hub = (VertexInternal) ends[0].asVertex();
        final VertexInternal leaf = (VertexInternal) ends[1].asVertex();
        final PageManager.PPageManagerStats before = pageManager.getStats();
        assertThat(drain(engine().getEdgesConnectedTo(leaf, Vertex.DIRECTION.OUT, hub, "T"))).hasSize(1);
        final PageManager.PPageManagerStats after = pageManager.getStats();
        if (r == 1)
          pages[0] = after.cacheHits + after.cacheMiss - before.cacheHits - before.cacheMiss;
      });
    }
    return pages[0];
  }

  @Test
  void answersAsTheWalkOfEitherEnd() {
    final RID[] ends = pairWithEveryKindOfEdge(FILLERS);
    assertSameAsWalk(ends[0], ends[1]);
  }

  /**
   * Every list shorter than the head start: the probe answers from the entries it steps there (issue #15427). A pair
   * that no edge joins is answered without the walk, a pair that an edge of another type joins still goes through the
   * type filter of the walk.
   */
  @Test
  void answersAsTheWalkOfEitherEndOnListsShorterThanTheHeadStart() {
    final RID[] ends = pairWithEveryKindOfEdge(SHORT_FILLERS);
    final RID[] stranger = new RID[1];
    database.transaction(() -> {
      final MutableVertex vertex = database.newVertex("N").save();
      vertex.newEdge("T", database.newVertex("N").save());
      database.newVertex("N").save().newEdge("S", vertex);
      stranger[0] = vertex.getIdentity();
    });

    assertSameAsWalk(ends[0], ends[1]);
    assertSameAsWalk(ends[0], stranger[0]);
    assertSameAsWalk(ends[1], stranger[0]);
  }

  /**
   * A list shorter than the head start is read once, as before the race (issue #15427): the head start steps the
   * entries the walk of the named end would read, so a pair that no edge joins is answered on the way rather than by
   * stepping the list and walking it again. That is the common answer of a pattern that closes a cycle, asked once per
   * row: the second walk doubled the cost of every such row. The probe costs the page lookups of the plain walk.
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

    final PageManager pageManager = ((DatabaseInternal) database).getPageManager();
    final long[] walk = new long[1];
    for (int round = 0; round < 2; round++)
      database.transaction(() -> {
        final VertexInternal leaf = (VertexInternal) ends[0].asVertex();
        final PageManager.PPageManagerStats before = pageManager.getStats();
        assertThat(drain(engine().getEdgeHeadChunk(leaf, Vertex.DIRECTION.OUT).edgeIteratorConnectedTo(ends[1], new String[] { "T" })))
            .isEmpty();
        final PageManager.PPageManagerStats after = pageManager.getStats();
        walk[0] = after.cacheHits + after.cacheMiss - before.cacheHits - before.cacheMiss;
      });

    final long probe = pagesOfProbe(ends[0], Vertex.DIRECTION.OUT, ends[1], 0);
    assertThat(walk[0]).as("the premise: the list spans more than one chunk").isGreaterThan(2);
    assertThat(probe).as("page lookups of the probe of a short list, against %d for the plain walk of it", walk[0])
        .isLessThanOrEqualTo(walk[0]);
  }

  /** A hub and a leaf joined by edges of every kind, the hub holding {@code fillers} more of each towards other vertices. */
  private RID[] pairWithEveryKindOfEdge(final int fillers) {
    database.command("sql", "CREATE VERTEX TYPE N");
    database.command("sql", "CREATE EDGE TYPE T");
    database.command("sql", "CREATE EDGE TYPE S");
    database.command("sql", "CREATE EDGE TYPE L LIGHTWEIGHT");
    database.command("sql", "CREATE EDGE TYPE U UNIDIRECTIONAL");
    final RID[] ends = new RID[2];
    database.transaction(() -> {
      final MutableVertex hub = database.newVertex("N").save();
      final MutableVertex leaf = database.newVertex("N").save();
      for (int i = 0; i < fillers; i++) {
        final MutableVertex filler = database.newVertex("N").save();
        hub.newEdge("T", filler);
        hub.newEdge("L", filler);
        hub.newEdge("U", filler);
        filler.newEdge("T", hub);
      }
      for (int i = 0; i < 3; i++)
        hub.newEdge("T", leaf, "p", i);
      leaf.newEdge("T", hub, "p", 9);
      hub.newEdge("S", leaf);
      hub.newEdge("T", hub, "p", 7);
      hub.newEdge("L", leaf);
      hub.newEdge("L", leaf);
      hub.newEdge("U", leaf);
      leaf.newEdge("U", hub);
      ends[0] = hub.getIdentity();
      ends[1] = leaf.getIdentity();
    });

    return ends;
  }

  @Test
  void answersAsTheWalkOfEitherEndOnAStripedList() {
    database.getConfiguration().setValue(GlobalConfiguration.GRAPH_SUPERNODE_THRESHOLD, 100);
    database.command("sql", "CREATE VERTEX TYPE N");
    database.command("sql", "CREATE EDGE TYPE T");
    database.command("sql", "CREATE EDGE TYPE S");
    database.command("sql", "CREATE EDGE TYPE L LIGHTWEIGHT");
    database.command("sql", "CREATE EDGE TYPE U UNIDIRECTIONAL");
    final RID[] ends = new RID[2];
    database.transaction(() -> {
      final MutableVertex hub = database.newVertex("N").save();
      final MutableVertex leaf = database.newVertex("N").save();
      for (int i = 0; i < 3; i++)
        hub.newEdge("T", leaf, "p", i);
      hub.newEdge("L", leaf);
      for (int i = 0; i < 2_000; i++) {
        final MutableVertex filler = database.newVertex("N").save();
        hub.newEdge(i % 2 == 0 ? "T" : "L", filler);
        filler.newEdge("T", hub);
      }
      hub.newEdge("T", leaf, "p", 3);
      hub.newEdge("L", leaf);
      leaf.newEdge("T", hub, "p", 9);
      hub.newEdge("T", hub, "p", 7);
      hub.newEdge("U", leaf);
      ends[0] = hub.getIdentity();
      ends[1] = leaf.getIdentity();
    });

    assertSameAsWalk(ends[0], ends[1]);
  }

  /**
   * Issue #13147: a hub whose list is striped, named first, was fully opened before the race started - the head chunk of every
   * stripe was loaded for each probe - while the same pair named from the leaf end read one chunk. A list is striped only past the
   * promotion threshold, so against a leaf that is not the hub is the longer end and the pair is read off the leaf without opening
   * the hub's stripes. The probe costs about what the leaf-first probe does, whichever end is named first.
   */
  @Test
  void aStripedHubNamedFirstDoesNotOpenItsStripes() {
    database.getConfiguration().setValue(GlobalConfiguration.GRAPH_SUPERNODE_THRESHOLD, 100);
    database.command("sql", "CREATE VERTEX TYPE N");
    database.command("sql", "CREATE EDGE TYPE T");
    final RID[] ends = hubWithLeaf(1_500);
    database.transaction(() -> {
      final VertexInternal hub = (VertexInternal) ends[0].asVertex();
      // THE PREMISE: THE HUB LIST IS STRIPED, SO OPENING IT LOADS THE HEAD OF EVERY STRIPE
      assertThat(engine().getEdgeHeadChunk(hub, Vertex.DIRECTION.OUT)).isInstanceOf(StripedEdgeList.class);
      assertThat(engine().getEdgeHeadChunk((VertexInternal) ends[1].asVertex(), Vertex.DIRECTION.IN)).isNotInstanceOf(
          StripedEdgeList.class);
    });

    final long hubFirst = pagesOfProbe(ends[0], Vertex.DIRECTION.OUT, ends[1]);
    final long leafFirst = pagesOfProbe(ends[1], Vertex.DIRECTION.IN, ends[0]);
    assertThat(hubFirst).as("page lookups of the probe naming the striped hub first, against %d for naming the leaf first", leafFirst)
        .isLessThanOrEqualTo(leafFirst + 8);
  }

  /**
   * The converse of the test above: a list is striped only once past the promotion threshold, but a list that is not striped is not
   * always the shorter one. A bulk load (GraphBatch) never promotes, nor does a database with promotion off or a stripe pool that is
   * not ready, so a hub can keep one classic chain of any length next to a striped list of a few thousand entries. The pair is read
   * off the shorter of the two whichever end is named first, so the cost does not grow with the classic list: it used to be walked
   * whole whenever the other end was striped.
   */
  @Test
  void aLongClassicListAgainstAShorterStripedOneIsNotWalked() {
    database.command("sql", "CREATE VERTEX TYPE N");
    database.command("sql", "CREATE EDGE TYPE T");
    final RID[] small = classicHubAndStripedPeer(5_000);
    final RID[] large = classicHubAndStripedPeer(40_000);

    // THE PREMISE: THE HUB LIST IS CLASSIC, THE PEER LIST IS STRIPED, AND THE PAIR ANSWERS AS THE WALK OF EITHER END
    database.transaction(() -> {
      for (final RID[] ends : new RID[][] { small, large }) {
        final VertexInternal hub = (VertexInternal) ends[0].asVertex();
        final VertexInternal peer = (VertexInternal) ends[1].asVertex();
        assertThat(engine().getEdgeHeadChunk(hub, Vertex.DIRECTION.OUT)).isNotInstanceOf(StripedEdgeList.class);
        assertThat(engine().getEdgeHeadChunk(peer, Vertex.DIRECTION.IN)).isInstanceOf(StripedEdgeList.class);
        final String[] types = { "T" };
        assertThat(describe(engine().getEdgesConnectedTo(hub, Vertex.DIRECTION.OUT, peer, types))).hasSize(3)
            .containsExactlyInAnyOrderElementsOf(walk(hub, Vertex.DIRECTION.OUT, peer.getIdentity(), types));
        assertThat(describe(engine().getEdgesConnectedTo(peer, Vertex.DIRECTION.IN, hub, types))).hasSize(3)
            .containsExactlyInAnyOrderElementsOf(walk(peer, Vertex.DIRECTION.IN, hub.getIdentity(), types));
      }
    });

    final long classicFirstSmall = pagesOfProbe(small[0], Vertex.DIRECTION.OUT, small[1], 3);
    final long classicFirstLarge = pagesOfProbe(large[0], Vertex.DIRECTION.OUT, large[1], 3);
    assertThat(classicFirstLarge).as("pages read probing from a classic 40,000-edge list towards a striped peer, against %d for 5,000",
        classicFirstSmall).isLessThanOrEqualTo(classicFirstSmall + 2);

    final long stripedFirstSmall = pagesOfProbe(small[1], Vertex.DIRECTION.IN, small[0], 3);
    final long stripedFirstLarge = pagesOfProbe(large[1], Vertex.DIRECTION.IN, large[0], 3);
    assertThat(stripedFirstLarge).as("pages read probing from a striped peer towards a classic 40,000-edge list, against %d for 5,000",
        stripedFirstSmall).isLessThanOrEqualTo(stripedFirstSmall + 2);
  }

  /**
   * A hub whose outgoing list is one classic chain of {@code hubDegree} entries, next to a peer it has 3 edges to whose incoming list
   * is striped (1,500 entries past a threshold of 100). Returns the hub and the peer.
   */
  private RID[] classicHubAndStripedPeer(final int hubDegree) {
    final RID[] ends = new RID[2];
    // PROMOTION OFF WHILE THE HUB IS BUILT, THE WAY A BULK LOAD LEAVES IT: ONE CLASSIC CHAIN, WHATEVER ITS LENGTH
    database.getConfiguration().setValue(GlobalConfiguration.GRAPH_SUPERNODE_THRESHOLD, 0);
    database.transaction(() -> {
      final MutableVertex hub = database.newVertex("N").save();
      final MutableVertex peer = database.newVertex("N").save();
      for (int i = 0; i < 3; i++)
        hub.newEdge("T", peer);
      for (int i = 0; i < hubDegree; i++)
        hub.newEdge("T", database.newVertex("N").save());
      ends[0] = hub.getIdentity();
      ends[1] = peer.getIdentity();
    });
    // PROMOTION ON FOR THE PEER, WHICH CROSSES THE THRESHOLD ON ITS INCOMING SIDE
    database.getConfiguration().setValue(GlobalConfiguration.GRAPH_SUPERNODE_THRESHOLD, 100);
    database.transaction(() -> {
      final MutableVertex peer = ends[1].asVertex().modify();
      for (int i = 0; i < 1_500; i++)
        database.newVertex("N").save().newEdge("T", peer);
    });
    return ends;
  }

  /** The same pair read when both ends are striped, the one case that still races the two lists: the answer is the walk's. */
  @Test
  void answersAsTheWalkWhenBothEndsAreStriped() {
    database.getConfiguration().setValue(GlobalConfiguration.GRAPH_SUPERNODE_THRESHOLD, 100);
    database.command("sql", "CREATE VERTEX TYPE N");
    database.command("sql", "CREATE EDGE TYPE T");
    database.command("sql", "CREATE EDGE TYPE S");
    final RID[] ends = new RID[2];
    database.transaction(() -> {
      final MutableVertex hub = database.newVertex("N").save();
      final MutableVertex other = database.newVertex("N").save();
      for (int i = 0; i < 600; i++) {
        hub.newEdge("T", database.newVertex("N").save());
        database.newVertex("N").save().newEdge("T", other);
        other.newEdge("T", database.newVertex("N").save());
      }
      for (int i = 0; i < 3; i++)
        hub.newEdge("T", other, "p", i);
      other.newEdge("T", hub, "p", 9);
      hub.newEdge("S", other);
      ends[0] = hub.getIdentity();
      ends[1] = other.getIdentity();
    });
    database.transaction(() -> {
      assertThat(engine().getEdgeHeadChunk((VertexInternal) ends[0].asVertex(), Vertex.DIRECTION.OUT)).isInstanceOf(
          StripedEdgeList.class);
      assertThat(engine().getEdgeHeadChunk((VertexInternal) ends[1].asVertex(), Vertex.DIRECTION.IN)).isInstanceOf(
          StripedEdgeList.class);
    });

    assertSameAsWalk(ends[0], ends[1]);
  }

  /** Inside the transaction that writes them, the edges just added are found from either end too. */
  @Test
  void seesTheEdgesTheTransactionAdds() {
    database.command("sql", "CREATE VERTEX TYPE N");
    database.command("sql", "CREATE EDGE TYPE T");
    final RID[] ends = new RID[2];
    database.transaction(() -> {
      final MutableVertex hub = database.newVertex("N").save();
      final MutableVertex leaf = database.newVertex("N").save();
      for (int i = 0; i < FILLERS; i++)
        hub.newEdge("T", database.newVertex("N").save());
      ends[0] = hub.getIdentity();
      ends[1] = leaf.getIdentity();
    });

    database.transaction(() -> {
      final VertexInternal hub = (VertexInternal) ends[0].asVertex();
      final VertexInternal leaf = (VertexInternal) ends[1].asVertex();
      assertThat(drain(engine().getEdgesConnectedTo(hub, Vertex.DIRECTION.OUT, leaf, "T"))).isEmpty();
      hub.modify().newEdge("T", leaf, "p", 1);
      hub.modify().newEdge("T", leaf, "p", 2);
      // THE HANDLES WERE TAKEN BEFORE THE APPENDS: THE ENGINE READS THE INSTANCES THE TRANSACTION HOLDS
      assertThat(drain(engine().getEdgesConnectedTo(hub, Vertex.DIRECTION.OUT, leaf, "T"))).hasSize(2);
      assertThat(drain(engine().getEdgesConnectedTo(leaf, Vertex.DIRECTION.IN, hub, "T"))).hasSize(2);
      assertThat(drain(engine().getEdgesConnectedTo(hub, Vertex.DIRECTION.BOTH, leaf.getIdentity()))).hasSize(2);
    });
  }

  private void assertSameAsWalk(final RID hubRID, final RID leafRID) {
    database.transaction(() -> {
      final VertexInternal hub = (VertexInternal) hubRID.asVertex();
      final VertexInternal leaf = (VertexInternal) leafRID.asVertex();
      final String[][] typeFilters = { {}, { "T" }, { "S" }, { "L" }, { "T", "S" }, { "U" } };
      for (final String[] types : typeFilters)
        for (final Vertex.DIRECTION direction : Vertex.DIRECTION.values()) {
          for (final VertexInternal[] pair : new VertexInternal[][] { { hub, leaf }, { leaf, hub }, { hub, hub }, { leaf, leaf } }) {
            final List<String> expected = walk(pair[0], direction, pair[1].getIdentity(), types);
            final List<String> actual = describe(engine().getEdgesConnectedTo(pair[0], direction, pair[1], types));
            assertThat(actual).as("%s %s %s types %s", pair[0].getIdentity(), direction, pair[1].getIdentity(), List.of(types))
                .containsExactlyInAnyOrderElementsOf(expected);
          }
        }
    });
  }

  /** What callers did before getEdgesConnectedTo existed: every edge of the vertex, kept when its far end is the target. */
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
  private long probePages(final RID[] ends) {
    final PageManager pageManager = ((DatabaseInternal) database).getPageManager();
    final long[] pages = new long[1];
    database.transaction(() -> {
      final VertexInternal hub = (VertexInternal) ends[0].asVertex();
      final VertexInternal leaf = (VertexInternal) ends[1].asVertex();
      assertThat(drain(engine().getEdgesConnectedTo(hub, Vertex.DIRECTION.OUT, leaf, "T"))).hasSize(1);
    });
    database.transaction(() -> {
      final VertexInternal hub = (VertexInternal) ends[0].asVertex();
      final VertexInternal leaf = (VertexInternal) ends[1].asVertex();
      final PageManager.PPageManagerStats before = pageManager.getStats();
      assertThat(drain(engine().getEdgesConnectedTo(hub, Vertex.DIRECTION.OUT, leaf, "T"))).hasSize(1);
      final PageManager.PPageManagerStats after = pageManager.getStats();
      pages[0] = after.cacheHits + after.cacheMiss - before.cacheHits - before.cacheMiss;
    });
    return pages[0];
  }

  /** The page-cache lookups of one probe of the edge from {@code from} to {@code to}, after a warm-up probe. */
  private long pagesOfProbe(final RID from, final Vertex.DIRECTION direction, final RID to) {
    return pagesOfProbe(from, direction, to, 1);
  }

  /** The page-cache lookups of one probe of the {@code edges} edges from {@code from} to {@code to}, after a warm-up probe. */
  private long pagesOfProbe(final RID from, final Vertex.DIRECTION direction, final RID to, final int edges) {
    final PageManager pageManager = ((DatabaseInternal) database).getPageManager();
    final long[] pages = new long[1];
    for (int round = 0; round < 2; round++) {
      final boolean measured = round == 1;
      database.transaction(() -> {
        final VertexInternal source = (VertexInternal) from.asVertex();
        final VertexInternal target = (VertexInternal) to.asVertex();
        final PageManager.PPageManagerStats before = pageManager.getStats();
        assertThat(drain(engine().getEdgesConnectedTo(source, direction, target, "T"))).hasSize(edges);
        final PageManager.PPageManagerStats after = pageManager.getStats();
        if (measured)
          pages[0] = after.cacheHits + after.cacheMiss - before.cacheHits - before.cacheMiss;
      });
    }
    return pages[0];
  }

  private GraphEngine engine() {
    return ((DatabaseInternal) database).getGraphEngine();
  }
}
