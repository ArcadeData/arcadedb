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
import com.arcadedb.database.TransactionContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.utility.StallAwareStopwatch;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13490 (#13480): removing the entries of many edges from one long edge list in one transaction walked the list from its
 * newest chunk once per entry, so deleting (or relabelling, which deletes and re-creates) the n neighbours of a vertex was
 * quadratic in its degree. The removal walks now record where the entries of a long list are ({@link EdgeEntryLocator}), and
 * the next removal goes to the chunk.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class EdgeEntryLocatorTest extends TestHelper {
  private static final String VERTEX_TYPE = "Node13490";
  private static final String EDGE_TYPE   = "Link13490";

  @Override
  protected void beginTest() {
    // One classic chain: the striped layout splits a hub's list in several, which would hide the length of the walk
    database.getConfiguration().setValue(GlobalConfiguration.GRAPH_SUPERNODE_THRESHOLD, 0);
    database.getSchema().buildVertexType().withName(VERTEX_TYPE).create();
    database.getSchema().buildEdgeType().withName(EDGE_TYPE).create();
  }

  /**
   * The edges of a hub are deleted oldest first, the order that puts every entry at the far end of the hub's list: at n and at
   * 4n edges, a linear cost takes about 4 times as long, the walk per edge about 16 times. The ratio is a claim about the shape
   * of the cost, and each window is stall-discounted so a GC pause in a full-suite JVM does not count against it.
   */
  // Regression: #13480
  @Test
  @Timeout(value = 5, unit = TimeUnit.MINUTES) // a hang detector, not a latency bound
  void deletingTheEdgesOfAHubOldestFirstScalesLinearly() {
    final int small = 10_000;
    final int large = 4 * small;
    // Warms the JIT, which would otherwise be charged to the small run and flatten the ratio
    deleteEdgesOfAHub(small);

    final long smallMs = Math.max(1L, deleteEdgesOfAHub(small));
    final long largeMs = deleteEdgesOfAHub(large);
    final double ratio = (double) largeMs / smallMs;

    assertThat(ratio)
        .as("deleting the %,d edges of a hub took %,d ms and its %,d edges %,d ms (stall-discounted): a ratio of %.2f, where a "
            + "linear cost gives about 4 and a walk of the hub's edge list per edge about 16", small, smallMs, large, largeMs, ratio)
        .isLessThan(8.0);
  }

  /** Creates a hub with {@code edges} outgoing edges, deletes them oldest first in one transaction and returns its time. */
  private long deleteEdgesOfAHub(final int edges) {
    final RID hub = createHub(edges);
    final List<RID> oldestFirst = new ArrayList<>(edges);
    database.transaction(() -> {
      for (final Edge edge : hub.asVertex().getEdges(Vertex.DIRECTION.OUT))
        oldestFirst.add(edge.getIdentity());
    });
    Collections.reverse(oldestFirst);

    final StallAwareStopwatch stopwatch = StallAwareStopwatch.start();
    database.transaction(() -> {
      for (final RID edge : oldestFirst)
        edge.asEdge().delete();
    });
    final long effectiveMs = stopwatch.effectiveMs();

    database.transaction(() -> assertThat(hub.asVertex().countEdges(Vertex.DIRECTION.OUT, null)).isZero());
    return effectiveMs;
  }

  /**
   * Removals in any order, appends to the list in between, and the chunks that empty on the way (deleted and relinked around):
   * the list holds exactly the edges left, in the transaction and after it, and the database checks clean.
   */
  // Regression: #13490
  @Test
  void removalsThroughTheLocatorKeepTheListExact() {
    final int edges = 3_000;
    final RID hub = createHub(edges);

    final List<RID> all = new ArrayList<>();
    database.transaction(() -> {
      for (final Edge edge : hub.asVertex().getEdges(Vertex.DIRECTION.OUT))
        all.add(edge.getIdentity());
    });
    Collections.shuffle(all, new Random(13490));
    final Set<RID> expected = new HashSet<>(all);

    database.transaction(() -> {
      int deleted = 0;
      for (final RID edge : all.subList(0, edges * 2 / 3)) {
        edge.asEdge().delete();
        expected.remove(edge);
        // An append now and then grows the head while the old chunks are emptied
        if (++deleted % 100 == 0)
          expected.add(hub.asVertex().modify().newEdge(EDGE_TYPE, database.newVertex(VERTEX_TYPE).save()).getIdentity());
      }
      final TransactionContext tx = ((DatabaseInternal) database).getTransaction();
      assertThat(tx.getEdgeEntryLocator(false)).as("the removal walks of a list this long record its entries").isNotNull();
      assertThat(edgesOf(hub)).containsExactlyInAnyOrderElementsOf(expected);
    });
    database.transaction(() -> assertThat(edgesOf(hub)).containsExactlyInAnyOrderElementsOf(expected));

    // Every edge left, the appended ones included: every chunk empties, and the list ends with an empty head only
    database.transaction(() -> {
      for (final RID edge : new ArrayList<>(expected))
        edge.asEdge().delete();
      assertThat(hub.asVertex().countEdges(Vertex.DIRECTION.OUT, null)).isZero();
    });
    database.transaction(() -> {
      assertThat(edgesOf(hub)).isEmpty();
      // A short chain: the emptied chunks were deleted and relinked around, not left in it
      int chunks = 0;
      for (EdgeSegment chunk = (EdgeSegment) ((VertexInternal) hub.asVertex(true)).getOutEdgesHeadChunk().getRecord(); chunk != null;
          chunk = chunk.getPrevious())
        ++chunks;
      assertThat(chunks).isLessThanOrEqualTo(2);
    });

    try (final ResultSet rs = database.command("sql", "CHECK DATABASE")) {
      final Result check = rs.next();
      assertThat(check.<Long>getProperty("totalErrors")).isZero();
    }
  }

  /** A located chunk is only a candidate: a stale one (the edge's entry already gone) makes the removal walk as before. */
  // Regression: #13490
  @Test
  void aStaleLocationFallsBackToTheWalk() {
    final int edges = 2_000;
    final RID hub = createHub(edges);
    final List<RID> oldestFirst = new ArrayList<>();
    database.transaction(() -> {
      for (final Edge edge : hub.asVertex().getEdges(Vertex.DIRECTION.OUT))
        oldestFirst.add(edge.getIdentity());
    });
    Collections.reverse(oldestFirst);

    // Rolled back: the entries taken out by hand below would leave the edges without their entries
    database.begin();
    try {
      // The first removal walks to the oldest chunk and records the chunks it passed
      oldestFirst.get(0).asEdge().delete();
      final EdgeEntryLocator locator = ((DatabaseInternal) database).getTransaction().getEdgeEntryLocator(false);
      assertThat(locator).isNotNull();
      final RID located = oldestFirst.get(1);
      assertThat(locator.chunkOf(hub, Vertex.DIRECTION.OUT, located)).isNotNull();

      // The located entry is taken out behind the locator's back: the edge's removal finds it gone and walks
      final Edge edge = located.asEdge();
      final EdgeLinkedList list = ((DatabaseInternal) database).getGraphEngine()
          .getEdgeHeadChunk((VertexInternal) hub.asVertex(true), Vertex.DIRECTION.OUT);
      list.removeEdgeRID(located);
      assertThat(list.removeEdge(edge)).isZero();
      // An entry it never recorded is walked to as well
      final Edge newest = oldestFirst.get(oldestFirst.size() - 1).asEdge();
      assertThat(list.removeEdge(newest)).isEqualTo(1);
      assertThat(list.removeEdge(newest)).isZero();
    } finally {
      database.rollback();
    }
  }

  /** A vertex with {@code edges} outgoing edges, each to a vertex of its own. */
  private RID createHub(final int edges) {
    final RID[] hub = new RID[1];
    database.transaction(() -> {
      final MutableVertex created = database.newVertex(VERTEX_TYPE).save();
      for (int i = 0; i < edges; i++)
        created.newEdge(EDGE_TYPE, database.newVertex(VERTEX_TYPE).save());
      hub[0] = created.getIdentity();
    });
    return hub[0];
  }

  private List<RID> edgesOf(final RID vertex) {
    final List<RID> edges = new ArrayList<>();
    final Iterator<Edge> it = vertex.asVertex().getEdges(Vertex.DIRECTION.OUT).iterator();
    while (it.hasNext())
      edges.add(it.next().getIdentity());
    return edges;
  }
}
