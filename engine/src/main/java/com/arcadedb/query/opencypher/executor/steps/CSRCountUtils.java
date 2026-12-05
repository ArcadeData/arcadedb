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
package com.arcadedb.query.opencypher.executor.steps;

import com.arcadedb.database.Database;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.graph.GraphTraversalProvider;
import com.arcadedb.graph.GraphTraversalProviderRegistry;
import com.arcadedb.graph.GraphViewPins;
import com.arcadedb.graph.IncomingEdgeLookup;
import com.arcadedb.graph.NeighborView;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.Labels;
import com.arcadedb.query.opencypher.executor.SelfLoops;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.VertexType;
import com.arcadedb.utility.IntHashSet;

import java.util.Arrays;
import java.util.Iterator;
import java.util.List;

/**
 * Shared static utilities for CSR count-push-down operators.
 */
public final class CSRCountUtils {

  private CSRCountUtils() {
  }

  /**
   * Loads the vertex {@code rid} names, or answers {@code null} when a commit deleted it since the scan, or the adjacency, that
   * named it was read. A count answered by a push-down is not a snapshot under READ_COMMITTED: a vertex the statement no longer
   * finds adds no path, as the scan itself skips it and as {@link VertexPredicate} treats it, instead of failing the whole count
   * with a {@link RecordNotFoundException} that nothing retries (issue #14052). Only the lookup is guarded, so an error raised
   * while the caller walks the vertex it got still reaches the statement.
   *
   * @param db  the database the count runs on
   * @param rid the vertex to load
   *
   * @return the vertex, or {@code null} when it no longer exists
   */
  public static Vertex lookupVertexOrNull(final Database db, final RID rid) {
    try {
      return (Vertex) db.lookupByRID(rid, true);
    } catch (final RecordNotFoundException e) {
      return null;
    }
  }

  /**
   * Propagates counts one hop through the CSR adjacency. Uses NeighborView when available,
   * falls back to per-node neighbor lookup.
   *
   * @param provider the CSR provider
   * @param current  current path counts indexed by node ID
   * @param dir      traversal direction
   * @param edgeType edge type label
   * @return next-level counts
   */
  public static long[] propagateOneHop(final GraphTraversalProvider provider, final long[] current,
      final Vertex.DIRECTION dir, final String edgeType) {
    final int nodeCount = current.length;
    final long[] next = new long[nodeCount];
    final NeighborView view = provider.getNeighborView(dir, edgeType);
    if (view != null) {
      final int[] nbrs = view.neighbors();
      final boolean undirected = dir == Vertex.DIRECTION.BOTH;
      for (int v = 0; v < nodeCount; v++) {
        if (current[v] == 0)
          continue;
        final long pathCount = current[v];
        if (undirected) {
          // A SELF LOOP IS TWO ENTRIES OF THE MERGED RANGE AND ONE RELATIONSHIP: EACH PAIR CARRIES THE PATHS ONCE
          int selfEntries = 0;
          for (int j = view.offset(v), end = view.offsetEnd(v); j < end; j++)
            if (nbrs[j] == v)
              ++selfEntries;
            else
              next[nbrs[j]] += pathCount;
          next[v] += pathCount * (selfEntries / 2);
        } else
          for (int j = view.offset(v), end = view.offsetEnd(v); j < end; j++)
            next[nbrs[j]] += pathCount;
      }
    } else {
      for (int v = 0; v < nodeCount; v++) {
        if (current[v] == 0)
          continue;
        final long pathCount = current[v];
        for (final int neighbor : hopNeighborIds(provider, v, dir, edgeType))
          next[neighbor] += pathCount;
      }
    }
    return next;
  }

  /**
   * Zeros out entries in counts where the node's bucket ID is not in the valid set.
   * <p>
   * A {@code null} set is "no filter" and leaves every count alone; an <b>empty</b> one is "matches nothing" and
   * zeroes all of them. See {@link #buildValidBuckets}.
   */
  public static void filterByBuckets(final GraphTraversalProvider provider, final long[] counts,
      final IntHashSet validBuckets) {
    if (validBuckets == null)
      return;
    if (validBuckets.isEmpty()) {
      Arrays.fill(counts, 0L);
      return;
    }
    for (int v = 0; v < counts.length; v++) {
      if (counts[v] > 0) {
        final RID rid = provider.getRID(v);
        if (!validBuckets.contains(rid.getBucketId()))
          counts[v] = 0;
      }
    }
  }

  /**
   * Zeros out entries using pre-computed bucket IDs (avoids per-node getRID calls).
   * <p>
   * {@code bucketIds} is read only when the filter can keep something, so a caller with no label on any position may
   * pass {@code null} for it.
   */
  public static void filterByBuckets(final int[] bucketIds, final long[] counts,
      final IntHashSet validBuckets) {
    if (validBuckets == null)
      return;
    if (validBuckets.isEmpty()) {
      Arrays.fill(counts, 0L);
      return;
    }
    for (int v = 0; v < counts.length; v++) {
      if (counts[v] > 0 && !validBuckets.contains(bucketIds[v]))
        counts[v] = 0;
    }
  }

  /**
   * Pre-computes the set of bucket IDs a vertex type label's records live in.
   * <p>
   * <b>The two "nothing to filter on" answers are not the same answer</b>, and issue #5757 is that they used to
   * share one {@code null}:
   * <ul>
   *   <li>{@code null} - <b>no label was given</b>, so the position accepts every vertex and nothing is filtered;</li>
   *   <li>an <b>empty</b> set - a label was given and no record can carry it, so the position accepts nothing.</li>
   * </ul>
   * A caller that reads the empty set as "no filter" counts an unfiltered pattern, and one that reads the {@code
   * null} as "no vertices" answers 0 for a pattern that does match. Both were live wrong answers in issue #5715, from
   * the two ends of this one overload. Every consumer here now branches on {@code null} alone and lets an empty set
   * fall through to the membership test, which keeps nothing.
   *
   * @return null when no label was given, otherwise the label's bucket ids - empty when it is not a declared vertex type
   */
  public static IntHashSet buildValidBuckets(final Database db, final String label) {
    if (label == null)
      return null;
    final IntHashSet buckets = new IntHashSet();
    if (!db.getSchema().existsType(label))
      return buckets;
    final DocumentType type = db.getSchema().getType(label);
    // A label naming a type that is not a vertex type (an edge type shares the namespace of the node labels) is carried by no node
    // (issue #14076)
    if (!(type instanceof VertexType))
      return buckets;
    for (final var b : type.getBuckets(true))
      buckets.add(b.getFileId());
    return buckets;
  }

  /**
   * The provider the OLTP paths may use to expand one vertex's neighbors, or null when none may be used.
   * <p>
   * These paths walk the vertices themselves and consult a provider per vertex, falling back to the edge list for
   * any vertex the provider does not map. That fallback covers a vertex <b>outside</b> the provider's node domain,
   * and nothing covers a vertex inside it whose neighbors are outside: {@code getNeighborIds} answers with the
   * adjacency the view holds, and the edges leading out of the view are simply not in it. A view built over a
   * subset of the vertex types is therefore not usable as a per-vertex accelerator at all, however well it covers
   * the edge types, and the count has to come off the edge lists (issue #5757).
   */
  public static GraphTraversalProvider findAcceleratingProvider(final Database db, final String... edgeTypes) {
    // Pinned: the walk asks it per vertex, and every answer has to come from one snapshot (issue #10415)
    final GraphTraversalProvider provider = GraphViewPins.pinAlone(GraphTraversalProviderRegistry.findProvider(db, edgeTypes));
    return provider != null && provider.coversVertexType(null) ? provider : null;
  }

  /**
   * The vertices an anchor position starts from: the label's own when one was given, <b>every vertex in the
   * schema</b> when none was (issue #5757).
   * <p>
   * An unlabelled anchor is what {@code MATCH ()-[:TYPE]->() RETURN count(*)} has, and there is no cheaper question
   * to ask a graph. It used to leave every operator with no set to enumerate; "every vertex" is the set it means.
   * Both walks are the one in {@code Labels.iterateMatchingVertices}, which visits no vertex twice and which the
   * MATCH anchor and the start of a pattern comprehension scan with as well (issue #6352). Sharing it also means a
   * label that names an edge or document type answers with no anchors rather than with records that are not
   * vertices: labels and relationship types are separate namespaces, the rule the rest of the engine already
   * applies.
   *
   * @return an iterator over the anchor vertices, empty when no vertex type carries the label
   */
  public static Iterator<? extends Identifiable> iterateAnchors(final Database db, final String label) {
    return Labels.iterateMatchingVertices(db, label != null ? List.of(label) : null, false);
  }

  /**
   * Walks a multi-hop arm from a single start node, returning all reachable endpoint node IDs.
   * For single-hop arms, returns direct neighbors.
   */
  public static int[] walkArm(final GraphTraversalProvider provider, final int startId,
      final String[] edgeTypes, final Vertex.DIRECTION[] directions) {
    return walkArm(provider, startId, edgeTypes, directions, null);
  }

  /**
   * Walks a multi-hop arm from a single start node with optional intermediate node type filtering.
   * The {@code intermediateLabels} array (if non-null) has one entry per hop, specifying the
   * required type label for nodes reached at that hop. Null entries mean no filtering.
   * <p>
   * This is critical for queries like Q2 where REPLY_OF reaches both Posts and Comments
   * but only Posts should match the intermediate {@code (po:Post)} node pattern.
   */
  public static int[] walkArm(final GraphTraversalProvider provider, final int startId,
      final String[] edgeTypes, final Vertex.DIRECTION[] directions,
      final IntHashSet[] intermediateValidBuckets) {
    return walkArm(provider, startId, edgeTypes, directions, intermediateValidBuckets, null);
  }

  /**
   * {@link #walkArm(GraphTraversalProvider, int, String[], Vertex.DIRECTION[], IntHashSet[])} that also keeps, at each hop,
   * only the nodes the property predicate of the position reached accepts (issue #9608). A null array, or a null entry, is no
   * predicate.
   */
  public static int[] walkArm(final GraphTraversalProvider provider, final int startId,
      final String[] edgeTypes, final Vertex.DIRECTION[] directions,
      final IntHashSet[] intermediateValidBuckets, final VertexPredicate.Evaluation[] filters) {
    int[] current = new int[]{startId};
    for (int hop = 0; hop < edgeTypes.length; hop++) {
      int totalNext = 0;
      for (final int nid : current)
        totalNext += hopNeighborIds(provider, nid, directions[hop], edgeTypes[hop]).length;
      if (totalNext == 0)
        return new int[0];
      final int[] next = new int[totalNext];
      int pos = 0;
      for (final int nid : current) {
        final int[] neighbors = hopNeighborIds(provider, nid, directions[hop], edgeTypes[hop]);
        System.arraycopy(neighbors, 0, next, pos, neighbors.length);
        pos += neighbors.length;
      }

      // Apply intermediate node type filter if specified. An empty set is a label that matches nothing, so it drops
      // the whole frontier rather than being read as "no filter" (issue #5757).
      if (intermediateValidBuckets != null && intermediateValidBuckets[hop] != null) {
        int writePos = 0;
        for (int i = 0; i < pos; i++) {
          final RID rid = provider.getRID(next[i]);
          if (intermediateValidBuckets[hop].contains(rid.getBucketId()))
            next[writePos++] = next[i];
        }
        current = Arrays.copyOf(next, writePos);
      } else {
        current = pos < next.length ? Arrays.copyOf(next, pos) : next;
      }
      if (filters != null && filters[hop] != null)
        current = filters[hop].retain(current);
    }
    return current;
  }

  /**
   * The neighbors one relationship pattern reaches from a node. An undirected hop reads both adjacency lists of the node
   * and a self loop sits in both, so the provider answers it twice; the pattern matches it once, as the row pipeline and
   * Neo4j do, so one of the two copies is dropped (issue #9539). A directed hop is answered as the provider gives it.
   */
  public static int[] hopNeighborIds(final GraphTraversalProvider provider, final int nodeId,
      final Vertex.DIRECTION direction, final String... edgeTypes) {
    final int[] neighbors = provider.getNeighborIds(nodeId, direction, edgeTypes);
    return direction == Vertex.DIRECTION.BOTH ? SelfLoops.deduplicate(neighbors, nodeId) : neighbors;
  }

  /**
   * The number of relationships one pattern hop matches from a node: {@link GraphTraversalProvider#countEdges}, with a
   * self loop counted once on an undirected hop, where the provider counts it in both of the lists it sits in (issues
   * #8750, #9540).
   */
  public static long hopDegree(final GraphTraversalProvider provider, final int nodeId,
      final Vertex.DIRECTION direction, final String... edgeTypes) {
    final long degree = provider.countEdges(nodeId, direction, edgeTypes);
    return direction == Vertex.DIRECTION.BOTH && degree > 0 ? degree - selfLoops(provider, nodeId, edgeTypes) : degree;
  }

  /**
   * {@link #hopDegree}, counting only the relationships whose far end carries {@code label} when it is not null. The
   * neighbour's type is read from the bucket of its RID, so no record is loaded (issue #11583).
   */
  public static long hopDegree(final GraphTraversalProvider provider, final Schema schema, final int nodeId,
      final Vertex.DIRECTION direction, final String label, final String... edgeTypes) {
    if (label == null)
      return hopDegree(provider, nodeId, direction, edgeTypes);
    long count = 0;
    for (final int neighbor : hopNeighborIds(provider, nodeId, direction, edgeTypes))
      if (Labels.carriesLabel(schema, provider.getRID(neighbor), label))
        ++count;
    return count;
  }

  /**
   * The relationships one pattern hop matches from {@code vertex} through its own edge lists, counting only those whose
   * far end carries {@code label} when it is not null (issue #11583). The incoming side of a unidirectional edge type
   * comes from the query's lookup (issue #8625); an undirected self loop is one relationship (issue #8750).
   */
  public static long patternDegree(final CommandContext context, final Vertex vertex, final Vertex.DIRECTION direction,
      final String label, final String... edgeTypes) {
    if (label == null)
      return IncomingEdgeLookup.countPatternEdges(context, vertex, direction, edgeTypes);
    final Iterator<Vertex> adjacent = IncomingEdgeLookup.getVertices(context, vertex, direction, edgeTypes);
    long count = 0;
    for (final Iterator<Vertex> neighbors = direction == Vertex.DIRECTION.BOTH ?
        SelfLoops.deduplicating(adjacent, vertex.getIdentity()) : adjacent; neighbors.hasNext(); )
      if (Labels.hasLabel(neighbors.next(), label))
        ++count;
    return count;
  }

  /**
   * The self loops of a node: the equal range of its own id in its sorted outgoing adjacency when the provider can
   * answer it exactly, otherwise counted off the outgoing neighbors. Every self loop is in the outgoing list, whatever
   * the edge type declares.
   */
  public static long selfLoops(final GraphTraversalProvider provider, final int nodeId, final String... edgeTypes) {
    final long exact = provider.countEdgesBetween(nodeId, nodeId, Vertex.DIRECTION.OUT, edgeTypes);
    if (exact >= 0)
      return exact;
    long count = 0;
    for (final int neighbor : provider.getNeighborIds(nodeId, Vertex.DIRECTION.OUT, edgeTypes))
      if (neighbor == nodeId)
        ++count;
    return count;
  }

  /**
   * The {@link NeighborView} of one pattern hop over a whole graph. A directed hop is the provider's own view. The merged
   * view of an undirected hop holds every self loop twice, once per list it sits in, and the pattern matches it once
   * (issues #8750, #9283, #9540): {@link NeighborView#withSelfLoopsOnce()} keeps one entry of each pair, built once per
   * view and memoized on it, so the operators that run once per query reuse the copy for as long as the provider keeps
   * the view. A per-row caller reads the provider's view and drops the copies itself ({@link #appendHopNeighbors}),
   * rather than paying for a copy of the whole graph to read the few nodes a row reaches.
   *
   * @return null when the provider has no view for the hop
   */
  public static NeighborView patternView(final GraphTraversalProvider provider, final Vertex.DIRECTION direction,
      final String... edgeTypes) {
    final NeighborView view = provider.getNeighborView(direction, edgeTypes);
    return view != null && direction == Vertex.DIRECTION.BOTH ? view.withSelfLoopsOnce() : view;
  }

  /**
   * Copies the neighbors a pattern hop reaches from {@code node} out of {@code view} into {@code target} from
   * {@code pos}, keeping one entry of the two a self loop has in the merged range of an undirected hop.
   *
   * @return the position after the last entry copied
   */
  public static int appendHopNeighbors(final NeighborView view, final int node, final boolean undirected,
      final int[] target, final int pos) {
    if (undirected)
      return view.copyNeighborsWithSelfLoopsOnce(node, target, pos);
    final int from = view.offset(node);
    final int length = view.offsetEnd(node) - from;
    System.arraycopy(view.neighbors(), from, target, pos, length);
    return pos + length;
  }

  /**
   * Packs two int node IDs into a single long key for hash map lookups.
   */
  public static long packPair(final int a, final int b) {
    return ((long) a << 32) | (b & 0xFFFFFFFFL);
  }
}
