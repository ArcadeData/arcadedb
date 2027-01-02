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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.graph.GraphTraversalProvider;
import com.arcadedb.graph.NeighborView;
import com.arcadedb.graph.Vertex;
import com.arcadedb.graph.VertexInternal;
import com.arcadedb.index.IndexException;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Schema;

import com.arcadedb.utility.IntHashSet;
import com.arcadedb.utility.RidLongHashMap;

import java.util.Arrays;
import java.util.Iterator;
import java.util.function.Consumer;

/**
 * Count operator for linear chain patterns (Q1, Q5, Q6).
 * Propagates path counts level-by-level through the CSR adjacency structure
 * using two {@code long[]} arrays indexed by dense node IDs.
 */
public final class PropagateChainOp implements CountOp {
  /** What {@link #resolveKeyAnchor} answers when the chain has no key anchor, or its index could not be read whole. */
  private static final RID KEY_NOT_READ = new RID(-1, -1L);

  private final String[]           nodeLabels;
  private final String[]           edgeTypes;
  private final Vertex.DIRECTION[] directions;
  private final int                inequalityIdxA;
  private final int                inequalityIdxB;
  private final RID                anchorRid;
  private final VertexInternal     anchorVertex;
  /** The vertex position 0 is pinned to by a UNIQUE key, looked up when the operator runs (issue #11594); null for none. */
  private final UniqueKeyAnchor    keyAnchor;
  /** One per position: the property filter on top of its label, null where it has none. Null when no position has one. */
  private final VertexPredicate[]  predicates;

  public PropagateChainOp(final String[] nodeLabels, final String[] edgeTypes,
      final Vertex.DIRECTION[] directions,
      final int inequalityIdxA, final int inequalityIdxB) {
    this(nodeLabels, edgeTypes, directions, inequalityIdxA, inequalityIdxB, null, null, null);
  }

  public PropagateChainOp(final String[] nodeLabels, final String[] edgeTypes,
      final Vertex.DIRECTION[] directions,
      final int inequalityIdxA, final int inequalityIdxB, final RID anchorRid, final VertexInternal anchorVertex) {
    this(nodeLabels, edgeTypes, directions, inequalityIdxA, inequalityIdxB, anchorRid, anchorVertex, null);
  }

  /**
   * @param anchorRid    the one vertex position 0 is already bound to, or null when position 0 is a label whose
   *                     buckets are enumerated. A seeded anchor is what keeps the push-down for a <b>correlated</b>
   *                     body: the outer row bound the start of the chain, so the same propagation runs from that
   *                     single node instead of from every vertex carrying a label (issue #5758).
   * @param anchorVertex that vertex as the outer row already holds it, or null. The OLTP walk expands it directly
   *                     instead of loading {@code anchorRid} again - once per outer row, and a vertex with large
   *                     properties is a multi-page read. The walk still reads the copy the transaction caches for
   *                     that RID when there is one, as a lookup would, so a handle taken before a write in the same
   *                     transaction does not hide the adjacency the write produced.
   * @param predicates   one entry per position (null where the position has none): the property predicates written on
   *                     the node, applied once per distinct vertex the position reaches (issue #9595). Null for none.
   */
  public PropagateChainOp(final String[] nodeLabels, final String[] edgeTypes,
      final Vertex.DIRECTION[] directions,
      final int inequalityIdxA, final int inequalityIdxB, final RID anchorRid, final VertexInternal anchorVertex,
      final VertexPredicate[] predicates) {
    this(nodeLabels, edgeTypes, directions, inequalityIdxA, inequalityIdxB, anchorRid, anchorVertex, null, predicates);
  }

  /**
   * A chain whose position 0 is pinned to one vertex by an equality on every column of a UNIQUE index (issue #11594): the
   * vertex is looked up when the operator runs and the chain is walked from it alone, as from a seeded anchor, so the count
   * costs the seek and that vertex's paths rather than a walk of its label. The predicate of position 0 carries the key
   * equality too, so the vertex found is checked as a seeded one is, and a lookup a concurrent DDL refuses falls back to the
   * walk of the label, which applies it.
   */
  public PropagateChainOp(final String[] nodeLabels, final String[] edgeTypes, final Vertex.DIRECTION[] directions,
      final UniqueKeyAnchor keyAnchor, final VertexPredicate[] predicates) {
    this(nodeLabels, edgeTypes, directions, -1, -1, null, null, keyAnchor, predicates);
  }

  private PropagateChainOp(final String[] nodeLabels, final String[] edgeTypes,
      final Vertex.DIRECTION[] directions,
      final int inequalityIdxA, final int inequalityIdxB, final RID anchorRid, final VertexInternal anchorVertex,
      final UniqueKeyAnchor keyAnchor, final VertexPredicate[] predicates) {
    if (anchorVertex != null && !anchorVertex.getIdentity().equals(anchorRid))
      throw new IllegalArgumentException("Anchor vertex " + anchorVertex.getIdentity() + " is not " + anchorRid);
    if (predicates != null && predicates.length != nodeLabels.length)
      throw new IllegalArgumentException("Expected one predicate slot per position, found " + predicates.length);
    this.nodeLabels = nodeLabels;
    this.edgeTypes = edgeTypes;
    this.directions = directions;
    this.inequalityIdxA = inequalityIdxA;
    this.inequalityIdxB = inequalityIdxB;
    this.anchorRid = anchorRid;
    this.anchorVertex = anchorVertex;
    this.keyAnchor = keyAnchor;
    this.predicates = VertexPredicate.any(predicates) ? predicates : null;
  }

  /**
   * The record of the key anchor, as the lookup loaded it: null when no record holds the key, {@link #KEY_NOT_READ} when the
   * chain has no key anchor or a concurrent DDL left its index unable to answer whole, for the caller to walk the label of
   * position 0, whose predicate applies the same equality.
   */
  private Identifiable resolveKeyAnchor(final Database db) {
    if (keyAnchor == null)
      return KEY_NOT_READ;
    try {
      return keyAnchor.resolve(db);
    } catch (final IndexException e) {
      return KEY_NOT_READ;
    }
  }

  /**
   * Whether the record a key anchor found starts a walk: a vertex, or a RID not loaded yet. No record (no key) and a document or
   * an edge of a type holding the key are no vertex, which a node pattern matches only.
   */
  private static boolean startsAWalk(final Identifiable keyed) {
    return keyed != null && (keyed instanceof VertexInternal || !(keyed instanceof Document));
  }

  /** Whether the walk starts from one vertex, bound by the outer row or pinned by a UNIQUE key, rather than from a label. */
  public boolean isSeeded() {
    return anchorRid != null || keyAnchor != null;
  }

  @Override
  public String[] edgeTypes() {
    return edgeTypes;
  }

  /**
   * The chain is walked from position 0. With no label there, the anchors are every vertex, which only a provider
   * whose node domain <i>is</i> every vertex can enumerate (issue #5757). An unlabelled position seeded from the
   * outer row's bound vertex (issue #5758) is still a single unlabelled anchor, so the same full-coverage
   * requirement decides whether the seeded walk may use a CSR provider too.
   */
  @Override
  public boolean requiresFullVertexCoverage() {
    return nodeLabels[0] == null;
  }

  @Override
  public long execute(final GraphTraversalProvider provider, final Database db, final WorkGuard guard) {
    final VertexPredicate.Evaluation[] filters = VertexPredicate.evaluations(predicates, db, provider);
    if (anchorRid != null)
      return executeFromSeededAnchor(provider, db, filters, guard, anchorRid, anchorVertex);
    final Identifiable keyed = resolveKeyAnchor(db);
    // the vertex as the lookup loaded it, from the committed state that held the key: re-read, it could hold another one
    if (keyed != KEY_NOT_READ)
      return startsAWalk(keyed) ? executeFromSeededAnchor(provider, db, filters, guard, keyed.getIdentity(),
          keyed instanceof VertexInternal vertex ? vertex : null) : 0L;

    final int nodeIdUpperBound = provider.getNodeIdUpperBound();
    final int hops = edgeTypes.length;

    // Pre-compute valid bucket sets for type filtering at each level. null = unlabelled, so no filter.
    final IntHashSet[] validBuckets = new IntHashSet[hops + 1];
    for (int i = 0; i <= hops; i++)
      validBuckets[i] = CSRCountUtils.buildValidBuckets(db, nodeLabels[i]);

    // When inequality is present and the inequality source is at position 0,
    // choose between per-source expansion and dense propagation.
    // Dense propagation + self-loop subtraction is preferred because it processes
    // all edges sequentially (cache-friendly). The self-loop subtraction uses
    // edge-scan with sorted merge for 3-hop sub-chains (O(|E_middle|) ops),
    // or per-anchor frontier expansion for shorter sub-chains.
    // Only fall back to per-source for very short chains (≤ 2 hops) where the
    // dense array allocation overhead isn't justified.
    if (inequalityIdxA >= 0 && inequalityIdxB >= 0
        && Math.min(inequalityIdxA, inequalityIdxB) == 0
        && hops <= 2)
      return executePerSourceInequality(provider, nodeIdUpperBound, validBuckets, filters, guard);

    // Standard dense array propagation for chains without inequality
    // (or with inequality source not at position 0)

    // Pre-compute bucket IDs once for all filtering operations. A pattern that labels no position needs none of
    // them, and the scan costs one getRID per node.
    final int[] bucketIds = anyLabelled(validBuckets)
        ? precomputeBucketIds(provider, nodeIdUpperBound, guard) : null;

    // Initialize anchor counts via bucket filtering (avoids OLTP iterateType). An unlabelled anchor accepts every
    // vertex, which is the whole node domain (issue #5757).
    long[] current = new long[nodeIdUpperBound];
    final IntHashSet anchorBuckets = validBuckets[0];
    for (int v = 0; v < nodeIdUpperBound; v++) {
      guard.checkPeriodically(v);
      if (!provider.isNodeLive(v))
        continue;
      if (anchorBuckets == null || anchorBuckets.contains(bucketIds[v]))
        current[v] = 1;
    }
    // A property predicate is asked after the label, of the vertices the label kept: once per vertex per position,
    // whatever the number of paths reaching it (issue #9595)
    applyFilter(filters, 0, current, continuationOf(provider, 0));

    // THE LEVEL A HOP LEAVES FROM, KEPT FOR THE NEXT HOP WHEN THE TWO MAY BIND ONE SELF LOOP (ISSUE #11918)
    final boolean[] selfLoopPairs = selfLoopPairs(db);
    long[] pairStart = null;

    // THE PATHS FROM THE ANCHORS TO THE EARLIER POSITION OF THE INEQUALITY: WHAT A PATH THAT CLOSES ON ITSELF THERE IS
    // REACHED BY. THE PROPAGATION BELOW COMPUTES THEM ON ITS WAY, AND EACH LEVEL IS A NEW ARRAY, SO IT IS KEPT AS IT IS
    final int idxA = Math.min(inequalityIdxA, inequalityIdxB);
    long[] prefix = idxA == 0 ? current : null;
    for (int hop = 0; hop < hops; hop++) {
      // One hop is a full O(V + E) pass, so a per-hop check is the natural granularity here - the pass itself is
      // sequential array arithmetic that a per-element check would only slow down (issue #6266).
      guard.check();
      final long[] leaving = current;
      current = CSRCountUtils.propagateOneHop(provider, current, directions[hop], edgeTypes[hop]);
      if (pairStart != null)
        subtractSharedSelfLoops(provider, db, hop - 1, pairStart, current, validBuckets, filters, bucketIds, guard);
      CSRCountUtils.filterByBuckets(bucketIds, current, validBuckets[hop + 1]);
      applyFilter(filters, hop + 1, current, continuationOf(provider, hop + 1));
      if (hop + 1 == idxA)
        prefix = current;
      pairStart = selfLoopPairs != null && hop < selfLoopPairs.length && selfLoopPairs[hop] ? leaving : null;
    }

    long total = 0;
    for (int v = 0; v < nodeIdUpperBound; v++) {
      guard.checkPeriodically(v);
      if (!provider.isNodeLive(v))
        continue;
      total += current[v];
    }

    if (inequalityIdxA >= 0 && inequalityIdxB >= 0)
      total -= countSelfLoopPaths(provider, validBuckets, filters, prefix, bucketIds, guard);

    return total;
  }

  /** Whether any position of the chain carries a label, i.e. whether per-node bucket ids are worth computing. */
  private static boolean anyLabelled(final IntHashSet[] validBuckets) {
    for (final IntHashSet buckets : validBuckets)
      if (buckets != null)
        return true;
    return false;
  }

  /**
   * The pairs of adjacent hops of this chain whose shared self loops the count subtracts ({@link #sharedSelfLoopPairs}),
   * null for none. A chain with an inequality has none: the planner accepts it only when the inequality rescues every
   * overlapping pair. A one-hop chain has no pair, and its schema is not read.
   */
  private boolean[] selfLoopPairs(final Database db) {
    return edgeTypes.length < 2 || inequalityIdxA >= 0 ? null : sharedSelfLoopPairs(db.getSchema(), edgeTypes, directions);
  }

  /**
   * The pairs of adjacent hops that can bind one relationship, which is then a self loop (issue #11918): entry {@code i} is
   * true when hops {@code i} and {@code i + 1} are walked the same way, both outgoing or both incoming, over one type or a
   * type and one that extends it. Such hops share a relationship only as {@code (v)-[e]->(v)-[e]->(v)}: the source of the
   * one is the source of the other and likewise the targets, so the three positions are one vertex. Null when no pair can.
   * <p>
   * Relationship uniqueness forbids those paths and the propagation counts them, so the level after hop {@code i + 1}
   * loses, for each vertex {@code v}, the paths reaching it at position {@code i} times its self loops that match both
   * hops, when {@code v} carries position {@code i + 1} as well. The level after it is the propagation of a level that
   * is right already, so each level holds the paths of the chain so far whose relationships are distinct. Three hops in a
   * row bound to one self loop are not subtracted twice and added back: the first and the third of them are not
   * adjacent, so the planner accepts the chain only when no edge type matches both, and then no self loop matches all
   * three.
   * <p>
   * Two adjacent hops walked against each other, or undirected, share an ordinary edge too ({@code (a)-[e]->(b)<-[e]-(a)}):
   * the planner declines them. A pair the chain's inequality rescues is no pair here: the planner declines a chain with
   * an inequality and a pair this would correct. Two types that only a third type extends ({@code KL EXTENDS K, L}) are no
   * pair either: the self loops both hops match are those of the third type, which {@link #sharedSelfLoopType} does not
   * name, so the planner declines that chain.
   */
  public static boolean[] sharedSelfLoopPairs(final Schema schema, final String[] edgeTypes,
      final Vertex.DIRECTION[] directions) {
    boolean[] pairs = null;
    for (int i = 0; i + 1 < edgeTypes.length; i++)
      if (directions[i] == directions[i + 1] && directions[i] != Vertex.DIRECTION.BOTH
          && oneTypeIsOrExtendsTheOther(schema, edgeTypes[i], edgeTypes[i + 1])) {
        if (pairs == null)
          pairs = new boolean[edgeTypes.length - 1];
        pairs[i] = true;
      }
    return pairs;
  }

  private static boolean oneTypeIsOrExtendsTheOther(final Schema schema, final String first, final String second) {
    if (first.equals(second))
      return true;
    final DocumentType firstType = schema.getTypeOrNull(first);
    final DocumentType secondType = schema.getTypeOrNull(second);
    return firstType != null && secondType != null && (firstType.instanceOf(second) || secondType.instanceOf(first));
  }

  /**
   * The type whose self loops hops {@code from} and {@code from + 1} can both bind: of two overlapping types, the one that
   * is, or extends, the other.
   */
  private String sharedSelfLoopType(final Database db, final int from) {
    final DocumentType second = db.getSchema().getTypeOrNull(edgeTypes[from + 1]);
    return second != null && second.instanceOf(edgeTypes[from]) ? edgeTypes[from + 1] : edgeTypes[from];
  }

  /** Whether a vertex of {@code bucketId} carries the labels of the positions {@code from} to {@code to}, inclusive. */
  private static boolean labelledAt(final IntHashSet[] validBuckets, final int from, final int to, final int bucketId) {
    for (int q = from; q <= to; q++)
      if (validBuckets[q] != null && !validBuckets[q].contains(bucketId))
        return false;
    return true;
  }

  /** Whether the property predicates of the positions {@code from} to {@code to}, inclusive, accept the vertex of the RID. */
  private static boolean passesAt(final VertexPredicate.Evaluation[] filters, final int from, final int to, final RID rid) {
    for (int q = from; q <= to && filters != null; q++)
      if (filters[q] != null && !filters[q].acceptsRid(rid))
        return false;
    return true;
  }

  /**
   * Subtracts from {@code counts}, the paths the propagation brought to each vertex at position {@code from + 2} before
   * that position's label and predicate are applied, the paths whose hops {@code from} and {@code from + 1} bind one self
   * loop (see {@link #sharedSelfLoopPairs}). Their vertex has to carry position {@code from + 1}; the position they end at
   * is filtered with the rest of the level afterwards.
   */
  private void subtractSharedSelfLoops(final GraphTraversalProvider provider, final Database db, final int from,
      final long[] start, final long[] counts, final IntHashSet[] validBuckets, final VertexPredicate.Evaluation[] filters,
      final int[] bucketIds, final WorkGuard guard) {
    final String loopType = sharedSelfLoopType(db, from);
    final IntHashSet middle = validBuckets[from + 1];
    for (int v = 0; v < start.length; v++) {
      guard.checkPeriodically(v);
      if (start[v] == 0 || (middle != null && !middle.contains(bucketIds[v])))
        continue;
      final long loops = CSRCountUtils.selfLoops(provider, v, loopType);
      if (loops > 0 && passes(filters, from + 1, v))
        counts[v] -= start[v] * loops;
    }
  }

  /**
   * The paths of a walk from a seeded anchor whose hops {@code from} and {@code from + 1} bind one self loop, one entry
   * per vertex of the level hop {@code from} leaves from, in its order: 0 where the vertex has no such self loop or does
   * not carry the two positions the loop crosses.
   */
  private long[] seededSharedSelfLoops(final GraphTraversalProvider provider, final Database db, final int from,
      final int[] nodes, final long[] paths, final IntHashSet[] validBuckets, final VertexPredicate.Evaluation[] filters) {
    final String loopType = sharedSelfLoopType(db, from);
    final long[] shared = new long[nodes.length];
    for (int i = 0; i < nodes.length; i++) {
      final int v = nodes[i];
      if (paths[i] == 0 || !labelledAt(validBuckets, from + 1, from + 2, provider.getBucketId(v)))
        continue;
      final long loops = CSRCountUtils.selfLoops(provider, v, loopType);
      // asked by RID, as the walk asks its levels: a node-id memo would be sized by the graph
      if (loops > 0 && passesAt(filters, from + 1, from + 2, provider.getRID(v)))
        shared[i] = paths[i] * loops;
    }
    return shared;
  }

  /**
   * Zeroes the counts of the nodes the property predicate of {@code position} refuses, if it has one. A node
   * {@code continuation} leaves by no edge is zeroed without asking: it carries no path further.
   */
  private static void applyFilter(final VertexPredicate.Evaluation[] filters, final int position, final long[] counts,
      final NeighborView continuation) {
    if (filters != null && filters[position] != null)
      filters[position].filter(counts, continuation);
  }

  /**
   * The view of the hop leaving {@code position} forward, when there is one and the position has a predicate to save
   * reads for: null for the last position, which no hop leaves.
   */
  private NeighborView continuationOf(final GraphTraversalProvider provider, final int position) {
    if (predicates == null || predicates[position] == null || position >= edgeTypes.length)
      return null;
    return provider.getNeighborView(directions[position], edgeTypes[position]);
  }

  /** Whether the property predicate of {@code position}, if it has one, accepts the provider's node. */
  private static boolean passes(final VertexPredicate.Evaluation[] filters, final int position, final int nodeId) {
    return filters == null || filters[position] == null || filters[position].acceptsNode(nodeId);
  }

  /** Keeps the entries of {@code nodes[0, size)} the property predicate of {@code position} accepts, in place. */
  private static int[] retainPassing(final VertexPredicate.Evaluation[] filters, final int position, final int[] nodes) {
    if (filters == null || filters[position] == null)
      return nodes;
    int kept = 0;
    for (final int node : nodes)
      if (filters[position].acceptsNode(node))
        nodes[kept++] = node;
    return kept == nodes.length ? nodes : Arrays.copyOf(nodes, kept);
  }

  /**
   * The chain walked from the one vertex the outer row bound to position 0.
   * <p>
   * Nothing here is sized by the graph: the dense {@code long[nodeCount]} arrays of the enumerating path would be
   * allocated once per outer row, which is the cost this push-down exists to avoid. The walk is a sparse frontier
   * instead - one entry per distinct vertex reached, with the number of paths reaching it, so parallel edges multiply a
   * count rather than the frontier (issue #11594) - and the <b>last</b> hop is never expanded at all, only counted, so a
   * one-hop body costs a degree read of the anchor's adjacency and allocates nothing per neighbour.
   * <p>
   * A label written on the seeded position filters the bound vertex rather than naming a set to enumerate:
   * {@code COUNT { (n:Q)-[:LINKS]->(:Q) }} under an {@code n} of another label is 0, not the count over {@code Q}.
   */
  private long executeFromSeededAnchor(final GraphTraversalProvider provider, final Database db,
      final VertexPredicate.Evaluation[] filters, final WorkGuard guard, final RID anchorRid, final VertexInternal anchorVertex) {
    if (!anchorMatchesLabel(db, nodeLabels[0], anchorRid.getBucketId()) || !seededAnchorPasses(filters, anchorRid, anchorVertex))
      return 0;

    final int hops = edgeTypes.length;
    // Position 0 is one known bucket, tested above without building a set for it: this runs once per outer row.
    final IntHashSet[] validBuckets = new IntHashSet[hops + 1];
    for (int i = 1; i <= hops; i++)
      validBuckets[i] = CSRCountUtils.buildValidBuckets(db, nodeLabels[i]);

    final int anchorId = provider.getNodeId(anchorRid);
    if (anchorId < 0)
      return 0;

    // One entry per distinct vertex reached, with the number of paths reaching it: one entry per partial path would grow
    // with the paths, which a single start vertex does not bound (parallel edges multiply them at every hop)
    int[] frontier = new int[] { anchorId };
    long[] paths = new long[] { 1L };
    // THE LEVEL A HOP LEAVES FROM, KEPT FOR THE NEXT HOP WHEN THE TWO MAY BIND ONE SELF LOOP (ISSUE #11918)
    final boolean[] selfLoopPairs = selfLoopPairs(db);
    int[] pairStartNodes = null;
    long[] pairStartPaths = null;
    final HopNeighbors neighbors = new HopNeighbors();
    for (int h = 0; h < hops - 1; h++) {
      guard.check();
      final int[] leavingNodes = frontier;
      final long[] leavingPaths = paths;
      final IntHashSet targetBuckets = validBuckets[h + 1];
      if (targetBuckets != null && targetBuckets.isEmpty())
        return 0; // an undeclared label matches nothing
      final NeighborView view = hopView(provider, frontier, h);
      long[] reached = new long[Math.max(16, frontier.length * 4)];
      int count = 0;
      for (int i = 0; i < frontier.length; i++) {
        guard.checkPeriodically(i);
        hopNeighbors(provider, view, frontier[i], h, neighbors);
        for (int j = 0; j < neighbors.count; j++) {
          final int neighbor = neighbors.ids[j];
          if (targetBuckets != null && !targetBuckets.contains(provider.getBucketId(neighbor)))
            continue;
          if (count == reached.length)
            reached = Arrays.copyOf(reached, Math.max(16, reached.length * 2));
          // the neighbor in the high half, so sorting groups each vertex's paths; node ids and indexes are not negative
          reached[count++] = ((long) neighbor << 32) | i;
        }
      }
      Arrays.sort(reached, 0, count);
      final int[] nextFrontier = new int[count];
      final long[] nextPaths = new long[count];
      int distinct = 0;
      final VertexPredicate.Evaluation filter = filters != null ? filters[h + 1] : null;
      int k = 0;
      while (k < count) {
        final int neighbor = (int) (reached[k] >>> 32);
        long reaching = 0;
        // the entries of one vertex are adjacent after the sort: sum the paths of each source reaching it
        while (k < count && (int) (reached[k] >>> 32) == neighbor) {
          reaching += paths[(int) reached[k]];
          k++;
        }
        // asked by RID, once per distinct vertex: a node-id memo would be sized by the graph
        if (filter == null || filter.acceptsRid(provider.getRID(neighbor))) {
          nextFrontier[distinct] = neighbor;
          nextPaths[distinct++] = reaching;
        }
      }
      if (distinct == 0)
        return 0;
      frontier = Arrays.copyOf(nextFrontier, distinct);
      paths = Arrays.copyOf(nextPaths, distinct);
      if (pairStartNodes != null) {
        // the frontier is sorted by node id. A vertex no relationship reached has no path here, so none of its paths binds a
        // self loop twice either
        final long[] shared = seededSharedSelfLoops(provider, db, h - 1, pairStartNodes, pairStartPaths, validBuckets,
            filters);
        for (int i = 0; i < shared.length; i++) {
          final int at = shared[i] == 0 ? -1 : Arrays.binarySearch(frontier, pairStartNodes[i]);
          if (at >= 0)
            paths[at] -= shared[i];
        }
      }
      final boolean paired = selfLoopPairs != null && selfLoopPairs[h];
      pairStartNodes = paired ? leavingNodes : null;
      pairStartPaths = paired ? leavingPaths : null;
    }

    // The last hop is counted, never collected: the paths reaching a vertex times the relationships leaving it that pass
    final int lastHop = hops - 1;
    final IntHashSet targetBuckets = validBuckets[hops];
    if (targetBuckets != null && targetBuckets.isEmpty())
      return 0; // an undeclared label matches nothing
    final VertexPredicate.Evaluation farFilter = filters != null ? filters[hops] : null;
    final NeighborView lastView = targetBuckets == null && farFilter == null ? null : hopView(provider, frontier, lastHop);
    long total = 0;
    for (int i = 0; i < frontier.length; i++) {
      guard.checkPeriodically(i);
      final long relationships;
      if (targetBuckets == null && farFilter == null)
        relationships = CSRCountUtils.hopDegree(provider, frontier[i], directions[lastHop], edgeTypes[lastHop]);
      else {
        hopNeighbors(provider, lastView, frontier[i], lastHop, neighbors);
        long passing = 0;
        for (int j = 0; j < neighbors.count; j++) {
          final int neighbor = neighbors.ids[j];
          if ((targetBuckets == null || targetBuckets.contains(provider.getBucketId(neighbor)))
              && (farFilter == null || farFilter.acceptsRid(provider.getRID(neighbor))))
            passing++;
        }
        relationships = passing;
      }
      total += paths[i] * relationships;
    }
    if (pairStartNodes != null)
      for (final long shared : seededSharedSelfLoops(provider, db, hops - 2, pairStartNodes, pairStartPaths, validBuckets,
          filters))
        total -= shared;
    return total;
  }

  /**
   * The view of hop {@code hop} for a walk that reads the adjacency of the vertices of {@code frontier}, or null to read them one
   * by one. A view packs the adjacency of the whole graph, and a provider holding an overlay builds one per snapshot, which every
   * commit replaces: a walk from one vertex asks for it only when the entries it visits pay for the build (issue #10471), as the
   * fused chain does. The visits are the hop's degrees of the frontier, each distinct vertex read once.
   */
  private NeighborView hopView(final GraphTraversalProvider provider, final int[] frontier, final int hop) {
    final long cost = provider.getNeighborViewBuildCost(directions[hop], edgeTypes[hop]);
    if (cost == 0L)
      return provider.getNeighborView(directions[hop], edgeTypes[hop]);
    long visits = 0;
    for (int i = 0; i < frontier.length && visits < cost; i++)
      visits += Math.max(0L, provider.countEdges(frontier[i], directions[hop], edgeTypes[hop]));
    return provider.getNeighborViewForVisits(visits, directions[hop], edgeTypes[hop]);
  }

  /** The far ends of one vertex's relationships over one hop: the first {@code count} entries of {@code ids}. */
  private static final class HopNeighbors {
    private int[] buffer = new int[16];
    private int[] ids;
    private int   count;
  }

  /**
   * Reads into {@code into} the far ends of the relationships one hop matches from {@code node}, an undirected self loop once
   * (issues #8750, #9540). A view is copied into the buffer the walk owns, grown when needed; without one the provider's answer
   * is read as it is, and never written to.
   */
  private void hopNeighbors(final GraphTraversalProvider provider, final NeighborView view, final int node, final int hop,
      final HopNeighbors into) {
    if (view == null) {
      into.ids = CSRCountUtils.hopNeighborIds(provider, node, directions[hop], edgeTypes[hop]);
      into.count = into.ids.length;
      return;
    }
    final int degree = view.degree(node);
    if (into.buffer.length < degree)
      into.buffer = new int[Math.max(degree, into.buffer.length * 2)];
    into.ids = into.buffer;
    into.count = CSRCountUtils.appendHopNeighbors(view, node, directions[hop] == Vertex.DIRECTION.BOTH, into.buffer, 0);
  }

  /**
   * Whether the one bucket a seeded anchor lives in passes the label written on its position.
   * <p>
   * The same question {@link CSRCountUtils#buildValidBuckets} answers for a whole level, and read the same way - a
   * null or undeclared label builds no filter there, so it filters nothing here either - but asked of a single known
   * bucket, so it walks the supertype chain instead of allocating a bucket set. That matters because a seeded
   * operator is built and run once per outer row, where the enumerating one is built once per query.
   */
  /** Whether the bound vertex passes the property predicate of position 0, the row's own vertex read no further. */
  private static boolean seededAnchorPasses(final VertexPredicate.Evaluation[] filters, final RID anchorRid,
      final VertexInternal anchorVertex) {
    if (filters == null || filters[0] == null)
      return true;
    return anchorVertex != null ? filters[0].accepts(anchorVertex) : filters[0].acceptsRid(anchorRid);
  }

  private static boolean anchorMatchesLabel(final Database db, final String label, final int bucketId) {
    if (label == null || !db.getSchema().existsType(label))
      return true;

    // A bucket belongs to exactly one type, so "in this label's polymorphic buckets" is "of this label or below it".
    final DocumentType type = db.getSchema().getTypeByBucketId(bucketId);
    return type != null && type.instanceOf(label);
  }

  /**
   * Single-pass per-source expansion for chains with inequality starting at position 0.
   * <p>
   * For each anchor vertex, expands through the chain using sparse frontier arrays,
   * applies the inequality filter inline (excluding paths where endpoints match),
   * and computes tail contributions via degree lookups. This combines countAll and
   * countEqual into a single traversal, avoiding dense node-indexed arrays entirely.
   * <p>
   * For Q5 (16K tags × ~90 frontier nodes each): ~1.4M CSR ops vs ~6M for dense + self-loop.
   * For Q6 (10K persons × ~1.7K frontier nodes each): ~17M CSR ops (comparable to dense + self-loop).
   */
  private long executePerSourceInequality(final GraphTraversalProvider provider,
      final int nodeIdUpperBound, final IntHashSet[] validBuckets, final VertexPredicate.Evaluation[] filters,
      final WorkGuard guard) {
    final int idxB = Math.max(inequalityIdxA, inequalityIdxB);

    // Pre-fetch NeighborViews for hops up to the inequality target
    final NeighborView[] views = new NeighborView[idxB];
    for (int h = 0; h < idxB; h++)
      views[h] = provider.getNeighborView(directions[h], edgeTypes[h]);

    // Pre-compute bucket IDs for all nodes — eliminates per-node getRID calls during
    // frontier type filtering. One-time O(nodeCount) cost, amortized across all sources.
    final int[] bucketIds = anyLabelled(validBuckets)
        ? precomputeBucketIds(provider, nodeIdUpperBound, guard) : null;

    // Identify anchor nodes via bucket filtering (avoids db.iterateType OLTP reads). null accepts every vertex,
    // empty accepts none (issue #5757).
    final IntHashSet anchorBuckets = validBuckets[0];
    if (anchorBuckets != null && anchorBuckets.isEmpty())
      return 0;

    // The paths each node at the inequality target continues into, labels included: one backward pass, not a product
    // of the node's own degrees, which ignored the labels of the tail
    final long[] suffix = idxB < edgeTypes.length ? suffixCounts(provider, idxB, validBuckets, filters, bucketIds, guard) : null;

    long totalCount = 0;

    for (int srcId = 0; srcId < nodeIdUpperBound; srcId++) {
      guard.check();
      if (!provider.isNodeLive(srcId))
        continue;
      if (anchorBuckets != null && !anchorBuckets.contains(bucketIds[srcId]))
        continue;
      if (!passes(filters, 0, srcId))
        continue;

      // Expand from srcId through hops [0, idxB)
      int[] frontier = new int[]{srcId};
      for (int h = 0; h < idxB; h++) {
        frontier = retainPassing(filters, h + 1,
            expandFrontierFast(provider, frontier, views[h], h, validBuckets[h + 1], bucketIds));
        if (frontier.length == 0)
          break;
      }

      if (frontier.length == 0)
        continue;

      // frontier now contains nodes at position idxB (the inequality target).
      // Count contributions, excluding nodes that equal srcId (inequality filter).
      // For each surviving node, compute the "tail" count (remaining hops after idxB).
      for (final int p : frontier) {
        if (p == srcId)
          continue; // inequality: skip paths where endpoints match

        // The tail: the paths from p through hops [idxB, end), or the endpoint itself when the chain ends here
        totalCount += suffix == null ? 1 : suffix[p];
      }
    }
    return totalCount;
  }

  /**
   * The paths the dense count holds that the inequality excludes: those whose two inequality positions are the same
   * vertex {@code v}. Each is a path from an anchor to {@code v} ({@code prefix[v]}, computed by the dense propagation on
   * its way), a sub-chain leaving {@code v} and closing on it, and a path from {@code v} through the rest of the chain
   * ({@link #suffixCounts}), so their number is the sum over {@code v} of the product of the three. The prefix and the
   * tail used to be taken as products of {@code v}'s own degrees, which is wrong for a prefix or a tail longer than one
   * hop and ignores the labels written on them, so the subtraction was off on such chains.
   */
  private long countSelfLoopPaths(final GraphTraversalProvider provider, final IntHashSet[] validBuckets,
      final VertexPredicate.Evaluation[] filters, final long[] prefix, final int[] bucketIds, final WorkGuard guard) {
    final int nodeIdUpperBound = provider.getNodeIdUpperBound();
    final int idxA = Math.min(inequalityIdxA, inequalityIdxB);
    final int idxB = Math.max(inequalityIdxA, inequalityIdxB);
    final int subChainLength = idxB - idxA;

    // FAST PATH: 3-hop self-loop via edge-scan with sorted merge intersection.
    // Instead of expanding per-anchor (O(|anchors| × frontier)), scan the middle edge
    // and compute |E0_reverse_nbrs(m) ∩ E2_nbrs(c)| for each middle edge (m,c).
    // For Q5: 2.6M REPLY_OF edges × ~2 merge ops = ~5M ops (vs 16K × 300 = ~14M per-anchor).
    if (subChainLength == 3 && idxA == 0 && idxB == edgeTypes.length) {
      final long selfLoops = countSelfLoop3HopEdgeScan(provider, nodeIdUpperBound, validBuckets, filters, bucketIds, guard);
      if (selfLoops >= 0)
        return selfLoops;
    }

    // GENERAL PATH: the sub-chain expanded from every vertex a counted path reaches at idxA
    final NeighborView[] subViews = new NeighborView[subChainLength];
    for (int h = 0; h < subChainLength; h++)
      subViews[h] = provider.getNeighborView(directions[idxA + h], edgeTypes[idxA + h]);
    final long[] suffix = idxB < edgeTypes.length ? suffixCounts(provider, idxB, validBuckets, filters, bucketIds, guard) : null;

    long selfLoopTotal = 0;
    for (int vId = 0; vId < nodeIdUpperBound; vId++) {
      guard.checkPeriodically(vId);
      if (prefix[vId] == 0 || !provider.isNodeLive(vId) || (suffix != null && suffix[vId] == 0))
        continue;
      final long loopCount = countLoopsFromNode(provider, vId, subViews, idxA, subChainLength, validBuckets, filters);
      if (loopCount > 0)
        selfLoopTotal += prefix[vId] * loopCount * (suffix != null ? suffix[vId] : 1L);
    }
    return selfLoopTotal;
  }

  /**
   * The paths each node starts at position {@code fromPosition} through the rest of the chain, the labels of every
   * position after it included: a backward propagation from the chain's end, one pass per hop.
   */
  private long[] suffixCounts(final GraphTraversalProvider provider, final int fromPosition,
      final IntHashSet[] validBuckets, final VertexPredicate.Evaluation[] filters, final int[] bucketIds,
      final WorkGuard guard) {
    final int nodeIdUpperBound = provider.getNodeIdUpperBound();
    final int hops = edgeTypes.length;
    long[] counts = new long[nodeIdUpperBound];
    final IntHashSet endBuckets = validBuckets[hops];
    for (int v = 0; v < nodeIdUpperBound; v++) {
      guard.checkPeriodically(v);
      if (provider.isNodeLive(v) && (endBuckets == null || endBuckets.contains(bucketIds[v])))
        counts[v] = 1;
    }
    applyFilter(filters, hops, counts, null);
    for (int h = hops - 1; h >= fromPosition; h--) {
      guard.check();
      // a node reaches through hop h the nodes whose reverse adjacency lists it at position h + 1
      counts = CSRCountUtils.propagateOneHop(provider, counts, reverseDir(directions[h]), edgeTypes[h]);
      CSRCountUtils.filterByBuckets(bucketIds, counts, validBuckets[h]);
      applyFilter(filters, h, counts, null);
    }
    return counts;
  }

  /**
   * Fast self-loop counting for 3-hop full-chain sub-chains via edge scanning.
   * <p>
   * For chain (pos0) -[E0]- (pos1) -[E1]- (pos2) -[E2]- (pos3) where pos0 == pos3:
   * Iterates all E1 (middle edge) instances. For each edge connecting pos1 vertex 'b' to
   * pos2 vertex 'c': computes |reverse_E0_neighbors(b) ∩ E2_neighbors(c)| using sorted
   * merge on CSR neighbor arrays. No per-anchor iteration needed.
   * <p>
   * For Q5 (Tag←HAS_TAG-Message←REPLY_OF-Comment-HAS_TAG→Tag):
   * Scans 2.6M REPLY_OF edges, merge-counts tags(message) ∩ tags(comment).
   * Avg ~2 merge comparisons per edge → ~5M ops total at ~3-5ns = ~15-25ms.
   */
  private long countSelfLoop3HopEdgeScan(final GraphTraversalProvider provider,
      final int nodeIdUpperBound, final IntHashSet[] validBuckets, final VertexPredicate.Evaluation[] filters,
      final int[] bucketIds, final WorkGuard guard) {
    // E0: edge from pos0 to pos1, direction directions[0]
    // E1: edge from pos1 to pos2, direction directions[1] (middle, iterated)
    // E2: edge from pos2 to pos3, direction directions[2]
    //
    // For self-loop: pos0 == pos3
    // reverse_E0_neighbors(pos1_node) = neighbors at pos0 reachable by reversing E0
    // E2_neighbors(pos2_node) = neighbors at pos3 reachable by following E2

    final Vertex.DIRECTION revDir0 = reverseDir(directions[0]);
    final NeighborView viewA = provider.getNeighborView(revDir0, edgeTypes[0]);
    final NeighborView viewE1 = provider.getNeighborView(directions[1], edgeTypes[1]);
    final NeighborView viewC = provider.getNeighborView(directions[2], edgeTypes[2]);

    if (viewA == null || viewE1 == null || viewC == null)
      return -1; // no NeighborViews: the caller expands per vertex

    final int[] aNbrs = viewA.neighbors();
    final int[] e1Nbrs = viewE1.neighbors();
    final int[] cNbrs = viewC.neighbors();

    // Optional: filter middle edge endpoints by type. null is "no label, so no filter"; an empty set is a label that
    // matches nothing, and then no path exists to subtract at all (issue #5757).
    final IntHashSet pos1Buckets = validBuckets[1];
    final IntHashSet pos2Buckets = validBuckets[2];
    if ((pos1Buckets != null && pos1Buckets.isEmpty()) || (pos2Buckets != null && pos2Buckets.isEmpty()))
      return 0;
    // THE CLOSING VERTEX STANDS AT POSITIONS 0 AND 3 AT ONCE, SO IT CARRIES BOTH LABELS: A VERTEX THE DENSE COUNT NEVER
    // STARTED FROM, OR NEVER ENDED AT, CLOSES NO PATH IT COUNTED
    final boolean[] closing = closingVertices(provider, nodeIdUpperBound, validBuckets[0], validBuckets[3], filters, bucketIds);

    long selfLoop = 0;
    // AN UNDIRECTED HOP'S MERGED RANGE HOLDS EACH SELF LOOP TWICE: THE RANGE OF b HOLDS b TWICE FOR ONE RELATIONSHIP
    // (ISSUES #8750, #9540), SO ITS RUNS ARE HALVED BELOW
    final boolean undirectedA = revDir0 == Vertex.DIRECTION.BOTH;
    final boolean undirectedE1 = directions[1] == Vertex.DIRECTION.BOTH;
    final boolean undirectedC = directions[2] == Vertex.DIRECTION.BOTH;

    // Scan all E1 edges by iterating pos1 nodes
    for (int b = 0; b < nodeIdUpperBound; b++) {
      guard.check();
      if (!provider.isNodeLive(b))
        continue;
      // Check pos1 type filter
      if (pos1Buckets != null && !pos1Buckets.contains(bucketIds[b]))
        continue;

      final int e1Start = viewE1.offset(b);
      final int e1End = viewE1.offsetEnd(b);
      if (e1Start == e1End) continue;

      // Get setA = reverse-E0 neighbors of b (pos0 candidates)
      final int aStart = viewA.offset(b);
      final int aEnd = viewA.offsetEnd(b);
      if (aStart == aEnd) continue;
      // the property predicate last: it may read the vertex, the adjacency checks above do not
      if (!passes(filters, 1, b))
        continue;

      // For each E1 neighbor c (pos2 node):
      boolean skipSelf = false;
      for (int j = e1Start; j < e1End; j++) {
        final int c = e1Nbrs[j];
        if (undirectedE1 && c == b) {
          skipSelf = !skipSelf;
          if (!skipSelf)
            continue;
        }

        // Check pos2 type filter
        if (pos2Buckets != null && !pos2Buckets.contains(bucketIds[c]))
          continue;

        // Get setC = E2 neighbors of c (pos3 candidates)
        final int cStart = viewC.offset(c);
        final int cEnd = viewC.offsetEnd(c);
        if (cStart == cEnd) continue;
        if (!passes(filters, 2, c))
          continue;

        // Count |setA ∩ setC| via sorted merge (both CSR ranges are sorted)
        selfLoop += sortedIntersectionCount(aNbrs, aStart, aEnd, undirectedA ? b : -1, cNbrs, cStart, cEnd,
            undirectedC ? c : -1, closing);
      }
    }
    return selfLoop;
  }

  /**
   * Counts the pairs {@code (i, j)} with {@code a[i] == b[j]} over two sorted int[] sub-arrays using a merge scan:
   * a value present {@code p} times in one range and {@code q} times in the other closes {@code p * q} paths, one per pair
   * of parallel edges (issue #8426). Counting the value once, or the smaller of {@code p} and {@code q}, left the
   * self-loop subtraction short on a graph with parallel edges, so the inequality count came out too high.
   * {@code aSelf} and {@code bSelf} name the node a range belongs to when it is the merged range of an undirected hop
   * (-1 otherwise): there a self loop is two entries and one relationship, so the run of that value is halved
   * (issues #8750, #9540). A value {@code closing} refuses (null: none) closes no counted path. O(|a| + |b|) time,
   * O(1) space.
   */
  private static long sortedIntersectionCount(final int[] a, int aStart, final int aEnd, final int aSelf,
      final int[] b, int bStart, final int bEnd, final int bSelf, final boolean[] closing) {
    long count = 0;
    while (aStart < aEnd && bStart < bEnd) {
      final int av = a[aStart], bv = b[bStart];
      if (av < bv) aStart++;
      else if (av > bv) bStart++;
      else {
        int aRun = 0;
        while (aStart < aEnd && a[aStart] == av) {
          aRun++;
          aStart++;
        }
        int bRun = 0;
        while (bStart < bEnd && b[bStart] == bv) {
          bRun++;
          bStart++;
        }
        if (closing != null && !closing[av])
          continue;
        if (av == aSelf)
          aRun /= 2;
        if (bv == bSelf)
          bRun /= 2;
        count += (long) aRun * bRun;
      }
    }
    return count;
  }

  /**
   * The vertices that may close a path of the 3-hop scan, which stand at positions 0 and 3 at once and so carry both
   * labels: null when neither position is labelled, so every vertex may.
   */
  private static boolean[] closingVertices(final GraphTraversalProvider provider, final int nodeIdUpperBound,
      final IntHashSet firstBuckets, final IntHashSet lastBuckets, final VertexPredicate.Evaluation[] filters,
      final int[] bucketIds) {
    final boolean filtered = filters != null && (filters[0] != null || filters[filters.length - 1] != null);
    if (firstBuckets == null && lastBuckets == null && !filtered)
      return null;
    final boolean[] closing = new boolean[nodeIdUpperBound];
    for (int v = 0; v < nodeIdUpperBound; v++)
      closing[v] = provider.isNodeLive(v) && (firstBuckets == null || firstBuckets.contains(bucketIds[v]))
          && (lastBuckets == null || lastBuckets.contains(bucketIds[v])) && passes(filters, 0, v)
          && passes(filters, filters == null ? 0 : filters.length - 1, v);
    return closing;
  }

  private static Vertex.DIRECTION reverseDir(final Vertex.DIRECTION dir) {
    if (dir == Vertex.DIRECTION.OUT) return Vertex.DIRECTION.IN;
    if (dir == Vertex.DIRECTION.IN) return Vertex.DIRECTION.OUT;
    return Vertex.DIRECTION.BOTH;
  }

  /**
   * Counts the number of paths from node v through the sub-chain that return to v.
   * <p>
   * Uses sparse frontier expansion instead of dense node-indexed arrays.
   * For each hop, only the actual reachable nodes are tracked (not all nodeCount entries).
   * At the final hop, uses binary search on sorted CSR neighbor arrays to count arrivals at v.
   * <p>
   * Complexity: O(reachable_per_source × hops) instead of O(nodeCount × hops).
   * For Q5 (16K tags, ~200K total nodes): ~210 ops per tag vs ~600K ops per tag.
   */
  private long countLoopsFromNode(final GraphTraversalProvider provider, final int vId,
      final NeighborView[] subViews, final int startHop, final int subChainLength,
      final IntHashSet[] validBuckets, final VertexPredicate.Evaluation[] filters) {
    if (subChainLength == 0)
      return 1;

    // Sparse frontier: track only reached nodes as a compact int[] array.
    // Duplicates are allowed — each entry represents one path reaching that node.
    int[] frontier = new int[]{vId};

    // Expand through all hops except the last
    for (int h = 0; h < subChainLength - 1; h++) {
      frontier = retainPassing(filters, startHop + h + 1,
          expandFrontier(provider, frontier, subViews[h], startHop + h, validBuckets[startHop + h + 1]));
      if (frontier.length == 0)
        return 0;
    }

    // Last hop: instead of expanding fully, count only paths that arrive back at vId.
    // Use binary search on sorted CSR neighbor arrays for O(log d) per frontier node.
    final int lastHopIdx = startHop + subChainLength - 1;
    final IntHashSet lastBuckets = validBuckets[lastHopIdx + 1];
    // If there are type filters at the target position and vId doesn't match, no self-loops possible
    if (lastBuckets != null) {
      final RID vRid = provider.getRID(vId);
      if (!lastBuckets.contains(vRid.getBucketId()))
        return 0;
    }
    if (!passes(filters, lastHopIdx + 1, vId))
      return 0;

    long loopCount = 0;
    final NeighborView lastView = subViews[subChainLength - 1];
    // A SELF LOOP OF vId ITSELF IS TWO ENTRIES OF ITS MERGED RANGE ON AN UNDIRECTED HOP, AND ONE RELATIONSHIP
    final boolean undirected = directions[lastHopIdx] == Vertex.DIRECTION.BOTH;
    if (lastView != null) {
      final int[] nbrs = lastView.neighbors();
      for (final int node : frontier) {
        // Binary search for vId in node's sorted neighbor list
        final int start = lastView.offset(node);
        final int end = lastView.offsetEnd(node);
        final int occurrences = occurrencesOf(nbrs, start, end, vId);
        loopCount += undirected && node == vId ? occurrences / 2 : occurrences;
      }
    } else {
      for (final int node : frontier) {
        final int[] neighbors = CSRCountUtils.hopNeighborIds(provider, node, directions[lastHopIdx], edgeTypes[lastHopIdx]);
        for (final int neighbor : neighbors)
          if (neighbor == vId)
            ++loopCount;
      }
    }
    return loopCount;
  }

  /**
   * How many times {@code value} occurs in the sorted range {@code [from, to)}: parallel edges are adjacent equal
   * entries, and each of them closes a distinct path (issue #8426). Presence alone counted a pair joined by two
   * edges once, so the self-loop subtraction fell short and the count came out too high.
   */
  private static int occurrencesOf(final int[] sorted, final int from, final int to, final int value) {
    final int hit = Arrays.binarySearch(sorted, from, to, value);
    if (hit < 0)
      return 0;
    int first = hit;
    while (first > from && sorted[first - 1] == value)
      first--;
    int last = hit;
    while (last + 1 < to && sorted[last + 1] == value)
      last++;
    return last - first + 1;
  }

  /**
   * Expands the frontier by one hop, returning the new frontier of reached nodes.
   * Applies type filtering at the target position if needed.
   */
  private int[] expandFrontier(final GraphTraversalProvider provider, final int[] frontier,
      final NeighborView view, final int hopIdx, final IntHashSet targetBuckets) {
    // Count total next-level nodes
    int totalNext = 0;
    if (view != null) {
      for (final int node : frontier)
        totalNext += view.degree(node);
    } else {
      for (final int node : frontier)
        totalNext += CSRCountUtils.hopNeighborIds(provider, node, directions[hopIdx], edgeTypes[hopIdx]).length;
    }
    if (totalNext == 0)
      return new int[0];

    // Expand
    final int[] next = new int[totalNext];
    int pos = 0;
    if (view != null) {
      // AN UNDIRECTED SELF LOOP IS TWO ENTRIES OF THE MERGED RANGE AND ONE RELATIONSHIP (ISSUES #8750, #9540)
      final boolean undirected = directions[hopIdx] == Vertex.DIRECTION.BOTH;
      for (final int node : frontier)
        pos = CSRCountUtils.appendHopNeighbors(view, node, undirected, next, pos);
    } else {
      for (final int node : frontier) {
        final int[] neighbors = CSRCountUtils.hopNeighborIds(provider, node, directions[hopIdx], edgeTypes[hopIdx]);
        System.arraycopy(neighbors, 0, next, pos, neighbors.length);
        pos += neighbors.length;
      }
    }

    // Apply type filter if needed. An empty set is a label that matches nothing, so it empties the frontier.
    if (targetBuckets != null) {
      int writePos = 0;
      for (int i = 0; i < pos; i++) {
        final RID rid = provider.getRID(next[i]);
        if (targetBuckets.contains(rid.getBucketId()))
          next[writePos++] = next[i];
      }
      return Arrays.copyOf(next, writePos);
    }
    return pos < next.length ? Arrays.copyOf(next, pos) : next;
  }

  /**
   * Like expandFrontier but uses pre-computed bucketIds for type filtering.
   * Eliminates per-node getRID calls (~200ns each × millions of nodes).
   */
  private int[] expandFrontierFast(final GraphTraversalProvider provider, final int[] frontier,
      final NeighborView view, final int hopIdx, final IntHashSet targetBuckets,
      final int[] bucketIds) {
    int totalNext = 0;
    if (view != null) {
      for (final int node : frontier)
        totalNext += view.degree(node);
    } else {
      for (final int node : frontier)
        totalNext += CSRCountUtils.hopNeighborIds(provider, node, directions[hopIdx], edgeTypes[hopIdx]).length;
    }
    if (totalNext == 0)
      return new int[0];

    final int[] next = new int[totalNext];
    int pos = 0;
    if (view != null) {
      // AN UNDIRECTED SELF LOOP IS TWO ENTRIES OF THE MERGED RANGE AND ONE RELATIONSHIP (ISSUES #8750, #9540)
      final boolean undirected = directions[hopIdx] == Vertex.DIRECTION.BOTH;
      for (final int node : frontier)
        pos = CSRCountUtils.appendHopNeighbors(view, node, undirected, next, pos);
    } else {
      for (final int node : frontier) {
        final int[] neighbors = CSRCountUtils.hopNeighborIds(provider, node, directions[hopIdx], edgeTypes[hopIdx]);
        System.arraycopy(neighbors, 0, next, pos, neighbors.length);
        pos += neighbors.length;
      }
    }

    if (targetBuckets != null) {
      int writePos = 0;
      for (int i = 0; i < pos; i++) {
        if (targetBuckets.contains(bucketIds[next[i]]))
          next[writePos++] = next[i];
      }
      return Arrays.copyOf(next, writePos);
    }
    return pos < next.length ? Arrays.copyOf(next, pos) : next;
  }

  /** Pre-computes bucket IDs for all live CSR nodes, amortized across all per-source expansions. */
  private static int[] precomputeBucketIds(final GraphTraversalProvider provider, final int nodeIdUpperBound,
      final WorkGuard guard) {
    final int[] bucketIds = new int[nodeIdUpperBound];
    for (int v = 0; v < nodeIdUpperBound; v++) {
      guard.checkPeriodically(v);
      if (!provider.isNodeLive(v))
        continue;
      bucketIds[v] = provider.getBucketId(v);
    }
    return bucketIds;
  }

  @Override
  public long executeOLTP(final Database db, final WorkGuard guard) {
    // Try to find a GAV provider for accelerated neighbor lookups even in the OLTP path. One that holds a subset of
    // the vertex types cannot serve: it answers for the vertices it maps with the adjacency it holds, which is
    // missing every edge that leaves the view (issue #5757).
    final GraphTraversalProvider provider = CSRCountUtils.findAcceleratingProvider(db, edgeTypes);
    // asked by RID only here: the walk is keyed by RID, and a seeded one runs once per outer row
    final VertexPredicate.Evaluation[] filters = VertexPredicate.evaluations(predicates, db, provider);

    // BFS count propagation: each unique vertex at each level is processed once,
    // with its count capturing path multiplicity. This reduces O(paths) traversals
    // to O(unique edges), which is dramatically faster for high-fanout chains.
    // E.g., Q5 with 13.8M paths but only ~3.5M unique edges: ~4x fewer OLTP scans.
    // An unlabelled anchor starts from every vertex in the schema (issue #5757).
    RidLongHashMap current = new RidLongHashMap();
    RID seed = anchorRid;
    VertexInternal held = anchorVertex;
    if (seed == null) {
      final Identifiable keyed = resolveKeyAnchor(db);
      if (keyed != KEY_NOT_READ) {
        if (!startsAWalk(keyed))
          return 0; // no vertex holds the key
        // the vertex as the lookup loaded it, from the committed state that held the key: re-read, it could hold another one
        seed = keyed.getIdentity();
        held = keyed instanceof VertexInternal vertex ? vertex : null;
      }
    }
    final VertexInternal seedVertex = held;
    if (seed != null) {
      // A seeded anchor is an anchor set of one, and its label - if the body wrote one - filters it (issue #5758).
      if (!anchorMatchesLabel(db, nodeLabels[0], seed.getBucketId()) || !seededAnchorPasses(filters, seed, seedVertex))
        return 0;
      if (seedVertex == null)
        // With the row's own vertex the first hop expands that handle and never reads this level.
        current.put(seed, 1L);
    } else {
      final VertexPredicate.Evaluation anchorFilter = filters != null ? filters[0] : null;
      for (final Iterator<? extends Identifiable> it = CSRCountUtils.iterateAnchors(db, nodeLabels[0]); it.hasNext(); ) {
        guard.check();
        final Identifiable anchor = it.next();
        // the scan already holds the record, so the predicate reads nothing more
        if (anchorFilter == null || anchorFilter.accepts(anchor))
          current.put(anchor.getIdentity(), 1L);
      }
    }

    // The last level is only summed, never collected: its total is the sum of the path counts that reach it, which
    // is what adding them into one more map and then summing that map computed. A one-hop body - COUNT { (n)-[:T]-() }
    // run once per outer row - then allocates nothing per neighbour.
    final long[] total = {0};
    final int lastHop = edgeTypes.length - 1;
    // THE PATHS FROM THE ANCHORS TO THE EARLIER POSITION OF THE INEQUALITY, KEPT FROM THE LEVEL THE WALK BUILDS FOR IT
    final int idxA = Math.min(inequalityIdxA, inequalityIdxB);
    RidLongHashMap prefix = null;
    // THE LEVEL A HOP LEAVES FROM, KEPT FOR THE NEXT HOP WHEN THE TWO MAY BIND ONE SELF LOOP (ISSUE #11918), AND THE SELF
    // LOOPS THE HOP SAW ON THE WAY: A VERTEX WITH NONE BINDS NONE FOR BOTH HOPS, SO ONLY THOSE ARE READ AGAIN
    final boolean[] selfLoopPairs = selfLoopPairs(db);
    RidLongHashMap pairStart = null;
    RidLongHashMap pairSelfLoops = null;
    final IntHashSet[] positionBuckets = new IntHashSet[lastHop + 2];
    for (int i = 1; i <= lastHop + 1; i++)
      positionBuckets[i] = CSRCountUtils.buildValidBuckets(db, nodeLabels[i]);
    for (int hop = 0; hop <= lastHop; hop++) {
      guard.check();
      if (hop == idxA)
        prefix = current;
      final IntHashSet targetBuckets = positionBuckets[hop + 1];
      final boolean paired = selfLoopPairs != null && hop < lastHop && selfLoopPairs[hop];
      final RidLongHashMap seen = paired ? new RidLongHashMap() : null;
      final RidLongHashMap leaving;
      if (paired && hop == 0 && seedVertex != null) {
        leaving = new RidLongHashMap();
        leaving.put(seedVertex.getIdentity(), 1L);
      } else
        leaving = current;

      final RidLongHashMap next = hop < lastHop ? new RidLongHashMap() : null;
      final int h = hop;
      final VertexPredicate.Evaluation targetFilter = filters != null ? filters[hop + 1] : null;
      if (hop == 0 && seedVertex != null)
        // The seeded level is the anchor alone, with one path, and the outer row (or the key lookup) already holds it.
        expandNeighbors(db, provider, seedVertex, directions[0], edgeTypes[0], targetBuckets, filtered(targetFilter,
            seeing(seedVertex.getIdentity(), seen,
                next == null ? neighborRid -> total[0]++ : neighborRid -> next.add(neighborRid, 1L))));
      else
        current.forEach((bucketId, offset, pathCount) -> {
          guard.check();
          final RID rid = db.newRID(bucketId, offset);
          expandNeighbors(db, provider, rid, directions[h], edgeTypes[h], targetBuckets, filtered(targetFilter, seeing(rid, seen,
              next == null ? neighborRid -> total[0] += pathCount : neighborRid -> next.add(neighborRid, pathCount))));
        });
      if (pairStart != null)
        subtractSharedSelfLoopsOLTP(db, provider, hop - 1, pairStart, pairSelfLoops, next, total, positionBuckets, filters,
            guard);
      pairStart = paired ? leaving : null;
      pairSelfLoops = seen;
      current = next;
    }

    // Subtract self-loop paths for inequality
    if (inequalityIdxA >= 0 && inequalityIdxB >= 0)
      total[0] -= countSelfLoopPathsOLTP(db, provider, filters, prefix, guard);

    return total[0];
  }

  /** The consumer behind the property predicate of the position it receives, or the consumer itself when there is none. */
  private static Consumer<RID> filtered(final VertexPredicate.Evaluation filter, final Consumer<RID> consumer) {
    if (filter == null)
      return consumer;
    return rid -> {
      if (filter.acceptsRid(rid))
        consumer.accept(rid);
    };
  }

  /**
   * The consumer that also counts, into {@code seen}, the relationships of {@code source} that lead back to it: its self
   * loops over the hop, among those the position they reach accepts. The consumer itself when {@code seen} is null.
   */
  private static Consumer<RID> seeing(final RID source, final RidLongHashMap seen, final Consumer<RID> consumer) {
    if (seen == null)
      return consumer;
    return rid -> {
      if (rid.equals(source))
        seen.add(source, 1L);
      consumer.accept(rid);
    };
  }

  /**
   * Subtracts the paths whose hops {@code from} and {@code from + 1} bind one self loop (see {@link #sharedSelfLoopPairs})
   * from the level the walk built for position {@code from + 2}, or from the total when it is the last one. Only the
   * vertices hop {@code from} saw a self loop of are read: a self loop both hops match is one of them, and the hop's
   * label and predicate already accepted the vertex at {@code from + 1}. A vertex not in the level was reached by no
   * relationship, so none of its paths binds a self loop twice either.
   */
  private void subtractSharedSelfLoopsOLTP(final Database db, final GraphTraversalProvider provider, final int from,
      final RidLongHashMap start, final RidLongHashMap firstHopSelfLoops, final RidLongHashMap level, final long[] total,
      final IntHashSet[] positionBuckets, final VertexPredicate.Evaluation[] filters, final WorkGuard guard) {
    final String loopType = sharedSelfLoopType(db, from);
    final int end = from + 2;
    firstHopSelfLoops.forEach((bucketId, offset, seenLoops) -> {
      guard.check();
      final RID rid = db.newRID(bucketId, offset);
      final long reaching = start.get(rid, 0L);
      // the level of an intermediate position is filtered already, which its vertices passed
      if (reaching == 0 || (level != null ? !level.containsKey(bucketId, offset) :
          !labelledAt(positionBuckets, end, end, bucketId)))
        return;
      final long loops = loopType.equals(edgeTypes[from]) ? seenLoops : selfLoopsOf(db, provider, rid, directions[from], loopType);
      if (loops == 0 || (level == null && !passesAt(filters, end, end, rid)))
        return;
      if (level == null)
        total[0] -= reaching * loops;
      else
        level.add(rid, -reaching * loops);
    });
  }

  /** The self loops of the vertex over the hop direction and type, each relationship once. */
  private static long selfLoopsOf(final Database db, final GraphTraversalProvider provider, final RID rid,
      final Vertex.DIRECTION direction, final String edgeType) {
    final long[] loops = { 0 };
    expandNeighbors(db, provider, rid, direction, edgeType, null, neighborRid -> {
      if (neighborRid.equals(rid))
        loops[0]++;
    });
    return loops[0];
  }

  /**
   * Expands neighbors from a vertex RID, using GAV/CSR when available, falling back to OLTP.
   */
  private static void expandNeighbors(final Database db, final GraphTraversalProvider provider,
      final RID vertexRid, final Vertex.DIRECTION direction, final String edgeType,
      final IntHashSet targetBuckets, final Consumer<RID> consumer) {
    if (provider != null) {
      final int nodeId = provider.getNodeId(vertexRid);
      if (nodeId >= 0) {
        final int[] neighborIds = CSRCountUtils.hopNeighborIds(provider, nodeId, direction, edgeType);
        for (final int nid : neighborIds) {
          final RID neighborRid = provider.getRID(nid);
          if (neighborRid != null && (targetBuckets == null || targetBuckets.contains(neighborRid.getBucketId())))
            consumer.accept(neighborRid);
        }
        return;
      }
    }
    // OLTP fallback: a vertex a commit deleted since the scan or the adjacency named it adds no path
    final Vertex vertex = CSRCountUtils.lookupVertexOrNull(db, vertexRid);
    if (vertex != null)
      expandLoaded(vertex, direction, edgeType, targetBuckets, consumer);
  }

  /** The same expansion, from a vertex the caller already holds. */
  private static void expandNeighbors(final Database db, final GraphTraversalProvider provider,
      final VertexInternal vertex, final Vertex.DIRECTION direction, final String edgeType,
      final IntHashSet targetBuckets, final Consumer<RID> consumer) {
    if (provider != null && provider.getNodeId(vertex.getIdentity()) >= 0) {
      expandNeighbors(db, provider, vertex.getIdentity(), direction, edgeType, targetBuckets, consumer);
      return;
    }
    expandLoaded(currentCopy(db, vertex), direction, edgeType, targetBuckets, consumer);
  }

  /**
   * The copy a lookup by RID returns: the one the transaction caches, which {@link Database#lookupByRID} answers
   * first, or else the vertex itself. The row may hold an object taken before a write in this transaction replaced
   * the cached copy, and only the cached one carries the adjacency that write produced.
   */
  private static Vertex currentCopy(final Database db, final VertexInternal vertex) {
    if (!(db instanceof DatabaseInternal internal))
      return (Vertex) db.lookupByRID(vertex.getIdentity(), true);
    final TransactionContext tx = internal.getTransactionIfExists();
    return tx != null && tx.getRecordFromCache(vertex.getIdentity()) instanceof Vertex cached ? cached : vertex;
  }

  private static void expandLoaded(final Vertex v, final Vertex.DIRECTION direction, final String edgeType,
      final IntHashSet targetBuckets, final Consumer<RID> consumer) {
    // AN UNDIRECTED HOP WALKS BOTH LISTS AND A SELF LOOP SITS IN EACH: EVERY SECOND SIGHTING IS THE SAME RELATIONSHIP
    final RID self = direction == Vertex.DIRECTION.BOTH ? v.getIdentity() : null;
    int selfSeen = 0;
    for (final RID neighborRid : v.getConnectedVertexRIDs(direction, edgeType)) {
      if (self != null && self.equals(neighborRid) && (++selfSeen & 1) == 0)
        continue;
      if (targetBuckets == null || targetBuckets.contains(neighborRid.getBucketId()))
        consumer.accept(neighborRid);
    }
  }

  /**
   * The paths the walk counted that the inequality excludes, as {@link #countSelfLoopPaths} computes them on the CSR:
   * for every vertex {@code v} a counted path reaches at the earlier inequality position, the paths reaching it
   * ({@code prefix}), times the sub-chains leaving {@code v} and closing on it, times the paths from {@code v} through
   * the rest of the chain. The prefix and the tail used to be products of {@code v}'s own degrees, which is wrong for a
   * prefix or a tail longer than one hop, ignores their labels, and read the prefix hops from the wrong end.
   */
  private long countSelfLoopPathsOLTP(final Database db, final GraphTraversalProvider provider,
      final VertexPredicate.Evaluation[] filters, final RidLongHashMap prefix, final WorkGuard guard) {
    final int idxA = Math.min(inequalityIdxA, inequalityIdxB);
    final int idxB = Math.max(inequalityIdxA, inequalityIdxB);

    // One bucket set per position, built once rather than per vertex
    final IntHashSet[] positionBuckets = new IntHashSet[edgeTypes.length + 1];
    for (int i = idxA + 1; i <= edgeTypes.length; i++)
      positionBuckets[i] = CSRCountUtils.buildValidBuckets(db, nodeLabels[i]);

    final long[] selfLoopTotal = { 0 };
    prefix.forEach((bucketId, offset, prefixCount) -> {
      guard.check();
      final RID vertexRid = db.newRID(bucketId, offset);
      final long loopCount = pathCounts(db, provider, vertexRid, idxA, idxB, positionBuckets, filters).get(vertexRid, 0);
      if (loopCount == 0)
        return;
      long tailCount = 1;
      if (idxB < edgeTypes.length) {
        final long[] tail = { 0 };
        pathCounts(db, provider, vertexRid, idxB, edgeTypes.length, positionBuckets, filters)
            .forEach((b, o, count) -> tail[0] += count);
        tailCount = tail[0];
      }
      selfLoopTotal[0] += prefixCount * loopCount * tailCount;
    });
    return selfLoopTotal[0];
  }

  /**
   * The paths from {@code start}, standing at position {@code fromPosition}, through the hops up to position
   * {@code toPosition}, by the vertex they end at: a walk that merges the paths reaching the same vertex, the labels and
   * property predicates of every position it crosses included.
   */
  private RidLongHashMap pathCounts(final Database db, final GraphTraversalProvider provider, final RID start,
      final int fromPosition, final int toPosition, final IntHashSet[] positionBuckets,
      final VertexPredicate.Evaluation[] filters) {
    RidLongHashMap current = new RidLongHashMap();
    current.put(start, 1L);
    for (int h = fromPosition; h < toPosition; h++) {
      final int hop = h;
      final RidLongHashMap next = new RidLongHashMap();
      final VertexPredicate.Evaluation targetFilter = filters != null ? filters[hop + 1] : null;
      current.forEach((bucketId, offset, pathCount) -> expandNeighbors(db, provider, db.newRID(bucketId, offset),
          directions[hop], edgeTypes[hop], positionBuckets[hop + 1],
          filtered(targetFilter, neighborRid -> next.add(neighborRid, pathCount))));
      current = next;
    }
    return current;
  }

  @Override
  public String describe(final int depth, final int indent) {
    final StringBuilder sb = new StringBuilder();
    sb.append("  ".repeat(Math.max(0, depth * indent)));
    sb.append("+ COUNT CHAIN PATHS (CSR count-push-down)\n");
    sb.append("  ".repeat(Math.max(0, depth * indent)));
    if (anchorRid != null) {
      sb.append("  seeded anchor: ").append(anchorRid).append('\n');
      sb.append("  ".repeat(Math.max(0, depth * indent)));
    } else if (keyAnchor != null) {
      sb.append("  seeded anchor: unique key ").append(keyAnchor.describe()).append('\n');
      sb.append("  ".repeat(Math.max(0, depth * indent)));
    }
    sb.append("  chain: ");
    for (int i = 0; i < edgeTypes.length; i++) {
      if (i > 0)
        sb.append(" → ");
      appendNode(sb, i);
      sb.append(directions[i] == Vertex.DIRECTION.OUT ? "-[:" : "<-[:");
      sb.append(edgeTypes[i]);
      sb.append(directions[i] == Vertex.DIRECTION.OUT ? "]->" : "]-");
    }
    appendNode(sb, edgeTypes.length);
    return sb.toString();
  }

  private void appendNode(final StringBuilder sb, final int position) {
    sb.append("(").append(nodeLabels[position] != null ? nodeLabels[position] : "?");
    if (predicates != null && predicates[position] != null)
      sb.append(' ').append(predicates[position].describe());
    sb.append(")");
  }
}
