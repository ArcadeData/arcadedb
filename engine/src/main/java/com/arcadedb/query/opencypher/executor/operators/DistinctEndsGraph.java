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
package com.arcadedb.query.opencypher.executor.operators;

import com.arcadedb.database.BaseRecord;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.DatabaseLinks;
import com.arcadedb.database.RID;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.GhostEdgeReporter;
import com.arcadedb.graph.IncomingEdgeLookup;
import com.arcadedb.graph.LightEdgeRID;
import com.arcadedb.graph.Vertex;
import com.arcadedb.graph.VertexInternal;
import com.arcadedb.query.opencypher.LinkedPatterns;
import com.arcadedb.query.opencypher.ast.BooleanExpression;
import com.arcadedb.query.opencypher.ast.Direction;
import com.arcadedb.query.opencypher.executor.SelfLoops;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.OperationHeapLimit;
import com.arcadedb.query.sql.executor.QueryHeapBudget;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.utility.RidIntHashMap;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;

/**
 * The part of the graph one execution of {@link ExpandToDistinctEnds} has walked: the vertices, numbered in the order they were met, and
 * the relationships that leave each of them on each hop, as arrays of primitives. The rows of a statement start from vertices close to
 * each other, or all go through the same hubs: read once, the edge lists serve all of them.
 * <p>
 * What a hop keeps of the relationships of a vertex:
 * <ul>
 *   <li>only the ones to a vertex the hop accepts, by its labels and by the predicates of the statement that read nothing else;</li>
 *   <li>one to each neighbour when nothing asks which relationship it is;</li>
 *   <li>otherwise, of many parallel ones, as many as the chain has hops: the others take one less at most, so one is always left. Not
 *   when a relationship bound outside of the chain has to be left out too.</li>
 * </ul>
 * Between two input rows it is emptied when it outgrew its share of memory, and always when the thread does not read the committed state
 * only (see {@link ExpandedVertexCache#readsCommittedStateOnly}): a caller may write between two rows it pulls. Not thread-safe.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
final class DistinctEndsGraph {
  /** What a graph may hold when a new input row starts, and past which a row does not keep the relationships it reads. */
  static final long MAX_BYTES = 64L * 1024 * 1024;

  private static final int INITIAL_CAPACITY = 256;
  // The number in the index, the reference and the flags of a vertex, and the vertex without its content, which is charged on its own
  private static final int VERTEX_BYTES     = 160;
  private static final int SCRATCH_BYTES    = Integer.BYTES + 2 * Long.BYTES;
  private static final int LIGHT_EDGE_BYTES = 160;
  private static final int ADJACENCY_BYTES  = 96;
  // More rows than a step pulls before it hands them on; a power of two
  private static final int HANDED_OUT       = 256;

  private final ExpandToDistinctEnds.Hop[] hops;
  // Hops that read the same relationships share what was read: the first one that did
  private final int[]                      sharedWith;
  private final boolean[]                  identified;
  private final boolean[]                  incomingLookup;
  private final int                        maxParallel;
  private final CommandContext             context;
  private final OperationHeapLimit         limit;
  private final WorkGuard                  guard;
  private final long                       maxBytes;

  private RidIntHashMap        index;
  // null for a vertex whose record is gone
  private Vertex[]             vertices;
  private boolean[]            weighed;
  private int                  size;
  private Adjacency[][]        adjacencies;
  // Per hop with predicates and per vertex: 0 when not asked yet, 1 when accepted, 2 when not
  private byte[][]             verdicts;
  private Map<Object, Integer> lightEdges;
  private long                 chargedBytes;
  // The last vertices rows were returned with, as a ring
  private final int[]          handedOut = new int[HANDED_OUT];
  private long                 handedOutCount;
  // What the arrays the relationships are gathered in take: they outlive the vertices
  private long                 scratchBytes;

  // Where the relationships of a vertex are gathered before they are kept
  private int[]  targets   = new int[INITIAL_CAPACITY];
  private long[] buckets   = new long[INITIAL_CAPACITY];
  private long[] positions = new long[INITIAL_CAPACITY];
  private int[]  parallel  = new int[INITIAL_CAPACITY];
  private int[]  parallelStamps;
  private int    parallelStamp;
  private int    steps;

  /**
   * @param identified  per hop, whether something asks which relationship it takes
   * @param maxParallel the parallel relationships to one neighbour worth keeping
   */
  DistinctEndsGraph(final ExpandToDistinctEnds.Hop[] hops, final boolean[] identified, final int maxParallel,
      final CommandContext context, final OperationHeapLimit limit, final WorkGuard guard) {
    this.hops = hops;
    this.identified = identified;
    this.maxParallel = maxParallel;
    this.context = context;
    this.limit = limit;
    this.guard = guard;
    // A query that has little memory left must not be refused for what it only keeps to go faster
    this.maxBytes = QueryHeapBudget.isEnabled() ? Math.min(MAX_BYTES, QueryHeapBudget.getAvailableBytes() / 8) : MAX_BYTES;

    sharedWith = new int[hops.length];
    incomingLookup = new boolean[hops.length];
    for (int i = 0; i < hops.length; i++) {
      incomingLookup[i] = IncomingEdgeLookup.isNeeded(context, context.getDatabase(), hops[i].direction().toArcadeDirection(),
          hops[i].types());
      sharedWith[i] = i;
      for (int j = 0; j < i; j++)
        if (identified[i] == identified[j] && hops[i].readsWhatIsReadBy(hops[j])) {
          sharedWith[i] = j;
          break;
        }
    }
    reset();
  }

  /** Called before each input row, when nobody holds the number of a vertex any more. */
  void startRow() {
    if (index == null || (size > 0 && (chargedBytes > maxBytes || !ExpandedVertexCache.readsCommittedStateOnly(
        context.getDatabase()))))
      reset();
  }

  /**
   * Called for each vertex a row is returned with. Whoever gets the row may read the content of the vertex, but only later, so the
   * vertex is looked at again, and what was read charged, {@link #HANDED_OUT} rows after.
   */
  void handOut(final int id) {
    if (weighed[id])
      return;
    final int at = (int) (handedOutCount++ & (HANDED_OUT - 1));
    if (handedOutCount > HANDED_OUT)
      chargeContent(handedOut[at]);
    handedOut[at] = id;
  }

  private void reset() {
    releaseVertices();
    index = new RidIntHashMap(INITIAL_CAPACITY);
    vertices = new Vertex[INITIAL_CAPACITY];
    weighed = new boolean[INITIAL_CAPACITY];
    parallelStamps = new int[INITIAL_CAPACITY];
    parallel = new int[INITIAL_CAPACITY];
    parallelStamp = 0;
    size = 0;
    adjacencies = new Adjacency[hops.length][];
    verdicts = new byte[hops.length][];
    lightEdges = null;
  }

  private void releaseVertices() {
    handedOutCount = 0;
    if (chargedBytes > 0) {
      limit.release(chargedBytes);
      chargedBytes = 0;
    }
  }

  /** Lets go of everything it holds. A row started after this finds it empty. */
  void release() {
    releaseVertices();
    if (scratchBytes > 0) {
      limit.release(scratchBytes);
      scratchBytes = 0;
    }
    index = null;
    vertices = null;
    weighed = null;
    parallelStamps = null;
    parallel = null;
    size = 0;
    adjacencies = null;
    verdicts = null;
    lightEdges = null;
    targets = new int[INITIAL_CAPACITY];
    buckets = new long[INITIAL_CAPACITY];
    positions = new long[INITIAL_CAPACITY];
  }

  private void charge(final long bytes) {
    limit.charge(bytes);
    chargedBytes += bytes;
  }

  Vertex vertex(final int id) {
    return vertices[id];
  }

  /** The number of a vertex the row already holds. */
  int idOf(final Vertex vertex) {
    final RID rid = vertex.getIdentity();
    final int id = index.get(rid.getBucketId(), rid.getPosition(), -1);
    if (id < 0)
      return register(rid, vertex);
    if (vertices[id] == null)
      vertices[id] = vertex;
    return id;
  }

  private int register(final RID rid, final Vertex vertex) {
    charge(VERTEX_BYTES);
    if (size == vertices.length) {
      final int capacity = size << 1;
      vertices = Arrays.copyOf(vertices, capacity);
      weighed = Arrays.copyOf(weighed, capacity);
      parallelStamps = Arrays.copyOf(parallelStamps, capacity);
      parallel = Arrays.copyOf(parallel, capacity);
    }
    index.put(rid.getBucketId(), rid.getPosition(), size);
    vertices[size] = vertex;
    return size++;
  }

  /** The content of the vertex, when it has been read and not charged yet: it stays in memory as long as the vertex does. */
  private long contentToCharge(final int id) {
    return weighed[id] || !(vertices[id] instanceof BaseRecord vertexRecord) ? 0 : vertexRecord.getLoadedSize();
  }

  private void chargeContent(final int id) {
    final long loaded = contentToCharge(id);
    if (loaded > 0) {
      charge(loaded);
      weighed[id] = true;
    }
  }

  /**
   * Called when a predicate that may have read the vertex was evaluated for a row. A refused vertex keeps its content while there
   * is room, because the same vertex is asked for again by the next row.
   */
  void predicateRead(final int id, final boolean satisfied) {
    final long loaded = contentToCharge(id);
    if (loaded > 0)
      if (satisfied || chargedBytes + loaded <= maxBytes)
        chargeContent(id);
      else
        dropContent(id);
  }

  /** Replaces a vertex a predicate read only to refuse it with one that holds no content. */
  private void dropContent(final int id) {
    if (contentToCharge(id) == 0)
      return;
    try {
      vertices[id] = (Vertex) ((DatabaseInternal) context.getDatabase()).lookupThroughGraph(vertices[id].getIdentity());
    } catch (final RecordNotFoundException | ConcurrentModificationException e) {
      // Deleted since it was read. It is refused either way, so what was read is as good as nothing, and stays
    }
    chargeContent(id);
  }

  /** The relationships {@code hop} can take from the vertex, to be read before those of another vertex are asked for. */
  Adjacency adjacency(final int hop, final int id) {
    final int shared = sharedWith[hop];
    Adjacency[] known = adjacencies[shared];
    if (known != null && id < known.length && known[id] != null)
      return known[id];

    final Vertex source = vertices[id];
    if (source == null)
      return Adjacency.NONE;
    if (++parallelStamp == Integer.MAX_VALUE) {
      Arrays.fill(parallelStamps, 0);
      parallelStamp = 1;
    }
    final boolean withIdentity = identified[shared];
    final int count = withIdentity ? readEdges(shared, hops[shared], source) : readNeighbours(shared, hops[shared], source);
    // The edge lists of a vertex are found through its content
    chargeContent(id);

    final long bytes = ADJACENCY_BYTES + (long) count * (withIdentity ? SCRATCH_BYTES : Integer.BYTES);
    if (chargedBytes + bytes > maxBytes)
      // Handed out where they were gathered
      return new Adjacency(count, targets, withIdentity ? buckets : null, withIdentity ? positions : null);

    known = adjacencies[shared];
    if (known == null || id >= known.length) {
      final int capacity = vertices.length;
      charge((long) (capacity - (known == null ? 0 : known.length)) * Long.BYTES);
      known = known == null ? new Adjacency[capacity] : Arrays.copyOf(known, capacity);
      adjacencies[shared] = known;
    }
    if (count == 0)
      return known[id] = Adjacency.NONE;
    charge(bytes);
    return known[id] = new Adjacency(count, Arrays.copyOf(targets, count), withIdentity ? Arrays.copyOf(buckets, count) : null,
        withIdentity ? Arrays.copyOf(positions, count) : null);
  }

  private int readNeighbours(final int hopIndex, final ExpandToDistinctEnds.Hop hop, final Vertex source) {
    final Vertex.DIRECTION direction = hop.direction().toArcadeDirection();
    final Iterator<Vertex> neighbours = hop.labels() != null && DatabaseLinks.hasLinks(context.getDatabase()) ?
        LinkedPatterns.neighbours(context, source, direction, hop.types(), hop.labels().alternatives(), true) :
        incomingLookup[hopIndex] ?
        IncomingEdgeLookup.getVertices(context, source, direction, hop.types()) :
        source.getVertices(direction, hop.types()).iterator();
    int count = 0;
    while (neighbours.hasNext()) {
      guard.checkPeriodically(++steps);
      final Vertex neighbour;
      try {
        neighbour = neighbours.next();
      } catch (final RecordNotFoundException e) {
        // Ghost edge: a dangling pointer to a record that is gone. No path goes through it
        GhostEdgeReporter.reportSkipped(e);
        continue;
      }
      final int target = idOf(neighbour);
      if (parallelStamps[target] == parallelStamp || !accepts(hopIndex, hop, target))
        continue;
      parallelStamps[target] = parallelStamp;
      ensureRoom(count);
      targets[count++] = target;
    }
    return count;
  }

  private int readEdges(final int hopIndex, final ExpandToDistinctEnds.Hop hop, final Vertex source) {
    final Vertex.DIRECTION direction = hop.direction().toArcadeDirection();
    Iterator<Edge> edges = incomingLookup[hopIndex] ?
        IncomingEdgeLookup.getEdges(context, source, direction, hop.types()) :
        source instanceof VertexInternal internal ?
            ((DatabaseInternal) context.getDatabase()).getGraphEngine().getEdgesKnowingEndpoints(internal, direction, hop.types()) :
            source.getEdges(direction, hop.types()).iterator();
    if (hop.direction() == Direction.BOTH)
      // A self-loop sits in both edge lists of its vertex: counted twice, it would pass for two parallel relationships
      edges = SelfLoops.deduplicatingEdges(edges);

    int count = 0;
    while (edges.hasNext()) {
      guard.checkPeriodically(++steps);
      final Edge edge = edges.next();
      final int target;
      try {
        if (!LinkedPatterns.canReach(context.getDatabase(), edge, source, direction, hop.labels()))
          continue;
        target = farEnd(edge, source, hop.direction());
      } catch (final RecordNotFoundException e) {
        GhostEdgeReporter.reportSkipped(e);
        continue;
      }
      if (parallelStamps[target] != parallelStamp) {
        parallelStamps[target] = parallelStamp;
        parallel[target] = 0;
      }
      if (parallel[target] == maxParallel || !accepts(hopIndex, hop, target))
        continue;
      ++parallel[target];

      ensureRoom(count);
      final RID identity = edge.getIdentity();
      targets[count] = target;
      buckets[count] = identity.getBucketId();
      positions[count++] = positionOf(identity);
    }
    return count;
  }

  private void ensureRoom(final int count) {
    if (count < targets.length)
      return;
    final long added = (long) count * SCRATCH_BYTES;
    limit.charge(added);
    scratchBytes += added;
    targets = Arrays.copyOf(targets, count << 1);
    buckets = Arrays.copyOf(buckets, count << 1);
    positions = Arrays.copyOf(positions, count << 1);
  }

  /** The number of the vertex at the other end of the relationship, looked up as {@link ExpandAll} does the first time it is met. */
  private int farEnd(final Edge edge, final Vertex source, final Direction direction) {
    final boolean farEndIsIn = direction == Direction.OUT || (direction != Direction.IN && edge.getOut().equals(source.getIdentity()));
    final RID rid = farEndIsIn ? edge.getIn() : edge.getOut();
    final int known = index.get(rid.getBucketId(), rid.getPosition(), -1);
    if (known >= 0)
      return known;
    Vertex vertex = null;
    try {
      vertex = farEndIsIn ? edge.getInVertex() : edge.getOutVertex();
    } catch (final RecordNotFoundException e) {
      // Numbered all the same, so that it is looked up once: no hop accepts it
      GhostEdgeReporter.reportSkipped(e);
    }
    return register(rid, vertex);
  }

  /**
   * The position that tells the relationship from every other one of its bucket. A lightweight one has no record, so the RID of all those
   * of a type is the same: it is numbered here by its ends and by which of its twins it is.
   */
  long positionOf(final RID identity) {
    if (identity.getPosition() >= 0)
      return identity.getPosition();
    if (lightEdges == null)
      lightEdges = new HashMap<>();
    final Object key = identity instanceof LightEdgeRID light ? light.distinctKey() : identity;
    final Integer known = lightEdges.get(key);
    if (known != null)
      return -1L - known;
    final int number = lightEdges.size();
    charge(LIGHT_EDGE_BYTES);
    lightEdges.put(key, number);
    return -1L - number;
  }

  /** Whether the vertex can be the far end of the hop, by its labels and by the predicates that read nothing but it. */
  private boolean accepts(final int hopIndex, final ExpandToDistinctEnds.Hop hop, final int id) {
    final Vertex vertex = vertices[id];
    if (vertex == null)
      return false;
    if (hop.labels() != null && !hop.labels().matches(vertex))
      return false;
    if (hop.endPredicates().isEmpty())
      return true;

    byte[] known = verdicts[hopIndex];
    if (known == null || id >= known.length) {
      known = known == null ? new byte[vertices.length] : Arrays.copyOf(known, vertices.length);
      verdicts[hopIndex] = known;
    }
    if (known[id] == 0) {
      final ResultInternal row = new ResultInternal(context.getDatabase());
      row.setProperty(hop.target(), vertex);
      byte verdict = 1;
      for (final BooleanExpression predicate : hop.endPredicates())
        if (!Boolean.TRUE.equals(predicate.evaluateTernary(row, context))) {
          verdict = 2;
          break;
        }
      known[id] = verdict;
      if (verdict == 1)
        chargeContent(id);
      else
        dropContent(id);
    }
    return known[id] == 1;
  }

  /** The relationships of a vertex on a hop: the vertex each one leads to and, when asked for, its identity. */
  static final class Adjacency {
    private static final Adjacency NONE = new Adjacency(0, new int[0], null, null);

    final int    count;
    final int[]  targets;
    final long[] buckets;
    final long[] positions;

    /** The arrays may be longer than {@code count}. */
    private Adjacency(final int count, final int[] targets, final long[] buckets, final long[] positions) {
      this.count = count;
      this.targets = targets;
      this.buckets = buckets;
      this.positions = positions;
    }
  }
}
