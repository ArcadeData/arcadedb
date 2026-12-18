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
package com.arcadedb.query.sql.executor;

import com.arcadedb.database.Database;
import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.graph.LightEdgeRID;
import com.arcadedb.query.sql.parser.FieldMatchPathItem;
import com.arcadedb.query.sql.parser.MultiMatchPathItem;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;

/**
 * Walks a hop into an {@code optional: true} node. An optional node never removes a row: the hop gives the row once per vertex
 * it binds the node to, or once with the node {@code null} when there is none. {@link #next(CommandContext)} never answers
 * {@code null}, and {@link #hasNext(CommandContext)} is exact.
 * <p>
 * An optional node can be reached by several hops ({@code {as: p}.out('A'){as: f, optional: true}, {as: p}.out('B'){as: f,
 * optional: true}}), and then it is bound only to a vertex EVERY hop reaches, else to {@code null} (issue #14947), as openCypher
 * {@code OPTIONAL MATCH (p)-[:A]->(f), (p)-[:B]->(f)} does. One hop decides for all of them, whatever order the planner put them
 * in: the first one to run when the starts of all the others are bound. It walks each of the other hops once, counting how many
 * times each reaches every vertex, and gives a candidate of its own that many times over (the product of the counts, one row per
 * combination of edges, as a pattern with no optional node gives). The other hops give the row on as it is: a hop that runs before
 * the decision because the start of another hop is not bound yet leaves the node unset, and a hop that runs after it finds the
 * node set (to a vertex or to {@code null}) by the deciding hop, which walked it already. So the planner does not have to order
 * these hops, and a later hop never turns the rows of the deciding one into duplicate {@code null} rows.
 * <p>
 * Only the hops into the node from its {@code in} side take part, the ones the planner gives an {@link OptionalMatchStep}: a
 * hop that reaches the optional node backwards, from a node it points to, is a plain {@link MatchStep}.
 */
public class OptionalMatchEdgeTraverser extends MatchEdgeTraverser {
  public static final Result EMPTY_OPTIONAL = new ResultInternal((Database) null);

  private static final EdgeTraversal[] NO_HOPS = new EdgeTraversal[0];

  // A NESTED PATH .(...) OR A FIELD HOP .l HAS NO METHOD: ITS CANDIDATES COME FROM THE TRAVERSER MatchStep PICKS FOR IT (ISSUE #14869)
  private final MatchEdgeTraverser     pathTraverser;
  /** The other hops into the same optional node. */
  private final EdgeTraversal[]        otherHops;

  /** The row is given on as it is, once: the node is set already, or another hop into it cannot be walked yet. */
  private       boolean                passThrough;
  /** Whether a row was given: when no candidate was, one row with the node {@code null} is. */
  private       boolean                emitted;
  private       Result                 nextRow;
  private       ResultInternal         candidate;
  /** The rows still to give for {@link #candidate}. */
  private       long                   copiesLeft;
  /**
   * Per other hop, how many times it reaches each vertex: walked on the first candidate of this hop, null before. The cost is one
   * walk of each other hop per source row, and a map as large as its fan-out, against one walk per CANDIDATE of this hop for a
   * check of each candidate on its own. A hop into an optional node reached by one hop only allocates nothing.
   */
  private       Map<Object, Integer>[] reachedByOtherHops;

  public OptionalMatchEdgeTraverser(final Result lastUpstreamRecord, final EdgeTraversal edge) {
    this(lastUpstreamRecord, edge, otherHopsInto(edge));
  }

  OptionalMatchEdgeTraverser(final Result lastUpstreamRecord, final EdgeTraversal edge, final EdgeTraversal[] otherHops) {
    super(lastUpstreamRecord, edge);
    if (item instanceof MultiMatchPathItem)
      pathTraverser = new MatchMultiEdgeTraverser(lastUpstreamRecord, edge);
    else if (item instanceof FieldMatchPathItem)
      pathTraverser = new MatchFieldTraverser(lastUpstreamRecord, edge);
    else
      pathTraverser = null;
    this.otherHops = otherHops;
  }

  /**
   * The other hops into the optional node {@code edge} reaches, walked forward as the planner walks them. They are built once per
   * step, not per row, with the type, bucket and RID the pattern gives the node, which are the same for every hop into it.
   */
  static EdgeTraversal[] otherHopsInto(final EdgeTraversal edge) {
    final Set<PatternEdge> into = edge.edge.in.in;
    if (into.size() < 2)
      return NO_HOPS;
    final List<EdgeTraversal> others = new ArrayList<>(into.size() - 1);
    for (final PatternEdge other : into)
      if (other != edge.edge) {
        final EdgeTraversal traversal = new EdgeTraversal(other, true);
        traversal.setRightClass(edge.getRightClass());
        traversal.setRightCluster(edge.getRightCluster());
        traversal.setRightRid(edge.getRightRid());
        others.add(traversal);
      }
    return others.toArray(NO_HOPS);
  }

  @Override
  protected Iterable<ResultInternal> traversePatternEdge(final Identifiable startingPoint, final CommandContext iCommandContext) {
    if (pathTraverser != null)
      return pathTraverser.traversePatternEdge(startingPoint, iCommandContext);
    return super.traversePatternEdge(startingPoint, iCommandContext);
  }

  @Override
  protected void init(final CommandContext context) {
    if (downstream != null)
      return;
    passThrough = sourceRecord.hasProperty(getEndpointAlias()) || !otherHopStartsAreBound();
    if (passThrough)
      downstream = Collections.emptyIterator();
    else
      super.init(context);
  }

  /** Whether the start of every other hop into the node is bound (to a vertex or to {@code null}), so that they can be walked. */
  private boolean otherHopStartsAreBound() {
    for (final EdgeTraversal other : otherHops)
      if (!sourceRecord.hasProperty(other.edge.out.alias))
        return false;
    return true;
  }

  @Override
  public boolean hasNext(final CommandContext context) {
    init(context);
    return nextRow != null || fetchNext(context);
  }

  @Override
  public Result next(final CommandContext context) {
    if (!hasNext(context))
      throw new NoSuchElementException();
    final Result result = nextRow;
    nextRow = null;
    return result;
  }

  private boolean fetchNext(final CommandContext context) {
    if (emitted && passThrough)
      return false;
    if (passThrough) {
      emitted = true;
      nextRow = sourceRecord;
      return true;
    }

    while (copiesLeft == 0) {
      if (!downstream.hasNext()) {
        if (emitted)
          return false;
        emitted = true;
        nextRow = extendSource(null, context);
        return true;
      }
      candidate = downstream.next();
      copiesLeft = timesReachedByOtherHops(candidate.getElement().orElse(null), context);
    }

    nextRow = nextCopyOfCandidate(context);
    return true;
  }

  /** One of the rows still to give for {@link #candidate}: one per combination of edges that reaches it. */
  private ResultInternal nextCopyOfCandidate(final CommandContext context) {
    --copiesLeft;
    emitted = true;
    return extendSource(candidate, context);
  }

  /** The source row with the node bound to {@code reached}, or to {@code null}. */
  private ResultInternal extendSource(final ResultInternal reached, final CommandContext context) {
    final ResultInternal result = new ResultInternal(context.getDatabase());
    for (final String prop : sourceRecord.getPropertyNames())
      result.setProperty(prop, sourceRecord.getProperty(prop));
    MatchBindMatchedStep.copyScore(sourceRecord, result);
    if (reached == null) {
      result.setProperty(getEndpointAlias(), null);
      return result;
    }
    result.setProperty(getEndpointAlias(), reached.getElement().map(this::toResult).orElse(null));
    if (scoringEndpoint() != null)
      MatchBindMatchedStep.copyScore(reached, result);
    return result;
  }

  /**
   * How many times over the other hops reach {@code vertex} together: the product of the times each reaches it, 0 when one does
   * not. Each other hop is walked once per source row, on the first candidate, and only when this hop has one.
   */
  private long timesReachedByOtherHops(final Document vertex, final CommandContext context) {
    if (otherHops.length == 0)
      return 1;
    if (vertex == null)
      return 0;
    if (reachedByOtherHops == null && !walkOtherHops(context)) {
      // NO VERTEX IS REACHED BY EVERY HOP: THE NODE IS null, AND THIS HOP HAS NOTHING LEFT TO WALK (ITS WALK GIVES ITS HEAP BACK)
      close();
      downstream = Collections.emptyIterator();
      return 0;
    }
    final Object key = keyOf(vertex);
    long times = 1;
    for (final Map<Object, Integer> reached : reachedByOtherHops) {
      final Integer count = reached.get(key);
      if (count == null)
        return 0;
      times *= count;
    }
    return times;
  }

  /**
   * Fills {@link #reachedByOtherHops}, one walk per other hop from its bound start.
   *
   * @return false, leaving {@link #reachedByOtherHops} unset, as soon as one of them reaches nothing
   */
  @SuppressWarnings("unchecked")
  private boolean walkOtherHops(final CommandContext context) {
    final Map<Object, Integer>[] reachedByEach = new Map[otherHops.length];
    for (int i = 0; i < otherHops.length; i++) {
      // A HOP FROM AN OPTIONAL NODE BOUND TO null REACHES NOTHING
      if (sourceRecord.getProperty(otherHops[i].edge.out.alias) == null)
        return false;
      final Map<Object, Integer> reached = new HashMap<>();
      final MatchEdgeTraverser traverser = MatchStep.traverserFor(sourceRecord, otherHops[i]);
      try {
        traverser.init(context);
        while (traverser.downstream.hasNext()) {
          final Document vertex = traverser.downstream.next().getElement().orElse(null);
          if (vertex != null)
            reached.merge(keyOf(vertex), 1, Integer::sum);
        }
      } finally {
        traverser.close();
      }
      if (reached.isEmpty())
        return false;
      reachedByEach[i] = reached;
    }
    reachedByOtherHops = reachedByEach;
    return true;
  }

  /** Parallel lightweight edges of one type over the same ordered pair share their RID but are two edges (issue #14858). */
  private static Object keyOf(final Document vertex) {
    final RID rid = vertex.getIdentity();
    if (rid instanceof LightEdgeRID light)
      return light.distinctKey();
    return rid != null ? rid : vertex;
  }

  public static boolean isEmptyOptional(final Object elem) {
    if (elem == EMPTY_OPTIONAL) {
      return true;
    }
    return elem instanceof Result r && EMPTY_OPTIONAL == r.getElement().orElse(null);

  }
}
