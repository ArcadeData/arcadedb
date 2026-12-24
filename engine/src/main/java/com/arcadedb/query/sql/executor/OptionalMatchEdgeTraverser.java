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
import com.arcadedb.database.RID;
import com.arcadedb.graph.LightEdgeRID;
import com.arcadedb.query.sql.parser.MatchFilter;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.NoSuchElementException;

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
 * A hop into the node is any hop the planner walks to bind it, the ones it gives an {@link OptionalMatchStep}: a hop written into the
 * node ({@code {as: p}.out('A'){as: f, optional: true}}) is walked forward, and a hop written from it ({@code {as: f, optional:
 * true}.in('A'){as: p}}) is walked backwards from the node it points to, since an optional node is never a root (issue #15446). The
 * walk itself is the traverser {@link MatchStep} picks for the hop, so the two spellings of a pattern answer the same rows.
 */
public class OptionalMatchEdgeTraverser extends MatchEdgeTraverser {
  public static final Result EMPTY_OPTIONAL = new ResultInternal((Database) null);

  /** The walk of this hop: forward or backwards, a nested path {@code .(...)} or a field hop {@code .l} (issue #14869). */
  private final MatchEdgeTraverser     walk;
  /** The other hops into the same optional node, walked from their start. */
  private final EdgeTraversal[]        otherHops;
  /** The hops from the optional node to itself: each is walked from a candidate, which it has to reach. */
  private final EdgeTraversal[]        loops;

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

  /**
   * @param otherHops the other hops the planner walks to bind the same optional node from another node, see
   *                  {@code MatchExecutionPlanner.otherHopsInto}
   * @param loops     the hops from the optional node to itself, {@code MatchExecutionPlanner.otherHopsInto} with {@code loops} true
   */
  OptionalMatchEdgeTraverser(final Result lastUpstreamRecord, final EdgeTraversal edge, final EdgeTraversal[] otherHops,
      final EdgeTraversal[] loops) {
    super(lastUpstreamRecord, edge);
    this.walk = MatchStep.traverserFor(lastUpstreamRecord, edge);
    this.otherHops = otherHops;
    this.loops = loops;
  }

  @Override
  protected String getEndpointAlias() {
    return walk.getEndpointAlias();
  }

  @Override
  protected PatternNode scoringEndpoint() {
    return walk.scoringEndpoint();
  }

  @Override
  protected void init(final CommandContext context) {
    if (downstream != null)
      return;
    passThrough = sourceRecord.hasProperty(getEndpointAlias()) || !otherHopStartsAreBound();
    if (passThrough)
      downstream = Collections.emptyIterator();
    else {
      walk.init(context);
      downstream = walk.downstream;
    }
  }

  @Override
  public void close() {
    walk.close();
  }

  /** Whether the start of every other hop into the node is bound (to a vertex or to {@code null}), so that they can be walked. */
  private boolean otherHopStartsAreBound() {
    for (final EdgeTraversal other : otherHops)
      if (!sourceRecord.hasProperty(MatchExecutionPlanner.startAlias(other)))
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
    result.setProperty(getEndpointAlias(), reached.getElement().map(walk::toResult).orElse(null));
    if (scoringEndpoint() != null)
      MatchBindMatchedStep.copyScore(reached, result);
    // THE DEPTH AND THE PATH THE WALK REACHED THE NODE WITH, AS A PLAIN MatchStep KEEPS THEM
    final MatchFilter filter = item.getFilter();
    if (filter.getDepthAlias() != null)
      result.setProperty(filter.getDepthAlias(), reached.getMetadata("$depth"));
    if (filter.getPathAlias() != null)
      result.setProperty(filter.getPathAlias(), reached.getMetadata("$matchPath"));
    return result;
  }

  /**
   * How many times over the other hops reach {@code vertex} together: the product of the times each reaches it, 0 when one does
   * not. Each other hop is walked once per source row, on the first candidate, and only when this hop has one.
   */
  private long timesReachedByOtherHops(final Document vertex, final CommandContext context) {
    if (otherHops.length == 0 && loops.length == 0)
      return 1;
    if (vertex == null)
      return 0;
    final long times = timesReachedByOtherHopsFromTheirStart(vertex, context);
    return times == 0 || loops.length == 0 ? times : times * timesReachedByLoops(vertex, context);
  }

  /**
   * How many times over the loops on the node reach {@code vertex} from {@code vertex} itself: the product of the times each does, 0
   * when one does not. A loop starts at the node it binds, so it is not walked once per row as the other hops are, but once per
   * candidate, with the node bound to it.
   */
  private long timesReachedByLoops(final Document vertex, final CommandContext context) {
    final ResultInternal bound = new ResultInternal(context.getDatabase());
    for (final String prop : sourceRecord.getPropertyNames())
      bound.setProperty(prop, sourceRecord.getProperty(prop));
    bound.setProperty(getEndpointAlias(), walk.toResult(vertex));
    final Object key = keyOf(vertex);
    long times = 1;
    for (final EdgeTraversal loop : loops) {
      long count = 0;
      final MatchEdgeTraverser traverser = MatchStep.traverserFor(bound, loop);
      try {
        traverser.init(context);
        while (traverser.downstream.hasNext()) {
          final Document reached = traverser.downstream.next().getElement().orElse(null);
          if (reached != null && key.equals(keyOf(reached)))
            ++count;
        }
      } finally {
        traverser.close();
      }
      if (count == 0)
        return 0;
      times *= count;
    }
    return times;
  }

  /** {@link #timesReachedByOtherHops} for the hops that start from another node. */
  private long timesReachedByOtherHopsFromTheirStart(final Document vertex, final CommandContext context) {
    if (otherHops.length == 0)
      return 1;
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
      if (sourceRecord.getProperty(MatchExecutionPlanner.startAlias(otherHops[i])) == null)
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
