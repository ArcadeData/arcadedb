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

import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.exception.HeapLimitExceededException;
import com.arcadedb.exception.QueryHeapBudgetExceededException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.query.sql.parser.LocalResultSet;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;

/**
 * Binds the source of a hop that a later pass of the MATCH schedule starts from, AND walks the hop, when the node the hop reaches is
 * already bound by the rows matched before it (issue #15159). It replaces the {@link MatchJoinRootStep} + {@link MatchStep} pair the
 * planner chains for such a hop (issue #15140), which paired every upstream row with every candidate of the source and walked the hop's
 * {@code while:} again for every pair, although the walk from a candidate does not depend on the row: O(rows x candidates x walk).
 * <p>
 * Here the hop is walked once from every candidate, before the first row is joined, and what each walk reaches is kept in a hash table
 * keyed by the RID of the vertex reached. Every upstream row then probes the table with the vertex it bound to the hop's target, and is
 * extended with the candidates that reach it, with the depth and path bindings the walk gave: O(candidates x walk + rows x matches). The
 * rows come out in the order the nested loop gave them: per row, by candidate, then by the walk's order.
 * <p>
 * The planner chooses it only when the walk cannot depend on the row: the source and the hop's target read nothing through
 * {@code $matched}, neither is optional or keeps a {@code $score}/{@code $similarity}, and the hop is a plain {@code out()}/{@code in()}/
 * {@code both()} reaching a vertex. What the table holds (only the walks that reached a vertex, not a row x candidate product) is counted
 * against {@link com.arcadedb.GlobalConfiguration#QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP} and the query's heap budget: when it does not fit,
 * the table is dropped and the step joins and walks per row as the nested loop did, so a query the nested loop answered is still answered.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
public class MatchHashJoinStep extends AbstractExecutionStep {
  private final PatternNode           source;
  private final EdgeTraversal         edge;
  private final String                endpointAlias;
  private final InternalExecutionPlan rootPlan;

  private ResultSet                 upstream;
  private Result                    currentUpstream;
  private Result                    nextResult;
  // THE CANDIDATES OF THE SOURCE, FETCHED ONCE
  private Collection<?>             candidates;
  private OperationHeapLimit        candidatesLimit;
  // WHAT THE WALK FROM EVERY CANDIDATE REACHED, IN CANDIDATE THEN WALK ORDER, AND THE SAME BY THE RID OF THE VERTEX REACHED
  private List<Result>              walks;
  private Map<RID, List<Result>>    walksByTarget;
  private OperationHeapLimit        walksLimit;
  // TRUE ONCE THE TABLE DID NOT FIT: EVERY ROW IS THEN JOINED AND WALKED AS THE NESTED LOOP DID
  private boolean                   nestedLoop;
  // THE MATCHES OF THE CURRENT ROW: FROM THE TABLE, OR (NESTED LOOP) THE CANDIDATE BEING WALKED AND THE ONES LEFT
  private Iterator<Result>          matches;
  private Iterator<?>               nestedCandidates;
  private MatchEdgeTraverser        nestedTraverser;

  public MatchHashJoinStep(final CommandContext context, final PatternNode source, final EdgeTraversal edge,
      final InternalExecutionPlan rootPlan) {
    super(context);
    this.source = source;
    this.edge = edge;
    this.endpointAlias = edge.out ? edge.edge.in.alias : edge.edge.out.alias;
    this.rootPlan = rootPlan;
  }

  @Override
  public void reset() {
    release();
    upstream = null;
    currentUpstream = null;
    nextResult = null;
    nestedLoop = false;
    rootPlan.reset(context);
  }

  @Override
  public void close() {
    release();
    super.close();
  }

  @Override
  public ResultSet syncPull(final CommandContext context, final int nRecords) throws TimeoutException {
    checkForPrevious();
    final WorkGuard guard = WorkGuard.forCommandDeadline(context);

    return new ResultSet() {
      int localCount = 0;

      @Override
      public boolean hasNext() {
        if (localCount >= nRecords)
          return false;
        if (nextResult == null)
          fetchNext(context, nRecords, guard);
        return nextResult != null;
      }

      @Override
      public Result next() {
        if (!hasNext())
          throw new NoSuchElementException();
        final Result result = nextResult;
        nextResult = null;
        localCount++;
        return result;
      }
    };
  }

  private void fetchNext(final CommandContext context, final int nRecords, final WorkGuard guard) {
    while (true) {
      guard.check();
      if (currentUpstream != null) {
        final Result match = nestedLoop ? nextNestedMatch(context, guard) : matches.hasNext() ? matches.next() : null;
        if (match != null) {
          nextResult = join(context, match);
          return;
        }
      }

      if (upstream == null || !upstream.hasNext())
        upstream = getPrev().syncPull(context, nRecords);
      if (!upstream.hasNext())
        return;
      currentUpstream = upstream.next();
      // BUILT AT THE FIRST ROW: NO ROW, NO WALK
      if (candidates == null)
        build(context, guard);
      if (nestedLoop) {
        nestedCandidates = candidates.iterator();
        closeNestedTraverser();
      } else
        matches = matchesOf(currentUpstream.getProperty(endpointAlias));
    }
  }

  /**
   * The walks that reach the vertex the row bound to the hop's target, as {@link MatchEdgeTraverser#next} tells them apart: none bound
   * matches every walk, a bound value that is no record matches none.
   */
  private Iterator<Result> matchesOf(final Object bound) {
    if (bound == null)
      return walks.iterator();
    final RID key = identityOf(bound);
    if (key == null)
      return Collections.emptyIterator();
    final List<Result> found = walksByTarget.get(key);
    return found == null ? Collections.emptyIterator() : found.iterator();
  }

  private static RID identityOf(final Object value) {
    if (value instanceof Result result)
      return result.getElement().map(Identifiable::getIdentity).orElse(null);
    if (value instanceof Identifiable identifiable)
      return identifiable.getIdentity();
    return null;
  }

  /** The upstream row extended with the source and what one walk from it bound: the row {@link MatchStep} answered for the pair. */
  private Result join(final CommandContext context, final Result walk) {
    final ResultInternal result = new ResultInternal(context.getDatabase());
    for (final String prop : currentUpstream.getPropertyNames())
      result.setProperty(prop, currentUpstream.getProperty(prop));
    MatchBindMatchedStep.copyScore(currentUpstream, result);
    for (final String prop : walk.getPropertyNames())
      result.setProperty(prop, walk.getProperty(prop));
    return result;
  }

  private void build(final CommandContext context, final WorkGuard guard) {
    final Object prefetched = context.getVariable(MatchPrefetchStep.PREFETCHED_MATCH_ALIAS_PREFIX + source.alias);
    if (prefetched != null)
      candidates = prefetched instanceof Collection<?> collection ? collection
          : prefetched instanceof Iterable<?> iterable ? toList(iterable) : List.of(prefetched);
    else {
      candidatesLimit = OperationHeapLimit.of(context, "MATCH root of " + source.alias + " joined to the rows matched before it");
      candidates = candidatesLimit.materialize(new LocalResultSet(rootPlan));
    }

    walks = new ArrayList<>();
    walksByTarget = new HashMap<>();
    walksLimit = OperationHeapLimit.of(context, "walks", "MATCH hash join of " + source.alias + " on " + endpointAlias);
    MatchEdgeTraverser traverser = null;
    try {
      for (final Object candidate : candidates) {
        traverser = MatchStep.traverserFor(sourceRow(context, candidate), edge);
        while (traverser.hasNext(context)) {
          guard.check();
          final Result walk = traverser.next(context);
          if (walk == null)
            continue;
          final RID key = identityOf(walk.getProperty(endpointAlias));
          walks.add(walk);
          walksLimit.add(walks.size(), walk);
          if (key != null)
            walksByTarget.computeIfAbsent(key, k -> new ArrayList<>(1)).add(walk);
        }
        traverser.close();
        traverser = null;
      }
    } catch (final HeapLimitExceededException | QueryHeapBudgetExceededException e) {
      // THE TABLE DOES NOT FIT: JOIN AND WALK PER ROW, AS THE NESTED LOOP DID, WITH THE CANDIDATES ALREADY FETCHED
      if (traverser != null)
        traverser.close();
      releaseWalks();
      nestedLoop = true;
    }
  }

  private static List<Object> toList(final Iterable<?> iterable) {
    final List<Object> list = new ArrayList<>();
    for (final Object o : iterable)
      list.add(o);
    return list;
  }

  /** The partial match a walk from {@code candidate} starts from, for the build: the source alone, since the walk reads no other alias. */
  private Result sourceRow(final CommandContext context, final Object candidate) {
    final ResultInternal row = new ResultInternal(context.getDatabase());
    row.setProperty(source.alias, candidate);
    return row;
  }

  /** The next walk of the nested loop for the current row: the candidates in order, each walked from the row joined with it. */
  private Result nextNestedMatch(final CommandContext context, final WorkGuard guard) {
    while (true) {
      guard.check();
      if (nestedTraverser != null && nestedTraverser.hasNext(context)) {
        final Result walk = nestedTraverser.next(context);
        if (walk != null)
          return walk;
        continue;
      }
      closeNestedTraverser();
      if (!nestedCandidates.hasNext())
        return null;
      final Object candidate = nestedCandidates.next();
      final ResultInternal row = new ResultInternal(context.getDatabase());
      for (final String prop : currentUpstream.getPropertyNames())
        row.setProperty(prop, currentUpstream.getProperty(prop));
      row.setProperty(source.alias, candidate);
      nestedTraverser = MatchStep.traverserFor(row, edge);
    }
  }

  private void closeNestedTraverser() {
    if (nestedTraverser != null) {
      nestedTraverser.close();
      nestedTraverser = null;
    }
  }

  private void releaseWalks() {
    walks = null;
    walksByTarget = null;
    matches = null;
    if (walksLimit != null) {
      walksLimit.release();
      walksLimit = null;
    }
  }

  private void release() {
    closeNestedTraverser();
    nestedCandidates = null;
    releaseWalks();
    candidates = null;
    if (candidatesLimit != null) {
      candidatesLimit.release();
      candidatesLimit = null;
    }
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    final String spaces = ExecutionStepInternal.getIndent(depth, indent);
    final StringBuilder result = new StringBuilder();
    result.append(spaces).append("+ JOIN ").append(source.alias).append(" BY HASH ON ").append(endpointAlias).append("\n");
    result.append(spaces).append("  AS\n");
    result.append(rootPlan.prettyPrint(depth + 1, indent)).append("\n");
    result.append(spaces).append("  WALKING ONCE PER CANDIDATE ").append(edge.out ? "---->" : "<----").append("\n");
    result.append(spaces).append("  {").append(edge.edge.out.alias).append("}");
    edge.edge.item.traversalToString(null, result);
    result.append("{").append(edge.edge.in.alias).append("}");
    return result.toString();
  }
}
