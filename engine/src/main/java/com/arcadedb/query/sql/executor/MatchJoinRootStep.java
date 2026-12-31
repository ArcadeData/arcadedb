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

import com.arcadedb.exception.TimeoutException;
import com.arcadedb.query.sql.parser.LocalResultSet;

import java.util.Collection;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.function.Function;

/**
 * Binds a pattern node that a later pass of the MATCH schedule starts from, when no hop scheduled before it has bound it: every row
 * the steps before it answer is extended with every candidate of the node, as {@link MatchFirstStep} binds the root of the first
 * pass. The hops after it are then walked from a bound alias.
 * <p>
 * A pass starts at such a node when an edge walked only forward (a {@code while:} that reads a property) leads from it into a node
 * already bound: two of them converging on one node cannot both be walked forward from a single start (issue #15140). Without this
 * step the hop was walked from an alias nothing had bound and the pattern answered no rows.
 * <p>
 * The candidates of a node that reads no other alias are fetched once and replayed for every row, under the heap limits of the
 * operation. A node whose {@code where:} or {@code rid:} reads {@code $matched} is fetched again for every row, with
 * {@code $matched} bound to that row, through a plan built afresh each time: the fetch and filter steps of a SELECT do not restart on
 * reset, the reason {@link CartesianProductStep} plans a correlated level again per outer tuple.
 * <p>
 * Cost: a nested-loop join, O(candidates x upstream rows). A node with no {@code type:}, {@code bucket:}, {@code rid:} or selective
 * {@code where:} has every vertex of the database as its candidates, so the {@code + JOIN} line of a plan is what to look at first when
 * such a MATCH is slow. When the hop from the node leads into a node the rows already bound and its walk cannot depend on the row, the
 * planner chains a {@link MatchHashJoinStep} instead, which walks the hop once per candidate (issue #15159).
 */
public class MatchJoinRootStep extends AbstractExecutionStep {
  private final PatternNode                                     node;
  private final InternalExecutionPlan                           rootPlan;
  // NON-NULL WHEN THE NODE READS $matched: BUILDS THE ROOT PLAN AGAIN FOR EVERY UPSTREAM ROW
  private final Function<CommandContext, InternalExecutionPlan> correlatedPlanFactory;

  private ResultSet          upstream;
  private Result             currentUpstream;
  private Iterator<?>        candidates;
  private ResultSet          correlatedCandidates;
  private List<Result>       buffered;
  private OperationHeapLimit heapLimit;
  private Result             nextResult;

  public MatchJoinRootStep(final CommandContext context, final PatternNode node, final InternalExecutionPlan rootPlan,
      final Function<CommandContext, InternalExecutionPlan> correlatedPlanFactory) {
    super(context);
    this.node = node;
    this.rootPlan = rootPlan;
    this.correlatedPlanFactory = correlatedPlanFactory;
  }

  @Override
  public void reset() {
    closeCorrelated();
    releaseBuffered();
    upstream = null;
    currentUpstream = null;
    candidates = null;
    nextResult = null;
    rootPlan.reset(context);
  }

  @Override
  public void close() {
    closeCorrelated();
    releaseBuffered();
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
      final Object candidate = nextCandidate(context);
      if (candidate != null) {
        final ResultInternal result = new ResultInternal(context.getDatabase());
        for (final String prop : currentUpstream.getPropertyNames())
          result.setProperty(prop, currentUpstream.getProperty(prop));
        MatchBindMatchedStep.copyScore(currentUpstream, result);
        result.setProperty(node.alias, candidate);
        if (node.bindsScoring()) {
          // A CORRELATED CANDIDATE WAS JUST EVALUATED, SO THE CONTEXT HOLDS ITS $score AND $similarity. A BUFFERED OR PREFETCHED ONE
          // KEPT ITS OWN, BEING EVALUATED WITH EVERY OTHER CANDIDATE BEFORE THE FIRST ROW (ISSUES #14935, #15398)
          if (correlatedCandidates != null)
            MatchBindMatchedStep.keepScore(result, context, node);
          else if (candidate instanceof Result row)
            MatchBindMatchedStep.copyScore(row, result);
        }
        nextResult = result;
        return;
      }

      if (upstream == null || !upstream.hasNext())
        upstream = getPrev().syncPull(context, nRecords);
      if (!upstream.hasNext())
        return;
      currentUpstream = upstream.next();
      openCandidates(context);
    }
  }

  /** The next candidate for the current upstream row, or null when there is none left (or no row yet). */
  private Object nextCandidate(final CommandContext context) {
    if (currentUpstream == null)
      return null;
    if (correlatedCandidates != null) {
      // THE FILTER IS EVALUATED LAZILY, ONE CANDIDATE PER PULL, AND A STEP DOWNSTREAM MAY HAVE REBOUND $matched SINCE THE LAST ONE
      final Object previousMatched = context.getVariable(MatchBindMatchedStep.MATCHED_VARIABLE);
      context.setVariable(MatchBindMatchedStep.MATCHED_VARIABLE, currentUpstream);
      try {
        return correlatedCandidates.hasNext() ? correlatedCandidates.next() : null;
      } finally {
        context.setVariable(MatchBindMatchedStep.MATCHED_VARIABLE, previousMatched);
      }
    }
    return candidates != null && candidates.hasNext() ? candidates.next() : null;
  }

  private void openCandidates(final CommandContext context) {
    final Object prefetched = context.getVariable(MatchPrefetchStep.PREFETCHED_MATCH_ALIAS_PREFIX + node.alias);
    if (prefetched != null) {
      candidates = prefetched instanceof Collection<?> collection ? collection.iterator()
          : prefetched instanceof Iterable<?> iterable ? iterable.iterator() : Set.of(prefetched).iterator();
      return;
    }

    if (correlatedPlanFactory != null) {
      closeCorrelated();
      final Object previousMatched = context.getVariable(MatchBindMatchedStep.MATCHED_VARIABLE);
      context.setVariable(MatchBindMatchedStep.MATCHED_VARIABLE, currentUpstream);
      try {
        correlatedCandidates = new LocalResultSet(correlatedPlanFactory.apply(context));
      } finally {
        context.setVariable(MatchBindMatchedStep.MATCHED_VARIABLE, previousMatched);
      }
      return;
    }

    if (buffered == null) {
      heapLimit = OperationHeapLimit.of(context, "MATCH root of " + node.alias + " joined to the rows matched before it");
      final LocalResultSet rows = new LocalResultSet(rootPlan);
      buffered = node.bindsScoring() ? heapLimit.materialize(rows, row -> keepScore(row, context)) : heapLimit.materialize(rows);
    }
    candidates = buffered.iterator();
  }

  /**
   * Keeps in a buffered candidate the {@code $score} and {@code $similarity} it was answered with: the buffer evaluates every
   * candidate before the first row.
   */
  private Result keepScore(final Result row, final CommandContext context) {
    if (row instanceof ResultInternal internal)
      MatchBindMatchedStep.keepScore(internal, context, node);
    return row;
  }

  private void closeCorrelated() {
    if (correlatedCandidates != null) {
      correlatedCandidates.close();
      correlatedCandidates = null;
    }
  }

  private void releaseBuffered() {
    buffered = null;
    if (heapLimit != null) {
      heapLimit.release();
      heapLimit = null;
    }
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    final String spaces = ExecutionStepInternal.getIndent(depth, indent);
    return spaces + "+ JOIN " + node.alias + (correlatedPlanFactory != null ? " (for every row)" : "") + "\n" + spaces + "  AS\n"
        + rootPlan.prettyPrint(depth + 1, indent);
  }
}
