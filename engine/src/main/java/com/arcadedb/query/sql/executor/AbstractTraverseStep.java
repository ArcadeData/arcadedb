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

import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.graph.EdgeIdentitySet;
import com.arcadedb.graph.LightEdgeRID;
import com.arcadedb.query.sql.parser.PInteger;
import com.arcadedb.query.sql.parser.TraverseProjectionItem;
import com.arcadedb.query.sql.parser.WhereClause;

import java.util.*;
import java.util.stream.Collectors;

/**
 * Created by luigidellaquila on 26/10/16.
 */
public abstract class AbstractTraverseStep extends AbstractExecutionStep {
  protected final WhereClause                  whileClause;
  // Optional emit filter pushed down from an outer SELECT's WHERE. Non-matching vertices still drive expansion, they just don't appear in the results. Null
  // means "emit everything traversed", preserving the historical behavior.
  protected final WhereClause                  postFilter;
  protected final List<TraverseProjectionItem> projections;
  protected final PInteger                     maxDepth;

  // ArrayDeque, not ArrayList: entryPoints is used as a stack (addFirst/removeFirst in the hot loop). ArrayList would make both O(n), turning the traversal into
  // O(n^2) on the queue depth and was the main cause of slow TRAVERSE on deep/wide subgraphs.
  protected       Deque<Result> entryPoints = null;
  protected final List<Result>  results     = new ArrayList<>();

  // Visited set for traversal dedup. Graph traversal is inherently sparse (RIDs scatter across buckets with random offsets), so RidHashSet's primitive-packed
  // open-addressing hash wins over RidSet's bitmap on both memory and build time. See performance.RidDedupSetBenchmark.
  // EdgeIdentitySet keeps that fast path for record-backed identities and falls back to a plain, RID.equals()-honouring
  // set only for the record-less ones a LIGHTWEIGHT edge produces - RidHashSet alone keyed every one of them to the
  // same (edge type bucket, placeholder position) pair and collapsed a type's edges into one (issue #7480).
  final EdgeIdentitySet traversed;

  /**
   * What one record visited costs the heap: its slot in {@link #traversed}, two primitives in an open-addressing table
   * kept between a half and three quarters full.
   */
  static final int VISITED_ENTRY_BYTES = 24;

  /**
   * What one record visited costs the heap when the walk also keeps the smallest depth it reached it at and whether it was
   * emitted: the slot in {@link #traversed}, an entry of {@link #bestDepthByRid} (a hash entry, its RID, its depth) and a slot
   * of the strategy's emitted set.
   */
  static final int DEPTH_TRACKED_ENTRY_BYTES = 2 * VISITED_ENTRY_BYTES + HeapEstimator.HASH_ENTRY_BYTES + 3 * HeapEstimator.OBJECT_BYTES;

  /**
   * Whether the depth a record is reached at decides what the walk expands from it: a MAXDEPTH, or a WHILE or a projection that
   * reads a variable ({@code $depth}, {@code $path}, {@code $stack}, or any other, to stay on the safe side). Such a walk walks a
   * record again whenever a shorter path reaches it (issue #5159). The entry points arrive
   * from the previous step in blocks, and a record an earlier block reached through a path of d hops is still an entry point of
   * its own block, where it starts at depth 0: in such a walk what lies within the bound of it but beyond the bound of the first
   * path is reached only if it is walked again (issue #15109). In any other walk the first visit of a record expanded everything
   * it reaches, so walking it again finds nothing new and only costs: a record visited already is skipped, whether a path or a
   * later block's entry point reaches it (issue #14763).
   */
  protected final boolean depthSensitive;

  // The smallest depth each record was reached at, for the walks that re-walk a record a shorter path reaches (see
  // improvesDepth). Allocated on first use, so a walk that never needs it pays nothing. Keyed by depthKey(): twin
  // lightweight edges (same type and endpoints) are RID.equals, and a plain RID key refused the second twin as "no
  // better depth" while traversed and the emitted sets, both EdgeIdentitySet, tell the twins apart (issue #14764).
  private Map<Object, Integer> bestDepthByRid;

  // What a TRAVERSE holds is charged to the heap budget all queries share, in two parts:
  // - the visited set, the buffer it holds for its whole life: one entry per record reached, released only when the step
  //   closes (issue #9792);
  // - the frontier, the rows queued to expand (entryPoints) and the rows expanded but not handed downstream yet (results). It
  //   never holds a record the visited set does not, but that holds in count, not in bytes: a row holds its record and its
  //   own $path and $stack, one identity per hop, far more than the visited entry of the same record. Each row is charged
  //   when it is queued and given back when it leaves: handed downstream, dropped as stale or filtered out, or when the step
  //   closes (issue #10115).
  // Neither is capped in number by queryMaxHeapElementsAllowedPerOp: a visited entry is a couple of primitives, not the ~2KB
  // element that cap is sized on, so a traversal of a large graph would fail it with heap to spare, and the frontier holds
  // no record the visited set does not.
  private OperationHeapLimit heapLimit;

  public AbstractTraverseStep(final List<TraverseProjectionItem> projections, final WhereClause whileClause,
      final WhereClause postFilter,
      final PInteger maxDepth,
      final CommandContext context) {
    super(context);
    this.traversed = new EdgeIdentitySet();
    this.whileClause = whileClause;
    this.postFilter = postFilter;
    this.maxDepth = maxDepth;
    this.projections = projections.stream().map(TraverseProjectionItem::copy).collect(Collectors.toList());
    this.depthSensitive = maxDepth != null || (whileClause != null && readsAVariable(whileClause.toString())) || readsAVariable(
        this.projections.toString());
  }

  /**
   * Whether the rendered SQL reads a variable. A back-tick quoted name that starts with the sigil counts too: it is a property
   * name, which {@link SelectExecutionPlanner#variableNamesIn} skips, but {@link TraverseResult} answers {@code `$depth`} with the
   * depth.
   */
  private static boolean readsAVariable(final String rendered) {
    return rendered.indexOf('$') >= 0 && (rendered.contains("`$") || !SelectExecutionPlanner.variableNamesIn(rendered).isEmpty());
  }

  /**
   * Whether a row of the previous step holding the record {@code rid} starts a walk of its own, at depth 0. A depth-sensitive
   * walk starts one whenever no path reached the record at depth 0 yet, even one visited already (see {@link #depthSensitive});
   * any other walk only from a record not visited yet.
   */
  protected final boolean startsAWalk(final RID rid) {
    return startsAHop(rid, 0);
  }

  /**
   * Whether the record {@code rid}, reached at {@code depth}, is queued: in a depth-sensitive walk when no path reached it as near
   * before, in any other one when it was not visited yet.
   */
  protected final boolean startsAHop(final RID rid, final int depth) {
    return depthSensitive ? improvesDepth(rid, depth) : !traversed.contains(rid);
  }

  /**
   * Records {@code depth} as the smallest depth {@code rid} was reached at and returns true when it strictly improves on any
   * depth recorded before, so the caller queues the record to be walked (again). Returns false when a path of equal or smaller
   * depth was recorded already.
   */
  protected final boolean improvesDepth(final RID rid, final int depth) {
    if (bestDepthByRid == null)
      bestDepthByRid = new HashMap<>();
    final Object key = depthKey(rid);
    final Integer previous = bestDepthByRid.get(key);
    if (previous != null && previous <= depth)
      return false;
    bestDepthByRid.put(key, depth);
    return true;
  }

  /** The smallest depth {@code rid} was reached at, or {@code null} when none was recorded. */
  protected final Integer bestDepth(final RID rid) {
    return bestDepthByRid == null ? null : bestDepthByRid.get(depthKey(rid));
  }

  /** Records {@code depth} as the depth {@code rid} was reached at, whatever was recorded before. */
  protected final void setBestDepth(final RID rid, final int depth) {
    if (bestDepthByRid == null)
      bestDepthByRid = new HashMap<>();
    bestDepthByRid.put(depthKey(rid), depth);
  }

  /**
   * The key of {@code rid} in the best-depth map: the identity {@link EdgeIdentitySet} and DISTINCT tell edges apart by,
   * so the three agree on what one record is. A record-backed RID is its own key; a lightweight edge is keyed by
   * {@link LightEdgeRID#distinctKey()}, which tells twins apart and costs its occurrence only when two twins meet.
   */
  private static Object depthKey(final RID rid) {
    return rid instanceof LightEdgeRID light ? light.distinctKey() : rid;
  }

  @Override
  public ResultSet syncPull(final CommandContext context, final int nRecords) {
    //TODO

    return new ResultSet() {
      int localFetched = 0;

      @Override
      public boolean hasNext() {
        if (localFetched >= nRecords) {
          return false;
        }
        if (results.isEmpty()) {
          fetchNextBlock(context, nRecords);
        }
        return !results.isEmpty();
      }

      @Override
      public Result next() {
        if (localFetched >= nRecords) {
          throw new NoSuchElementException();
        }
        if (results.isEmpty()) {
          fetchNextBlock(context, nRecords);
          if (results.isEmpty()) {
            throw new NoSuchElementException();
          }
        }
        localFetched++;
        final Result result = results.removeFirst();
        releaseFrontier(result);
        if (result.isElement())
          markTraversed(result.getElement().get().getIdentity());
        return result;
      }

    };
  }

  /**
   * Adds {@code rid} to the records visited, charging a new one to the heap budget: past it the query fails rather than
   * the visited set growing until the heap is exhausted.
   *
   * @return true if the record was not visited before
   */
  protected final boolean markTraversed(final RID rid) {
    if (!traversed.add(rid))
      return false;
    charge(heapLimit(), visitedEntryBytes());
    return true;
  }

  /** What one more record visited costs the heap, across every structure the strategy keeps per visited record. */
  protected int visitedEntryBytes() {
    return VISITED_ENTRY_BYTES;
  }

  /**
   * Charges the heap budget for {@code entry}, just queued in the frontier: past the budget the query fails rather than the
   * frontier growing until the heap is exhausted. The row keeps what it was charged, which {@link #releaseFrontier(Result)}
   * gives back when it leaves.
   */
  protected final void chargeFrontier(final Result entry) {
    final OperationHeapLimit limit = heapLimit();
    if (!limit.isCharging() || !(entry instanceof TraverseResult row))
      return;
    // THE ROW AND THE SLOT OF THE DEQUE OR THE LIST THAT HOLDS IT
    final long bytes = HeapEstimator.estimateTraverseEntry(row) + HeapEstimator.REFERENCE_BYTES;
    charge(limit, bytes);
    row.frontierBytes += bytes;
  }

  /**
   * Gives back what {@code entry} was charged when it was queued in the frontier, which it has now left: handed downstream,
   * dropped as stale, or filtered out.
   */
  protected final void releaseFrontier(final Result entry) {
    if (heapLimit != null && entry instanceof TraverseResult row && row.frontierBytes > 0L) {
      heapLimit.release(row.frontierBytes);
      row.frontierBytes = 0L;
    }
  }

  private OperationHeapLimit heapLimit() {
    if (heapLimit == null)
      // THE LIMIT COVERS THE VISITED SET AND THE FRONTIER, SO IT IS NOT NAMED AFTER THE FIRST ALONE
      heapLimit = OperationHeapLimit.of(context, "records", "TRAVERSE");
    return heapLimit;
  }

  private static void charge(final OperationHeapLimit limit, final long bytes) {
    try {
      limit.charge(bytes);
    } catch (final RuntimeException e) {
      // THE QUERY FAILS, POSSIBLY BEFORE ITS CALLER HOLDS A RESULT SET TO CLOSE: GIVE THE HEAP BACK NOW
      limit.release();
      throw e;
    }
  }

  @Override
  public void close() {
    if (heapLimit != null)
      heapLimit.release();
    super.close();
  }

  private void fetchNextBlock(final CommandContext context, final int nRecords) {
    if (this.entryPoints == null)
      this.entryPoints = new ArrayDeque<>();

    // A WHILE clause that keeps expanding without emitting anything spends the whole traversal inside this one
    // call, so the command deadline is tested per expansion round rather than per returned row (issue #6266).
    final WorkGuard guard = WorkGuard.forCommandDeadline(context);

    while (this.results.isEmpty()) {
      guard.check();
      if (this.entryPoints.isEmpty())
        fetchNextEntryPoints(context, nRecords);

      if (this.entryPoints.isEmpty())
        return;

      final long begin = context.isProfiling() ? System.nanoTime() : 0;
      fetchNextResults(context, nRecords);
      if (context.isProfiling())
        cost += System.nanoTime() - begin;
    }
  }

  /**
   * The entry point a row arriving from the previous step starts the walk from, or {@code null} when it cannot start one.
   * One answer for both strategies, because they differ in the order they visit nodes and in nothing else: the two private
   * copies this replaces had drifted apart, and the breadth-first one dropped a one-column row holding a bare RID
   * ({@code SELECT @rid ...}, a LINK property) where the depth-first one loaded the record, so the same query answered the
   * whole traversal under one strategy and nothing under the other (issue #9778).
   */
  protected static Result toTraverseResult(final Result item) {
    TraverseResult res = null;
    if (item instanceof TraverseResult result)
      res = result;
    else if (item.isElement() && item.getElement().get().getIdentity() != null) {
      res = new TraverseResult(item.getElement().get());
      res.depth = 0;
    } else if (item.getPropertyNames().size() == 1) {
      final Object val = item.getProperty(item.getPropertyNames().iterator().next());
      if (val instanceof Identifiable identifiable && loadEntryPoint(identifiable) instanceof Document document) {
        res = new TraverseResult(document);
        res.depth = 0;
        res.setMetadata("$depth", 0);
      }
    } else {
      res = new TraverseResult();
      for (final String key : item.getPropertyNames())
        res.setProperty(key, item.getProperty(key));

      for (final String md : item.getMetadataKeys())
        res.setMetadata(md, item.getMetadata(md));
    }

    return res;
  }

  /**
   * The record a one-column entry-point row points at, or {@code null} when there is none to start from: a LINK whose record
   * was deleted has nothing to walk, the same as a LINK left null, so it is skipped rather than failing the whole query.
   */
  private static Record loadEntryPoint(final Identifiable identifiable) {
    try {
      return identifiable.getRecord();
    } catch (final RecordNotFoundException e) {
      return null;
    }
  }

  protected abstract void fetchNextEntryPoints(CommandContext context, int nRecords);

  protected abstract void fetchNextResults(CommandContext context, int nRecords);

  // whileClause/postFilter/projections/maxDepth are immutable configuration, evaluated dynamically against whatever
  // context a copy is bound to (same contract as FilterStep, ProjectionCalculationStep, ...); entryPoints/results/
  // traversed and each subclass's own dedup state are runtime-only and always start empty in a fresh instance, so
  // a template built from a row that was already pulled to exhaustion is still a safe copy source - see the
  // concrete subclasses' #copy for what actually gets reused.
  @Override
  public boolean canBeCached() {
    return true;
  }
}
