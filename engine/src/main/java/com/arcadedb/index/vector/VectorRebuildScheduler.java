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
package com.arcadedb.index.vector;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.exception.QueryTerminatedException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.exception.VectorGraphBuildRefusedException;
import com.arcadedb.index.IndexException;
import com.arcadedb.index.vector.LSMVectorIndex.GraphState;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.sql.executor.WorkGuard;
import io.github.jbellis.jvector.graph.ImmutableGraphIndex;

import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.logging.Level;

/**
 * Starts and stops the background graph builds of one {@link LSMVectorIndex}: the async rebuild and its thread, the build a
 * search hands to a thread of its own, the inactivity timer and its small-graph build, the permit waits of those threads, and
 * the dispatch of a rebuild before a search.
 * <p>
 * It reaches the index only through methods, and never takes {@code graphBuildLock} or the index lock: the methods that do
 * stay in the index and are called here at the points they were called before. The monitor it locks is the index instance,
 * shared with {@link LSMVectorIndex#onSuperseded()} and the creation of the build pool, so every start, arm and cancel stays
 * under one monitor. The rebuild permit and the budget for small builds are the index's JVM-wide statics, and its logs go to
 * the index's logger. Moved unchanged out of {@link LSMVectorIndex} (#15592).
 */
final class VectorRebuildScheduler {
  private final LSMVectorIndex index;

  VectorRebuildScheduler(final LSMVectorIndex index) {
    this.index = index;
  }

  // Async graph rebuild support (issue #3679): when mutations reach the configured threshold,
  // the graph is rebuilt in a background daemon thread and hot-swapped when ready.
  // This prevents vectorNeighbors queries from blocking for minutes on large indexes.
  private volatile Thread  asyncRebuildThread     = null;
  private volatile boolean asyncRebuildInProgress = false;
  // The build a search decided on and handed off, so the search can stop waiting for it when its statement is
  // cancelled while the build runs on for everyone else (issue #9896). See buildGraphForSearch().
  private volatile Thread  searchBuildThread      = null;

  // Inactivity rebuild timer (issue #3737): when mutations exist but haven't reached the threshold,
  // a task of the JVM-wide VectorInactivityScheduler triggers a rebuild after a period of inactivity (issue #15591).
  private volatile InactivityTask inactivityRebuildTask;

  /** Whether the build of a small graph started by {@link #startInactivityBuild()} is running. One at a time for an index. */
  private final AtomicBoolean inactivityBuildRunning = new AtomicBoolean();

  /**
   * A window ended while {@link #inactivityBuildRunning} was set: the build looks at what is pending as soon as it ends. Written inside
   * the instance monitor.
   */
  private volatile boolean inactivityWindowEndedDuringBuild;

  /** Test-only hook, null by default: runs on the thread of an inactivity build, right before it builds. */
  private volatile Runnable beforeInactivityBuildForTest;

  /**
   * {@link System#nanoTime()} of the most recent mutation, which is what the inactivity window is measured
   * against.
   * <p>
   * The window used to be measured by CANCELLING and rescheduling the timer task on every mutation. That is a
   * monitor acquisition, a {@code Timer.purge()} of the task queue under the timer's own lock, and a fresh
   * {@code TimerTask} allocation, all on the path that runs once per written record - which on the 4.2M-record
   * load of issue #7357 is 4.2M of each, to move a deadline. Writing a timestamp costs one volatile store, and
   * the armed task checks the deadline when it fires and re-arms itself for the remainder if it is early. Same
   * window, same semantics, one task per quiet period instead of one per write.
   */
  private volatile long lastMutationNanos = System.nanoTime();

  /**
   * How many bulk loads have suspended this index's speculative background maintenance (issue #7357), zero when
   * none has.
   * <p>
   * Counted rather than flagged so overlapping suspensions compose: a caller that suspends must be able to resume
   * without cancelling somebody else's suspension.
   */
  private final AtomicInteger backgroundMaintenanceSuspensions = new AtomicInteger();

  /**
   * Check if the graph needs rebuilding before a search, and trigger the appropriate rebuild strategy.
   * <ul>
   *   <li>If graph was never built (graphIndex == null): synchronous build (no existing graph to search).
   *       {@link LSMVectorIndex#ensureGraphAvailable()} runs immediately before this on every search path, so by the time this
   *       test is made a null graph really does mean "nothing was persisted either" - it no longer also means
   *       "a graph is on disk but this session wrote before it searched, so it was never loaded" (issue #6772).</li>
   *   <li>If threshold reached and graph is small (&lt; 1000 vectors): synchronous rebuild (fast enough). Not
   *       before: a resident small graph is searched through the delta buffer until then, so one write does not
   *       cost the next search a build under {@link LSMVectorIndex#graphBuildLock} (issue #12342).</li>
   *   <li>If threshold reached and graph is large (&ge; 1000 vectors): async rebuild + search the current graph
   *       (valid but excludes the newest vectors not yet incorporated into the graph topology).</li>
   *   <li>Below threshold: no rebuild — search uses current graph.</li>
   * </ul>
   *
   * @see <a href="https://github.com/ArcadeData/arcadedb/issues/3679">Issue #3679</a>
   */
  void rebuildGraphBeforeSearch(final WorkGuard guard) {
    if (index.isDatabaseReadOnly() || index.graphState() != GraphState.MUTABLE || index.mutationsSinceSerializeValue() <= 0)
      return;

    final int mutations = index.mutationsSinceSerializeValue();
    final int threshold = index.rebuildPolicy().getEffectiveMutationsBeforeRebuild();
    final boolean isSmallGraph = residentGraphIsSmall();

    if (isSmallGraph) {
      // Small graph or first-ever build: synchronous rebuild (fast enough to not block noticeably).
      // buildGraphFromScratch() manages its own locking internally - do not wrap in an external
      // write lock, as that would prevent the internal lock release during graph build (issue #3722).
      //
      // "Small" here is the RESIDENT graph, and a null one reaches this arm too - which on a session that
      // ingested before it searched is not a small build at all but a first build over everything written so far
      // (issue #7814). Routed through the permit for that case; the permit is skipped below the same
      // ASYNC_REBUILD_MIN_GRAPH_SIZE threshold, so a genuinely small index still rebuilds inline and unqueued.
      //
      // And through the same one-owner protocol ensureGraphAvailable() uses, because this arm is reachable
      // without it: an index whose graph was already resolved once - an empty one searched before anything was
      // written to it - leaves graphIndex null with the latch cleared, so every later query walks straight past
      // ensureGraphAvailable() into this branch and would decide, independently and concurrently, to build the
      // same corpus. The javadoc on the parameter below reads "already resolved", and graphIndex == null is
      // precisely not that.
      if (index.rebuildPolicy().smallGraphRebuildIsDue())
        index.buildGraphFromScratchAsSoleOwner(guard);
    } else if (!asyncRebuildInProgress && (mutations >= threshold || index.rebuildPolicy().deltaScanOverBudget()))
      // Large graph (>= 1000 vectors): async rebuild once either trigger fires - enough mutations have piled up,
      // or the linear delta scan those mutations left behind has outgrown the graph walk it supplements
      // (issue #6797). Search uses the current graph (valid, just missing newest vectors) while rebuild runs in
      // background.
      startAsyncGraphRebuild();
  }

  /**
   * Whether the resident graph is missing or below {@link LSMVectorIndex#ASYNC_REBUILD_MIN_GRAPH_SIZE}, which sends a search to
   * the synchronous small-graph arm of {@link #rebuildGraphBeforeSearch()}.
   * <p>
   * The graph is read once: the caller holds no index lock, and a build that makes heap room or the publish of an emptied index
   * sets it to {@code null} under the write lock at any moment, so a second read could find no graph where the first found one
   * (issue #15710).
   */
  boolean residentGraphIsSmall() {
    final ImmutableGraphIndex graph = index.getGraphIndex();
    return graph == null || graph.size() < LSMVectorIndex.ASYNC_REBUILD_MIN_GRAPH_SIZE;
  }

  /**
   * The delta-scan half of {@link #rebuildGraphBeforeSearch()}, for the approximate search path (issue #6797).
   * <p>
   * {@link LSMVectorIndex#findNeighborsFromVectorApproximate} has never called {@code rebuildGraphBeforeSearch()} - only the
   * exact, grouped and {@code get()} paths do - so no search on it has ever triggered a rebuild of any kind. That
   * is survivable for the mutation-count thresholds, which the other paths and the inactivity timer reach anyway
   * on any index that sees more than one kind of query. It is not survivable for a bound whose entire subject is
   * the cost of a delta scan this path performs on every query: leaving it out would mean the one search mode
   * sold on microsecond latency is the one mode where the scan still grows without limit.
   * <p>
   * Only the new trigger is evaluated here, deliberately, and not by calling {@code rebuildGraphBeforeSearch()}
   * outright. That method's small-graph arm rebuilds <em>synchronously, on the calling thread</em>, and putting a
   * synchronous full rebuild into a path whose contract is zero disk I/O and microsecond latency is a change of
   * a different kind from the one this issue is about. Whether the count thresholds should reach this path too
   * is a real question, and a separate one.
   * <p>
   * <b>What the calling query can wait on, and what it cannot.</b> Not {@code graphBuildLock}: that is taken by
   * the spawned daemon thread, never by the thread that spawned it, so no query here ever waits on a build. The
   * only lock this can reach is the instance monitor {@link #startAsyncGraphRebuild()} holds while it starts that
   * thread, briefly, and only on the rare query that actually fires the trigger - the {@code asyncRebuildInProgress}
   * check above turns the common case away before it. That is the identical exposure the exact search path has
   * carried through {@code rebuildGraphBeforeSearch()} since issue #3679; it is new to this path, not to the class.
   */
  void boundDeltaScanBeforeApproximateSearch() {
    if (index.graphState() != GraphState.MUTABLE || asyncRebuildInProgress)
      return;

    final ImmutableGraphIndex graph = index.getGraphIndex();
    if (graph == null || graph.size() < LSMVectorIndex.ASYNC_REBUILD_MIN_GRAPH_SIZE)
      // Same gate the search path applies: below this size a rebuild is cheap, and the only thing that rebuilds
      // a small graph here is the synchronous arm this method exists to stay out of.
      return;

    if (index.rebuildPolicy().deltaScanOverBudget())
      startAsyncGraphRebuild();
  }

  /**
   * Start an asynchronous graph rebuild in a background daemon thread (issue #3679).
   * The current graph remains available for searches while the rebuild is in progress.
   * When the rebuild completes, the new graph is hot-swapped atomically.
   * If a rebuild is already in progress, this method does nothing (the next search will check again).
   * <p>
   * A JVM-wide semaphore limits the number of concurrent rebuilds to prevent OOM kills
   * when multiple indexes trigger rebuilds simultaneously (issue #3868).
   */
  void startAsyncGraphRebuild() {
    synchronized (index) {
      if (asyncRebuildInProgress || index.isDatabaseReadOnly())
        return; // Another rebuild is already running, or the database never builds a graph

      if (index.isSuperseded())
        return; // Retired by a schema reload: its successor does this work (issue #8310)

      // Still cooling down from a rebuild that did not fit the heap (issue #6503). Checked HERE, before the thread
      // is spawned, rather than inside admitOnlineRebuild(): the point is to not pay for the attempt at all - no
      // daemon thread, no JVM-wide permit acquire and release, no O(allocated chunks) getActiveCount() - on a path
      // that a search reaches on every single query while the trigger condition stays true.
      if (index.rebuildPolicy().isCoolingDownFromRebuildDeferral())
        return;

      asyncRebuildInProgress = true;
      final int mutations = index.mutationsSinceSerializeValue();

      LogManager.instance().log(index, Level.INFO,
          "Starting async graph rebuild (accumulated %d mutations, threshold: %d, index: %s)",
          mutations, index.rebuildPolicy().getEffectiveMutationsBeforeRebuild(), index.getName());

      asyncRebuildThread = new Thread(() -> {
        final boolean acquired;
        try {
          // Acquire a rebuild permit to limit concurrent rebuilds across all indexes (issue #3868).
          // This prevents multiple large graph rebuilds from running simultaneously and exhausting
          // heap memory. Bounded rather than a plain acquire(): REBUILD_SEMAPHORE is JVM-wide with a
          // default of a single permit, so one rebuild that never returns it (its ForkJoinPool workers
          // not responding to shutdownNow()'s interrupt inside a tight JVector compute loop - see
          // releaseBackgroundResources()) would otherwise starve every OTHER vector index's rebuild,
          // process-wide, until restart - not just this index's.
          acquired = LSMVectorIndex.REBUILD_SEMAPHORE.tryAcquire(
              GlobalConfiguration.VECTOR_INDEX_REBUILD_PERMIT_TIMEOUT_MS.getValueAsLong(), TimeUnit.MILLISECONDS);
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
          asyncRebuildInProgress = false;
          asyncRebuildThread = null;
          return;
        }
        if (!acquired) {
          // Give up this cycle rather than wait longer: the next mutation-threshold or inactivity trigger
          // (rebuildGraphBeforeSearch()) retries, so nothing is permanently lost, only delayed.
          LogManager.instance().log(index, Level.WARNING,
              "Timed out after %dms waiting for a vector index rebuild permit for index %s; skipping this rebuild "
                  + "cycle. Another vector index has been holding the sole JVM-wide REBUILD_SEMAPHORE permit for at "
                  + "least that long - if this recurs, that other index's rebuild is likely stuck",
              GlobalConfiguration.VECTOR_INDEX_REBUILD_PERMIT_TIMEOUT_MS.getValueAsLong(), index.getName());
          asyncRebuildInProgress = false;
          asyncRebuildThread = null;
          return;
        }
        boolean completed = false;
        try {
          LogManager.instance().log(index, Level.INFO,
              "Acquired rebuild permit for index: %s (available permits: %d)",
              index.getName(), LSMVectorIndex.REBUILD_SEMAPHORE.availablePermits());
          // Measured here, holding the permit, rather than at scheduling time: this is the moment the memory is
          // actually about to be claimed, and any other index's rebuild has by now released whatever it held.
          if (!index.rebuildPolicy().admitOnlineRebuild())
            return;
          index.buildOrReuseGraphForAsyncRebuild();
          completed = true;
          LogManager.instance().log(index, Level.INFO,
              "Async graph rebuild completed for index: %s", index.getName());
        } catch (final Throwable e) {
          // Throwable, not just Exception|AssertionError: an OutOfMemoryError from a rebuild that no longer fits
          // (issue #6503) is an Error too, and an escaping one would kill this daemon thread past the point where
          // the in-progress flag is cleared, the same way an escaping AssertionError would.
          //
          // Checked by exception type first, not just isInterrupted(): releaseBackgroundResources() cancels
          // the build's ForkJoinTask directly (issue #5872), which unblocks this thread's join() with a
          // CancellationException without necessarily having interrupted it yet - its own rebuildThread.interrupt()
          // call is a separate, later step in that method, so isInterrupted() alone can race false here.
          if (e instanceof CancellationException || Thread.currentThread().isInterrupted()) {
            LogManager.instance().log(index, Level.INFO,
                "Async graph rebuild cancelled for index: %s", index.getName());
          } else {
            LogManager.instance().log(index, Level.SEVERE,
                "Error during async graph rebuild for index %s: %s", index.getName(), e.getMessage());
          }
        } finally {
          LSMVectorIndex.REBUILD_SEMAPHORE.release();
          asyncRebuildInProgress = false;
          asyncRebuildThread = null;
        }

        // A rebuild only absorbs the vectors that were already persisted when it started; anything ingested
        // while it ran stays in the RAM-resident delta buffer. Waiting for the next search to notice leaves the
        // graph frozen under sustained ingestion - every new vector then piles up in the delta buffer and every
        // query degrades into a full brute-force scan over it (issue #5391). Chain straight into another rebuild
        // instead. Only a rebuild that ran to completion chains, so a failing one cannot spin, and each chained
        // rebuild subtracts the mutations it snapshotted, so the counter cannot be re-served indefinitely without
        // new writes actually arriving.
        //
        // Deliberately NOT also chained on deltaScanOverBudget() (issue #6797): the build that just completed reset
        // the scan-work counter its amortization half reads, so the condition could only be true here in the race
        // window between that reset and this line - and it SHOULD be false, because a rebuild whose residue nobody
        // has queried yet has not been paid for. The next search picks it up once it has been.
        if (completed && !Thread.currentThread().isInterrupted() && index.isValid()
            && index.mutationsSinceSerializeValue() >= index.rebuildPolicy().getEffectiveMutationsBeforeRebuild())
          startAsyncGraphRebuild();
      }, "VectorIndex-AsyncRebuild-" + index.getName());
      asyncRebuildThread.setDaemon(true);
      asyncRebuildThread.start();
    }
  }

  /**
   * Performs the from-scratch build a search took ownership of, and hands the ownership back however it ends - the
   * only caller of {@link LSMVectorIndex#endSearchRebuildOwnership(boolean)} for a search-decided build.
   * <p>
   * <b>A build too small to matter runs inline</b> on the search thread, taking no permit (see
   * {@link #buildGraphFromScratchUnderRebuildPermit}): it costs milliseconds, and moving it would cost a thread.
   * <p>
   * <b>Any other build is handed to a thread of its own, and the search waits for it under its guard</b> (issue #9896).
   * The build has to outlive the search that decided on it. It is not that search's work: every search of the index
   * needs it, and the other ones are already waiting for it. And a build abandoned because its search was cancelled
   * would be decided again by the next search, which can be cancelled in its turn - an index whose build takes longer
   * than the command timeout would then never get a graph, each query paying for a slice of the build and throwing it
   * away. The search can only leave while the build runs on if it is not the thread running it, so a cancelled or
   * expired search stops waiting at once - for the permit (ten minutes by default) as much as for the build - while
   * the build completes for everyone else.
   * <p>
   * The search that is not cancelled gets exactly what it got when it built inline: the build's failure is rethrown to
   * it, and a build it no longer needed (the async rebuild published a graph first) is skipped by the same recheck.
   * <p>
   * <b>A thread of its own, not a pool</b> - the same choice {@link #startAsyncGraphRebuild()} makes. At most one is alive
   * per index, since only the search that set {@link LSMVectorIndex#searchRebuildPending} starts one, and what makes a build heavy -
   * its heap - is bounded JVM-wide by the rebuild permit it queues for. A bounded pool would queue a build behind other
   * indexes' builds that are themselves only waiting for the permit, and its caller-runs fallback would put the build
   * back on the search thread, which is what this method exists to avoid. The thread carries no database context or
   * transaction of the search, and needs none: the build reads committed pages and records exactly as the async rebuild
   * does, so a search inside a transaction gets the graph of the committed index, which is the one the index serves.
   *
   * @param stillNeeded                  the search's own reason to build, see
   *                                     {@link #buildGraphFromScratchUnderRebuildPermit}
   * @param alsoClearPersistedGraphLatch see {@link LSMVectorIndex#endSearchRebuildOwnership(boolean)}
   */
  void buildGraphForSearch(final BooleanSupplier stillNeeded, final boolean alsoClearPersistedGraphLatch,
      final WorkGuard guard) {
    boolean handedOff = false;
    try {
      final int scope = index.rebuildPolicy().rebuildScopeSize();
      if (scope < LSMVectorIndex.ASYNC_REBUILD_MIN_GRAPH_SIZE && LSMVectorIndex.chargeSmallRebuildBudget(scope)) {
        try {
          // Asked here too, not only after a permit wait. The caller decided under graphBuildLock and released it
          // before calling, and the async rebuild the inactivity timer dispatches for an index this session has never
          // loaded (issue #6798) can publish a graph inside that window - so the reason to build can be gone even
          // though this thread never waited for anything. One volatile read against a redundant build of the whole
          // corpus.
          if (stillNeeded.getAsBoolean())
            index.buildGraphFromScratch();
        } finally {
          LSMVectorIndex.releaseSmallRebuildBudget(scope);
        }
        return;
      }
      if (scope < LSMVectorIndex.ASYNC_REBUILD_MIN_GRAPH_SIZE)
        // Small, but the budget for small builds is already spent: N of them at once ARE the large build the permit
        // exists for (issue #7930), so this one takes the slow path with the rest. Counted separately from
        // searchRebuildsQueuedForPermit, which it is about to bump as well, because the cause is different and so is
        // the remedy: that one says some OTHER index is holding the permit, this one says this database has more
        // small indexes resolving their graphs at once than the budget covers.
        index.metrics().incrementSmallRebuildsOverBudget();

      final CountDownLatch built = new CountDownLatch(1);
      final AtomicReference<Throwable> failure = new AtomicReference<>();
      final Thread builder = new Thread(() -> {
        try {
          buildGraphFromScratchUnderRebuildPermit(scope, stillNeeded);
        } catch (final Throwable t) {
          failure.set(t);
          // The search that started it may have stopped waiting: this is the one place sure to report it. Except for a
          // refusal by the heap gate (issue #11497), which reported itself, once per streak, with everything this line
          // would repeat: logged here as well it would be a WARNING per refused query on a server already short of heap
          if (!(t instanceof VectorGraphBuildRefusedException))
            LogManager.instance().log(index, Level.WARNING, "Graph build of vector index %s, started by a search, failed: %s",
                index.getName(), t.toString());
        } finally {
          try {
            // A refusal by the heap gate leaves persistedGraphUnresolved SET (issue #11497): the gate refused before the
            // build cleared it, so nothing about the on-disk graph was settled, and the question is still open for the next
            // search. Cleared, it would close the door on ensureGraphAvailable() for a session that wrote before it searched
            // (graphState already MUTABLE): the PQ path, which reaches the build through ensureGraphAvailable() alone, would
            // then answer from the delta buffer only - the incomplete result the refusal exists to avoid
            index.endSearchRebuildOwnership(alsoClearPersistedGraphLatch && !(failure.get() instanceof VectorGraphBuildRefusedException));
          } finally {
            if (searchBuildThread == Thread.currentThread())
              searchBuildThread = null;
            built.countDown();
          }
        }
      }, "VectorIndex-SearchBuild-" + index.getName());
      builder.setDaemon(true);
      searchBuildThread = builder;
      try {
        builder.start();
      } catch (final Throwable e) {
        // No thread to hand the build to (an OutOfMemoryError "unable to create native thread"): the ownership is
        // handed back below, and the next search decides again
        searchBuildThread = null;
        throw e;
      }
      handedOff = true;

      awaitSearchBuild(built, guard);
      final Throwable t = failure.get();
      if (t != null) {
        // Rethrown as it is, so a caller still sees the type the build failed with (an OutOfMemoryError stays one), with
        // this thread's frames attached: the trace itself is the builder thread's
        t.addSuppressed(new IndexException("Rethrown to the search waiting for the graph of vector index '" + index.getName() + "'"));
        if (t instanceof RuntimeException e)
          throw e;
        if (t instanceof Error e)
          throw e;
        throw new IndexException("Error building the graph of vector index '" + index.getName() + "'", t);
      }
    } catch (final CancellationException e) {
      // A drop or a close cancels the build through releaseBackgroundResources(), which sets valid = false first (see the
      // catch in buildGraphFromScratchExclusively()): on an invalid index, the index went away under the search. Answered
      // as a search arriving just after the drop is, by the missing index, not as an internal error (issue #11849). Any
      // other cancellation (an interrupted read on an index that is still valid) keeps its type
      if (!index.isValid())
        throw new CommandSQLParsingException(
            "Vector index '" + index.getName() + "' was dropped or closed while the search was building its graph", e);
      throw e;
    } finally {
      if (!handedOff)
        index.endSearchRebuildOwnership(alsoClearPersistedGraphLatch);
    }
  }

  /**
   * Waits for the build {@link #buildGraphForSearch} handed off, in slices that check {@code guard}. Leaving early leaves
   * the build running: that is the point of having handed it off.
   */
  private void awaitSearchBuild(final CountDownLatch built, final WorkGuard guard) {
    try {
      while (!built.await(LSMVectorIndex.guardedWaitSliceNanos(guard), TimeUnit.NANOSECONDS)) {
        // the next slice checks the guard again
      }
    } catch (final QueryTerminatedException | TimeoutException | CommandExecutionException e) {
      LogManager.instance().log(index, Level.FINE,
          "A search on vector index %s stopped waiting for the graph build it started (%s); the build goes on in the background",
          index.getName(), e.getMessage());
      throw e;
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IndexException("Interrupted while waiting for the graph of vector index '" + index.getName() + "' to be built", e);
    }
  }

  /**
   * Runs a from-scratch graph build reached from a SEARCH thread under the same JVM-wide concurrency bound an
   * async rebuild takes, instead of straight past it (issue #7814).
   * <p>
   * {@code VECTOR_INDEX_MAX_CONCURRENT_REBUILDS} exists because concurrent graph builds are what exhaust the heap
   * (issue #3868), but until this method the only builds that honoured it were the ones with a background thread
   * to honour it on: {@link #startAsyncGraphRebuild()} and the inactivity timer's small-graph arm. The build a
   * search falls through to when there is no usable graph on disk took no permit at all - and that is the build
   * that fires for EVERY index of a database at once, on the first query to reach each of them after a reopen.
   * Eight large indexes rebuilding concurrently on eight request threads is the reported failure: the heap pinned
   * at its ceiling, {@link OutOfMemoryError} surfacing in unrelated handlers, and the node restarted under it.
   * <p>
   * <b>It waits for a permit, and is refused only by the heap.</b> {@link VectorRebuildPolicy#admitOnlineRebuild()}'s deferral is not
   * extended here: a search with no graph does not fail loudly, it answers from the delta buffer alone (see
   * {@code findNeighborsFromVector}'s {@code graphIndex == null} branch), which for a persisted corpus is an
   * incomplete result returned as a complete one, so this build is never quietly skipped. Serializing costs latency
   * and returns the right answer. What the heap gate does instead is {@link VectorRebuildPolicy#fitSearchBuildToHeap(int)}: reclaim page
   * cache, then run with a smaller build cache, and only when the graph itself cannot fit, FAIL the search with a
   * retryable {@link VectorGraphBuildRefusedException} rather than build on a heap that full (issue #11497) - the
   * build it used to run "anyway" there is what ended in an {@link OutOfMemoryError} that stopped the server.
   * <p>
   * <b>A build too small to matter takes no permit</b>, and does not pay {@link VectorRebuildPolicy#fitSearchBuildToHeap(int)} either:
   * {@link #buildGraphForSearch} runs it inline and never reaches here. Below {@link LSMVectorIndex#ASYNC_REBUILD_MIN_GRAPH_SIZE} -
   * the same threshold this class already uses to separate a build cheap enough to run inline from one worth a
   * background thread - queueing would trade milliseconds of work for however long the permit holder's rebuild takes,
   * which is the wrong trade for an index that cannot threaten the heap in the first place.
   * <p>
   * <b>But the exemption is bounded in aggregate</b> (issue #7930). "Too small to matter" is a per-build test and
   * says nothing about how many such builds run at once, which is what a database of hundreds of small vector
   * indexes reopening together produces - one per index, on one request thread each. Each exempt build therefore
   * charges its scope against {@link LSMVectorIndex#SMALL_REBUILD_BUDGET_VECTORS} for its duration, and one that no longer fits
   * comes here: N small builds together are the large build the permit exists for, and at that point the queueing
   * this exemption avoids is the right trade after all. Charging the scope rather than counting builds keeps a
   * thousand one-vector indexes free while two near-threshold ones already count.
   * <p>
   * Runs on the thread {@link #buildGraphForSearch} handed the build to, never on the search's own (issue #9896).
   * <p>
   * <b>On timeout it proceeds rather than fails.</b> The bound is
   * {@code VECTOR_INDEX_REBUILD_PERMIT_TIMEOUT_MS}, ten minutes by default, and it exists for a permit holder
   * that is stuck rather than slow - the async path documents the same case. Proceeding without the permit is
   * exactly the pre-issue-#7814 behaviour, so the degraded case is never worse than what it replaces, and it is
   * counted ({@code searchRebuildsWithoutPermit}) and logged at WARNING so it can be told apart from the
   * ordinary case, which is the whole point of bounding it.
   *
   * @param scope       the vectors the build walks, as {@link VectorRebuildPolicy#rebuildScopeSize()} measured it when it was decided
   * @param stillNeeded the caller's own reason to build, re-asked once the permit is in hand. What the permit was
   *                    being held BY may well have been this index's own async rebuild - the inactivity timer
   *                    dispatches one for an index this session has never loaded (issue #6798) - and rebuilding
   *                    what it just published would pay for the same corpus twice.
   */
  private void buildGraphFromScratchUnderRebuildPermit(final int scope, final BooleanSupplier stillNeeded) {
    boolean acquired = LSMVectorIndex.REBUILD_SEMAPHORE.tryAcquire();
    // The wait this thread gave up on, or 0 if it never had to give up. Read past the recheck below, where
    // whether an unpermitted build actually happens is finally known.
    long timedOutMs = 0L;
    try {
      if (!acquired) {
        final long timeoutMs = GlobalConfiguration.VECTOR_INDEX_REBUILD_PERMIT_TIMEOUT_MS.getValueAsLong();
        index.metrics().incrementSearchRebuildsQueuedForPermit();
        LogManager.instance().log(index, Level.INFO,
            """
                Query on vector index %s needs a graph built over %d vectors and is waiting up to %d ms for one of \
                the %d JVM-wide rebuild permits that %s allows, so this build does not run alongside every other \
                index's rebuild""",
            index.getName(), scope, timeoutMs, LSMVectorIndex.MAX_CONCURRENT_REBUILDS,
            GlobalConfiguration.VECTOR_INDEX_MAX_CONCURRENT_REBUILDS.getKey());
        try {
          acquired = LSMVectorIndex.REBUILD_SEMAPHORE.tryAcquire(timeoutMs, TimeUnit.MILLISECONDS);
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new IndexException(
              "Interrupted while waiting for a rebuild permit for vector index '" + index.getName() + "'", e);
        }
        if (!acquired)
          timedOutMs = timeoutMs; // gave up; whether that means an unpermitted build is settled past the recheck
      }

      if (!stillNeeded.getAsBoolean())
        return; // Someone built it while this thread queued - most likely whoever was holding the permit.

      // Counted and warned HERE, past the recheck, rather than where the wait gave up. The two are not the same
      // moment: the likeliest holder of the permit this thread waited out is this index's own async rebuild, and
      // that rebuild publishing a graph just as the wait expires is precisely the case the recheck above catches.
      // Counting at the timeout would report an unpermitted build that never ran - and this counter is the signal
      // an operator is meant to read as "some other index has held a permit for at least the timeout", which
      // would send them chasing contention that did not happen.
      if (timedOutMs > 0) {
        index.metrics().incrementSearchRebuildsWithoutPermit();
        LogManager.instance().log(index, Level.WARNING,
            """
                Timed out after %d ms waiting for a rebuild permit for vector index %s, and a query cannot be \
                answered without the graph, so the build of %d vectors proceeds WITHOUT one. Another vector \
                index has held a permit for at least that long - if this recurs, that index's rebuild is likely \
                stuck, and until it is not, concurrent rebuilds are unbounded again (issue #7814)""",
            timedOutMs, index.getName(), scope);
      }

      // Measured here, holding the permit, for the reason the async path measures there: this is the moment the memory
      // is about to be claimed, and the build this thread may have queued behind has released what it held by now.
      // Throws when even the smallest build does not fit (issue #11497), with nothing built and the permit returned.
      index.buildGraphFromScratchWithRetry(null, false, false, index.rebuildPolicy().fitSearchBuildToHeap(scope));
    } finally {
      if (acquired)
        LSMVectorIndex.REBUILD_SEMAPHORE.release();
    }
  }

  void suspendBackgroundMaintenance() {
    backgroundMaintenanceSuspensions.incrementAndGet();
  }

  void resumeBackgroundMaintenance() {
    final int before = backgroundMaintenanceSuspensions.getAndUpdate(current -> current > 0 ? current - 1 : 0);

    // Only the call that lifts the LAST suspension arms anything. The two other cases return without touching the
    // timer, and the first of them is why this reads the count BEFORE the decrement rather than after (PR #7360
    // review): an unpaired resume must be a true no-op, and arming here would reset lastMutationNanos and so push
    // the inactivity deadline out by a whole window - a side effect the javadoc promises this does not have.
    if (before != 1)
      return;

    // The window starts now: what the load left behind is exactly what a rebuild should cover, and the timer is
    // measuring quiet from the last write, which may be some way back.
    if (index.mutationsSinceSerializeValue() > 0)
      scheduleInactivityRebuild();
  }

  /** The async rebuild step of {@link LSMVectorIndex#releaseBackgroundResources()}: ends the thread and clears its flags. */
  void stopAsyncRebuildThread() {
    // Cancel any in-progress async graph rebuild
    final Thread rebuildThread = asyncRebuildThread;
    if (rebuildThread != null && rebuildThread.isAlive()) {
      rebuildThread.interrupt();
      try {
        rebuildThread.join(5000); // Wait up to 5 seconds for clean shutdown
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
      if (rebuildThread.isAlive())
        // The pool shutdownNow() above and this interrupt() are best-effort: if JVector's build code was in a
        // stretch that does not check interruption, the thread outlives this close() call. It still holds its
        // REBUILD_SEMAPHORE permit - only released in startAsyncGraphRebuild()'s own finally block once
        // buildGraphFromScratch() actually returns - so surface that here rather than let it show up minutes
        // later as an unrelated rebuild-permit timeout on a completely different index.
        LogManager.instance().log(index, Level.WARNING,
            "Async graph rebuild thread for index %s did not terminate within 5s of close(); it may keep "
                + "running in the background and hold the JVM-wide REBUILD_SEMAPHORE permit until it finishes",
            index.getName());
      asyncRebuildThread = null;
      asyncRebuildInProgress = false;
    }
  }

  /** The search build step of {@link LSMVectorIndex#releaseBackgroundResources()}, which runs right after {@link #stopAsyncRebuildThread()}. */
  void stopSearchBuildThread() {
    // The same for a build a search handed off (issue #9896): it may be queued for a rebuild permit, which an interrupt
    // ends, or building on the pool shut down above. Ending it hands the ownership back and fails the search still
    // waiting for it, if any, with the build's own error.
    final Thread searchBuilder = searchBuildThread;
    if (searchBuilder != null && searchBuilder.isAlive()) {
      searchBuilder.interrupt();
      try {
        searchBuilder.join(5000);
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
      if (searchBuilder.isAlive())
        LogManager.instance().log(index, Level.WARNING,
            "Graph build thread started by a search on index %s did not terminate within 5s of close(); it may keep "
                + "running in the background and hold a JVM-wide rebuild permit until it finishes", index.getName());
    }
  }

  /** The keys of {@link LSMVectorIndex#getStats()} the scheduling writes. */
  void populateSchedulerStats(final Map<String, Long> stats) {
    stats.put("asyncRebuildInProgress", asyncRebuildInProgress ? 1L : 0L);
    stats.put("backgroundMaintenanceSuspensions", (long) backgroundMaintenanceSuspensions.get());
  }

  /** Test-only: an async rebuild thread that is running, as {@link #startAsyncGraphRebuild()} leaves it. */
  void installAsyncRebuildThreadForTest(final Thread thread) {
    asyncRebuildThread = thread;
    asyncRebuildInProgress = true;
  }

  /**
   * Records a mutation against the inactivity rebuild window (issue #3737), arming the timer if it is not already.
   * Called after each mutation.
   * <p>
   * The window is measured from {@link #lastMutationNanos} rather than by rescheduling the task, so this costs one
   * volatile store on the write path and touches the timer only when nothing is armed - see that field for why the
   * difference matters at ingest scale (issue #7357). The gate that decides whether a rebuild is worth running at
   * all has moved to the moment the task fires for the same reason: asked here it ran once per written record,
   * asked there it runs once per quiet period, and the answer that counts is the one at fire time anyway.
   * <p>
   * When the task fires it triggers a rebuild for any pending mutation count on a small graph, or once pending
   * mutations reach {@link VectorRebuildPolicy#inactivityRebuildIsWorthIt() a threshold-derived floor} on a large one (issue #6496) -
   * see that method for why the two cases are treated differently.
   */
  void scheduleInactivityRebuild() {
    if (index.isDatabaseReadOnly())
      return;
    lastMutationNanos = System.nanoTime();
    if (inactivityRebuildTask == null)
      armInactivityRebuild(index.rebuildPolicy().getInactivityRebuildTimeoutMs());
  }

  /**
   * Arms the inactivity rebuild task to fire in {@code delayMs}, unless one is already armed.
   *
   * @param delayMs delay in milliseconds; a non-positive value means the feature is disabled and arms nothing
   */
  private void armInactivityRebuild(final long delayMs) {
    synchronized (index) {
      if (inactivityRebuildTask != null)
        return; // Already armed: it re-arms itself for the remainder if it fires early

      if (!index.isValid())
        return; // Index closed or dropped - no point scheduling

      if (index.isSuperseded())
        return; // Retired by a schema reload: a write landing here after the swap must not arm it again (issue #8310)

      if (delayMs <= 0)
        return; // Disabled

      final InactivityTask task = new InactivityTask();
      task.future = VectorInactivityScheduler.schedule(task, delayMs);
      inactivityRebuildTask = task;
    }
  }

  /**
   * One wait for the inactivity window, on the shared scheduler. An object of its own, and not only the future the scheduler returns,
   * because the task has to recognise itself when it stands down.
   */
  private final class InactivityTask implements Runnable {
    /** Assigned and read inside the instance monitor. */
    private ScheduledFuture<?> future;

    @Override
    public void run() {
      try {
        runInactivityRebuild(this);
      } catch (final Throwable e) {
        logInactivityRebuildError(e);
      }
    }
  }

  private void logInactivityRebuildError(final Throwable e) {
    LogManager.instance().log(index, Level.WARNING,
        "Error during inactivity rebuild for index %s: %s", index.getName(), e.getMessage());
  }

  /**
   * Clears {@code task} as the armed one, so the index is free to arm another. A no-op when a later task has
   * already replaced it, which is what makes a task cancelled by {@link #cancelInactivityRebuildTimer()} and
   * running anyway unable to disarm its successor.
   *
   * @param task the task that is standing down
   */
  private void disarmInactivityRebuild(final InactivityTask task) {
    synchronized (index) {
      if (inactivityRebuildTask == task)
        inactivityRebuildTask = null;
    }
  }

  /**
   * The inactivity rebuild task's body, running on a thread of the scheduler shared with every other index: it decides, and builds nothing.
   *
   * @param self the task that fired, so it can stand down before deciding whether to arm a successor
   */
  private void runInactivityRebuild(final InactivityTask self) {
    final int timeoutMs = index.rebuildPolicy().getInactivityRebuildTimeoutMs();

    // Spent from here on, whatever this call decides: every arm below goes through armInactivityRebuild(), which
    // declines while a task is still armed.
    disarmInactivityRebuild(self);

    if (timeoutMs <= 0)
      return; // Disabled since this task was armed

    if (index.isSuperseded())
      return; // Retired by a schema reload while this task was already running: cancel() cannot stop it (issue #8310)

    // The deadline is read here, not enforced by the scheduling: a write that landed after this task was armed
    // moved it, and the remaining wait is what is left of the window from that write (issue #7357).
    final long quietMs = (System.nanoTime() - lastMutationNanos) / 1_000_000L;
    if (quietMs < timeoutMs) {
      armInactivityRebuild(timeoutMs - quietMs);
      return;
    }

    // A bulk load is open on this index, so the quiet window means nothing: a loader pauses for a compaction, a
    // page-flush burst or a long GC, and reading that as "the load is over" is what made an inactivity rebuild
    // start over a partial corpus and then be superseded by the next one, over and over, for a load that never
    // completed (issue #7357). Keep waiting instead; resumeBackgroundMaintenance() arms this again at the end.
    if (backgroundMaintenanceSuspensions.get() > 0) {
      armInactivityRebuild(timeoutMs);
      return;
    }

    // The build this index started at an earlier window is still running, so what is pending now is for the next one
    if (leaveToRunningInactivityBuild(timeoutMs))
      return;

    // Only rebuild if there are enough pending mutations to justify a full O(N) rebuild (issue #6496). Staying
    // disarmed on a "no" is deliberate: nothing about the answer changes until the next mutation, and that
    // mutation arms this again.
    if (!index.rebuildPolicy().inactivityRebuildIsWorthIt())
      return;

    LogManager.instance().log(index, Level.INFO,
        "Inactivity timeout expired (%d ms), triggering graph rebuild for %d pending mutations (index: %s)",
        timeoutMs, index.mutationsSinceSerializeValue(), index.getName());

    // Asked again rather than reusing what inactivityRebuildIsWorthIt() just computed: the two questions
    // are "is a rebuild worth it" and "which arm", and answering the second from a value read before the
    // first would pin the arm to a graph size that a concurrent rebuild may already have moved on from.
    // O(1) either way - see inactivityRebuildScopeSize() on why it does not walk anything.
    if (index.rebuildPolicy().inactivityRebuildScopeSize() >= LSMVectorIndex.ASYNC_REBUILD_MIN_GRAPH_SIZE) {
      // Large graph: async rebuild (semaphore acquired inside the async thread).
      // Asked through inactivityRebuildScopeSize() so a large graph this session has never loaded takes
      // this arm rather than the small one below (issue #6798), which does not ask admitOnlineRebuild()
      // whether the build fits the heap.
      startAsyncGraphRebuild();
    } else if (!startInactivityBuild()) {
      // If another rebuild holds the permit, re-arm the timer so this index retries at the next interval rather
      // than staying stuck with pending mutations.
      LogManager.instance().log(index, Level.FINE,
          "Skipping inactivity rebuild for index %s: another rebuild is already in progress, will retry in %d ms",
          index.getName(), timeoutMs);
      armInactivityRebuild(timeoutMs);
    }
  }

  /**
   * Leaves a window that ended during the build of this index to that build, which looks at what is pending as soon as it ends. One step
   * with {@link #endInactivityBuild()}: a build that ended between the check and the mark would miss the mark, and what is pending would
   * wait for another window.
   *
   * @return false when no build is running, so the caller decides by itself
   */
  private boolean leaveToRunningInactivityBuild(final int timeoutMs) {
    synchronized (index) {
      if (!inactivityBuildRunning.get())
        return false;
      inactivityWindowEndedDuringBuild = true;
      armInactivityRebuild(timeoutMs);
      return true;
    }
  }

  /** The other half of {@link #leaveToRunningInactivityBuild}. */
  private void endInactivityBuild() {
    synchronized (index) {
      inactivityBuildRunning.set(false);
      if (inactivityWindowEndedDuringBuild) {
        inactivityWindowEndedDuringBuild = false;
        cancelInactivityRebuildTimer();
        armInactivityRebuild(1);
      }
    }
  }

  /**
   * Starts the build of a small graph on a thread of its own, if a rebuild permit is free: never waits for one, because the caller is a
   * thread of the shared scheduler. The permit is taken before the thread is started, so there are never more of these threads than
   * permits, however many indexes go quiet at once.
   *
   * @return false when nothing was started: no permit is free, the previous build of this index is still running, or the JVM has no
   * thread to give
   */
  private boolean startInactivityBuild() {
    // A second build of the same index would only queue behind the first on graphBuildLock, holding a permit meanwhile
    if (!inactivityBuildRunning.compareAndSet(false, true))
      return false;

    boolean acquired = false;
    boolean started = false;
    try {
      acquired = LSMVectorIndex.REBUILD_SEMAPHORE.tryAcquire();
      if (acquired) {
        final Thread builder = new Thread(this::runInactivityBuild, "VectorIndex-InactivityRebuild-" + index.getName());
        builder.setDaemon(true);
        builder.start();
        started = true;
      }
    } catch (final Throwable e) {
      logInactivityRebuildError(e);
    } finally {
      // Also when the thread could not be started: a permit that is not given back stops every rebuild of the JVM
      if (!started) {
        inactivityBuildRunning.set(false);
        if (acquired)
          LSMVectorIndex.REBUILD_SEMAPHORE.release();
      }
    }
    return started;
  }

  /** The body of the thread {@link #startInactivityBuild()} starts, which holds the permit and gives it back here. */
  private void runInactivityBuild() {
    try {
      final Runnable beforeBuild = beforeInactivityBuildForTest;
      if (beforeBuild != null)
        beforeBuild.run();

      // Asked again right before the build, not only when the task fired: a retirement landing in between would
      // otherwise still pay for one full build on the retired instance (issue #8310). What is left after this
      // read is the same case as a build already running when the retirement arrives - bounded and finished. The
      // same for a close or a drop, whose files are about to go away.
      if (!index.isSuperseded() && index.isValid())
        index.buildGraphFromScratch();
    } catch (final Throwable e) {
      // Throwable, not just Exception|AssertionError: an OutOfMemoryError from a rebuild that no longer fits (issue #6503)
      // is an Error too, and JVector validates with `assert`, so a build over an index whose vectors can no longer be
      // read (a closing database, say) throws an AssertionError
      logInactivityRebuildError(e);
    } finally {
      // The permit first: the check that the end of the build may ask for needs one
      LSMVectorIndex.REBUILD_SEMAPHORE.release();
      endInactivityBuild();
    }
  }

  /** Test-only: whether a window ended during the build that is running. */
  boolean inactivityWindowEndedDuringBuildForTest() {
    return inactivityWindowEndedDuringBuild;
  }

  /** Test-only: the task that is armed, to tell it from the one that replaces it. */
  Object armedInactivityTaskForTest() {
    return inactivityRebuildTask;
  }

  void setBeforeInactivityBuildForTest(final Runnable hook) {
    beforeInactivityBuildForTest = hook;
  }

  /** Whether an inactivity rebuild is waiting for its window. */
  boolean isInactivityRebuildArmed() {
    return inactivityRebuildTask != null;
  }

  /**
   * Cancel the inactivity rebuild timer if one is scheduled.
   */
  void cancelInactivityRebuildTimer() {
    synchronized (index) {
      final InactivityTask task = inactivityRebuildTask;
      if (task != null) {
        // Not interrupted: a task already running stands down by itself, on the checks it makes
        task.future.cancel(false);
        inactivityRebuildTask = null;
      }
    }
  }
}
