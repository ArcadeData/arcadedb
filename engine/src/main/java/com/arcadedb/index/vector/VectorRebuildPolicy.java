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

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.engine.PageManager;
import com.arcadedb.exception.VectorGraphBuildRefusedException;
import com.arcadedb.index.vector.LSMVectorIndex.GraphState;
import com.arcadedb.log.LogManager;
import io.github.jbellis.jvector.graph.ImmutableGraphIndex;
import io.github.jbellis.jvector.graph.OnHeapGraphIndex;
import io.github.jbellis.jvector.graph.disk.OnDiskGraphIndex;

import java.util.Locale;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Level;

/**
 * The rebuild policy of one {@link LSMVectorIndex}: when its graph is due for a rebuild (the mutation thresholds, scaled with the
 * graph), when the brute-force scan of the delta buffer has outgrown the graph walk and paid for a rebuild (the delta-scan budget
 * and its amortization), and whether a build fits the heap (the admission of a search-decided build and of an online rebuild,
 * with the demotion of the resident graph to its persisted twin as the fallback).
 * <p>
 * Owned by its index and created with it. It decides; it does not act on the graph. It reaches the index only through the
 * index's methods, never its fields, takes no lock and starts no thread: the callers hold what they hold today, and the
 * write-locked drop of a demotion is the index's {@link LSMVectorIndex#demoteResidentGraph}. Its log lines are logged under the
 * index, so they keep the index's logger.
 * <p>
 * Moved out of {@link LSMVectorIndex} unchanged (issue #15592).
 */
final class VectorRebuildPolicy {
  private final LSMVectorIndex index;

  // Whether a refusal of a search-decided build has been logged since a build last got through the heap gate: one
  // WARNING per streak (issue #11497), since every query that reaches the missing graph is refused the same way while the
  // heap stays that full, and the second line of a streak tells the operator nothing the first did not.
  private volatile boolean searchBuildRefusalLogged = false;

  // Heap figures pinned by a test in place of the live readings the search-build heap gate takes, -1 when not pinned
  private volatile long    pinnedAvailableHeapForTest   = -1L;
  private volatile long    pinnedReclaimableCacheForTest = -1L;

  // When the last online rebuild was declined for lack of heap (issue #6503). A deferral does not consume the
  // mutations that triggered it - only a successful build does - so without this the trigger is still true the
  // instant the deferred cycle ends, and rebuildGraphBeforeSearch() runs on EVERY query: one rebuild thread, one
  // JVM-wide permit acquire and one WARNING per search, precisely when the JVM is already short of memory.
  private volatile long    lastRebuildDeferralMs  = 0L;

  // Deferrals since a rebuild last got through: the WARNING is worth one line per streak, not one per attempt
  // (issue #7260), because the second line of a streak tells the operator nothing the first did not.
  private final AtomicInteger          rebuildDeferralStreak = new AtomicInteger();
  private volatile boolean            demotionFailureLogged;

  /**
   * Exponential moving average of the nodes a graph walk scores per query, from JVector's own
   * {@code visitedCount}. The denominator of {@link #deltaScanBudget()} (issue #6797); 0 until a search has
   * actually walked this index's graph. See {@link #recordGraphWalkCost(int)} for why it is measured rather than
   * derived, and why a plain volatile is enough.
   */
  private volatile int graphWalkVisited;

  /**
   * Similarity computations the brute-force delta scan has performed since the last graph build, summed across
   * every query. The amortization half of {@link #deltaScanOverBudget()} (issue #6797): a rebuild is only worth
   * triggering once the scans it would have removed have already cost more than the rebuild itself will, which
   * is what keeps the extra rebuild CPU this policy introduces bounded by the query CPU it saves.
   */
  private final AtomicLong deltaScanWorkSinceRebuild = new AtomicLong();

  VectorRebuildPolicy(final LSMVectorIndex index) {
    this.index = index;
  }

  /**
   * Whether {@link VectorRebuildScheduler#rebuildGraphBeforeSearch()}'s synchronous arm still has a reason to build, re-asked after a
   * wait. The build this thread queued behind publishes a graph and subtracts the mutations it absorbed, so the
   * reason to build is routinely gone by the time this thread is let through.
   */
  boolean smallGraphRebuildIsDue() {
    if (index.graphState() != GraphState.MUTABLE)
      return false;
    final int mutations = index.mutationsSinceSerializeValue();
    if (mutations <= 0)
      return false;
    final ImmutableGraphIndex graph = index.getGraphIndex();
    if (graph == null)
      return true; // nothing to search yet: the first build cannot wait for a threshold
    // A resident graph is rebuilt on the calling thread only once the mutation threshold is reached, like a large one is in the
    // background. Before that the vectors written since the graph was built are searched through the delta buffer, exactly,
    // so a rebuild per search after every write bought nothing but a build under graphBuildLock that every other search of this
    // bucket queued behind. The size is that of the graph of ONE bucket, so a type with many buckets has many such graphs.
    return graph.size() < LSMVectorIndex.ASYNC_REBUILD_MIN_GRAPH_SIZE && mutations >= getEffectiveMutationsBeforeRebuild();
  }

  /**
   * How many vectors a from-scratch build would walk right now: the live persisted set, or the delta buffer when that is larger
   * (the buffer holds vectors that are located already, so it is never added to the live set).
   * <p>
   * Deliberately not {@link #inactivityRebuildScopeSize()}, which answers 0 whenever nothing is persisted next to
   * the index so that a first build is never gated by the "is a rebuild worth it" policy. The question here is
   * the opposite one - how much heap is about to be claimed - and a reopened index with half a million vectors
   * and no graph file beside them is the most expensive build there is, not a free one.
   * <p>
   * {@code size()} rather than {@code getActiveCount()}, for the reason {@link #inactivityRebuildScopeSize()}
   * gives: on this backend a resident location IS a live vector, and {@code size()} is O(1) where the popcount
   * walks every allocated chunk.
   * <p>
   * Saturated to {@code Integer.MAX_VALUE} and floored at zero: a negative scope would read as "too small to bother
   * queueing", and the build that skipped the permit would be the largest one this index can produce - exactly the
   * case the permit exists for.
   */
  int rebuildScopeSize() {
    // The larger of the two, not their sum: every entry of the delta buffer names a vector that is located already (put() and
    // putBatchUnderLock() locate it before they queue it, under the write lock), so after an ingest with no graph the sum counted
    // each vector twice and the heap gate refused, or cut the cache of, a build that fits (issue #14514).
    // The buffer is read FIRST: what it held then is located by the time the located count is read, so a batch landing between
    // the two reads is counted. A delete in that window only lowers the count, as it lowers what the build walks.
    final long delta = Math.max(index.deltaBuffer().deltaSize(), 0);
    final long scope = Math.max(Math.max(index.vectorIndex().size(), 0), delta);
    return (int) Math.min(scope, Integer.MAX_VALUE);
  }

  /**
   * The heap gate of a from-scratch build a SEARCH decided on: fits the build to the heap that
   * {@code VECTOR_INDEX_REBUILD_MAX_HEAP_PERCENT} allows it, giving up evictable page cache and then build cache to get
   * there, and refuses it when even that is not enough (issue #11497).
   * <p>
   * The estimate is the OFFLINE one: the caller has no resident graph to keep alive while it builds - that is why it is
   * building - so charging the online path's extra term would ask for heap nobody is holding. In order:
   * <ol>
   *   <li><b>It fits as it is.</b> Built with the cache {@link LSMVectorIndex#computeGraphBuildCacheCapacity(int)} sizes.</li>
   *   <li><b>It fits once page cache is given up</b> (issue #7814). Exactly as much is reclaimed as closes the gap,
   *   before the build allocates: the pages are strongly referenced, so no collection would take them on its behalf.</li>
   *   <li><b>It fits with a smaller build cache.</b> The cache is the one term of the estimate the build can do without:
   *   a vector it does not hold is read back from the pages it is stored in, which costs time, while the graph being built
   *   has to be held whole. So the cache is cut down to what fits beside the graph - never below the
   *   {@link ArcadePageVectorValues#DEFAULT_CACHE_SIZE} floor {@link LSMVectorIndex#computeGraphBuildCacheCapacity(int)} itself applies,
   *   or the corpus if that is smaller - and the page cache gives up what that smaller build still needs. Counted
   *   ({@code searchRebuildsWithReducedCache}).</li>
   *   <li><b>Nothing fits: the search is refused</b> with a {@link VectorGraphBuildRefusedException}, and nothing is built
   *   or reclaimed. This used to log "It is built anyway" and build, and on a heap whose live set was at 95% of the
   *   ceiling that build ended in an {@link OutOfMemoryError}, thrown on whichever thread allocated next, that stopped every
   *   database of the server. The refusal costs this one query instead, with an error that says why and is retryable.
   *   Counted ({@code searchRebuildsRefusedForMemory}), and logged once per streak.</li>
   * </ol>
   * <b>Why a refusal and not the delta scan.</b> Issue #7814 decided this path must never decline, because the search
   * methods answer a missing graph from the delta buffer, which for a corpus already persisted is an incomplete result
   * returned as a complete one. That still holds, and it is why this throws rather than returning. What #7814 weighed the
   * refusal against was a slower answer; past the point where the gate says the build does not fit, the alternative is an
   * {@link OutOfMemoryError}, and a defined failure of one query is the better trade against that. The retry is the query
   * itself: no later trigger is needed, because the next search that reaches the missing graph asks the gate again.
   * <p>
   * Setting {@code VECTOR_INDEX_REBUILD_MAX_HEAP_PERCENT} to 0 disables the gate, as it does for the online path, and the
   * build then runs with its full cache whatever the heap reads.
   *
   * @param nodes how many vectors the build will walk, from {@link #rebuildScopeSize()}
   *
   * @return the most vectors the build cache may hold, for
   * {@link LSMVectorIndex#buildGraphFromScratchWithRetry(LSMVectorIndex.GraphBuildCallback, boolean, boolean, int)}, or 0 for no cap
   *
   * @throws VectorGraphBuildRefusedException when the build does not fit even with the smallest cache it may run with
   */
  int fitSearchBuildToHeap(final int nodes) {
    final long pinnedAvailable = pinnedAvailableHeapForTest;
    final long pinnedReclaimable = pinnedReclaimableCacheForTest;
    final PageManager pageManager = index.getDatabase().getPageManager();
    return fitSearchBuildToHeap(nodes, pinnedAvailable >= 0L ? pinnedAvailable : VectorHeapBudget.availableHeapBytes(),
        pinnedReclaimable >= 0L ? pinnedReclaimable : pageManager != null ? pageManager.getReadCacheRAM() : 0L);
  }

  /**
   * {@link #fitSearchBuildToHeap(int)} against supplied heap figures, so a test can drive the shapes of issue #11497 - a
   * build of 150,000 vectors at 768 dimensions against a few hundred MB of heap - without a heap that size. Nothing is
   * reclaimed from the page cache when {@code reclaimableCacheBytes} is 0.
   *
   * @param availableHeapReading  what {@link VectorHeapBudget#availableHeapBytes()} would have answered; the database's
   *                              search caches' plan is taken off it ({@link VectorSearchCaches#availableHeapNetOfSearchCaches(long)})
   * @param reclaimableCacheBytes what {@code PageManager.getReadCacheRAM()} would have answered
   */
  int fitSearchBuildToHeap(final int nodes, final long availableHeapReading, final long reclaimableCacheBytes) {
    // The search caches' plan is not heap the build may take (issue #12511), here as in computeGraphBuildCacheCapacity()
    final long availableHeap = index.searchCaches().availableHeapNetOfSearchCaches(availableHeapReading);
    final int percent = index.getDatabase().getConfiguration()
        .getValueAsInteger(GlobalConfiguration.VECTOR_INDEX_REBUILD_MAX_HEAP_PERCENT);
    // The nodes test is defence in depth rather than a live branch: the only caller reaches this after its own scope
    // check, so nothing under ASYNC_REBUILD_MIN_GRAPH_SIZE arrives here today. It stands because every term below is
    // derived from it, and a future caller passing 0 would otherwise be judged against an estimate of nothing.
    if (percent <= 0 || nodes <= 0)
      return admitSearchBuild(0); // gate disabled by configuration, or nothing to build: a build gets through all the same

    final int dimensions = index.getMetadata().dimensions;
    final int fullCache = index.computeGraphBuildCacheCapacity(nodes);
    final long fullEstimate = VectorHeapBudget.estimateRebuildHeapBytes(nodes, dimensions, fullCache, false);
    final long fullReclaimNeeded = VectorHeapBudget.reclaimNeededFor(fullEstimate, percent, availableHeap,
        reclaimableCacheBytes);
    if (fullReclaimNeeded == 0L)
      return admitSearchBuild(0); // it already fits

    // The smallest cache the build may run with: the floor computeGraphBuildCacheCapacity() applies whatever the heap
    // percent says, or the whole of what it asked for when that is less (a small corpus, an explicit cache size)
    final int floorCache = Math.min(fullCache, ArcadePageVectorValues.DEFAULT_CACHE_SIZE);
    final int cache = fullReclaimNeeded > 0L ? fullCache :
        (int) Math.min(fullCache, VectorHeapBudget.largestBuildCacheThatFits(nodes, dimensions, percent, availableHeap,
            reclaimableCacheBytes));
    if (cache < floorCache)
      throw refuseSearchBuild(nodes, floorCache, percent, availableHeap, reclaimableCacheBytes);

    final long estimate = cache == fullCache ? fullEstimate :
        VectorHeapBudget.estimateRebuildHeapBytes(nodes, dimensions, cache, false);
    final long reclaimNeeded = VectorHeapBudget.reclaimNeededFor(estimate, percent, availableHeap, reclaimableCacheBytes);
    final PageManager pageManager = index.getDatabase().getPageManager();
    int admittedCache = cache;
    long freed = 0L;
    if (reclaimNeeded > 0L && pageManager != null) {
      freed = pageManager.reclaimReadCacheRAM(reclaimNeeded);
      if (freed < reclaimNeeded) {
        // The cache was smaller by the time it was asked than when it was measured a moment earlier: it is a process-wide
        // LRU, and another database's build or plain eviction can take pages from it in between. The build is then judged
        // again against what the reclaim actually delivered, never run on heap it was not given (the WARNING that used to
        // say "proceeds anyway" here is gone with the build it announced)
        admittedCache = (int) Math.min(cache, VectorHeapBudget.largestBuildCacheThatFits(nodes, dimensions, percent,
            availableHeap, freed));
        if (admittedCache < floorCache)
          throw refuseSearchBuild(nodes, floorCache, percent, availableHeap, freed);
      }
    }

    final long admittedEstimate = admittedCache == fullCache ? fullEstimate :
        VectorHeapBudget.estimateRebuildHeapBytes(nodes, dimensions, admittedCache, false);
    if (freed > 0L)
      LogManager.instance().log(index, Level.INFO,
          """
              Freed %d MB of the %d MB page read cache so the graph build of vector index %s (about %d MB for %d \
              vectors) fits the %d MB of available heap that %s allows it. Those pages are read back from disk on \
              demand, and the cache is process-wide, so some of them may belong to another database""",
          freed / (1024 * 1024), reclaimableCacheBytes / (1024 * 1024), index.getName(), admittedEstimate / (1024 * 1024), nodes,
          availableHeap / (1024 * 1024), GlobalConfiguration.VECTOR_INDEX_REBUILD_MAX_HEAP_PERCENT.getKey());

    if (admittedCache >= fullCache)
      return admitSearchBuild(0);

    index.metrics().incrementSearchRebuildsWithReducedCache();
    LogManager.instance().log(index, Level.INFO,
        """
            The graph build of vector index %s over %d vectors does not fit the heap that %s allows it with a build \
            cache of %d vectors (about %d MB in all), so it runs with a cache of %d vectors (about %d MB in all) and \
            reads the rest of its vectors back from the pages: slower, with the same graph""",
        index.getName(), nodes, GlobalConfiguration.VECTOR_INDEX_REBUILD_MAX_HEAP_PERCENT.getKey(), fullCache,
        fullEstimate / (1024 * 1024), admittedCache, admittedEstimate / (1024 * 1024));
    return admitSearchBuild(admittedCache);
  }

  /** A search-decided build got through the heap gate: the next refusal starts a new streak, worth its own WARNING. */
  private int admitSearchBuild(final int buildCacheCapacityCap) {
    searchBuildRefusalLogged = false;
    return buildCacheCapacityCap;
  }

  /**
   * Counts and reports the refusal of a search-decided build that does not fit the heap (issue #11497), and builds the
   * exception the search fails with. The message names the estimate, the heap it was judged against and the setting
   * involved, since it is what the client of the refused query gets to read.
   *
   * @param reclaimableBytes the page cache the build was judged with: what could be given up, or what a short reclaim
   *                         actually gave up
   */
  private VectorGraphBuildRefusedException refuseSearchBuild(final int nodes, final int floorCache, final int percent,
      final long availableHeap, final long reclaimableBytes) {
    index.metrics().incrementSearchRebuildsRefusedForMemory();
    final long smallestEstimate = VectorHeapBudget.estimateRebuildHeapBytes(nodes, index.getMetadata().dimensions, floorCache, false);
    final long reclaimable = Math.max(0L, reclaimableBytes);
    final long budget = VectorHeapBudget.budgetBytes(percent, Math.max(0L, availableHeap) + reclaimable);
    final String message = String.format(Locale.ENGLISH, """
            The query needs the graph of vector index '%s' built over %d vectors, which needs about %d MB of heap even with \
            its build cache cut to %d vectors, and that does not fit the %d MB that %s=%d allows it of the %d MB of heap \
            currently available plus the %d MB of page cache that could be given up. The graph is not built, so that the \
            JVM does not run out of memory building it: retry once the heap has room, give the JVM more heap, or persist \
            the graph (REBUILD INDEX) so that no query has to build it""",
        index.getName(), nodes, smallestEstimate / (1024 * 1024), floorCache, budget / (1024 * 1024),
        GlobalConfiguration.VECTOR_INDEX_REBUILD_MAX_HEAP_PERCENT.getKey(), percent, availableHeap / (1024 * 1024),
        reclaimable / (1024 * 1024));
    final Level level = searchBuildRefusalLogged ? Level.FINE : Level.WARNING;
    searchBuildRefusalLogged = true;
    LogManager.instance().log(index, level,
        "%s (issue #11497: counted in searchRebuildsRefusedForMemory, further refusals are logged at FINE until a build gets "
            + "through)", message);
    return new VectorGraphBuildRefusedException(message);
  }

  /**
   * Decides whether an ONLINE rebuild - one that keeps the old graph resident so searches keep working - is going
   * to fit the heap that is actually available, and declines the cycle when it will not (issue #6503).
   * <p>
   * There was no such gate before: {@code REBUILD_SEMAPHORE} bounds how many rebuilds run at once, which is not
   * the same question, and nothing else consulted memory at all. A rebuild that did not fit was simply attempted,
   * and died with an {@link OutOfMemoryError}. Declining costs a longer delta scan per query until the next
   * trigger retries; dying costs the rebuild, and used to cost the manifest's integrity with it.
   * <p>
   * Only the online path is gated. A first build, a rebuild on close, {@code REBUILD INDEX} and
   * {@code COMPACT INDEX} are lifecycle- or operator-driven, have no later trigger to retry them, and in the
   * close case have already released the old graph - declining one of those would turn "slower" into "never".
   * That reasoning is why issue #7814 did NOT extend this deferral to the build a search falls through to, whose
   * caller answers an incomplete result from the delta buffer without a graph. That build has its own gate,
   * {@link #fitSearchBuildToHeap(int)}, under the concurrency bound of {@code REBUILD_SEMAPHORE}: it reclaims page
   * cache, then shrinks its build cache, and when the graph itself does not fit it fails the query loudly instead of
   * deferring quietly (issue #11497) - the query is its own retry.
   * <p>
   * <b>What issue #7184 changed, on both sides of the comparison.</b> A deferral costs every subsequent query a
   * linear scan of a delta buffer that keeps growing, and nothing else bounds that scan, so a gate that refuses a
   * rebuild which would in fact have fitted is not the conservative choice - it is the unbounded one. Two readings
   * were producing exactly that at 10M vectors in a 24 GB heap, at every attempt. The COST side charged a second
   * full on-heap graph for the graph kept resident, which a reopened session does not have: it serves an
   * {@code OnDiskGraphIndex} whose topology lives in pages, so that term is now measured
   * ({@code ramBytesUsed()}) instead of assumed. The HEAP side counted ArcadeDB's own page read cache as occupied -
   * true - without saying it is evictable; the gate now asks how much of it must be given up and gives that up
   * before admitting, rather than counting it as free and hoping.
   * <p>
   * <b>Two indexes do not normally race each other through this gate</b>, which is why the reclaimable figure can be
   * read as a plain snapshot: {@link VectorRebuildScheduler#startAsyncGraphRebuild()}'s thread calls this while HOLDING the JVM-wide
   * {@code REBUILD_SEMAPHORE} permit, so at its default of one permit no other index is inside this method deciding
   * against the same process-wide page cache. Widen that semaphore and two rebuilds could each be admitted on bytes
   * only one of them gets - which is what the "did the cache actually give up what it was asked for" check below
   * exists for, and past that the {@link OutOfMemoryError} handler and the deferral cooldown.
   * <p>
   * Package-private so tests can drive the decision directly rather than through a background thread.
   *
   * @return true to proceed with the rebuild
   */
  boolean admitOnlineRebuild() {
    final PageManager pageManager = index.getDatabase().getPageManager();
    return admitOnlineRebuild(VectorHeapBudget.availableHeapBytes(),
        pageManager != null ? pageManager.getReadCacheRAM() : 0L,
        VectorHeapBudget.lastCollectionEndMillis() >= index.graphPublishedAtMs());
  }

  /**
   * {@link #admitOnlineRebuild()} against pinned heap figures, so a test can drive the 24 GB shape of issue #7260
   * without a 24 GB fixture. Nothing is reclaimed from the page cache when {@code reclaimableCacheBytes} is 0.
   *
   * @param availableHeapReading  what {@link VectorHeapBudget#availableHeapBytes()} would have answered; the database's
   *                              search caches' plan is taken off it ({@link VectorSearchCaches#availableHeapNetOfSearchCaches(long)})
   * @param reclaimableCacheBytes what {@code PageManager.getReadCacheRAM()} would have answered
   * @param heapReadingCountsResident whether a tenured-pool collection ended after the resident graph was
   *                                  published, i.e. whether {@code availableHeap} can have counted it as live
   */
  boolean admitOnlineRebuild(final long availableHeapReading, final long reclaimableCacheBytes,
      final boolean heapReadingCountsResident) {
    // The search caches' plan is not heap the rebuild may take (issue #12511), here as in computeGraphBuildCacheCapacity()
    final long availableHeap = index.searchCaches().availableHeapNetOfSearchCaches(availableHeapReading);
    final int percent = index.getDatabase().getConfiguration()
        .getValueAsInteger(GlobalConfiguration.VECTOR_INDEX_REBUILD_MAX_HEAP_PERCENT);
    if (percent <= 0)
      return true; // gate disabled by configuration

    final ImmutableGraphIndex resident = index.getGraphIndex();
    if (resident == null)
      return true; // nothing built yet: this is a first build in all but name, and must not be declined

    final long nodes = Math.max(resident.getIdUpperBound(), index.vectorIndex().getActiveCount());
    final long buildCacheCapacity = index.computeGraphBuildCacheCapacity((int) Math.min(nodes, Integer.MAX_VALUE / 2));

    // What the graph being kept resident actually costs, asked of the graph rather than assumed (issue #7184). A
    // reopened session serves an OnDiskGraphIndex, whose topology is in pages: charging it a second full on-heap
    // graph is how a rebuild the close path would run unconditionally came to be refused at every attempt.
    final long residentGraphBytes = residentGraphHeapBytes(resident);
    final long estimate = VectorHeapBudget.estimateOnlineRebuildHeapBytes(nodes, index.getMetadata().dimensions,
        buildCacheCapacity, residentGraphBytes, resident.getIdUpperBound(), resident instanceof OnHeapGraphIndex,
        index.getMetadata().neighborOverflowFactor);

    // The page read cache is heap the last collection counted as live and that the engine can hand back on demand,
    // so the gate asks how much of it has to go rather than pretending the heap is already free (issue #7184).
    final PageManager pageManager = index.getDatabase().getPageManager();
    final long reclaimable = reclaimableCacheBytes;
    final long reclaimNeeded = VectorHeapBudget.reclaimNeededFor(estimate, percent, availableHeap, reclaimable);

    if (reclaimNeeded == 0L)
      return true;

    if (reclaimNeeded > 0L) {
      // Admitted BECAUSE the cache counts as reclaimable, so reclaim it now, before the build allocates: the pages
      // are strongly referenced and no collection would have taken them on the build's behalf. They are read back
      // from disk as they are needed again, which is a cost paid in I/O by whoever touches them - against a rebuild
      // that stops every query paying a linear delta scan.
      final long freed = pageManager.reclaimReadCacheRAM(reclaimNeeded);
      if (freed >= reclaimNeeded) {
        LogManager.instance().log(index, Level.INFO,
            "Freed %d MB of the %d MB page read cache so the graph rebuild of vector index %s (about %d MB for %d "
                + "nodes) fits the %d MB of available heap that %s allows it. Those pages are read back from disk on "
                + "demand, and the cache is process-wide, so some of them may belong to another database",
            freed / (1024 * 1024), reclaimable / (1024 * 1024), index.getName(), estimate / (1024 * 1024), nodes,
            availableHeap / (1024 * 1024), GlobalConfiguration.VECTOR_INDEX_REBUILD_MAX_HEAP_PERCENT.getKey());
        return true;
      }

      // The cache was smaller by the time it was asked than when it was measured a moment earlier - it shrank on its
      // own, or something else reclaimed from the same process-wide LRU first. The admission was conditional on
      // getting those bytes, so not getting them means declining, not proceeding and relying on the
      // OutOfMemoryError handler this gate exists to keep out of the picture.
      LogManager.instance().log(index, Level.INFO,
          "The page read cache of index %s gave up %d MB of the %d MB the graph rebuild needed, so the rebuild is "
              + "not admitted as it stands rather than attempted on heap it was not actually given",
          index.getName(), freed / (1024 * 1024), reclaimNeeded / (1024 * 1024));
    }

    // Issue #7260: keeping the resident graph ON the heap is what does not fit, and the gate used to stop there.
    // Once the buffered writes of a long first rebuild outgrow what a heap of about twice the graph can hold
    // beside a second one, that refusal repeats at every later trigger, and the delta scan it was protecting
    // searches from grows without bound. The same graph is on disk: swap it in and price the build again.
    if (admitByDemotingResidentGraph(resident, nodes, buildCacheCapacity, availableHeap, reclaimableCacheBytes,
        percent, heapReadingCountsResident))
      return true;

    index.metrics().incrementRebuildsDeferredForMemory();
    // Start the cooldown BEFORE logging, so the timestamp is set no matter what the log call does.
    lastRebuildDeferralMs = System.currentTimeMillis();
    final Level deferralLevel = rebuildDeferralStreak.getAndIncrement() == 0 ? Level.WARNING : Level.FINE;
    LogManager.instance().log(index, deferralLevel,
        "Deferring the graph rebuild of vector index %s: it needs about %d MB (%d nodes, plus the %d MB the graph "
            + "it replaces costs to keep resident so searches keep working) against %d MB of the %d MB currently "
            + "available heap that %s allows it, and the %d MB of evictable page cache that could be given up does "
            + "not close the gap. The %d pending vectors stay searchable through the delta scan, and the next "
            + "mutation or inactivity trigger retries - but until one fits, every query pays that scan. Give the JVM "
            + "more heap, lower %s, or set %s to 0 to attempt the rebuild regardless",
        index.getName(), estimate / (1024 * 1024), nodes, residentGraphBytes / (1024 * 1024),
        VectorHeapBudget.budgetBytes(percent) / (1024 * 1024), availableHeap / (1024 * 1024),
        GlobalConfiguration.VECTOR_INDEX_REBUILD_MAX_HEAP_PERCENT.getKey(), reclaimable / (1024 * 1024),
        index.mutationsSinceSerializeValue(),
        GlobalConfiguration.VECTOR_INDEX_GRAPH_BUILD_CACHE_MAX_HEAP_PERCENT.getKey(),
        GlobalConfiguration.VECTOR_INDEX_REBUILD_MAX_HEAP_PERCENT.getKey());
    return false;
  }

  /**
   * The fallback admission of issue #7260: swaps the resident on-heap graph for its persisted on-disk twin and
   * admits the rebuild when it fits with only the twin kept, instead of deferring.
   * <p>
   * The twin is the graph a build persisted right after publishing it, so its ordinals are the ones
   * {@link LSMVectorIndex#ordinalToVectorId} already describes and nothing else changes hands - the same swap the persist step
   * makes for {@code storeVectorsInGraph}, only later. {@link LSMVectorIndex#persistedGraphSource} is what proves the resident
   * graph IS the persisted one; without it (the persist failed, or a later build replaced it) there is no
   * certified twin and the answer is no. Searches keep working throughout, reading the topology from pages at the
   * cost of a page access per visited node until the rebuild publishes its replacement, which is the latency price
   * of the "searches read the old graph from pages while the new one builds" mode the issue asks for.
   * <p>
   * Nothing is changed unless the rebuild is admitted: the twin is loaded and measured on the side, and a build
   * that would not fit even with it leaves the on-heap graph, and the searches that depend on it, alone.
   * <p>
   * The heap reading is a post-collection one and still counts the on-heap graph until a collection runs after the
   * swap, so the graph's own bytes are credited to it for this decision.
   */
  private boolean admitByDemotingResidentGraph(final ImmutableGraphIndex resident, final long nodes,
      final long buildCacheCapacity, final long availableHeap, final long reclaimableCacheBytes, final int percent,
      final boolean heapReadingCountsResident) {
    if (!(resident instanceof OnHeapGraphIndex) || !index.isPersistedGraphSource(resident))
      return false;

    final LSMVectorIndexGraphFile gf = index.getGraphFile();
    if (gf == null || !gf.hasPersistedGraph())
      return false;
    if (index.getGraphIndex() != resident)
      return false; // cheap early exit, before anything is loaded or reclaimed; re-checked under the write lock in LSMVectorIndex.demoteResidentGraph

    OnDiskGraphIndex twin = null;
    try {
      twin = gf.loadGraph();
      // A cheap sanity check only: that the twin IS this graph is guaranteed by persistedGraphSource's identity.
      if (twin == null || twin.getIdUpperBound() != resident.getIdUpperBound())
        return false;

      final long onHeapBytes = residentGraphHeapBytes(resident);
      final long twinBytes = residentGraphHeapBytes(twin);
      final long estimate = VectorHeapBudget.estimateOnlineRebuildHeapBytes(nodes, index.getMetadata().dimensions,
          buildCacheCapacity, onHeapBytes, resident.getIdUpperBound(), true, index.getMetadata().neighborOverflowFactor,
          twinBytes);
      // The post-collection reading counts the on-heap graph only if a collection ended after it was published.
      // When none did, crediting its bytes would count them twice and admit a build that may not fit, so no credit
      // is given: the estimate then has to fit on its own, which only the twin's smaller footprint can change. The
      // credit is also capped at the heap ceiling, so it can never promise more than -Xmx holds.
      final long creditedHeap = heapReadingCountsResident ?
          Math.min(availableHeap + onHeapBytes, VectorHeapBudget.maxHeapBytes()) : availableHeap;
      final long reclaimNeeded = VectorHeapBudget.reclaimNeededFor(estimate, percent, creditedHeap,
          reclaimableCacheBytes);
      if (reclaimNeeded < 0L)
        return false;

      if (reclaimNeeded > 0L) {
        final PageManager pageManager = index.getDatabase().getPageManager();
        if (pageManager == null || pageManager.reclaimReadCacheRAM(reclaimNeeded) < reclaimNeeded)
          return false;
      }

      if (!index.demoteResidentGraph(resident, twin))
        return false; // a build published another graph meanwhile: this decision was about the one it replaced
      twin = null; // published: owned by the index now

      index.metrics().incrementResidentGraphDemotions();
      LogManager.instance().log(index, Level.INFO,
          "Vector index %s keeps its graph on disk while it rebuilds: %d nodes did not fit beside the %d MB "
              + "the on-heap graph occupies, and with that graph counted as freed (%d MB of heap that %s allows "
              + "it) the build fits next to the persisted copy (%d MB on the heap), with about %d MB for the "
              + "build. Searches read the topology from pages until a "
              + "rebuild publishes its replacement; if this one fails the next trigger retries it against the "
              + "much smaller on-disk graph (issue #7260)",
          index.getName(), nodes, onHeapBytes / (1024 * 1024), VectorHeapBudget.budgetBytes(percent, creditedHeap) / (1024 * 1024),
          GlobalConfiguration.VECTOR_INDEX_REBUILD_MAX_HEAP_PERCENT.getKey(), twinBytes / (1024 * 1024),
          estimate / (1024 * 1024));
      return true;
    } catch (final Exception e) {
      // One WARNING per index: a persistent load failure would otherwise repeat at every trigger.
      final Level level = demotionFailureLogged ? Level.FINE : Level.WARNING;
      demotionFailureLogged = true;
      LogManager.instance().log(index, level,
          "Could not swap the graph of vector index %s for its persisted copy to make room for a rebuild: %s",
          index.getName(), e.getMessage());
      return false;
    } finally {
      if (twin != null)
        try {
          twin.close();
        } catch (final Exception e) {
          // already declining; a close failure of a never-published graph changes nothing
        }
    }
  }

  /**
   * What the resident graph costs to keep on the heap, from the graph itself. Every {@code ImmutableGraphIndex} is
   * {@code Accountable}; a future implementation that refuses the question falls back to the flat per-node estimate
   * this method exists to replace, so a throwing {@code ramBytesUsed()} costs accuracy rather than a rebuild.
   */
  private long residentGraphHeapBytes(final ImmutableGraphIndex resident) {
    try {
      return Math.max(0L, resident.ramBytesUsed());
    } catch (final Exception | LinkageError e) {
      LogManager.instance().log(index, Level.FINE,
          "Could not measure the resident graph of index %s (%s): falling back to the per-node estimate", index.getName(),
          e.getMessage());
      return VectorHeapBudget.estimateGraphBytes(resident.getIdUpperBound());
    }
  }

  /**
   * Whether an online rebuild declined for lack of heap is still within its retry cooldown (issue #6503).
   * <p>
   * The cooldown exists because a deferral leaves its own trigger intact: {@code mutationsSinceSerialize} is only
   * decremented by a build that actually ran, so the moment the deferred cycle ends the condition
   * {@link VectorRebuildScheduler#rebuildGraphBeforeSearch()} tests is true again - and that method runs on every query. Without a
   * cooldown a large, heap-constrained index spawns a rebuild thread, acquires and releases the JVM-wide permit
   * and logs a WARNING once per search, adding thread churn and contention exactly when memory is already tight.
   * <p>
   * Nothing is lost by waiting: the pending vectors stay searchable through the delta scan throughout, which is
   * what a deferral costs in the first place.
   *
   * @return true when another attempt must be skipped for now
   */
  boolean isCoolingDownFromRebuildDeferral() {
    final long deferredAt = lastRebuildDeferralMs;
    if (deferredAt == 0L)
      return false; // nothing has been deferred yet

    final long cooldownMs = index.getDatabase().getConfiguration()
        .getValueAsLong(GlobalConfiguration.VECTOR_INDEX_REBUILD_DEFERRAL_COOLDOWN_MS);
    if (cooldownMs <= 0)
      return false; // cooldown disabled: retry on the next trigger, as before

    final long elapsed = System.currentTimeMillis() - deferredAt;
    // A backwards clock step would otherwise park the index for as long as the step lasted: treat any negative
    // elapsed time as "the cooldown is over" rather than trusting the arithmetic.
    if (elapsed < 0 || elapsed >= cooldownMs)
      return false;

    LogManager.instance().log(index, Level.FINE,
        "Skipping the rebuild trigger for vector index %s: still %d ms into the %d ms cooldown from the last "
            + "rebuild deferred for lack of heap", index.getName(), elapsed, cooldownMs);
    return true;
  }

  /**
   * Get the mutations before rebuild threshold from configuration (per-index metadata or global default).
   *
   * @return Number of mutations before rebuilding graph index
   */
  private int getMutationsBeforeRebuild() {
    if (index.getMetadata() != null && index.getMetadata().mutationsBeforeRebuild > 0) {
      return index.getMetadata().mutationsBeforeRebuild;
    }
    return index.getDatabase().getConfiguration()
        .getValueAsInteger(GlobalConfiguration.VECTOR_INDEX_MUTATIONS_BEFORE_REBUILD);
  }

  /**
   * Threshold actually used to decide whether the graph should be rebuilt.
   * <p>
   * A rebuild always re-indexes the whole graph, so triggering one every fixed number of mutations means
   * spending O(index size) to absorb a handful of vectors: at 200K vectors the engine rebuilds a 200K-node graph
   * for every 100 inserts, which is the escalating GC and CPU load reported in issue #5391 and makes bulk
   * ingestion quadratic. Scaling the threshold with the current graph size amortizes rebuilds geometrically
   * (a constant number of full rebuilds per doubling), while pending vectors stay exactly searchable through the
   * delta buffer in the meantime. The result is capped so the delta buffer's RAM stays bounded.
   * <p>
   * The graph size is asked through {@link #inactivityRebuildScopeSize()}, not off the resident graph alone: a large graph that
   * is persisted but not loaded yet costs as much to rebuild as a resident one, and reading it as "no graph" gated it with the
   * absolute threshold, so a few inserts after a restart rebuilt the whole index (issue #15649). A first build has size 0 there
   * and keeps the absolute threshold.
   *
   * @return Number of pending mutations that trigger a graph rebuild
   */
  int getEffectiveMutationsBeforeRebuild() {
    final ContextConfiguration configuration = index.getDatabase().getConfiguration();
    return computeRebuildThreshold(getMutationsBeforeRebuild(), inactivityRebuildScopeSize(),
        configuration.getValueAsFloat(GlobalConfiguration.VECTOR_INDEX_REBUILD_GRAPH_RATIO),
        configuration.getValueAsInteger(GlobalConfiguration.VECTOR_INDEX_MAX_PENDING_MUTATIONS));
  }

  /**
   * The arithmetic of {@link #getEffectiveMutationsBeforeRebuild()}, as a pure function of its four inputs.
   * <p>
   * Extracted so the shape of the threshold across graph sizes no engine test can build - a million vectors, ten
   * million - can be asserted directly instead of inferred (issue #6797). The behaviour is unchanged: the
   * ratio-derived term is capped by {@code maxPending} and the absolute floor is applied last, so an explicit
   * {@code mutationsBeforeRebuild} above the ceiling still wins.
   *
   * @param absolute   the absolute {@code mutationsBeforeRebuild} floor
   * @param graphSize  number of nodes in the graph the rebuild would re-index
   * @param ratio      fraction of {@code graphSize} that may accumulate as pending mutations, 0 to disable scaling
   * @param maxPending ceiling on the ratio-derived term, 0 for no ceiling
   *
   * @return number of pending mutations that trigger a graph rebuild
   */
  static int computeRebuildThreshold(final int absolute, final long graphSize, final float ratio, final int maxPending) {
    if (ratio <= 0f)
      return absolute;

    final long scaled = (long) (graphSize * (double) ratio);
    final long capped = maxPending > 0 ? Math.min(scaled, maxPending) : scaled;
    return (int) Math.max(absolute, capped);
  }

  /**
   * Records what one graph walk actually cost, in nodes whose similarity it computed.
   * <p>
   * This is the denominator {@link #deltaScanBudget()} measures the brute-force delta scan against, and it is
   * taken from JVector's own {@code visitedCount} rather than estimated from {@code efSearch}, {@code
   * maxConnections} and the graph size: the beam is chosen adaptively per query, a {@code Bits} filter can make a
   * walk visit far more nodes than the beam suggests, and a degraded graph can make it visit far fewer. Only the
   * measurement knows.
   * <p>
   * Smoothed as an exponential moving average with a weight of 1/4 on the new sample, so a single unusually wide
   * or narrow query cannot move the rebuild policy on its own, and kept in a plain volatile int rather than an
   * atomic: this is on the hot path of every search, samples are all of the same order, and a lost update under
   * concurrency costs nothing but a slightly staler average.
   *
   * The unit is node visits, not nanoseconds, and it is compared against a buffered-vector count that is also a
   * node visit - which is what makes the two comparable at all. It is not a perfect exchange rate: a visit on the
   * PQ-scored approximate path is cheaper than the exact compare a buffered vector costs, so a query mix that
   * includes that path raises this average relative to the wall-clock it stands for and leaves the budget more
   * generous than the ratio literally asks for. That is the side to err on - a too-generous budget only leaves
   * the engine nearer the behaviour it had before this policy existed, whereas a too-tight one would spend
   * rebuild CPU nobody asked for - and {@code maxDeltaScanRatio} is there to move it either way.
   *
   * @param visited number of nodes the walk scored, from {@code SearchResult.getVisitedCount()}
   */
  void recordGraphWalkCost(final int visited) {
    if (visited <= 0)
      return;
    final int previous = graphWalkVisited;
    // Integer division, deliberately: a sample within three visits of the current average truncates to no change
    // at all. That is a feature at this resolution - the average is a denominator for a rebuild decision, not a
    // measurement anyone reads - and it keeps the whole update to one add, one subtract and one shift on a path
    // every query takes. A float would track those last three visits and buy nothing with them.
    graphWalkVisited = previous <= 0 ? visited : previous + (visited - previous) / 4;
  }

  /**
   * The largest delta buffer a query is willing to scan before a rebuild is triggered to drain it, or
   * {@link Integer#MAX_VALUE} when the policy is disabled or has nothing measured to work from (issue #6797).
   * <p>
   * <b>Why a second trigger at all.</b> Every other rebuild trigger is denominated in mutations, and no number of
   * mutations bounds what a query pays. The delta buffer is answered by a linear scan, so its cost is
   * {@code O(buffer)}; the graph walk it supplements is {@code O(log corpus)}. {@code rebuildGraphRatio} makes the
   * buffer a fixed <em>fraction of the corpus</em>, which is asymptotically the wrong shape - 20% of the corpus
   * scanned linearly dominates a logarithmic walk at every scale - and {@code maxPendingMutations} caps it at a
   * fixed count, which stops scaling entirely (at the defaults, from 250,000 vectors upward the same absolute scan
   * cost lands on an index of any size). Measured at that cap on a 200,000-vector index, the scan was roughly four
   * fifths of query time.
   * <p>
   * <b>Why it does not simply cost bulk ingest more rebuilds.</b> The two goals genuinely conflict - a full rebuild
   * is {@code O(corpus)}, so bounding the buffer by a constant makes ingestion quadratic, which is exactly what
   * {@code rebuildGraphRatio} exists to prevent - and no single threshold can serve both. What breaks the tie is
   * that only one of the two workloads is paying: this budget is evaluated on the search path, against a walk cost
   * that only searches produce. An ingest-only workload never reaches it and keeps the geometric amortization
   * untouched; a query-heavy workload trades rebuild CPU it has to spare for the latency it is actually losing.
   * The floor applied on top is the <em>absolute</em> {@code mutationsBeforeRebuild}, deliberately, and not the
   * ratio-scaled {@link #getEffectiveMutationsBeforeRebuild()} the count trigger uses. Flooring at the effective
   * threshold would make this policy inert by construction: the count trigger already fires there, so a budget
   * that could never bind below it could never fire first, and firing below it is the entire point. What the
   * absolute floor buys is the guarantee that no configuration of this setting rebuilds more eagerly than
   * {@code mutationsBeforeRebuild} already permits, which is the promise an operator tuning that knob is owed.
   * <p>
   * <b>One workload it cannot see.</b> The issue #6502 and #6514 pre-filter plans answer a narrow allow-list by
   * scanning it directly and return without walking the graph at all, so they produce no {@code visitedCount} to
   * feed {@link #recordGraphWalkCost(int)}. An index queried <em>only</em> that way therefore keeps a
   * {@link Integer#MAX_VALUE} budget and this policy stays inert for it, however long its delta buffer gets. That
   * is deliberate rather than an oversight: the budget's whole claim is that the scan is measured against a walk
   * this index actually performs, and there is no walk on that path to measure it against. Inventing a
   * denominator from {@code efSearch} and the corpus size is exactly the assumed-not-measured estimate this
   * design rejects. Such a workload still has the count thresholds, and its pre-filter scan is bounded by the
   * allow-list rather than by the corpus.
   *
   * @return buffered-vector count at which the scan is judged to have outgrown the walk
   */
  private int deltaScanBudget() {
    return deltaScanBudget(maxDeltaScanRatio());
  }

  private int deltaScanBudget(final float ratio) {
    if (ratio <= 0f)
      return Integer.MAX_VALUE;

    final int walkCost = graphWalkVisited;
    if (walkCost <= 0)
      // Nothing measured yet: no search has walked this graph, so there is no query latency to protect.
      return Integer.MAX_VALUE;

    final long budget = (long) Math.max(1.0d, walkCost * (double) ratio);
    return (int) Math.min(Integer.MAX_VALUE, Math.max(getMutationsBeforeRebuild(), budget));
  }

  private float maxDeltaScanRatio() {
    return index.getDatabase().getConfiguration()
        .getValueAsFloat(GlobalConfiguration.VECTOR_INDEX_MAX_DELTA_SCAN_RATIO);
  }

  /**
   * Whether the delta buffer has outgrown {@link #deltaScanBudget()} <em>and</em> the scans have paid for the
   * rebuild that would drain it. Split out so the search path and the inactivity timer decide it identically: it
   * would be odd for a search to judge the scan too expensive and the timer, looking at the same buffer with the
   * machine idle, to decline.
   */
  boolean deltaScanOverBudget() {
    // Buffer size first, before the setting is read: this runs on the search path of every query whose pending
    // mutations have not reached the count threshold, and an empty buffer - the state an index spends most of its
    // life in - can be answered with one field read and no configuration lookup at all.
    final int buffered = index.deltaBuffer().deltaSize();
    if (buffered <= 0)
      return false;

    final float ratio = maxDeltaScanRatio();
    if (buffered < deltaScanBudget(ratio))
      return false;

    final ImmutableGraphIndex graph = index.getGraphIndex();
    return graph != null
        && deltaScanPaysForARebuild(deltaScanWorkSinceRebuild.get(), deltaScanWorkTarget(graph.size(), ratio));
  }

  /**
   * The second half of the trigger, and the one that keeps it honest.
   * <p>
   * {@link #deltaScanBudget()} says the scan has outgrown the walk. It is denominated in the cost of ONE query
   * and knows nothing about what draining the buffer costs, so on its own it would ask for a rebuild the moment
   * the buffer refilled - seconds after a rebuild that took minutes on a large index, and again after that,
   * turning a background thread into a permanently busy one. That would be a worse problem than the one being
   * fixed.
   * <p>
   * What decides it instead is the amortized argument, in the one currency both sides can be counted in:
   * similarity computations. The scan work already spent since the last rebuild is measured
   * ({@code deltaScanWorkSinceRebuild}); what a rebuild will cost is estimated from the graph. A rebuild is
   * triggered only once the first has reached the second - so the extra rebuild CPU this policy can introduce is
   * bounded by the query CPU it removes, whatever the budget or the ingest rate. It also needs no clock and no
   * arbitrary duty-cycle constant, and self-tunes in both directions at once: a bigger index makes the rebuild
   * side larger, and a busier query load makes the scan side fill faster.
   * <p>
   * The two conditions are complementary, and each blocks a case the other admits: a 50-entry buffer scanned a
   * million times satisfies this one and buys nothing, which the budget rejects; a buffer far over the budget on
   * an index nobody is querying satisfies that one and is not worth a rebuild, which this rejects.
   *
   * @param scanWorkSinceRebuild similarity computations the delta scan has performed since the last build
   * @param rebuildWork          similarity computations the next build is expected to perform
   */
  static boolean deltaScanPaysForARebuild(final long scanWorkSinceRebuild, final long rebuildWork) {
    return scanWorkSinceRebuild >= rebuildWork;
  }

  /**
   * Order-of-magnitude estimate of the similarity computations a from-scratch build of a graph this size will
   * perform: one beam search per node, at the construction beam width. The real figure is a few times higher -
   * JVector's diversity pruning compares each node's candidate neighbours against each other on top of the
   * search - and deliberately not modelled, because this feeds a policy rather than a report and the factor it
   * is off by is exactly what {@code ratio} is there to absorb. Erring low makes the amortization guard slightly
   * more willing to rebuild than a perfect estimate would.
   * <p>
   * {@code maxDeltaScanRatio} scales this as well as the per-query budget, so the setting reads the same way on
   * both halves of the trigger: raising it makes the engine more tolerant of the scan and rebuild less often,
   * lowering it does the opposite.
   */
  private long estimateRebuildWork(final int graphSize) {
    return (long) Math.max(0, graphSize) * Math.max(1, index.getMetadata().beamWidth);
  }

  /**
   * {@link #estimateRebuildWork(int)} scaled by {@code maxDeltaScanRatio}: the number the accumulated scan work is
   * actually compared against, so the setting reads the same way on both halves of the trigger - raising it makes
   * the engine more tolerant of the scan and rebuild less often, lowering it does the opposite.
   * <p>
   * Kept apart from the estimate rather than folded into it so that neither number lies. {@code getStats()}
   * reports both, and an operator reading {@code estimatedRebuildWork} to answer "how expensive is my next
   * rebuild" gets an answer that depends on the graph alone - not one that moves when a latency-tuning knob does,
   * which would make two databases differing only in {@code maxDeltaScanRatio} appear to have differently
   * expensive rebuilds.
   */
  private long deltaScanWorkTarget(final int graphSize, final float ratio) {
    return (long) Math.min(Long.MAX_VALUE, (double) estimateRebuildWork(graphSize) * Math.max(0f, ratio));
  }

  /**
   * Visible for tests: the amortization counter, without the manifest read {@link LSMVectorIndex#getStats()} performs. A test
   * that has to poll this after every query in a loop cannot afford the full snapshot.
   */
  long deltaScanWorkForTest() {
    return deltaScanWorkSinceRebuild.get();
  }

  /** Starts the amortization window of the delta scan again: called by every build, in its {@code finally}. */
  void resetDeltaScanWork() {
    deltaScanWorkSinceRebuild.set(0L);
  }

  /** Clears the cooldown and the streak of a deferred online rebuild: called when a build publishes its graph. */
  void clearRebuildDeferral() {
    lastRebuildDeferralMs = 0L;
    rebuildDeferralStreak.set(0);
  }

  /** Called by the index under its write lock, when the resident graph has just been swapped for its on-disk twin. */
  void onResidentGraphDemoted() {
    demotionFailureLogged = false;
    rebuildDeferralStreak.set(0); // admitted: a later deferral is a new problem, worth its own WARNING
  }

  /** Adds the delta-scan budget, the walk cost it is derived from and the amortization figures to {@code stats}. */
  void populateRebuildPolicyStats(final Map<String, Long> stats) {
    // The size-independent bound on that scan and the measured walk cost it is derived from (issue #6797).
    // deltaScanBudget is Long.MAX_VALUE when the policy is off or no search has walked this graph yet, which is
    // the same thing the engine means by it: nothing here will trigger a rebuild.
    stats.put("graphWalkVisitedAvg", (long) graphWalkVisited);
    final int scanBudget = deltaScanBudget();
    stats.put("deltaScanBudget", scanBudget == Integer.MAX_VALUE ? Long.MAX_VALUE : (long) scanBudget);
    // The amortization half of the same trigger: how much brute-force work the scans have cost since the last
    // build, and what the next build is estimated to cost. The trigger needs BOTH the budget above to be
    // exceeded and the first of these to have reached the second.
    stats.put("deltaScanWorkSinceRebuild", deltaScanWorkSinceRebuild.get());
    final ImmutableGraphIndex statsGraph = index.getGraphIndex();
    stats.put("estimatedRebuildWork", statsGraph != null ? estimateRebuildWork(statsGraph.size()) : 0L);
    stats.put("deltaScanWorkTarget",
        statsGraph != null ? deltaScanWorkTarget(statsGraph.size(), maxDeltaScanRatio()) : 0L);
  }

  /**
   * Test-only hook: pins the heap figures the heap gate of a search-decided build reads ({@link #fitSearchBuildToHeap(int)},
   * issue #11497), so a test can make that gate refuse, or cut the build cache, through a real search without filling a
   * real heap. A negative figure goes back to the live reading.
   *
   * @param availableHeap         what {@link VectorHeapBudget#availableHeapBytes()} answers for the gate
   * @param reclaimableCacheBytes what the page read cache answers for the gate as the bytes it could give up
   */
  void pinSearchBuildHeapReadingForTest(final long availableHeap, final long reclaimableCacheBytes) {
    pinnedAvailableHeapForTest = availableHeap;
    pinnedReclaimableCacheForTest = reclaimableCacheBytes;
  }

  /** Charges one query's brute-force scan of {@code scanned} buffered vectors to the amortization window. */
  void recordDeltaScanWork(final int scanned) {
    if (scanned > 0)
      deltaScanWorkSinceRebuild.addAndGet(scanned);
  }

  /**
   * Get the inactivity rebuild timeout from configuration (per-index metadata or global default).
   *
   * @return Inactivity timeout in milliseconds, or 0 if disabled
   */
  int getInactivityRebuildTimeoutMs() {
    if (index.getMetadata() != null && index.getMetadata().inactivityRebuildTimeoutMs >= 0)
      return index.getMetadata().inactivityRebuildTimeoutMs;
    return index.getDatabase().getConfiguration()
        .getValueAsInteger(GlobalConfiguration.VECTOR_INDEX_INACTIVITY_REBUILD_TIMEOUT_MS);
  }

  /**
   * Decide whether the inactivity rebuild timer should actually rebuild the graph.
   * <p>
   * A rebuild is only expensive - O(current graph size) - once the graph has grown past
   * {@link LSMVectorIndex#ASYNC_REBUILD_MIN_GRAPH_SIZE}. The timer used to rebuild on {@code pending > 0} alone regardless
   * of graph size, so a single insert into a large settled index cost a full O(N) rebuild on the next quiet
   * period (issue #6496). The fix is not to gate small graphs too - that would defer a rebuild that was never
   * expensive to begin with, taking away the guarantee that a handful of buffered vectors get flushed out of
   * the linear-scan delta buffer promptly - but to apply the same threshold the search path uses, and only
   * where it is a matter of cost: once the graph is large enough that a rebuild is no longer free.
   * <p>
   * The two paths now deliberately differ on a small graph (issue #12342). The timer rebuilds it on any pending
   * mutation, because it runs after a quiet period and off the search thread, so the build delays no query. The
   * search path does not: {@link VectorRebuildScheduler#rebuildGraphBeforeSearch()} rebuilds a resident small graph only once the
   * mutation threshold is reached ({@link #smallGraphRebuildIsDue()}), because the build runs on the calling
   * thread under {@link LSMVectorIndex#graphBuildLock} and a rebuild per search after every write made every other search of
   * the bucket queue behind it, while the new vectors are searched exactly through the delta buffer anyway.
   * <p>
   * "How large is the graph" is asked through {@link #inactivityRebuildScopeSize()} rather than off
   * {@link LSMVectorIndex#graphIndex} directly, because on this path a null graph does not mean what it means on the search
   * path (issue #6798).
   *
   * Package-private so a test can put the index into a given state and ask the timer's question directly. Driving
   * it through a real timer instead would have to race the search path, which evaluates the same condition on
   * every query and would usually get there first (issue #6797).
   *
   * @return {@code true} when pending mutations justify (or exceed) a rebuild
   */
  boolean inactivityRebuildIsWorthIt() {
    final int pending = index.mutationsSinceSerializeValue();
    if (pending <= 0)
      return false;

    if (inactivityRebuildScopeSize() < LSMVectorIndex.ASYNC_REBUILD_MIN_GRAPH_SIZE)
      // Small graph (or none yet): a rebuild is cheap regardless of how many mutations are pending, and it runs
      // here, after a quiet period, not on a search thread (the search path waits for the mutation threshold,
      // see smallGraphRebuildIsDue()). Any pending mutation is worth flushing promptly.
      return true;

    final int threshold = getEffectiveMutationsBeforeRebuild();
    // Rebuild once the mutation-driven threshold is reached...
    if (pending >= threshold)
      return true;

    // ...or when the buffer those mutations left behind has outgrown what a query can afford to scan
    // (issue #6797). A quiet period is the best possible moment to pay for that rebuild, and the two policies
    // have to agree: it would be odd for the search path to judge the scan too expensive and the timer, looking
    // at the same buffer with the machine idle, to decline.
    if (deltaScanOverBudget())
      return true;

    // ...or when enough of it has accumulated to justify a full rebuild.
    // The floor prevents a single insert from triggering a full O(N) rebuild
    // on every quiet period while still eventually absorbing a trickle of writes.
    final int floor = Math.max(threshold / 10, 1);
    return pending >= floor;
  }

  /**
   * How many vectors a rebuild triggered by the inactivity timer would actually have to cover - which is the
   * question both {@link #inactivityRebuildIsWorthIt()} and the timer task's sync/async arm choice are really
   * asking when they compare against {@link LSMVectorIndex#ASYNC_REBUILD_MIN_GRAPH_SIZE}. It is also the size
   * {@link #getEffectiveMutationsBeforeRebuild()} scales the mutation threshold with (issue #15649).
   * <p>
   * They used to ask it of {@link LSMVectorIndex#graphIndex} alone, and {@code graphIndex == null} counted as "small". Null
   * carries three meanings, though, and only two of them are small (issue #6798):
   * <ol>
   *   <li>no graph has ever been built for this index - a first build, which must run whatever it costs, since
   *       nothing else will ever produce a graph;</li>
   *   <li>a graph was built and is genuinely tiny (or emptied out by deletions) - cheap by definition;</li>
   *   <li><b>a large graph is fully persisted and this session has simply never loaded it</b>, because the load
   *       is lazy on the first search and this session has not searched.</li>
   * </ol>
   * The third is the ordinary shape of a loader process - open, write, go quiet - and it was being read as the
   * first two: the mutation threshold was skipped entirely and one insert rebuilt every vector in the index,
   * synchronously, on the timer thread. It is the same conflation issue #6772 fixed for a session that searches;
   * that fix works by loading the persisted graph inside {@link LSMVectorIndex#ensureGraphAvailable()}, which the timer never
   * calls, so it does not reach here.
   * <p>
   * The answer for that third case is the <b>live</b> vector count rather than the persisted graph's node count,
   * because {@link LSMVectorIndex#buildGraphFromScratch()} covers the live set, not the graph it replaces - so the live count
   * is the direct measure of the cost being gated, where a graph size is only ever a proxy for it. It also gives
   * the right answer where the two diverge: a large persisted graph whose vectors have since been deleted really
   * is cheap to rebuild, and gets flushed promptly like any other small index.
   * <p>
   * Deliberately confined to the case {@link LSMVectorIndex#graphNotYetMaterialised()} identifies - this session has not yet
   * resolved what is on disk - so that everything downstream of a resolution keeps answering exactly as before,
   * including the window inside {@code buildGraphFromScratchExclusively()} where a rebuild nulls the resident
   * graph before publishing its replacement. {@link VectorRebuildScheduler#rebuildGraphBeforeSearch()} is left reading
   * {@link LSMVectorIndex#graphIndex} directly for a related reason: {@link LSMVectorIndex#ensureGraphAvailable()} always runs immediately
   * before it, so a null there really is case 1 or 2, and routing a search down the large-graph arm would hand
   * it the async rebuild and an empty result set instead of a slow but correct one.
   *
   * @return the number of vectors a rebuild would build over, or 0 when that is a first build
   */
  int inactivityRebuildScopeSize() {
    final ImmutableGraphIndex resident = index.getGraphIndex();
    if (resident != null)
      return resident.size();

    if (!index.graphNotYetMaterialised())
      // Already resolved: nothing is on disk that this session has not accounted for, so a null graph here is a
      // first build or an emptied index, and both are cheap.
      return 0;

    final LSMVectorIndexGraphFile gf = index.getGraphFile();
    if (gf == null || !gf.hasPersistedGraph())
      return 0; // Case 1: no graph anywhere. A first build must not be gated - see the javadoc above.

    // Case 3. size(), not getActiveCount(): the two agree on this backend - markDeleted() drops the location and
    // keeps only the id in the tombstone set, so a resident location IS a live vector, the same equivalence
    // estimatePagesForLiveSet() relies on - but size() is O(1) where getActiveCount() popcounts every allocated
    // chunk. That matters here specifically: inactivityRebuildIsWorthIt() runs from scheduleInactivityRebuild(),
    // which put() calls after EVERY single insert, and graphNotYetMaterialised() stays true for a whole
    // ingest-then-idle load - so a per-chunk scan here would make an O(N) load O(N^2), on exactly the workload
    // this fix exists to protect, and would do it inside the instance monitor every other insert serializes on.
    // The location index is already materialised: this is only reached with pending mutations, and recording
    // those materialised it.
    return index.vectorIndex().size();
  }
}
