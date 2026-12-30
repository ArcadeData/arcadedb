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
import com.arcadedb.database.RID;
import com.arcadedb.index.vector.LSMVectorIndex.DeltaVectorEntry;
import com.arcadedb.index.vector.LSMVectorIndex.OrdinalLookup;
import com.arcadedb.index.vector.VectorExactScan.PreFilterPlan;
import com.arcadedb.index.vector.VectorScorers.BinaryQueryScorer;
import com.arcadedb.index.vector.VectorScorers.CandidateScorer;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.utility.Pair;
import com.arcadedb.utility.VectorApiSupport;
import io.github.jbellis.jvector.graph.GraphSearcher;
import io.github.jbellis.jvector.graph.ImmutableGraphIndex;
import io.github.jbellis.jvector.graph.RandomAccessVectorValues;
import io.github.jbellis.jvector.graph.SearchResult;
import io.github.jbellis.jvector.graph.disk.OnDiskGraphIndex;
import io.github.jbellis.jvector.graph.disk.feature.FeatureId;
import io.github.jbellis.jvector.graph.disk.feature.FusedPQ;
import io.github.jbellis.jvector.graph.similarity.DefaultSearchScoreProvider;
import io.github.jbellis.jvector.graph.similarity.ScoreFunction;
import io.github.jbellis.jvector.quantization.PQVectors;
import io.github.jbellis.jvector.util.Bits;
import io.github.jbellis.jvector.vector.types.VectorFloat;
import io.github.jbellis.jvector.vector.types.VectorTypeSupport;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Supplier;
import java.util.logging.Level;

/**
 * The plain searches of one {@link LSMVectorIndex}: the exact walk of the graph, the walk on the PQ codes and the BINARY search on
 * one-bit codes with its rerank, each merged with the delta buffer and completed by a scan when the walk comes up short.
 * <p>
 * It reaches the index only through methods and keeps nothing between two searches. The locks of a search are taken by
 * {@link LSMVectorIndex#underSearchLocks}; the graph and its ordinal map are read once under them and passed on, since a rebuild may
 * replace them (issue #4581). Its logs go to the index's logger. Moved unchanged out of {@link LSMVectorIndex} (#15592).
 */
final class VectorSearch {
  private static final VectorTypeSupport vts = VectorApiSupport.jvectorProvider().getVectorTypeSupport();

  private final LSMVectorIndex  index;
  private final VectorScorers   scorers;
  private final VectorExactScan exactScan;

  VectorSearch(final LSMVectorIndex index, final VectorScorers scorers, final VectorExactScan exactScan) {
    this.index = index;
    this.scorers = scorers;
    this.exactScan = exactScan;
  }

  List<Pair<RID, Float>> searchNeighbors(final float[] queryVector, final int requestedK, final int efSearch,
      final Set<RID> allowList, final WorkGuard guard) {
    // Track search metrics
    final long startTime = System.currentTimeMillis();
    index.metrics().incrementSearchOperations();

    try {
      // What this search can answer from memory, before it loads or builds anything (issue #13296)
      final ImmutableGraphIndex fromMemory = index.graphAnsweringFromMemory();
      index.failIfFileRetired(fromMemory);
      if (queryVector == null)
        throw new IllegalArgumentException("Query vector cannot be null");
      if (requestedK < 0)
        throw new IllegalArgumentException("k must be >= 0, got " + requestedK);

      if (queryVector.length != index.dimensionsForQuery(queryVector.length))
        throw new IllegalArgumentException(
            "Query vector dimension " + queryVector.length + " does not match index dimension " + index.getMetadata().dimensions);

      for (final float component : queryVector)
        if (!Float.isFinite(component))
          throw new IllegalArgumentException("Query vector components must be finite numbers: got " + component);

      // Check if query vector is all zeros (would cause NaN with cosine similarity)
      index.checkQueryVector(queryVector);

      // Issue #6531 follow-up: k == 0 is a valid "no results wanted" request, but letting it reach
      // GraphSearcher.search() with topK == 0 throws a NullPointerException deep inside JVector's
      // reranking (NodeQueue.rerank), not an ArcadeDB exception. Short-circuit here, matching the
      // limit <= 0 behavior SQLFunctionVectorNeighbors already applies before ever calling in, and
      // skip the graph build/lock entirely since there is nothing left to search for.
      if (requestedK == 0)
        return Collections.emptyList();

      // A statement already terminated, or already past its deadline, gets no search at all (issue #9896)
      guard.check();

      // Ensure graph is available (lazy-load from disk if needed, or build if not persisted)
      index.ensureGraphAvailable(guard);

      // Issue #3679: rebuild graph if needed (sync for first build or small graphs, async for large graphs)
      index.rebuildScheduler().rebuildGraphBeforeSearch(guard);

      // What the calling transaction has written to this index and not yet committed (issue #7378). Null - and
      // free - on every search that is not inside a transaction that has written here, which is every read-only
      // query. Resolved before the read lock because it reads the caller's own thread-confined transaction state,
      // not this index's.
      final TransactionVectorOverlay overlay = index.transactionOverlay();

      // Issue #5924: clamp k against the total addressable candidate count (persisted + delta) instead
      // of trusting the caller's raw value. Several call sites below treat k as an eager allocation size
      // - the ArrayList results buffers, and mergeWithDeltaScan's own `new PriorityQueue<>(k, ...)` - so a
      // caller-controlled k near Integer.MAX_VALUE (reachable once an overflowing Cypher/SQL argument
      // saturates instead of wrapping) would otherwise attempt a multi-GB allocation.
      //
      // Issue #13262: this value is read before the read lock and is only the bound of the allow-list's copy below. A commit can land
      // between here and the lock, so as the k of the search it was short of the live count, and an exhaustive search (k at or above
      // the live count) answered the nearest k rows and silently left the farthest live ones out. The search takes its k again under
      // the read lock, where no writer can move the counts. The bound of the allow-list's copy may then be lower than the live count
      // (the count grew since): allowListShare keeps a list with more members here than the bound as it is instead of copying it,
      // so a lower bound costs a copy, never a row of the answer.
      // The overlay's rows count toward the addressable candidates too: without them a search inside a transaction
      // that wrote the only rows there are would clamp k to zero and return nothing.
      //
      // Added, not netted: the rows the overlay supersedes are still counted by vectorIndex().size() and by the
      // buffer, so a transaction that rewrites rows makes this an over-estimate. That is deliberate and matches
      // what the clamp is for - it bounds an eager allocation, and the issue #5924 hazard it closes is a k near
      // Integer.MAX_VALUE, not a k one larger than the live count. Subtracting would cost a pass over the
      // superseded set on every search to tighten an allocation by a handful of entries, and an under-estimate
      // here would drop rows the caller asked for.
      final int rowsBound = addressableRows(requestedK, overlay);

      // The members of the allow-list in this bucket (issue #11765), taken before the read lock: a list with none answers here
      // with nothing, where an empty one would be no filter at all
      final Set<RID> allowedRIDs = allowListShare(allowList, rowsBound, GlobalConfiguration.VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY, guard);
      if (allowedRIDs != null && allowedRIDs.isEmpty() && !allowList.isEmpty())
        return Collections.emptyList();

      return index.underSearchLocks("Error performing vector search", fromMemory, () -> {
        // The counts of this index cannot change under the read lock, so the k of the search is exact here (issue #13262)
        final int k = addressableRows(requestedK, overlay);
        if (index.scansWithoutGraph())
          return exactScan.scanWithoutGraph(queryVector, k, allowedRIDs, guard);

        // Pin the graph reference: a concurrent rebuild may swap the volatile field, and borrow/release must agree on which
        // graph the searcher belongs to.
        final ImmutableGraphIndex pooledGraph = index.getGraphIndex();
        if (pooledGraph == null || index.vectorIndex().size() == 0) {
          // No graph yet — still return delta-only results if available, and the calling transaction's own
          // uncommitted rows are such results too (issue #7378): an empty index written to inside one transaction
          // has nothing anywhere else.
          if (!index.deltaBuffer().isDeltaEmpty() || LSMVectorIndex.pendingCount(overlay) > 0) {
            final VectorFloat<?> qvf = vts.createFloatVector(queryVector);
            final List<Pair<RID, Float>> results = new ArrayList<>(k);
            exactScan.mergeWithDeltaScan(qvf, k, allowedRIDs, results, overlay, guard);
            return results;
          }
          return Collections.emptyList();
        }

        // Convert query vector to VectorFloat
        final VectorFloat<?> queryVectorFloat = vts.createFloatVector(queryVector);

        // Snapshot the volatile ordinal->vectorId map once and use the same reference everywhere
        // below (filter, result extraction and brute-force fallback). The field can be reassigned
        // by a graph rebuild; reading it more than once would risk pairing an ordinal mapped through
        // a different array than the one captured by the vectors snapshot, returning RIDs scored
        // against the wrong vector (issue #4581).
        final int[] ordinalMap = index.ordinalToVectorId();

        final RandomAccessVectorValues vectors = scorers.searchVectorValues(ordinalMap);
        // Scores every candidate of this search, whichever plan it takes: a BINARY index on its one-bit codes, so the
        // walk, the scans and the delta buffer rank their rows on one scale (issue #10968)
        final CandidateScorer scorer = scorers.candidateScorer(queryVector, queryVectorFloat, vectors, ordinalMap);
        final ScoreFunction.ExactScoreFunction walkScore = scorer instanceof final BinaryQueryScorer binary ?
            binary :
            scorers.liveOnlyScoreFunction(queryVectorFloat, vectors);

        // The beam: an explicit efSearch (the query's or the index's), else sized to the graph (issue #3722). A short walk
        // is kept as it is: there used to be a second pass here - `if (firstPass.getNodes().length < k) searchResult =
        // searcher.resume(...)` - meant to widen the beam when the search came up short. It could only ever make things
        // worse, and issue #5873 is what it cost. A short first pass means the result queue never reached rerankK, and
        // JVector's searchOneLayer breaks early *only* once the queue is that full, so the loop must instead have run its
        // candidate queue dry - having expanded every node reachable from the entry point. resume() pushes the (empty)
        // evicted pile back onto that same empty queue and returns zero nodes, so the assignment threw the first pass away
        // and handed the caller nothing. Width was never what ran out either, so a wider fresh search would have visited
        // exactly the same nodes. What is actually left unreached at that point is whatever the graph cannot walk to, and
        // the only thing that finds it is the brute-force scan below - which is already there, already gated on the
        // shortfall, and now starts from the rows the graph did find instead of from nothing.
        final int beam = searchBeam(k, efSearch, pooledGraph.size());

        // Issue #6502 pre-filter plan: below VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY (see its javadoc for why the
        // graph walk gets more expensive, not less, as the allow-list narrows), score the allow-list directly via
        // collectAllowedOrdinals/scoreOrdinal/bruteForceScan - the same walk the issue #3722 shortfall fallback
        // already uses - instead of duplicating it.
        final PreFilterPlan preFilter = exactScan.preFilterPlan(allowedRIDs, ordinalMap,
            GlobalConfiguration.VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY, 0);
        if (preFilter != null)
          return exactScan.answerByPreFilter(preFilter, scorer, k, ordinalMap, overlay, guard);

        // Only live vectors may enter the result heap. Accepting tombstones lets a query aimed at a deleted
        // neighbourhood fill its beam with them and stop, which is what returned an empty list (issue #5558).
        // The walk of a predicate an index can list is given up for the listing once it proves the predicate selective
        // (issue #10921)
        SearchResult searchResult;
        LiveVectorBitsFilter walk = walkFilter(allowedRIDs, ordinalMap, overlay, guard, beam,
            GlobalConfiguration.VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY);
        try {
          searchResult = walkGraph(pooledGraph, queryVectorFloat, walkScore, k, beam, walk);
        } catch (final LiveVectorBitsFilter.SelectiveWalkException e) {
          final PreFilterPlan listed = exactScan.preFilterPlan(allowedRIDs, ordinalMap,
              GlobalConfiguration.VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY, e.listingCap);
          if (listed != null)
            return exactScan.answerByPreFilter(listed, scorer, k, ordinalMap, overlay, guard);
          // The predicate keeps more records than the walk met where it went: the walk answers after all, unbounded
          walk = new LiveVectorBitsFilter(allowedRIDs, ordinalMap, index.vectorIndex(), LSMVectorIndex.supersededRIDs(overlay), guard,
              beam, 0, 0);
          searchResult = walkGraph(pooledGraph, queryVectorFloat, walkScore, k, beam, walk);
        }

        index.rebuildPolicy().recordGraphWalkCost(searchResult.getVisitedCount());

        LogManager.instance()
            .log(index, Level.FINE, "GraphSearcher returned %d nodes, graphSize=%d, vectorsSize=%d, ordinalToVectorIdLength=%d",
                searchResult.getNodes().length, pooledGraph.size(), vectors.size(), ordinalMap.length);

        // Extract RIDs and scores from search results using ordinal mapping
        final List<Pair<RID, Float>> results = new ArrayList<>(k);
        int skippedOutOfBounds = 0;
        int skippedDeletedOrNull = 0;
        for (final SearchResult.NodeScore nodeScore : searchResult.getNodes()) {
          final int ordinal = nodeScore.node;
          if (ordinal >= 0 && ordinal < ordinalMap.length) {
            final int vectorId = ordinalMap[ordinal];
            final VectorLocationIndex locations = index.vectorIndex();
            final RID rid = locations.getRid(vectorId);
            if (rid != null) {
              // Post-filter by allowed RIDs (JVector may include entry node despite Bits filter)
              if (allowedRIDs != null && !allowedRIDs.isEmpty() && !allowedRIDs.contains(rid))
                continue;

              // The same parity re-check, for the rows the calling transaction superseded (issue #7378).
              if (overlay != null && overlay.supersedes(rid))
                continue;

              results.add(index.scoredNeighbor(rid, vectorId, locations,
                  LSMVectorIndex.scoreToDistance(index.getMetadata().similarityFunction, nodeScore.score)));
            } else {
              skippedDeletedOrNull++;
            }
          } else {
            skippedOutOfBounds++;
          }
        }

        // Merge with delta vectors inserted since last graph rebuild. The buffer is taken once: the shortfall check below
        // counts its rows again, and has to count the ones this merge saw
        final List<DeltaVectorEntry> deltaView = index.mergedDelta(overlay);
        exactScan.mergeWithDeltaScan(scorer, k, allowedRIDs, results, deltaView, guard);

        // Issue #3722: if graph search + delta merge could not fill the request, fall back to a brute-force scan.
        // This handles degraded graph quality after rebuilds with corrupted pages. What the answer is short of is worked out by
        // answerBudget, which the PQ search shares
        final AnswerBudget budget = answerBudget(results.size(), k, allowedRIDs, overlay, ordinalMap, () -> deltaView, guard);
        if (results.size() < budget.expectedResults()) {
          logShortfallCompletion(results.size(), budget.expectedResults(), budget.availableVectors(), allowedRIDs, budget.requested(),
              budget.answerableMembers());
          index.metrics().incrementBruteForceScans();
          exactScan.bruteForceScan(scorer, k, allowedRIDs, results, ordinalMap, overlay, guard);
        } else if (exactScan.completesWithExactScan(efSearch, ordinalMap, allowedRIDs)) {
          // The answer is full, but the walk may have left out a row nearer than one it kept (issue #14272). Not counted as a
          // shortfall scan: nothing was short
          exactScan.bruteForceScan(scorer, k, allowedRIDs, results, ordinalMap, overlay, guard);
        } else if (walk.ranDry())
          // Full too, but the walk ended because the graph led it no further (issue #16286)
          exactScan.completeDryWalk(walk, scorer, k, allowedRIDs, results, ordinalMap, deltaView, overlay, guard);

        LogManager.instance()
            .log(index, Level.FINE, "Vector search returned %d results (skipped: %d out of bounds, %d deleted/null)",
                results.size(),
                skippedOutOfBounds, skippedDeletedOrNull);
        return results;
      });
    } finally {
      // Track search latency
      final long elapsed = System.currentTimeMillis() - startTime;
      index.metrics().addSearchLatency(elapsed);
    }
  }

  /** The PQ search of {@link LSMVectorIndex#findNeighborsFromVectorApproximate(float[], int, int, int, Set, WorkGuard)}. */
  List<Pair<RID, Float>> approximateSearch(final float[] queryVector, final int requestedK, final int efSearch,
      final int rerankOversample, final Set<RID> allowList, final WorkGuard guard) {
    if (rerankOversample < 0)
      throw new IllegalArgumentException("rerankOversample must be >= 0, got " + rerankOversample);
    final boolean rerank = rerankOversample > 0;
    // What this search can answer from memory, before it loads anything (issue #13296): the PQ check below materialises the
    // locations, from a retired file too
    final ImmutableGraphIndex fromMemory = index.graphAnsweringFromMemory();
    // Check if PQ is available. Through isPQSearchAvailable(), not the two fields directly: the codebooks are
    // loaded with the locations and both are deferred to first use (issue #6722), so reading the fields here -
    // ahead of the ensureGraphAvailable() below that would have materialised them - would see null on the first
    // approximate search after a reopen and silently downgrade it to an exact one.
    if (!index.isPQSearchAvailable()) {
      // The exact search takes its own snapshot after the locations were loaded just above
      index.failIfFileRetired(fromMemory);
      // Fall back to exact search
      LogManager.instance().log(index, Level.FINE,
          "PQ not available for index %s, falling back to exact search", index.getName());
      return index.findNeighborsFromVector(queryVector, requestedK, efSearch, allowList, guard);
    }

    // Track search metrics. Both halves are recorded together in the finally below rather than the count here and
    // the latency there, because one exit from this method must record NEITHER: when the guard further down refuses
    // the graph/PQ pair, this call hands the whole search to findNeighborsFromVector, which counts and times itself.
    // Counting here as well would charge one caller-facing search twice - and worse, the two latencies do not even
    // measure the same thing, since this method's clock spans the exact search it delegates to on top of its own
    // guard overhead, so the summed latency would grow faster than the operation count it is divided by.
    final long startTime = System.nanoTime(); // Use nanos for microsecond precision
    boolean handedOffToExactSearch = false;

    try {
      if (queryVector == null)
        throw new IllegalArgumentException("Query vector cannot be null");
      if (requestedK < 0)
        throw new IllegalArgumentException("k must be >= 0, got " + requestedK);

      if (queryVector.length != index.dimensionsForQuery(queryVector.length))
        throw new IllegalArgumentException(
            "Query vector dimension " + queryVector.length + " does not match index dimension " + index.getMetadata().dimensions);

      // Check if query vector is all zeros (would cause NaN with cosine similarity)
      index.checkQueryVector(queryVector);

      // Issue #6531 follow-up: see findNeighborsFromVector's matching short-circuit - k == 0 must not
      // reach GraphSearcher.search() with topK == 0, which NPEs inside JVector's reranking.
      if (requestedK == 0)
        return Collections.emptyList();

      // A statement already terminated, or already past its deadline, gets no search at all (issue #9896)
      guard.check();

      // Ensure graph is available (lazy-load from disk if needed)
      index.ensureGraphAvailable(guard);

      // This path scans the delta buffer too - mergeWithDeltaScanApproximate delegates the scan itself to
      // mergeWithDeltaScan - so the bound on that scan has to apply here as well, or the one search mode sold on
      // microsecond latency is the one mode where the linear scan still grows without limit (issue #6797).
      index.rebuildScheduler().boundDeltaScanBeforeApproximateSearch();

      // What the calling transaction has written to this index and not yet committed (issue #7378); see
      // findNeighborsFromVector for why it is resolved here and why its rows count toward the clamp below.
      final TransactionVectorOverlay overlay = index.transactionOverlay();

      // Issue #5924: see findNeighborsFromVector's matching clamp - k drives the same eager
      // ArrayList/PriorityQueue allocation sizes below, so it needs the same bound. Read before the read lock it only bounds the
      // allow-list's copy: the k of the search is taken again under the lock (issue #13262).
      final int rowsBound = addressableRows(requestedK, overlay);

      // The members of the allow-list in this bucket (issue #11765); see searchNeighbors. The setting is the one the pre-filter
      // plan below is gated by
      final Set<RID> allowedRIDs = allowListShare(allowList, rowsBound, rerank ?
          GlobalConfiguration.VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY :
          GlobalConfiguration.VECTOR_INDEX_PREFILTER_APPROXIMATE_MAX_SELECTIVITY, guard);
      if (allowedRIDs != null && allowedRIDs.isEmpty() && !allowList.isEmpty())
        return Collections.emptyList();

      final List<Pair<RID, Float>> answered = index.underSearchLocks("Error performing PQ approximate search", fromMemory, () -> {
        final int k = addressableRows(requestedK, overlay);
        if (index.scansWithoutGraph())
          return exactScan.scanWithoutGraph(queryVector, k, allowedRIDs, guard);

        if (index.getGraphIndex() == null || index.vectorIndex().size() == 0) {
          // No graph yet - still return delta-only results if available.
          //
          // Scored exactly, and deliberately not through mergeWithDeltaScanApproximate (issue #6559 item 2): there
          // is no graph here, so every row in this answer comes from the buffer and is already on one scale. The
          // reason to quantize a delta row is to make it comparable to a PQ-scored graph row, and there are none to
          // be comparable to - degrading these scores would lose accuracy to buy a consistency that already holds.
          if (!index.deltaBuffer().isDeltaEmpty() || LSMVectorIndex.pendingCount(overlay) > 0) {
            final VectorFloat<?> qvf = vts.createFloatVector(queryVector);
            final List<Pair<RID, Float>> results = new ArrayList<>(k);
            exactScan.mergeWithDeltaScan(qvf, k, allowedRIDs, results, overlay, guard);
            return results;
          }
          return Collections.emptyList();
        }

        // Pin BOTH halves of the pair the beam walks, and refuse the pair if they disagree. graphIndex is
        // published under the write lock this read lock excludes, so it cannot move underneath us - but the codes
        // are republished LATER and outside that lock (see buildAndPersistPQ), so a rebuild that has already
        // installed its new graph but not yet its new codes leaves the two describing different ordinals. Walking a
        // larger graph through the old codes asks PQVectors for an ordinal it was never sized for, and JVector throws
        // IndexOutOfBoundsException from inside GraphSearcher.initializeInternal - before any Bits filter can
        // exclude the entry point, so a filter cannot close this. Walking one of the same size scores every ordinal
        // with another vector's code, silently (issue #10786): the codes are therefore asked for by the ordinal map
        // pinned with the graph, and answer only for the very array they were encoded with (pqCodesFor).
        //
        // getIdUpperBound(), not size(): the question here is the ordinal SPACE the beam can hand back, and JVector
        // defines that as "highest node id seen + 1" while size() is merely how many nodes are in it. The two are
        // equal for every graph this index publishes today, because a deletion rebuilds the graph rather than
        // punching a hole in its id space (loadPersistedGraphOrDecidePrefix refuses a persisted graph outright once
        // getDeletedCount() is non-zero, issue #3135) - but a graph that ever did carry a hole would pass a
        // size() check and still walk an ordinal past the codes' end, which is the exception this whole guard
        // exists to prevent. The index already asks the question this way: findUnreachableOrdinals sizes
        // its BFS arrays off getIdUpperBound(), and getStats reports it as graphNodeCount.
        //
        // Any state where this fires is a state the PQ path cannot serve at all, so nothing that works today is
        // being turned off: in the steady state the codes cover exactly the graph they were built from. The exact
        // path needs no codes, so it answers correctly throughout the window, and the fast path resumes by itself
        // on the next query once the codes are republished. Falling back has to happen after this lock is
        // released - findNeighborsFromVector can take the WRITE lock to rebuild, and this thread holds the read
        // lock, which ReentrantReadWriteLock cannot upgrade.
        //
        // pinnedOrdinalMap is also the ONE snapshot the filter and the result loop below both resolve through, the
        // way the exact path takes one: reading the volatile field at each use instead would let a rebuild land
        // between two of them and pair an ordinal's RID with a vector from a different mapping (issue #4581). The
        // guard has to check that same array for the same reason - checking one snapshot and walking another says
        // nothing.
        final ImmutableGraphIndex pinnedGraph      = index.getGraphIndex();
        final int[]               pinnedOrdinalMap = index.ordinalToVectorId();
        final VectorProductQuantization.PQCodes             pinnedCodes      = index.productQuantization().pqCodesFor(pinnedOrdinalMap);
        final PQVectors           pinnedPq         = pinnedCodes != null ? pinnedCodes.codes() : null;
        // The codes are one per ordinal of the map they are bound to; the graph's id space is asked as well, since a graph
        // and its map are published together but nothing but that publish ties their sizes
        if (pinnedPq != null && pinnedGraph.getIdUpperBound() <= pinnedPq.count()) {
          // Convert query vector to VectorFloat
          final VectorFloat<?> queryVectorFloat = vts.createFloatVector(queryVector);

          // Build the memory-resident PQ score function (uses SIMD/Panama if available). It scores the walk unless the graph file
          // carries the fused codes (scoreProviderFor below), and it is what the PQ-scores-only reranker and the pre-filter plan read
          final ScoreFunction.ApproximateScoreFunction scoreFunction = scorers.pqScoreFunction(pinnedPq, queryVectorFloat);

          // Without a re-rank, a ReRanker that does NOT pull from disk - just returns PQ similarity. With one (issue
          // #10514) the walk is still steered by the PQ codes, and JVector scores the best rerankK of them with the
          // stored vectors, the way the exact path does, and keeps the nearest k of those.
          final RandomAccessVectorValues exactVectors = rerank ? scorers.searchVectorValues(pinnedOrdinalMap) : null;
          final ScoreFunction.ExactScoreFunction reranker = rerank ?
              scorers.liveOnlyScoreFunction(queryVectorFloat, exactVectors) :
              ordinal -> scoreFunction.similarityTo(ordinal);

          // The beam: JVector keeps rerankK candidates and returns the best k of them after the reranker has scored them
          final long wanted = Math.max((long) k * rerankOversample, (long) efSearch);
          final int rerankK = (int) Math.min(Math.max(wanted, k), Math.max(k, pinnedGraph.size()));

          // Re-ranked: the exact path's pre-filter plan, since the PQ-scaled one returns PQ distances (issue #6502). Not
          // re-ranked: the issue #6514 pre-filter plan, the PQ-scored counterpart of the issue #6502 plan in
          // findNeighborsFromVector - see preFilterApproximate's javadoc for why it cannot simply call bruteForceScan. Gated by
          // its own selectivity threshold, not VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY: VectorPrefilterBenchmark.ApproximatePrefilter
          // measured this path's crossover at roughly 6-7% selectivity, well below the exact path's 20% default - see
          // VECTOR_INDEX_PREFILTER_APPROXIMATE_MAX_SELECTIVITY's javadoc for why the two cannot share one knob.
          final GlobalConfiguration selectivitySetting = rerank ?
              GlobalConfiguration.VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY :
              GlobalConfiguration.VECTOR_INDEX_PREFILTER_APPROXIMATE_MAX_SELECTIVITY;

          final PreFilterPlan preFilter = exactScan.preFilterPlan(allowedRIDs, pinnedOrdinalMap, selectivitySetting, 0);
          if (preFilter != null)
            return exactScan.answerApproximateByPreFilter(preFilter, rerank, queryVectorFloat, k, scoreFunction, exactVectors,
                pinnedOrdinalMap, pinnedCodes, overlay, guard);

          // A small graph at the default beam is scanned instead of walked (issue #15423), for the reason the exact path completes
          // its walk with a scan there (issue #14272): the walk can leave out rows nearer than the ones it keeps, exact copies of
          // the query among them. The scan reads no more stored vectors than the walk re-ranks
          final List<Pair<RID, Float>> results;
          int skippedOutOfBounds = 0;
          int skippedDeletedOrNull = 0;
          LiveVectorBitsFilter walk = null;
          if (exactScan.completesWithExactScan(efSearch, pinnedOrdinalMap, allowedRIDs)) {
            results = exactScan.scanApproximateGraph(VectorScorers.approximateScorer(scoreFunction),
                rerank ? scorers.exactScorer(queryVectorFloat, exactVectors) : null, k, rerankK, allowedRIDs, pinnedOrdinalMap,
                overlay, guard);
          } else {
            // Live-only (plus the optional RID allow-list): PQ scores a tombstone as happily as a live vector, so
            // without this the beam fills with nodes the post-filter below then drops (issue #5558).
            // The guard as on the exact path (issue #9896): a selective allow-list keeps this walk going over most of the
            // graph, testing a record per candidate, and the filter is the one place inside it ArcadeDB code runs (#10782).
            // The walk of a predicate an index can list is given up for the listing once it proves the predicate selective,
            // as on the exact path (issue #10921)
            SearchResult searchResult;
            final int beam = rerank || efSearch > k ? rerankK : k;
            walk = walkFilter(allowedRIDs, pinnedOrdinalMap, overlay, guard, beam, selectivitySetting);
            try {
              searchResult = walkApproximateGraph(pinnedGraph, queryVectorFloat, scoreFunction, reranker, k, beam, walk);
            } catch (final LiveVectorBitsFilter.SelectiveWalkException e) {
              final PreFilterPlan listed = exactScan.preFilterPlan(allowedRIDs, pinnedOrdinalMap, selectivitySetting, e.listingCap);
              if (listed != null)
                return exactScan.answerApproximateByPreFilter(listed, rerank, queryVectorFloat, k, scoreFunction, exactVectors,
                    pinnedOrdinalMap, pinnedCodes, overlay, guard);
              // The predicate keeps more records than the walk met where it went: the walk answers after all, unbounded
              walk = new LiveVectorBitsFilter(allowedRIDs, pinnedOrdinalMap, index.vectorIndex(), LSMVectorIndex.supersededRIDs(overlay),
                  guard, beam, 0, 0);
              searchResult = walkApproximateGraph(pinnedGraph, queryVectorFloat, scoreFunction, reranker, k, beam, walk);
            }

            index.rebuildPolicy().recordGraphWalkCost(searchResult.getVisitedCount());

            // Extract RIDs and scores from search results
            results = new ArrayList<>(k);
            for (final SearchResult.NodeScore nodeScore : searchResult.getNodes()) {
              final int ordinal = nodeScore.node;
              if (ordinal >= 0 && ordinal < pinnedOrdinalMap.length) {
                final int vectorId = pinnedOrdinalMap[ordinal];
                final VectorLocationIndex locations = index.vectorIndex();
                final RID rid = locations.getRid(vectorId);
                if (rid != null) {
                  // The same parity re-check the exact path applies, for the rows the calling transaction
                  // superseded (issue #7378).
                  if (overlay != null && overlay.supersedes(rid)) {
                    skippedDeletedOrNull++;
                    continue;
                  }
                  // With a reranker the node score is the exact engine score; without one it is the PQ approximate score,
                  // on the engine's scale as well (issue #15216)
                  results.add(index.scoredNeighbor(rid, vectorId, locations,
                      LSMVectorIndex.scoreToDistance(index.getMetadata().similarityFunction, nodeScore.score)));
                } else {
                  skippedDeletedOrNull++;
                }
              } else {
                skippedOutOfBounds++;
              }
            }
          }

          // Merge with delta vectors inserted since last graph rebuild, scored on the same PQ scale as the graph rows
          // above rather than exactly (issue #6559 item 2) - see mergeWithDeltaScanApproximate for why ranking the two
          // against each other on different scales let quantization error, not the data, decide which row won.
          if (rerank)
            exactScan.mergeWithDeltaScan(queryVectorFloat, k, allowedRIDs, results, overlay, guard);
          else
            exactScan.mergeWithDeltaScanApproximate(queryVectorFloat, k, allowedRIDs, results, overlay, pinnedCodes.quantization(), guard);

          // A walk that does not reach every node leaves the answer short of the rows the index holds (a graph over many identical
          // vectors has nodes a beam as wide as the graph still does not return). The exact search completes such an answer with
          // a brute-force scan of the graph (issue #3722) and this walk has no scan of its own, so a request for more rows than
          // the walk found, which the index holds, was answered short and silently (issue #14506). The answer is completed here,
          // under the same pinned graph, map and codes, with a scan of the graph's ordinals scored as the walk scored its rows: on
          // the stored vectors when the search re-ranks, on the PQ codes otherwise, which keeps the rerank-0 answer on one scale
          // and free of vector reads, and pays no second walk
          final AnswerBudget budget = answerBudget(results.size(), k, allowedRIDs, overlay, pinnedOrdinalMap,
              () -> index.mergedDelta(overlay), guard);
          final CandidateScorer completionScorer =
              rerank ? scorers.exactScorer(queryVectorFloat, exactVectors) : VectorScorers.approximateScorer(scoreFunction);
          if (results.size() < budget.expectedResults()) {
            logShortfallCompletion(results.size(), budget.expectedResults(), budget.availableVectors(), allowedRIDs, budget.requested(),
                budget.answerableMembers());
            index.metrics().incrementBruteForceScans();
            exactScan.bruteForceScan(completionScorer, k, allowedRIDs, results, pinnedOrdinalMap, overlay, guard);
          } else if (walk != null && walk.ranDry())
            // Full, but the walk ended because the graph led it no further, as on the exact path (issue #16286)
            exactScan.completeDryWalk(walk, completionScorer, k, allowedRIDs, results, pinnedOrdinalMap, index.mergedDelta(overlay),
                overlay, guard);

          // Log performance metrics. FINE, not INFO (issue #6559 item 3): this path's entire reason to exist is
          // microsecond latency, so an unconditional per-query INFO line - on the query rate this path is built for -
          // costs more to format and write than the search itself reports, and floods the log. Every comparable
          // per-query summary on the neighbouring search paths is already FINE.
          final long elapsedNanos = System.nanoTime() - startTime;
          LogManager.instance().log(index, Level.FINE,
              "Zero-disk-I/O PQ search returned %d results in %.2f µs (skipped: %d out of bounds, %d deleted/null)",
              results.size(), elapsedNanos / 1000.0, skippedOutOfBounds, skippedDeletedOrNull);

          return results;
        }

        // No answer: the guard refused the graph/PQ pair, and the exact search below answers instead
        return null;
      });
      if (answered != null)
        return answered;

      // The guard refused the graph/PQ pair. Nothing was searched, so this attempt is not an operation of its
      // own: the exact search below is the search, and it keeps its own books.
      handedOffToExactSearch = true;

      // Reached only when the guard above refused the graph/PQ pair - every other path returns from inside the
      // block. Outside the locks on purpose: this can rebuild, which takes the write lock.
      return index.findNeighborsFromVector(queryVector, requestedK, efSearch, allowedRIDs, guard);
    } finally {
      if (!handedOffToExactSearch) {
        // Track search latency (convert nanos to ms for consistency)
        final long elapsedMs = (System.nanoTime() - startTime) / 1_000_000;
        index.metrics().incrementSearchOperations();
        index.metrics().addSearchLatency(elapsedMs);
      }
    }
  }

  /**
   * The search of a BINARY index: the graph walk, scored on the one-bit codes (issue #10968), selects the candidates and
   * their stored vectors put them in order.
   *
   * @param rerankOversample candidates per requested neighbour to rerank; at least one per neighbour is always reranked,
   *                         since a BINARY index never answers with the distances of its codes
   */
  List<Pair<RID, Float>> rerankedBinarySearch(final float[] queryVector, final int k, final int efSearch,
      final int rerankOversample, final Set<RID> allowedRIDs, final WorkGuard guard) {
    // BINARY keeps one bit per dimension, which cannot tell apart two vectors that share their bits (a record queried
    // by its own vector ties with every other record of the same signs). The graph answers with the oversampled
    // candidates and the stored float vectors put them in order, which is the "approximate search with reranking"
    // the quantization promises (issue #8960).
    //
    // A candidate whose record is gone by the time it is reranked is dropped, and a commit landing between the search
    // and the rerank deletes exactly the nearest records, which are the ones the candidate list is made of. So a
    // rerank that comes up short of k while candidates were dropped asks again with a larger budget, against the
    // state committed by then, instead of answering with fewer than k although the index holds them (issue #9396).
    //
    // How many candidates (issue #10968): k * rerankOversample, the knob a PRODUCT index reranks by too, and the whole beam
    // when an efSearch asks for more. The walk is scored on one-bit codes, and a wider beam only buys recall if what it
    // finds is reranked: the budget used to be a fixed k * BINARY_RERANK_OVERSAMPLE, so a beam past it was walked and then
    // cut back, and efSearch moved the cost of a BINARY search and never its recall.
    int candidatesToFetch = (int) Math.min(Integer.MAX_VALUE, Math.max((long) k * Math.max(1, rerankOversample),
        efSearch > 0 ? efSearch : index.getMetadata().efSearchConfigured ? index.getMetadata().efSearch : 0));
    List<Pair<RID, Float>> reranked = List.of();
    for (int attempt = 0; attempt < LSMVectorIndex.BINARY_RERANK_MAX_ATTEMPTS; attempt++) {
      final List<Pair<RID, Float>> candidates = searchNeighbors(queryVector, candidatesToFetch, efSearch, allowedRIDs, guard);
      final boolean[] rankAgain = new boolean[1];
      reranked = rerankOnStoredVectors(queryVector, candidates, k, guard, rankAgain);
      // A candidate whose record was replaced by one that took its RID since the walk scored it is dropped, and the record that is
      // there now has a vector of its own: the same walk again ranks it by that one (issue #15392)
      if (rankAgain[0] && attempt + 1 < LSMVectorIndex.BINARY_RERANK_MAX_ATTEMPTS)
        continue;

      final boolean answeredK = reranked.size() >= k;
      // The graph had fewer than the budget and none of them was dropped: the index simply holds fewer than k.
      final boolean indexExhausted = candidates.size() < candidatesToFetch && reranked.size() == candidates.size();
      if (answeredK || indexExhausted || candidatesToFetch > Integer.MAX_VALUE / LSMVectorIndex.BINARY_RERANK_OVERSAMPLE)
        break;
      // A budget that already covers every vector of the index cannot be widened into more candidates. Evaluated only
      // once the answer is known to be short. searchNeighbors sizes its beam to max(k, efSearch), so a wider budget
      // is always searched with at least that beam.
      if (candidatesToFetch >= index.vectorIndex().size() + index.deltaBuffer().deltaSize())
        break;
      // Short of k because candidates were dropped (record gone). A commit removes the records before their index
      // entries, so the stale stretch is as wide as the commit's deletes: the budget grows geometrically to step over it.
      candidatesToFetch *= LSMVectorIndex.BINARY_RERANK_OVERSAMPLE;
    }
    return reranked;
  }

  /**
   * Re-scores {@code candidates} with the similarity function against the vectors the records store, nearest first,
   * truncated to {@code k}. A candidate whose record is gone or carries no usable vector is dropped: its approximate
   * distance is on another scale and cannot be ordered against the exact ones.
   * <p>
   * Each stored vector is read where its record lies on its page, into one array reused for every candidate, under one
   * acquisition of the database read lock (issue #11298): a read through the record layer cost two lookups, a copy of the
   * whole record and a new array per candidate, for the {@code k * rerankOversample} candidates of every search.
   */
  private List<Pair<RID, Float>> rerankOnStoredVectors(final float[] queryVector, final List<Pair<RID, Float>> candidates, final int k,
      final WorkGuard guard, final boolean[] rankAgain) {
    if (candidates.isEmpty())
      return candidates;

    final VectorFloat<?> query = vts.createFloatVector(queryVector);
    final StoredVectorReader reader = index.storedVectorReader();
    final float[] scratch = new float[index.getMetadata().dimensions];
    final List<Pair<RID, Float>> reranked = new ArrayList<>(candidates.size());
    index.getDatabase().executeInReadLock(() -> {
      int checked = 0;
      for (final Pair<RID, Float> candidate : candidates) {
        // One stored-vector read per candidate, and the candidates are k * oversample of them
        guard.checkPeriodically(++checked);
        final float[] stored = index.readRecordVectorArray(reader, candidate.getFirst(), scratch);
        // A BINARY graph keeps one bit per dimension, so the build cannot see a vector whose norm the float cosine cannot hold
        // (issue #11635): it is dropped here, where the stored vector is first scored as it is
        if (stored == null || index.isUnscorable(stored))
          continue;
        // The stored vector is read by RID: one of a record that took the RID since the walk scored the candidate is the vector
        // of another record, and the candidate goes as one whose record is gone does (issue #15392). A record re-embedded since
        // stays, at the distance of the vector just read
        final Pair<RID, Float> ranked = LSMVectorIndex.followRankedRecord(candidate);
        if (ranked == null) {
          rankAgain[0] |= LSMVectorIndex.canBeRankedAgain(candidate);
          continue;
        }
        reranked.add(LSMVectorIndex.rescored(ranked,
            FlatVectorCache.distance(index.getMetadata().similarityFunction, query, vts.createFloatVector(stored))));
      }
      return null;
    });
    reranked.sort(Comparator.comparingDouble(Pair::getSecond));
    return reranked.size() > k ? new ArrayList<>(reranked.subList(0, k)) : reranked;
  }

  /**
   * The most rows a search can ask of this index: {@code requested} bounded by the candidates it can address, the persisted vectors
   * plus the delta buffer plus the rows of the calling transaction (issue #5924). Read under the index read lock it is exact, because
   * a commit applies its vectors under the write lock. Read without it, as the allow-list's bound is, a commit can land afterwards, and
   * a search run with the stale value answers only the nearest rows it names, cutting the farthest live ones off an exhaustive
   * answer (issue #13262).
   */
  private int addressableRows(final int requested, final TransactionVectorOverlay overlay) {
    return Math.min(requested, Math.max(index.vectorIndex().size(), 0) + index.deltaBuffer().deltaSize()
        + LSMVectorIndex.pendingCount(overlay));
  }

  /**
   * The allow-list this sub-index answers for (issue #11765): the members of {@code allowedRIDs} in its own bucket, or
   * {@code allowedRIDs} itself. A type's vector index has one sub-index per bucket, and each is searched with the type's whole
   * list, so the list's size overstated what one sub-index can answer with by the number of buckets the list is spread over:
   * a filter selective in every bucket walked every graph instead of taking the pre-filter plan, came up short of the rows
   * in the other buckets, and scanned every bucket after the walk.
   * <p>
   * Taken once per search, before the read lock, and the walk over the list checks {@code guard}: the list can be much
   * longer than this bucket's share of it. A list with more members here than any plan of the search can use (the
   * pre-filter plan's {@code selectivitySetting} share of the index, or the {@code rows} asked for) is kept as it is, so the
   * copy stays that small. A predicate decides its members one candidate at a time and is kept as it is too.
   */
  Set<RID> allowListShare(final Set<RID> allowedRIDs, final int rows, final GlobalConfiguration selectivitySetting,
      final WorkGuard guard) {
    final int bucketId = index.getMetadata().associatedBucketId;
    if (bucketId < 0 || allowedRIDs == null || allowedRIDs.isEmpty() || allowedRIDs instanceof PredicateRidSet)
      return allowedRIDs;
    final float maxSelectivity = Math.max(0f, Math.min(1f, index.getDatabase().getConfiguration().getValueAsFloat(selectivitySetting)));
    final int availableVectors = Math.min(index.ordinalToVectorId().length, index.vectorIndex().size());
    final int cap = Math.max(rows, (int) (availableVectors * maxSelectivity));

    // COUNTED FIRST: A LIST WHOSE EVERY MEMBER IS IN THIS BUCKET (A TYPE WITH ONE BUCKET, THE COMMON CASE) IS USED AS IT IS, AND A COPY
    // OF IT BUILT ON THE WAY AND THEN DISCARDED COST A HASH NODE PER RID PER SEARCH
    int examined = 0;
    int inBucket = 0;
    for (final RID rid : allowedRIDs) {
      guard.checkPeriodically(++examined);
      if (rid.getBucketId() == bucketId && ++inBucket > cap)
        return allowedRIDs;
    }
    if (inBucket == allowedRIDs.size())
      return allowedRIDs;
    if (inBucket == 0)
      return Collections.emptySet();

    final Set<RID> share = new HashSet<>((int) (inBucket / 0.75f) + 1);
    for (final RID rid : allowedRIDs) {
      guard.checkPeriodically(++examined);
      if (rid.getBucketId() == bucketId)
        share.add(rid);
    }
    return share;
  }

  /**
   * The filter of a walk restricted by {@code allowedRIDs} with a beam of {@code beam}: live vectors of the allow-list. The walk
   * of a predicate an index of this bucket can list is given up for the listing once it proves the predicate selective enough
   * for the pre-filter plan of {@code selectivitySetting} (issue #10921).
   */
  LiveVectorBitsFilter walkFilter(final Set<RID> allowedRIDs, final int[] ordinalMap, final TransactionVectorOverlay overlay,
      final WorkGuard guard, final int beam, final GlobalConfiguration selectivitySetting) {
    final int availableVectors = Math.min(ordinalMap.length, index.vectorIndex().size());
    int maxCandidates = 0;
    if (allowedRIDs instanceof PredicateRidSet predicate && predicate.listsCandidates(index.getAssociatedBucketId()))
      maxCandidates = (int) (availableVectors * Math.min(1f, index.getDatabase().getConfiguration().getValueAsFloat(selectivitySetting)));
    return new LiveVectorBitsFilter(allowedRIDs, ordinalMap, index.vectorIndex(), LSMVectorIndex.supersededRIDs(overlay), guard, beam,
        availableVectors, maxCandidates);
  }

  /**
   * The beam of a walk for {@code k} neighbours: {@code efSearch} when the query or the index sets one, else sized to the
   * graph (issue #3722).
   */
  private int searchBeam(final int k, final int efSearch, final int graphSize) {
    if (efSearch > 0)
      return Math.max(k, efSearch);
    if (index.getMetadata().efSearchConfigured)
      return Math.max(k, index.getMetadata().efSearch);
    return graphSize < 10_000 ?
        Math.max(k, LSMVectorIndex.DEFAULT_SEARCH_BEAM_FLOOR) :
        Math.max(k * 2, LSMVectorIndex.DEFAULT_SEARCH_BEAM_FLOOR);
  }

  /**
   * One walk of the graph for {@code k} neighbours with a beam of {@code beam}, on a searcher borrowed from the index-scoped
   * pool so its scratch state survives across queries (issue #5413). A walk {@code bitsFilter} or the guard stopped halfway
   * leaves the searcher mid-search, so it is discarded rather than handed to the next query (issue #9896).
   */
  private SearchResult walkGraph(final ImmutableGraphIndex pooledGraph, final VectorFloat<?> queryVectorFloat,
      final ScoreFunction.ExactScoreFunction scoreFunction, final int k, final int beam, final Bits bitsFilter) {
    final GraphSearcherPool pool = index.searchCaches().getSearcherPool();
    final long poolEpoch = index.searcherPoolEpoch();
    final GraphSearcher searcher = pool.borrow(pooledGraph, poolEpoch);
    boolean walked = false;
    try {
      // A graph that carries the FusedPQ feature is walked on the PQ codes stored beside its nodes, and the best candidates
      // are scored again on the stored vectors; any other graph is walked on the stored vectors (issue #10514), or on the
      // one-bit codes of a BINARY index (issue #10968)
      final DefaultSearchScoreProvider ssp = scoreProviderFor(searcher, pooledGraph, queryVectorFloat, scoreFunction);
      final SearchResult searchResult = searcher.search(ssp, k, beam, LSMVectorIndex.NO_SCORE_FLOOR, LSMVectorIndex.NO_SCORE_FLOOR,
          bitsFilter);
      walked = true;
      return searchResult;
    } finally {
      if (walked)
        pool.release(searcher, pooledGraph, poolEpoch);
      else
        pool.discard(searcher);
    }
  }

  /**
   * One walk of the PQ graph, on a searcher borrowed from the index-scoped pool and discarded rather than handed to the next
   * query when the walk stops halfway (issue #9896). A graph file written with the fusedPQ setting is walked on the codes
   * fused into its nodes, through the view of this searcher; any other graph on the memory-resident codes. The reranker is the
   * same either way (issue #10713).
   */
  private SearchResult walkApproximateGraph(final ImmutableGraphIndex pinnedGraph, final VectorFloat<?> queryVectorFloat,
      final ScoreFunction.ApproximateScoreFunction scoreFunction, final ScoreFunction.ExactScoreFunction reranker, final int k,
      final int beam, final Bits bitsFilter) {
    final GraphSearcherPool pool = index.searchCaches().getSearcherPool();
    final long poolEpoch = index.searcherPoolEpoch();
    final GraphSearcher searcher = pool.borrow(pinnedGraph, poolEpoch);
    boolean walked = false;
    try {
      final DefaultSearchScoreProvider ssp = scoreProviderFor(searcher, pinnedGraph, queryVectorFloat, scoreFunction, reranker);
      // No score floor (issue #14506): see NO_SCORE_FLOOR
      final SearchResult searchResult = searcher.search(ssp, k, beam, LSMVectorIndex.NO_SCORE_FLOOR, LSMVectorIndex.NO_SCORE_FLOOR,
          bitsFilter);
      walked = true;
      return searchResult;
    } finally {
      if (walked)
        pool.release(searcher, pinnedGraph, poolEpoch);
      else
        pool.discard(searcher);
    }
  }

  /**
   * The score provider for a walk of {@code graph} by {@code searcher}: the PQ codes fused into the nodes of an on-disk graph that has them score the walk
   * and {@code exact} re-ranks what it finds; every other graph scores both on {@code exact}.
   */
  private DefaultSearchScoreProvider scoreProviderFor(final GraphSearcher searcher, final ImmutableGraphIndex graph,
      final VectorFloat<?> queryVector, final ScoreFunction.ExactScoreFunction exact) {
    return scoreProviderFor(searcher, graph, queryVector, exact, exact);
  }

  /**
   * The score provider for a walk of {@code graph} by {@code searcher}: the PQ codes fused into the nodes of an on-disk graph that has them score the walk
   * and {@code reranker} scores what it finds; every other graph is walked on {@code walk}.
   * <p>
   * Both the exact walk ({@code walk} and {@code reranker} are the stored vectors) and the PQ walk of a PRODUCT index ({@code walk} is the
   * memory-resident PQ codes, {@code reranker} the stored vectors or those same codes) take it, so a graph file written with the {@code fusedPQ}
   * setting is read by the ungrouped SQL {@code vector.neighbors} and {@code db.index.vector.queryNodes} too, not only by the Java exact walk
   * (issue #10713). The grouped search ({@code groupBy}) keeps its exact walk and does not come here. The fused codes are encoded with the same
   * codebook as the memory-resident ones and sit beside the neighbour list of a node, in the page the walk loads anyway; jvector decodes them
   * with its own scorer, so the order of the walk can differ slightly from a walk on the memory-resident codes. The reranker is the same either way.
   * <p>
   * The fused score function reads the packed codes of a node through a graph view and leaves them, with the node's neighbour list, in <b>that view</b>,
   * while the walk takes the neighbour list from <b>its own</b> view. So it has to be handed the view of the searcher, as jvector's
   * {@code FusedPQ.approximateScoreFunctionFor} documents. Any graph file that has the feature is read through it, whatever the {@code fusedPQ} option
   * says, so files written by releases that wrote it keep working. The reader that was switched off for returning one result passed
   * {@code graph.getView()}, a fresh view the walk never looks at: the walk saw no neighbours of the entry node and stopped there (issue #10514).
   */
  private DefaultSearchScoreProvider scoreProviderFor(final GraphSearcher searcher, final ImmutableGraphIndex graph,
      final VectorFloat<?> queryVector, final ScoreFunction walk, final ScoreFunction.ExactScoreFunction reranker) {
    if (graph instanceof OnDiskGraphIndex diskGraph
        && diskGraph.getFeatureSet().contains(FeatureId.FUSED_PQ) && searcher.getView() instanceof OnDiskGraphIndex.View view) {
      final FusedPQ fusedPQ = (FusedPQ) diskGraph.getFeatures().get(FeatureId.FUSED_PQ);
      // jvector 4.0.2's FusedPQDecoder keeps the exact function it is handed but never calls it: the walk is scored on the fused
      // codes only, and the reranker reaches the answer through the provider's re-rank step alone, so walk is not needed here
      final DefaultSearchScoreProvider fused = new DefaultSearchScoreProvider(
          fusedPQ.approximateScoreFunctionFor(queryVector, index.getMetadata().similarityFunction, view, reranker), reranker);
      index.metrics().incrementFusedPQWalks();
      return fused;
    }
    return new DefaultSearchScoreProvider(walk, reranker);
  }

  /**
   * What a complete answer of one search holds, and the figures the log line of a shortfall quotes: {@code expectedResults} is
   * the rows the answer must have for the search not to be short, {@code availableVectors} the live rows the budget was
   * counted on, {@code requested} the rows asked of this index before the allow-list capped them, {@code answerableMembers}
   * the members of a plain allow-list this index can answer, or -1 when they were not counted.
   */
  private record AnswerBudget(int expectedResults, int availableVectors, int requested, int answerableMembers) {
  }

  /**
   * The rows a search of {@code k} neighbours has to return for its answer to be complete, given the {@code found} rows its graph
   * walk and delta merge produced; a search that found fewer is short, and the caller completes it with a brute-force scan of the
   * graph, scored as its walk scored its rows (the PQ search on the PQ codes when it does not re-rank).
   * <p>
   * The budget is the LIVE vector count, not the ordinal map length: a tombstone-heavy graph carries ordinals
   * no query can ever return, and sizing the expectation on them asked for results that do not exist. It also
   * closes the case of a single surviving vector, where the old "less than 80% of what is available" guard
   * evaluated to `0 < 0` and suppressed the fallback that was the only thing left to answer the query.
   * VectorLocationIndex.size() is the live count only while the map does not evict, which since #5568 it never
   * does. On a bounded backend it is a lower bound, so this would under-estimate the budget and could leave the
   * fallback unfired when it should run - acceptable, since an evicting location map already makes the whole
   * index approximate, and the same assumption is what the auto-compaction ratio rests on.
   * <p>
   * Issue #8057: the rows the calling transaction removed or rewrote are still in vectorIndex().size() - the
   * tombstones are written only when commit() replays the queued REMOVEs - but the walk, the merge and the
   * scan all exclude them, so counting them expected rows no search can return, and every search of the
   * transaction paid a full scan that found nothing and logged a WARNING about a healthy graph. They are netted
   * out only once a shortfall is seen, so a search that is not short never pays for resolving them. The rows the
   * transaction wrote are added to the budget in the same step: the merge returns them, so leaving them out
   * lets each one hide a row of the graph the walk did not reach.
   * <p>
   * Issue #13128: the live count also holds the vectors still in the delta buffer that no graph build has absorbed
   * (no ordinal), which the scan cannot reach - it walks graph ordinals, and the merge has already
   * covered the buffer. The budget used to be capped by the number of ordinals to keep a search left short only by
   * delta vectors from paying for a scan that finds nothing new, but the cap also let each delta-only row, which the
   * answer does count, hide a node of the graph the walk had not reached: an exhaustive search answered one record
   * short after one insert. The cap is now the ordinals plus the delta-only rows the search can return, which is
   * what the answer can hold when the graph is complete, and it is worked out only once the answer is short of
   * the live count, so a search that is not short pays nothing for it.
   *
   * @param found      the rows the answer holds
   * @param deltaView  the delta buffer the merge saw, asked for only once the answer is short
   */
  private AnswerBudget answerBudget(final int found, final int k, final Set<RID> allowedRIDs, final TransactionVectorOverlay overlay,
      final int[] ordinalMap, final Supplier<List<DeltaVectorEntry>> deltaView, final WorkGuard guard) {
    final int live = index.vectorIndex().size();
    final int pending = LSMVectorIndex.pendingCount(overlay);
    int availableVectors = live + pending;
    int requested = Math.min(k, availableVectors);
    int expectedResults = capByAllowList(requested, allowedRIDs);
    if (found < expectedResults && overlay != null) {
      // Counting stops at the rows the answer is short of: past that the netted budget can no longer exceed it
      availableVectors = live + pending - countSupersededLive(overlay, live + pending - found);
      requested = Math.min(k, availableVectors);
      expectedResults = capByAllowList(requested, allowedRIDs);
    }
    if (found < expectedResults) {
      // Still short of the rows the index holds: the scan can complete only the nodes of the graph, so the budget
      // is what the graph and the buffer can hold between them
      availableVectors = Math.min(availableVectors, ordinalMap.length + countDeltaOnlyRows(deltaView.get(), ordinalMap, guard));
      requested = Math.min(k, availableVectors);
      expectedResults = capByAllowList(requested, allowedRIDs);
    }
    // Issue #13149: a member of a plain allow-list that has no vector here (a sparse property, which only some records carry)
    // can never be answered, so the list's size is a budget no complete answer meets. Still short, the budget is capped by the
    // members the index can answer, counted only up to the budget itself
    int answerableMembers = -1;
    if (found < expectedResults && isPlainAllowList(allowedRIDs)) {
      answerableMembers = countAnswerableMembers(allowedRIDs, overlay, expectedResults, guard);
      expectedResults = Math.min(expectedResults, answerableMembers);
    }
    return new AnswerBudget(expectedResults, availableVectors, requested, answerableMembers);
  }

  /**
   * A plain allow-list answers with no more rows than it holds (issue #11765). The search narrowed it to the members in this
   * bucket (allowListShare), so a filter spread over a type's buckets no longer leaves every sub-index short of the rows that are
   * in the other buckets, with a scan of every bucket after its walk and a WARNING about a healthy graph. A predicate says
   * nothing about how many rows it accepts, so it caps nothing.
   */
  private static int capByAllowList(final int expectedResults, final Set<RID> allowedRIDs) {
    if (isPlainAllowList(allowedRIDs))
      return Math.min(expectedResults, allowedRIDs.size());
    return expectedResults;
  }

  /** An allow-list that names its members, which a predicate does not: the only kind whose members can be counted. */
  private static boolean isPlainAllowList(final Set<RID> allowedRIDs) {
    return allowedRIDs != null && !allowedRIDs.isEmpty() && !(allowedRIDs instanceof PredicateRidSet);
  }

  /**
   * How many live vectors of the committed index the calling transaction supersedes (issue #8057): the rows
   * {@code vectorIndex().size()} still counts that no search inside the transaction may return. A superseded RID the
   * committed index does not hold - a row inserted and removed by the same transaction - contributes nothing.
   * <p>
   * Stops once {@code cap} is reached: the only question the caller asks is whether the answer is still short once they
   * are netted out, and that is settled as soon as the count reaches the gap. A transaction that superseded many rows
   * therefore pays for at most the gap per short search, not for its whole write set.
   */
  private int countSupersededLive(final TransactionVectorOverlay overlay, final int cap) {
    int count = 0;
    for (final RID rid : overlay.supersededRIDs()) {
      if (count >= cap)
        break;
      count += index.vectorIndex().getVectorIdsForRid(rid).length;
    }
    return count;
  }

  /**
   * Issue #13128: how many rows of {@code delta}, the buffer as a search merged it, the search can return although the graph
   * {@code ordinalMap} describes has no node for them - the rows the delta merge contributes and the brute-force completion
   * cannot, because it walks graph ordinals only. Together with the ordinals they are the most the graph and the buffer can
   * answer between them, which is the budget the shortfall fallback has to be judged against.
   * <p>
   * Not counted: a row with an ordinal (a node of the graph, which a build left unreachable queued again in the buffer), a row
   * tombstoned since it was queued, and a row whose vector the similarity cannot score (the all-zero one under COSINE), which no
   * search returns, so the answer is not short of it. A row whose payload the buffer declined is counted: reading it back to ask
   * would cost a page per row. A pending row of the calling transaction has no id and no ordinal, and counts like any other.
   * <p>
   * Linear in the buffer, with a binary search per row, so the caller asks only once the answer is short of the live count.
   *
   * @param guard the bound of the search, or {@code null}
   */
  int countDeltaOnlyRows(final List<DeltaVectorEntry> delta, final int[] ordinalMap, final WorkGuard guard) {
    final VectorLocationIndex locations = index.vectorIndex();
    final OrdinalLookup lookup = index.ordinalLookupOf(ordinalMap);
    final boolean anyDeleted = locations.getDeletedCount() > 0;
    int count = 0;
    int scanned = 0;
    for (final DeltaVectorEntry entry : delta) {
      if (guard != null)
        guard.checkPeriodically(++scanned);
      if (entry.vectorId != TransactionVectorOverlay.PENDING_VECTOR_ID && ((anyDeleted && locations.isDeleted(entry.vectorId))
          || LSMVectorIndex.ordinalIn(ordinalMap, lookup, entry.vectorId) >= 0))
        continue;
      if (entry.vector != null && index.isUnscorable(entry.vector))
        continue;
      count++;
    }
    return count;
  }

  /**
   * Issue #13149: how many rows a search restricted to the plain allow-list {@code allowedRIDs} can return from this index,
   * counted up to {@code cap}: the live vectors of its members, without the ones the calling transaction superseded, plus the rows
   * of its members the transaction wrote. A member with no vector here (a sparse property: the record does not carry it) is never
   * answered, so a list mostly made of such members left every search short of the list's size, paying a completion scan that
   * found nothing and logging a WARNING about a healthy graph.
   * <p>
   * The pending rows are counted, not left out: the answer holds them, so a budget without them would let each one hide a
   * committed member the walk did not reach (the issue #13128 trap). Linear in the list, and asked only of a search already
   * short, whose completion scan is linear in the list as well. Called under the search's read lock.
   *
   * @param guard the bound of the search
   */
  private int countAnswerableMembers(final Set<RID> allowedRIDs, final TransactionVectorOverlay overlay, final int cap,
      final WorkGuard guard) {
    int count = overlay == null ? 0 : overlay.pendingCountIn(allowedRIDs, cap);
    final VectorLocationIndex locations = index.vectorIndex();
    int examined = 0;
    for (final RID rid : allowedRIDs) {
      if (count >= cap)
        break;
      if (guard != null)
        guard.checkPeriodically(++examined);
      if (overlay != null && overlay.supersedes(rid))
        continue;
      count += locations.getVectorIdsForRid(rid).length;
    }
    return count;
  }

  /**
   * The log line of the issue #3722 shortfall fallback, before the scan that completes the answer. Issue #6502: see
   * {@link #shortfallIsAllowListDriven}'s javadoc for why it is split. {@code requested} is the rows asked of this index
   * before the allow-list's size capped them (issue #11765). {@code answerableMembers} is how many members of a plain allow-list
   * this index can answer, counted up to the budget, or -1 when they were not counted (issue #13149): a list whose members with a
   * vector here are fewer than requested is as narrow as a list that short, whatever its size.
   */
  private void logShortfallCompletion(final int found, final int expectedResults, final int availableVectors,
      final Set<RID> allowedRIDs, final int requested, final int answerableMembers) {
    if (allowedRIDs instanceof PredicateRidSet)
      LogManager.instance().log(index, Level.FINE, """
              Graph search returned only %d results (expected %d, available %d) for index %s - the allow-list is a \
              predicate the walk met too few matches of, so completing the answer with a brute-force scan is the \
              expected cost of a selective predicate, not a sign the graph needs rebuilding""", found, expectedResults,
          availableVectors, index.getName());
    else if (shortfallIsAllowListDriven(allowedRIDs, requested))
      LogManager.instance().log(index, Level.FINE, """
              Graph search returned only %d results (expected %d, available %d) for index %s - the RID \
              allow-list has only %d entries for this index, which is fewer than requested, so completing the answer \
              with a brute-force scan of the allow-list is expected, not a sign the graph needs rebuilding""", found,
          expectedResults, availableVectors, index.getName(), allowedRIDs.size());
    else if (answerableMembers >= 0 && answerableMembers < requested)
      LogManager.instance().log(index, Level.FINE, """
              Graph search returned only %d results (expected %d, available %d) for index %s - only %d of the %d \
              entries of the RID allow-list have a vector in this index, which is fewer than requested, so completing the \
              answer with a brute-force scan of the allow-list is expected, not a sign the graph needs rebuilding""", found,
          expectedResults, availableVectors, index.getName(), answerableMembers, allowedRIDs.size());
    else
      LogManager.instance().log(index, Level.WARNING, """
              Graph search returned only %d results (expected %d, available %d) for index %s - \
              falling back to brute-force scan (graph may need rebuilding)""", found, expectedResults, availableVectors,
          index.getName());
  }

  /**
   * Issue #6502: tells apart the two reasons the issue #3722 shortfall fallback can fire, so the log line does not
   * blame the graph for a shortfall the allow-list itself made unavoidable. An allow-list narrower than
   * {@code expectedResults} can never be filled from the graph regardless of graph quality - that is a property of
   * the filter, and expected. Anything else reaching the fallback (no allow-list, or one wide enough to skip the
   * pre-filter plan and still come up short) is a genuine sign the graph search underperformed.
   * <p>
   * Extracted to a pure, testable predicate rather than left inline: a logic inversion here would silently swap
   * which condition gets the (rare, expected) FINE line and which keeps the WARNING an operator watches for.
   */
  static boolean shortfallIsAllowListDriven(final Set<RID> allowedRIDs, final int expectedResults) {
    // A predicate decides its members one candidate at a time, and its size says nothing about how many it accepts: a
    // selective one leaves every walk short whatever the graph's quality (issues #10169, #10782)
    return allowedRIDs != null && !allowedRIDs.isEmpty() && (allowedRIDs instanceof PredicateRidSet
        || allowedRIDs.size() < expectedResults);
  }
}
