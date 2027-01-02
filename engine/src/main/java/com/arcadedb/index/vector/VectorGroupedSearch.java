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
import com.arcadedb.index.vector.VectorExactScan.PreFilterPlan;
import com.arcadedb.index.vector.VectorScorers.BinaryQueryScorer;
import com.arcadedb.index.vector.VectorScorers.CandidateScorer;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.utility.Pair;
import com.arcadedb.utility.RidHashSet;
import com.arcadedb.utility.VectorApiSupport;
import io.github.jbellis.jvector.graph.GraphSearcher;
import io.github.jbellis.jvector.graph.ImmutableGraphIndex;
import io.github.jbellis.jvector.graph.RandomAccessVectorValues;
import io.github.jbellis.jvector.graph.SearchResult;
import io.github.jbellis.jvector.graph.similarity.DefaultSearchScoreProvider;
import io.github.jbellis.jvector.graph.similarity.ScoreFunction;
import io.github.jbellis.jvector.vector.VectorSimilarityFunction;
import io.github.jbellis.jvector.vector.types.VectorFloat;
import io.github.jbellis.jvector.vector.types.VectorTypeSupport;

import java.util.ArrayList;
import java.util.BitSet;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Set;
import java.util.function.Function;
import java.util.logging.Level;

/**
 * The grouped search of one {@link LSMVectorIndex}: at most so many rows for each group, taken nearest first from the graph walk, the
 * exact scan or the pre-filter plan merged with the delta buffer, and re-ranked on the stored vectors for a BINARY index.
 * <p>
 * It reaches the index only through methods; the locks of a search are taken by {@link LSMVectorIndex#underSearchLocks}. Its logs go to
 * the index's logger. Moved unchanged out of {@link LSMVectorIndex} (#15592).
 */
final class VectorGroupedSearch {
  private static final VectorTypeSupport vts = VectorApiSupport.jvectorProvider().getVectorTypeSupport();

  // Ceiling on how far findNeighborsFromVectorGrouped will resume a search that has not yet opened `limit` distinct
  // groups, expressed in beams (issue #5761). How far it *needs* to go is a property of the data - a group whose
  // members are all closer to the query than any other group's nearest member has to be walked past before a second
  // group appears - so the choice is between a bound that under-answers on pathological data and an unbounded walk
  // that degenerates to a full scan on a low-cardinality group key. Sixteen beams is ~1,600 candidates at the default
  // efSearch: it covers group densities into the low thousands, and costs well under a millisecond even when it is
  // all spent. A query that exhausts it returns fewer than `limit` groups and is counted in
  // groupedSearchesShortOfLimit, which is the operator's cue to raise efSearch.
  private static final int GROUPED_SEARCH_CANDIDATE_BUDGET_FACTOR = 16;

  private final LSMVectorIndex  index;
  private final VectorScorers   scorers;
  private final VectorExactScan exactScan;
  private final VectorSearch    search;

  VectorGroupedSearch(final LSMVectorIndex index, final VectorScorers scorers, final VectorExactScan exactScan,
      final VectorSearch search) {
    this.index = index;
    this.scorers = scorers;
    this.exactScan = exactScan;
    this.search = search;
  }

  /**
   * Both grouped searches: {@code onlyGroups == null} is {@link LSMVectorIndex#findNeighborsFromVectorGrouped}, anything else is
   * {@link LSMVectorIndex#findNeighborsFromVectorForGroups} with {@code limit == onlyGroups.size()}.
   */
  List<Pair<RID, Float>> groupedSearch(final float[] queryVector, final int limit, final int groupSize,
      final int efSearch, final Set<RID> allowedRIDs, final Function<RID, Object> groupKeyResolver,
      final Set<Object> onlyGroups, final float maxDistance, final WorkGuard guard) {
    if (index.getMetadata().quantizationType == VectorQuantizationType.BINARY && queryVector != null && groupKeyResolver != null)
      return rerankedGroupedSearch(queryVector, limit, groupSize, efSearch, allowedRIDs, groupKeyResolver, onlyGroups,
          maxDistance, guard);
    return groupedSearch(queryVector, limit, groupSize, efSearch, allowedRIDs, groupKeyResolver, onlyGroups, maxDistance,
        null, guard);
  }

  /**
   * The grouped twin of the BINARY rerank in {@link LSMVectorIndex#findNeighborsFromVector} (issue #9633). The graph scores the
   * one-bit codes of the vectors (issue #10968), so its distances can neither order the candidates nor be
   * reported: a record queried by its own vector comes back at a non-zero distance, and a {@code maxDistance} bound
   * applied to that number drops the exact match.
   * <p>
   * Reranking what the cap already admitted would fix the reported distance but not the answer, because the cap is
   * first-come-first-served and the wrong members would already hold the slots. So the walk runs with both caps
   * widened - more members per group by {@link LSMVectorIndex#BINARY_RERANK_OVERSAMPLE}, and enough groups to hold at
   * least the rows the ungrouped search would rerank for {@code limit * groupSize} neighbours ({@code rerankOversample} per
   * neighbour, or the efSearch beam), and never fewer than {@code limit * BINARY_RERANK_OVERSAMPLE} - and with no distance bound, since an
   * approximate distance cannot be compared with an exact one. Every candidate is then rescored on its stored float vector, and
   * the real cap and the real bound are applied to that rank-ordered list. The group key of each candidate is the one
   * the walk already resolved, so no record is resolved twice for it, and the exact distances are ranked in primitive
   * arrays through a {@link ScoredCandidateCursor}, which allocates nothing per candidate.
   * <p>
   * The widened caps alone still pick the wrong members when a group holds many more candidates than its widened cap: they
   * are admitted first-come in the one-bit order, which is a poor order, so the nearest member of all could be turned away
   * (issue #14916). So the candidates the widened caps turn away are kept too, up to the rows the ungrouped search reranks,
   * and the walk does not stop on filled caps before it was offered that many ({@link GroupedCandidates#minRows}), which
   * a restricted search with its few groups would otherwise do: the candidates then hold the rows the ungrouped search
   * would rerank, plus the widened members of each group past them, so grouping costs no recall the plain search has on
   * the rows the walk reaches. The rows it does not reach are scored when it runs dry before the caps are full (issue #15910).
   * <p>
   * A restricted search (issue #8002) is asked to fill a fixed set of groups, so there is no group count to widen: only
   * the members per group are.
   * <p>
   * Cost: one stored-vector read per candidate, at most {@code BINARY_RERANK_OVERSAMPLE + 1} times the rows the ungrouped
   * search reranks, and {@code limit * groupSize * BINARY_RERANK_OVERSAMPLE^2} at the least, on the first attempt (the walk
   * clamps its rows to the vectors the index holds): both caps can pick the wrong rows, so both are widened. A restricted
   * search also walks, and resolves the group key of, at least the rows the ungrouped search reranks.
   * <p>
   * A candidate whose record is gone by the time it is rescored is dropped, and when that leaves the answer short of
   * its groups while the widened walk stopped before it had seen everything it could reach (see
   * {@link GroupedCandidates#truncated}), the walk is asked again with a wider budget, for the reason issue #9396 gives
   * in {@link LSMVectorIndex#findNeighborsFromVector}.
   */
  private List<Pair<RID, Float>> rerankedGroupedSearch(final float[] queryVector, final int limit, final int groupSize,
      final int efSearch, final Set<RID> allowedRIDs, final Function<RID, Object> groupKeyResolver,
      final Set<Object> onlyGroups, final float maxDistance, final WorkGuard guard) {
    final VectorFloat<?> query = vts.createFloatVector(queryVector);
    // The rows the ungrouped search would rerank for limit * groupSize neighbours, held at groupSize rows a group
    final long rows = Math.max((long) limit * groupSize * Math.max(1, index.getMetadata().rerankOversample),
        efSearch > 0 ? efSearch : index.getMetadata().efSearchConfigured ? index.getMetadata().efSearch : 0);
    final long groupsForRows = Math.max((long) limit * LSMVectorIndex.BINARY_RERANK_OVERSAMPLE, (rows + groupSize - 1) / groupSize);
    long oversample = LSMVectorIndex.BINARY_RERANK_OVERSAMPLE;
    List<Pair<RID, Float>> answer = Collections.emptyList();
    for (int attempt = 0; attempt < LSMVectorIndex.BINARY_RERANK_MAX_ATTEMPTS; attempt++) {
      // A restricted search (issue #8002) fills a fixed set of groups: only the members per group can be widened.
      final long widening = oversample / LSMVectorIndex.BINARY_RERANK_OVERSAMPLE;
      final int candidateGroups = onlyGroups != null ? limit : saturatedIntProduct(groupsForRows, widening);
      final int candidateGroupSize = (int) Math.min(Integer.MAX_VALUE, groupSize * oversample);

      final GroupedCandidates candidates = new GroupedCandidates(limit, saturatedIntProduct(rows, widening));
      // In admission order, aligned with candidates.groupKeys: the walk leaves them unsorted for this caller
      final List<Pair<RID, Float>> approximate = groupedSearch(queryVector, candidateGroups, candidateGroupSize, efSearch,
          allowedRIDs, groupKeyResolver, onlyGroups, Float.POSITIVE_INFINITY, candidates, guard);

      final int total = approximate.size();
      final float[] distances = new float[total];
      final int[] positions = new int[total];
      // Read in place into one reused array, under one acquisition of the read lock, as the ungrouped rerank (issue #11298)
      final StoredVectorReader reader = index.storedVectorReader();
      final float[] scratch = new float[index.getMetadata().dimensions];
      final boolean[] rankAgain = new boolean[1];
      final int rescored = index.getDatabase().executeInReadLock(() -> {
        int scored = 0;
        for (int i = 0; i < total; i++) {
          guard.checkPeriodically(i);
          final float[] stored = index.readRecordVectorArray(reader, approximate.get(i).getFirst(), scratch);
          // the record is gone, or its vector is one the index never scores (see rerankOnStoredVectors): its approximate distance
          // cannot be ranked against the exact ones. Nor can that of a record that took the RID since the walk scored the
          // candidate (issue #15392)
          if (stored == null || index.isUnscorable(stored))
            continue;
          final Pair<RID, Float> ranked = LSMVectorIndex.followRankedRecord(approximate.get(i));
          if (ranked == null) {
            rankAgain[0] |= LSMVectorIndex.canBeRankedAgain(approximate.get(i));
            continue;
          }
          if (ranked != approximate.get(i))
            approximate.set(i, ranked);
          distances[scored] = FlatVectorCache.distance(index.getMetadata().similarityFunction, query, vts.createFloatVector(stored));
          positions[scored] = i;
          scored++;
        }
        return scored;
      });

      final GroupAdmissionState groups =
          onlyGroups == null ? new GroupAdmissionState(limit, groupSize) : new GroupAdmissionState(onlyGroups, groupSize);
      answer = new ArrayList<>((int) Math.min(rescored, (long) limit * groupSize));
      final ScoredCandidateCursor exact = new ScoredCandidateCursor(distances, positions, rescored);
      while (!exact.isEmpty() && !groups.isFull()) {
        final float distance = exact.peekDistance();
        if (distance >= maxDistance)
          break;
        final int position = exact.poll();
        if (groups.admit(candidates.groupKeys.get(position)))
          answer.add(LSMVectorIndex.rescored(approximate.get(position), distance));
      }

      // Short only because rescoring dropped records the widened walk had found: ask again past them. A walk that saw
      // everything it could reach already gave every candidate there is, and a wider cap would not add one.
      final boolean dropped = rescored < total;
      // A dropped candidate whose RID another record took is ranked by the vector of that one by the same walk again (issue #15392)
      if (rankAgain[0] && attempt + 1 < LSMVectorIndex.BINARY_RERANK_MAX_ATTEMPTS)
        continue;
      if (groups.isFull() || !candidates.truncated || !dropped || oversample > Integer.MAX_VALUE / LSMVectorIndex.BINARY_RERANK_OVERSAMPLE)
        break;
      // Caps that already cover every vector of the index cannot be widened into more candidates, as in findNeighborsFromVector
      if ((long) candidateGroups * candidateGroupSize >= (long) index.vectorIndex().size() + index.deltaBuffer().deltaSize())
        break;
      oversample *= LSMVectorIndex.BINARY_RERANK_OVERSAMPLE;
    }
    return answer;
  }

  /**
   * The grouped walk itself. {@code candidates} is null for an ordinary search; the BINARY rerank passes one to collect
   * the group keys and the fill state of a walk it ran with widened caps.
   */
  private List<Pair<RID, Float>> groupedSearch(final float[] queryVector, final int limit, final int groupSize,
      final int efSearch, final Set<RID> allowList, final Function<RID, Object> groupKeyResolver,
      final Set<Object> onlyGroups, final float maxDistance, final GroupedCandidates candidates, final WorkGuard guard) {
    if (groupKeyResolver == null)
      throw new IllegalArgumentException("groupKeyResolver must not be null");

    final long startTime = System.currentTimeMillis();
    index.metrics().incrementSearchOperations();

    try {
      if (queryVector == null)
        throw new IllegalArgumentException("Query vector cannot be null");

      if (queryVector.length != index.dimensionsForQuery(queryVector.length))
        throw new IllegalArgumentException(
            "Query vector dimension " + queryVector.length + " does not match index dimension " + index.getMetadata().dimensions);

      index.checkQueryVector(queryVector);

      // What this search can answer from memory, before it loads or builds anything (issue #13296)
      final ImmutableGraphIndex fromMemory = index.graphAnsweringFromMemory();

      // A statement already terminated, or already past its deadline, gets no search at all (issue #9896)
      guard.check();
      index.ensureGraphAvailable(guard);
      index.rebuildScheduler().rebuildGraphBeforeSearch(guard);

      // Rows the caller can receive at most: limit groups of groupSize each. Used as the floor on the
      // beam exactly the way the ungrouped path uses k, so the two efSearch policies stay in step.
      //
      // Issue #6066: the product is taken in long and clamped to the candidates this index can address, for
      // the same reason the ungrouped path clamps k (issue #5924). Neither factor is bounded anywhere on the
      // way in - this method is public API and the SQL layer's over-fetch cap only guards the
      // `vector.neighbors` entry point - and maxRows is an eager allocation size (`new ArrayList<>(maxRows)`
      // below). A plain int multiplication fails in both directions: limit=groupSize=50_000 is 2.5e9, which
      // wraps to a negative capacity and kills the search with an "Illegal Capacity" that names neither
      // input, and a product that does not wrap is still a capacity no heap can serve. The clamp cannot cost
      // a row - a grouped search cannot return more rows than the index holds vectors, and a beam wider than
      // the graph has nothing extra to look at. A stale read of vectorIndex.size()/deltaVectors.size() here
      // only makes it slightly conservative, never unsafe, which is why it is taken outside the read lock
      // below exactly as the ungrouped clamp is.
      // What the calling transaction has written to this index and not yet committed (issue #7378); see
      // findNeighborsFromVector for why it is resolved here rather than under the read lock, and why its rows
      // count toward the clamp below.
      final TransactionVectorOverlay overlay = index.transactionOverlay();

      final int maxRows = (int) Math.min((long) limit * groupSize,
          Math.max(index.vectorIndex().size(), 0) + (long) index.deltaBuffer().deltaSize() + LSMVectorIndex.pendingCount(overlay));
      // The members of the allow-list in this bucket (issue #11765); see searchNeighbors
      final Set<RID> allowedRIDs = search.allowListShare(allowList, maxRows, GlobalConfiguration.VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY,
          guard);
      if (allowedRIDs != null && allowedRIDs.isEmpty() && !allowList.isEmpty())
        return Collections.emptyList();
      return index.underSearchLocks("Error performing grouped vector search", fromMemory, () -> {
        final VectorFloat<?> queryVectorFloat = vts.createFloatVector(queryVector);

        // Volatile read pinned for the whole query, taken under the read lock because writers mutate this list in
        // place under the write lock. Every candidate the cursor built below points back into it by position.
        // The buffer as this transaction sees it, taken once and used by every plan below: the cursors the
        // GroupedSearchState builds point back into it by position, so the two must be the same list.
        final List<DeltaVectorEntry> deltaSnapshot = overlay == null ?
            index.deltaBuffer().deltaEntries() :
            overlay.augment(index.deltaBuffer().deltaEntries());

        if (index.scansWithoutGraph()) {
          // The read-only database has no writes, so no delta row or overlay is left out of the ordinal map the scan reads
          final GroupedSearchState scanned = new GroupedSearchState(limit, groupSize, onlyGroups, maxDistance, maxRows,
              allowedRIDs, groupKeyResolver, scorers.candidateScorer(queryVector, queryVectorFloat, null, null), deltaSnapshot, candidates,
              guard);
          scanGroupedWithoutGraph(scanned, queryVector, allowedRIDs, maxDistance, guard);
          return scanned.finish();
        }

        if (index.getGraphIndex() == null || index.vectorIndex().size() == 0) {
          // No graph to walk yet - but the delta buffer can still answer, which is the same courtesy
          // findNeighborsFromVector extends. Before issue #6501 this returned an empty list even when every vector
          // in the index was sitting in the buffer.
          final GroupedSearchState deltaOnly = new GroupedSearchState(limit, groupSize, onlyGroups, maxDistance, maxRows,
              allowedRIDs, groupKeyResolver, scorers.candidateScorer(queryVector, queryVectorFloat, null, null), deltaSnapshot, candidates,
              guard);
          if (!deltaOnly.mergesDelta())
            return Collections.emptyList();
          deltaOnly.drainDelta();
          if (deltaOnly.mergedFromDelta() > 0)
            index.metrics().incrementGroupedSearchesMergingDelta();
          return deltaOnly.finish();
        }

        // Snapshotted once and reused for the prefilter check, the vectors accessor and the Bits filter below, for
        // the same issue #4581 reason findNeighborsFromVector snapshots it: a concurrent rebuild must not pair an
        // ordinal from one mapping with a vector read through another.
        final int[] ordinalMap = index.ordinalToVectorId();

        final RandomAccessVectorValues vectors = scorers.searchVectorValues(ordinalMap);
        // One scorer for the walk, the pre-filter plan and the delta buffer, as on the ungrouped path (issue #10968)
        final CandidateScorer scorer = scorers.candidateScorer(queryVector, queryVectorFloat, vectors, ordinalMap);

        // Issue #6514 pre-filter plan: the grouped counterpart of the issue #6502 plan in findNeighborsFromVector -
        // see preFilterGrouped's javadoc for why it cannot simply call bruteForceScan.
        final int graphSize = index.getGraphIndex().size();
        // Beam width is chosen exactly the way the ungrouped path chooses it, with maxRows in place of k.
        final int effectiveEfSearch;
        if (efSearch > 0)
          effectiveEfSearch = Math.max(maxRows, efSearch);
        else if (index.getMetadata().efSearchConfigured)
          effectiveEfSearch = Math.max(maxRows, index.getMetadata().efSearch);
        else
          // The doubling is the second multiplication issue #6066 covers. maxRows is already clamped to the
          // index's own vector count, so it can only overflow on an index past ~1.07e9 vectors in one
          // bucket, but the long is free and the alternative is a negative beam width.
          effectiveEfSearch = graphSize < 10_000 ?
              Math.max(maxRows, LSMVectorIndex.DEFAULT_SEARCH_BEAM_FLOOR) :
              (int) Math.min(Integer.MAX_VALUE, Math.max((long) maxRows * 2, LSMVectorIndex.DEFAULT_SEARCH_BEAM_FLOOR));

        final PreFilterPlan preFilter = exactScan.preFilterPlan(allowedRIDs, ordinalMap,
            GlobalConfiguration.VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY, 0);
        if (preFilter != null)
          return answerGroupedByPreFilter(preFilter, scorer, limit, groupSize, onlyGroups, maxDistance, maxRows,
              groupKeyResolver, ordinalMap, deltaSnapshot, overlay, candidates, guard);

        // On a small graph at the default beam the walk is replaced by an exact scan of every ordinal, offered to the group cap
        // nearest first (issue #15423): the cap is first-come-first-served, so a walk that leaves out a row nearer than one it
        // offers (exact copies of the query, issue #14272) hands that row's slot to a farther one, and no completion after the
        // walk can take the slot back
        if (exactScan.completesWithExactScan(efSearch, ordinalMap, allowedRIDs)) {
          final int[] everyOrdinal = allowedRIDs != null && !allowedRIDs.isEmpty() && allowedRIDs.size() < ordinalMap.length ?
              exactScan.collectAllowedOrdinals(allowedRIDs, ordinalMap) :
              allOrdinals(ordinalMap.length);
          return scanGrouped("exact-scan", scorer, limit, groupSize, onlyGroups, maxDistance, maxRows, everyOrdinal, allowedRIDs,
              allowedRIDs, groupKeyResolver, ordinalMap, deltaSnapshot, overlay, candidates, guard);
        }

        // Liveness-only Bits filter. Unlike the first grouped implementation, we do NOT apply
        // group-aware filtering during traversal: Bits is score-blind, so doing so lets the HNSW walk
        // hand the per-group budget to whatever cluster the entry-point descent happened to land in
        // (issue #5761). The group cap is applied to the score-ordered output below instead.
        // The first pass of a predicate an index can list is given up for the listing once it proves the predicate selective,
        // as on the ungrouped path (issue #10921)
        LiveVectorBitsFilter bitsFilter = search.walkFilter(allowedRIDs, ordinalMap, overlay, guard, effectiveEfSearch,
            GlobalConfiguration.VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY);

        final ScoreFunction.ExactScoreFunction exactScoreFunction = scorer instanceof final BinaryQueryScorer binary ?
            binary :
            scorers.liveOnlyScoreFunction(queryVectorFloat, vectors);
        final DefaultSearchScoreProvider ssp = new DefaultSearchScoreProvider(exactScoreFunction, exactScoreFunction);

        final GraphSearcherPool pool = index.searchCaches().getSearcherPool();
        final long poolEpoch = index.searcherPoolEpoch();
        // Pin the graph reference: a concurrent rebuild may swap the volatile field, and borrow/release must
        // agree on which graph the searcher belongs to.
        final ImmutableGraphIndex pooledGraph = index.getGraphIndex();
        GraphSearcher searcher = pool.borrow(pooledGraph, poolEpoch);

        // topK is the whole beam, not maxRows: it is candidates, not rows, that the group cap consumes, and a
        // narrower topK would throw away scored candidates the cap still has a use for. It costs nothing to keep
        // them - topK never reaches the layer-0 traversal (searchLayer0 passes only rerankK to searchOneLayer) and
        // reranking is driven by rerankK too, so every one of these was already scored and reranked.
        SearchResult firstPass = null;
        if (bitsFilter.givesUpForTheListing()) {
          // Only the first pass may be given up: it has admitted nothing yet, and the passes that resume it walk a predicate
          // the first pass found broad enough
          try {
            firstPass = searcher.search(ssp, effectiveEfSearch, effectiveEfSearch, LSMVectorIndex.NO_SCORE_FLOOR,
                LSMVectorIndex.NO_SCORE_FLOOR, bitsFilter);
            bitsFilter.disarm();
          } catch (final LiveVectorBitsFilter.SelectiveWalkException e) {
            pool.discard(searcher);
            final PreFilterPlan listed = exactScan.preFilterPlan(allowedRIDs, ordinalMap,
                GlobalConfiguration.VECTOR_INDEX_PREFILTER_MAX_SELECTIVITY, e.listingCap);
            if (listed != null)
              return answerGroupedByPreFilter(listed, scorer, limit, groupSize, onlyGroups, maxDistance, maxRows,
                  groupKeyResolver, ordinalMap, deltaSnapshot, overlay, candidates, guard);
            // The predicate keeps more records than the walk met where it went: the walk answers after all, unbounded
            bitsFilter = new LiveVectorBitsFilter(allowedRIDs, ordinalMap, index.vectorIndex(),
                LSMVectorIndex.supersededRIDs(overlay), guard);
            searcher = pool.borrow(pooledGraph, poolEpoch);
          } catch (final RuntimeException | Error e) {
            pool.discard(searcher);
            throw e;
          }
        }

        final GroupedSearchState state;
        // The output of every pass, for the completion of a walk that ran dry
        final List<SearchResult> passes = new ArrayList<>();
        // Issue #6559 item 1: whether a short answer is actionable depends on whether the candidate budget cut the
        // walk short while the graph still had more to give - the case raising efSearch actually fixes - or the
        // walk simply ran out of graph to visit because the corpus holds fewer than `limit` distinct groupBy values,
        // where "raise efSearch" is the wrong advice. (A walk that ran dry with rows of the graph left out is completed by
        // completeDryWalk, issue #15910.)
        //
        // Two independent signals feed that, both needed:
        //  - a pass that came back short of the beam (returned < effectiveEfSearch) means the walk hit dead ends -
        //    true even with plenty of candidateBudget left, e.g. a graph with unreachable islands (issue #3722);
        //  - examined >= graphSize after the loop, because candidateBudget is capped at graphSize (Math.min below):
        //    whenever the corpus is small enough that graphSize is the binding constraint, hitting the budget and
        //    exhausting the graph are the same event, and the last pass can still return a full beam if graphSize
        //    happens to be an exact multiple of the beam width - so a short final pass is not reliable on its own.
        boolean walkRanDry = false;
        // The caps filled in a pass that ran dry: a wider cap could still take more, so the graph is not reported as exhausted
        boolean filledByDryPass = false;
        int examined = 0;
        int visited = 0;
        boolean walked = false;
        try {
          state = new GroupedSearchState(limit, groupSize, onlyGroups, maxDistance, maxRows, allowedRIDs, groupKeyResolver,
              scorer, deltaSnapshot, candidates, guard);

          final int candidateBudget = Math.min(graphSize,
              (int) Math.min(Integer.MAX_VALUE, (long) effectiveEfSearch * GROUPED_SEARCH_CANDIDATE_BUDGET_FACTOR));

          SearchResult searchResult = firstPass != null ?
              firstPass :
              searcher.search(ssp, effectiveEfSearch, effectiveEfSearch, LSMVectorIndex.NO_SCORE_FLOOR,
                  LSMVectorIndex.NO_SCORE_FLOOR, bitsFilter);
          while (true) {
            final int returned = searchResult.getNodes().length;
            passes.add(searchResult);
            examined += returned;
            // Summed over the passes, not read off the last one: resume() continues the same walk, and it is the
            // whole walk this query paid for that the delta budget is measured against (issue #6797).
            visited += searchResult.getVisitedCount();
            admitGroupedCandidates(searchResult, ordinalMap, state, overlay);

            if (state.isFull()) {
              filledByDryPass = returned < effectiveEfSearch;
              break;
            }
            // A pass that could not fill its beam ran the candidate queue dry: the reachable graph is
            // exhausted and no further pass can add anything. This is also what makes the loop terminate -
            // every pass that does not break here grew `examined` by a full beam. Tested before the distance bound: a row the
            // walk could not reach may be within it.
            if (returned < effectiveEfSearch) {
              walkRanDry = true;
              break;
            }
            // A restricted search (issue #8002) has nothing to gain past its distance bound. Tested on the NEAREST
            // candidate of the pass, not its farthest: a resumed pass mostly moves outward, but it expands nodes the
            // previous one left on the frontier and can surface a candidate nearer than that pass's tail (see
            // finish()). Once even a pass's best is past the bound, the walk has moved beyond it.
            if (maxDistance != Float.POSITIVE_INFINITY
                && LSMVectorIndex.scoreToDistance(index.getMetadata().similarityFunction, searchResult.getNodes()[0].score) >= maxDistance)
              break;
            if (examined >= candidateBudget)
              break;

            // Each pass resolves the group key of a whole beam, one record read per candidate (issue #9896)
            guard.check();

            // resume() continues this same walk - the visited set and the candidate queue survive - so the
            // next pass returns strictly new nodes, further from the query than everything already seen.
            searchResult = searcher.resume(effectiveEfSearch, effectiveEfSearch);
          }
          walked = true;
        } finally {
          // Not handed to the next query when the guard stopped the walk halfway, see searchNeighbors
          if (walked)
            pool.release(searcher, pooledGraph, poolEpoch);
          else
            pool.discard(searcher);
        }
        index.rebuildPolicy().recordGraphWalkCost(visited);
        // examined can never exceed graphSize - every pass contributes only nodes resume() had not already visited -
        // so reaching it here means every reachable node was walked, whichever break fired.
        final boolean graphExhausted = walkRanDry || examined >= graphSize;

        // Caps left open by a walk that ran dry may be owed rows the graph could not lead it to (issue #15910), and caps it filled may
        // hold a row farther than one of those (issue #16286)
        if (walkRanDry || filledByDryPass) {
          final List<Pair<RID, Float>> everyRow = completeDryWalk(passes, examined, scorer, allowedRIDs, ordinalMap, deltaSnapshot,
              overlay, guard);
          if (everyRow != null) {
            index.metrics().incrementBruteForceScans();
            if (candidates != null)
              candidates.restart();
            final GroupedSearchState completed = new GroupedSearchState(limit, groupSize, onlyGroups, maxDistance, maxRows,
                allowedRIDs, groupKeyResolver, scorer, deltaSnapshot, candidates, guard);
            return offerScored("completed walk", everyRow, completed, limit, groupSize, guard);
          }
        }

        // The walk is over - the groups filled, the reachable graph ran out, or the candidate budget did. Whatever
        // is left in the cursor is further from the query than every graph candidate examined, so it is exactly what
        // a merged stream would offer next, and it takes whatever the cap still has free (issue #6501).
        state.drainDelta();
        if (state.mergedFromDelta() > 0)
          index.metrics().incrementGroupedSearchesMergingDelta();

        final List<Pair<RID, Float>> results = state.finish();
        if (candidates != null && !graphExhausted)
          candidates.truncated = true;

        // A restricted search is asked about groups this index may not hold at all, so coming back short is its normal
        // outcome and says nothing about efSearch. A walk widened for the BINARY rerank is measured against the groups
        // the caller asked for, not against its widened cap.
        final int requestedGroups = candidates == null ? limit : candidates.requestedGroups;
        if (onlyGroups == null && state.distinctGroups() < requestedGroups) {
          if (graphExhausted) {
            // Issue #6559 item 1/4: the walk ran the reachable graph dry rather than hitting the candidate budget -
            // raising efSearch cannot add candidates that do not exist. Counted separately so it does not pin the
            // actionable counter high on ordinary low-cardinality groupBy data.
            index.metrics().incrementGroupedSearchesGroupsUnavailable();
            LogManager.instance()
                .log(index, Level.FINE,
                    "Vector grouped search on index %s filled only %d of %d groups after %d pass(es) - the graph ran out of candidates rather than the candidate budget, so raising efSearch will not help: the corpus/allow-list has fewer than %d distinct groups",
                    index.getName(), state.distinctGroups(), requestedGroups, passes.size(), requestedGroups);
          } else {
            index.metrics().incrementGroupedSearchesShortOfLimit();
            LogManager.instance()
                .log(index, Level.FINE,
                    "Vector grouped search on index %s filled only %d of %d groups after %d pass(es) - raise efSearch for wider group coverage",
                    index.getName(), state.distinctGroups(), requestedGroups, passes.size());
          }
        }

        LogManager.instance()
            .log(index, Level.FINE,
                """
                Vector grouped search returned %d results in %d group(s) over %d pass(es) (graphSize=%d, limit=%d, \
                groupSize=%d, %d row(s) merged from a %d-entry delta buffer, skipped: %d out of bounds, \
                %d deleted/null, %d group full, %d unresolved group, %d duplicate)""",
                results.size(), state.distinctGroups(), passes.size(), graphSize, limit, groupSize, state.mergedFromDelta(),
                deltaSnapshot.size(), state.outOfBounds, state.deletedOrNull, state.groupFull, state.unresolvedGroup,
                state.duplicates);
        return results;
      });
    } finally {
      final long elapsed = System.currentTimeMillis() - startTime;
      index.metrics().addSearchLatency(elapsed);
    }
  }

  /**
   * Offers one pass of {@link LSMVectorIndex#findNeighborsFromVectorGrouped}'s search output to the group cap, interleaved with
   * whatever the delta buffer has that is at least as near (issue #6501). The nodes arrive in descending score order
   * and every pass is strictly worse than the one before it, so feeding successive passes into the same
   * {@link GroupedSearchState} keeps the whole walk in rank order: the {@code groupSize} members admitted for a group
   * really are its best, and the {@code limit} groups admitted really are the nearest.
   */
  private void admitGroupedCandidates(final SearchResult searchResult, final int[] ordinalToVectorId,
      final GroupedSearchState state, final TransactionVectorOverlay overlay) {
    for (final SearchResult.NodeScore nodeScore : searchResult.getNodes()) {
      if (state.isFull())
        return;
      final int ordinal = nodeScore.node;
      if (ordinal < 0 || ordinal >= ordinalToVectorId.length) {
        state.outOfBounds++;
        continue;
      }
      final int vectorId = ordinalToVectorId[ordinal];
      final RID rid = index.vectorIndex().getRid(vectorId);
      if (rid == null) {
        state.deletedOrNull++;
        continue;
      }
      // The committed vector of a row the calling transaction superseded (issue #7378). Counted with the deleted
      // rows because that is what it is from this walk's point of view: a node whose row the answer must not carry.
      if (overlay != null && overlay.supersedes(rid)) {
        state.deletedOrNull++;
        continue;
      }
      final float distance = LSMVectorIndex.scoreToDistance(index.getMetadata().similarityFunction, nodeScore.score);

      // Everything in the delta buffer at least as near as this graph candidate outranks it, so it goes first. Ties
      // go to the buffer, which is also what makes the duplicate check inside admit() see the pair adjacently.
      state.drainDeltaUpTo(distance);
      if (state.isFull())
        return;

      // Defensive post-filter: JVector may include the entry node despite Bits, and the LiveVectorBitsFilter has
      // already enforced the liveness + RID-whitelist contract, so we only need to re-check the RID whitelist here
      // for parity with findNeighborsFromVector.
      state.admit(rid, vectorId, distance);
    }
  }

  /**
   * Every row of the graph a walk that ran dry owes its caps, nearest first: the rows its passes returned, and the ones they left
   * out, scored here (issue #15910). Null when the walk left none out, which is what a healthy graph answers.
   * <p>
   * A walk follows directed edges from the few nodes its descent ends on, so it cannot return a node of layer 0 those do not lead
   * to, and JVector drops for good a candidate that ties with the worst one it keeps, in the layers above as well. Both are rare
   * until many vectors score alike, as the one-bit codes of a BINARY index of few dimensions do. A node no layer leads to is
   * served from the delta buffer, which the caller merges, and is not counted as left out.
   * <p>
   * The caps are first-come-first-served, so the caller has to offer these rows from the start: appended to what the walk already
   * offered, a nearer row would find its slot taken. The rows the walk returned keep the score it gave them. The cost is one look
   * at each ordinal the walk did not return, which a walk that ran dry has mostly paid already, and one vector for each row left out.
   */
  private List<Pair<RID, Float>> completeDryWalk(final List<SearchResult> passes, final int returned, final CandidateScorer scorer,
      final Set<RID> allowedRIDs, final int[] ordinalMap, final List<DeltaVectorEntry> deltaSnapshot,
      final TransactionVectorOverlay overlay, final WorkGuard guard) {
    if (returned >= ordinalMap.length)
      return null;

    final BitSet offered = new BitSet(ordinalMap.length);
    for (final SearchResult pass : passes)
      for (final SearchResult.NodeScore node : pass.getNodes())
        offered.set(node.node);

    final RidHashSet buffered = new RidHashSet(deltaSnapshot.size());
    for (final DeltaVectorEntry entry : deltaSnapshot)
      buffered.add(entry.rid);

    final List<Pair<RID, Float>> rows = new ArrayList<>();
    int looked = 0;
    for (int ordinal = offered.nextClearBit(0); ordinal < ordinalMap.length; ordinal = offered.nextClearBit(ordinal + 1)) {
      guard.checkPeriodically(++looked);
      exactScan.scoreOrdinal(ordinal, scorer, allowedRIDs, rows, ordinalMap, buffered, overlay);
    }
    if (rows.isEmpty())
      return null;
    LogManager.instance()
        .log(index, Level.FINE, "Vector grouped search on index %s: the walk returned %d rows and left out %d, scored directly",
            index.getName(), returned, rows.size());

    final VectorLocationIndex locations = index.vectorIndex();
    for (final SearchResult pass : passes)
      for (final SearchResult.NodeScore node : pass.getNodes()) {
        if (node.node >= ordinalMap.length)
          continue;
        final int vectorId = ordinalMap[node.node];
        final RID rid = locations.getRid(vectorId);
        if (rid != null && (overlay == null || !overlay.supersedes(rid)))
          rows.add(index.scoredNeighbor(rid, vectorId, locations,
              LSMVectorIndex.scoreToDistance(index.getMetadata().similarityFunction, node.score)));
      }
    rows.sort(Comparator.comparing(Pair::getSecond));
    return rows;
  }

  /**
   * Answers a grouped search by its pre-filter plan (issue #6514).
   */
  private List<Pair<RID, Float>> answerGroupedByPreFilter(final PreFilterPlan preFilter, final CandidateScorer scorer,
      final int limit, final int groupSize, final Set<Object> onlyGroups, final float maxDistance, final int maxRows,
      final Function<RID, Object> groupKeyResolver, final int[] ordinalMap,
      final List<DeltaVectorEntry> deltaSnapshot, final TransactionVectorOverlay overlay, final GroupedCandidates candidates,
      final WorkGuard guard) {
    index.metrics().incrementPreFilterSearches();
    if (preFilter.scored().isEmpty())
      return Collections.emptyList();
    return preFilterGrouped(scorer, limit, groupSize, onlyGroups, maxDistance, maxRows, preFilter, groupKeyResolver,
        ordinalMap, deltaSnapshot, overlay, candidates, guard);
  }

  /**
   * Pre-filter plan for {@link LSMVectorIndex#findNeighborsFromVectorGrouped} (issue #6514), the group-aware counterpart of the
   * issue #6502 plan in {@link LSMVectorIndex#findNeighborsFromVector}: below the same selectivity threshold, resolve the
   * allow-list to its ordinals and score them directly instead of paying for a {@code Bits}-filtered HNSW walk that
   * gets more expensive, not less, as the allow-list narrows.
   * <p>
   * This cannot be a call to {@link VectorExactScan#bruteForceScan} - that method is exact-score/ungrouped-only, and truncates to
   * {@code k} before the caller ever sees which group a row belongs to, which is exactly the information the group
   * cap needs. So every allow-listed candidate is scored and dedup'd through {@link VectorExactScan#scoreOrdinal} (unbounded, no
   * {@code k} truncation), sorted once, and then walked in rank order through the same
   * {@link GroupedSearchState#admit} bookkeeping {@link #admitGroupedCandidates} applies to graph-walk output - the
   * two plans can therefore never disagree about which candidates the group cap keeps.
   * <p>
   * Like the graph-walk path it merges the delta buffer into the same rank-ordered stream (issue #6501).
   * Merging matters more here, not less: an allow-list is usually a set of records the caller just wrote, so "narrow
   * enough to reach this plan" and "still in the delta buffer" are the same query, and this plan used to answer it
   * empty.
   * <p>
   * The candidates an index listed for a predicate it does not answer whole are scored without a test, and admitted as
   * members only: {@link GroupedSearchState#admit} tests each in rank order, so a record is loaded only for a candidate the
   * walk reaches (issue #10921).
   */
  private List<Pair<RID, Float>> preFilterGrouped(final CandidateScorer scorer, final int limit, final int groupSize,
      final Set<Object> onlyGroups, final float maxDistance, final int maxRows, final PreFilterPlan preFilter,
      final Function<RID, Object> groupKeyResolver, final int[] ordinalMap, final List<DeltaVectorEntry> deltaSnapshot,
      final TransactionVectorOverlay overlay, final GroupedCandidates rerankCandidates, final WorkGuard guard) {
    return scanGrouped("pre-filter", scorer, limit, groupSize, onlyGroups, maxDistance, maxRows,
        exactScan.collectAllowedOrdinals(preFilter.scored(), ordinalMap), preFilter.scored(), preFilter.members(), groupKeyResolver,
        ordinalMap, deltaSnapshot, overlay, rerankCandidates, guard);
  }

  /**
   * The grouped search answered by scoring {@code candidates} directly instead of walking the graph, shared by the pre-filter
   * plan ({@link #preFilterGrouped}) and the exact scan of a small graph (issue #15423): every candidate in {@code scored} is
   * scored, the rows are sorted once, and offered nearest first to the group cap, with the delta buffer merged into the same
   * stream. {@code members} is the set a row must belong to to be admitted.
   *
   * @param plan the name of the plan, for the log
   */
  private List<Pair<RID, Float>> scanGrouped(final String plan, final CandidateScorer scorer, final int limit, final int groupSize,
      final Set<Object> onlyGroups, final float maxDistance, final int maxRows, final int[] candidates, final Set<RID> scoredRIDs,
      final Set<RID> members, final Function<RID, Object> groupKeyResolver, final int[] ordinalMap,
      final List<DeltaVectorEntry> deltaSnapshot, final TransactionVectorOverlay overlay, final GroupedCandidates rerankCandidates,
      final WorkGuard guard) {
    final RidHashSet seenRIDs = new RidHashSet(candidates.length);
    final List<Pair<RID, Float>> scored = new ArrayList<>(candidates.length);
    for (int i = 0; i < candidates.length; i++) {
      guard.checkPeriodically(i);
      exactScan.scoreOrdinal(candidates[i], scorer, scoredRIDs, scored, ordinalMap, seenRIDs, overlay);
    }
    scored.sort(Comparator.comparing(Pair::getSecond));
    final GroupedSearchState state = new GroupedSearchState(limit, groupSize, onlyGroups, maxDistance, maxRows, members,
        groupKeyResolver, scorer, deltaSnapshot, rerankCandidates, guard);
    return offerScored(plan, scored, state, limit, groupSize, guard);
  }

  /**
   * Offers {@code scored}, every row of the graph a plan can answer with sorted nearest first, to the group cap of
   * {@code state}, which no row was offered to yet, with the delta buffer merged into the same stream.
   */
  private List<Pair<RID, Float>> offerScored(final String plan, final List<Pair<RID, Float>> scored, final GroupedSearchState state,
      final int limit, final int groupSize, final WorkGuard guard) {
    int offered = 0;
    for (final Pair<RID, Float> candidate : scored) {
      // The group key of each candidate costs a record read
      guard.checkPeriodically(++offered);
      if (state.isFull() || candidate.getSecond() >= state.maxDistance)
        break;
      state.drainDeltaUpTo(candidate.getSecond());
      if (state.isFull())
        break;
      state.admit(candidate.getFirst(), LSMVectorIndex.scoredVectorIdOf(candidate), candidate.getSecond());
    }
    // Whatever the allow-list still has in the delta buffer is further away than every ordinal scored above, so it
    // comes last - the same place the graph-walk plan puts it.
    state.drainDelta();
    if (state.mergedFromDelta() > 0)
      index.metrics().incrementGroupedSearchesMergingDelta();

    final int requestedGroups = state.rerankCandidates == null ? limit : state.rerankCandidates.requestedGroups;
    if (state.onlyGroups == null && state.distinctGroups() < requestedGroups) {
      // Issue #6559 item 1: this plan has no efSearch/candidate-budget concept at all - every allow-listed candidate
      // is scored up front - so a shortfall here is never the "raise efSearch" case groupedSearchesShortOfLimit
      // means on the graph-walk plan. It counts under groupedSearchesGroupsUnavailable instead, alongside that
      // plan's own non-actionable exhaustion case.
      index.metrics().incrementGroupedSearchesGroupsUnavailable();
      // Deliberately not claiming this is "expected": that is only true when the scored set itself is under limit.
      // An allow-list wide enough to clear limit can still land here if its candidates cluster into fewer than
      // limit distinct groups, or enough of them fail group-key resolution - the summary log line below breaks the
      // candidate count out against groupFull/unresolvedGroup, which is what actually tells the two apart.
      LogManager.instance()
          .log(index, Level.FINE,
              """
              Vector grouped %s search on index %s filled only %d of %d groups from %d \
              candidate(s) (%d scored from the graph, %d from the delta buffer) - either the candidates themselves are \
              fewer than %d distinct groups, or they cluster into fewer than %d groups; see the result \
              summary below for which""",
              plan, index.getName(), state.distinctGroups(), requestedGroups, scored.size() + state.deltaCandidates(), scored.size(),
              state.deltaCandidates(), requestedGroups, requestedGroups);
    }

    LogManager.instance()
        .log(index, Level.FINE,
            """
            Vector grouped %s search returned %d results in %d group(s) over %d graph candidate(s) and \
            %d delta candidate(s) (limit=%d, groupSize=%d, %d row(s) merged from the delta buffer, skipped: \
            %d group full, %d unresolved group, %d duplicate)""",
            plan, state.results().size(), state.distinctGroups(), scored.size(), state.deltaCandidates(), limit, groupSize,
            state.mergedFromDelta(), state.groupFull, state.unresolvedGroup, state.duplicates);
    return state.finish();
  }

  /**
   * Offers every vector to the group cap, nearest first. A full group turns rows away, so no number of nearest rows is known to
   * be enough: the cap decides how far into them the search walks.
   */
  private void scanGroupedWithoutGraph(final GroupedSearchState state, final float[] queryVector, final Set<RID> allowedRIDs,
      final float maxDistance, final WorkGuard guard) {
    final int[] ordinalMap = index.ordinalToVectorId();
    final VectorLocationIndex locations = index.vectorIndex();
    final ScoredCandidateCursor nearest = exactScan.scoreAllVectors(queryVector, ordinalMap, allowedRIDs, guard);
    for (int polled = 0; !nearest.isEmpty() && !state.isFull(); polled++) {
      guard.checkPeriodically(polled);
      final float distance = nearest.peekDistance();
      if (distance >= maxDistance)
        break;
      final int vectorId = ordinalMap[nearest.poll()];
      final RID rid = locations.getRid(vectorId);
      if (rid != null)
        state.admit(rid, vectorId, distance);
    }
  }

  /**
   * Scores the delta buffer for one grouped query and returns it as a rank-ordered cursor, or {@code null} when
   * there is nothing in it this query can use (issue #6501).
   * <p>
   * The whole buffer is scored, not a top-k slice of it: see {@link ScoredCandidateCursor}'s javadoc for why the
   * group cap makes a bounded heap lose rows the answer needs. Scoring an entry that still carries its payload
   * allocates nothing - delta entries are stored already converted to {@link VectorFloat} for exactly this reason
   * (issue #5391) - and the two arrays handed to the cursor are the only per-query allocation, at 8 bytes per
   * buffered vector. An entry whose payload the heap budget declined costs a page read and one conversion of its
   * own (issue #7357).
   */
  private ScoredCandidateCursor scoreDeltaCandidates(final CandidateScorer scorer, final Set<RID> allowedRIDs,
      final List<DeltaVectorEntry> deltaSnapshot, final WorkGuard guard) {
    // No overlay parameter here on purpose: `deltaSnapshot` is already the merged view. The grouped search takes it
    // once, at the top of findNeighborsFromVectorGrouped, and hands the same list to every plan and to the
    // GroupedSearchState that indexes back into it by position - so the calling transaction's own pending rows
    // arrive here as ordinary entries (issue #7378), carrying PENDING_VECTOR_ID, which is what the isTombstoned()
    // guard below is for.
    final int buffered = deltaSnapshot.size();
    if (buffered == 0)
      return null;

    final float[] distances = new float[buffered];
    final int[] positions = new int[buffered];
    // Hoisted for the same reason mergeWithDeltaScan hoists them (issue #6797): this loop runs once per buffered
    // vector per grouped query, and vectorIndex() is a volatile read behind a materialization check while
    // isDeleted() is a hash lookup that an index carrying no tombstones can never answer true.
    final VectorLocationIndex locations = index.vectorIndex();
    final boolean anyDeleted = locations.getDeletedCount() > 0;
    final boolean filtered = allowedRIDs != null && !allowedRIDs.isEmpty();
    final VectorSimilarityFunction similarity = index.getMetadata().similarityFunction;
    int kept = 0;
    for (int i = 0; i < buffered; i++) {
      // The search's bound, as in mergeWithDeltaScan (issue #11110)
      if (guard != null)
        guard.checkPeriodically(i + 1);
      final DeltaVectorEntry entry = deltaSnapshot.get(i);
      if (filtered && !allowedRIDs.contains(entry.rid))
        continue;
      // The same tombstone check mergeWithDeltaScan applies, asked of the tombstone set for the same reason - see
      // its javadoc for why a resident location cannot answer it and why it stays despite being unreachable today.
      if (anyDeleted && VectorExactScan.isTombstoned(entry.vectorId, locations))
        continue;
      // Read back when the buffer declined to keep the payload, skipped when even that fails - the same answer
      // mergeWithDeltaScan gives, for the same reason (issue #7357).
      final float score = scorer.delta(entry);
      if (Float.isNaN(score))
        continue;
      distances[kept] = LSMVectorIndex.scoreToDistance(similarity, score);
      positions[kept] = i;
      kept++;
    }
    // `kept`, not `buffered`: the entries an allow-list or a tombstone rejected were never compared, and the
    // amortization guard has to be charged for comparisons actually performed - see mergeWithDeltaScan.
    index.rebuildPolicy().recordDeltaScanWork(kept);
    return kept == 0 ? null : new ScoredCandidateCursor(distances, positions, kept);
  }

  /** The ordinals {@code 0..count-1}, ascending: the candidates of a scan of the whole graph. */
  private static int[] allOrdinals(final int count) {
    final int[] ordinals = new int[count];
    for (int i = 0; i < count; i++)
      ordinals[i] = i;
    return ordinals;
  }

  /** {@code a * b} for non-negative operands, saturated at {@link Integer#MAX_VALUE} instead of overflowing. */
  private static int saturatedIntProduct(final long a, final long b) {
    return (int) Math.min(Integer.MAX_VALUE, b != 0 && a > Long.MAX_VALUE / b ? Long.MAX_VALUE : a * b);
  }

  /**
   * What the widened walk of {@link #rerankedGroupedSearch} hands back besides its rows. {@code requestedGroups} is the
   * caller's own {@code limit}, the one the "short of limit" metrics are about, not the widened cap the walk ran with.
   */
  private static final class GroupedCandidates {
    private final int          requestedGroups;
    /** The group key of each row the walk admitted, in admission order: the walk's rows are left in that order too. */
    private final List<Object> groupKeys = new ArrayList<>();
    /**
     * Whether the walk stopped before it had seen every candidate it could reach: a widened cap turned away a candidate
     * of a group it could have held once the {@link #spareRows} ran out, the caps filled, or the candidate budget ended
     * the walk. Only then can a wider walk find candidates this one did not offer. Not set by a cap alone that is not
     * the reason: a key outside the groups of a restricted search is refused whatever the cap.
     */
    private       boolean      truncated;
    /**
     * The rows the ungrouped search reranks (issue #14916). The walk is offered at least as many before it stops on
     * filled caps, and keeps up to as many of the candidates the widened caps turn away, so that a group whose nearest
     * members come late in the one-bit order still has them reranked.
     */
    private final int          minRows;
    /** What is left of {@link #minRows} for candidates the widened caps turn away. */
    private       int          spareRows;

    private GroupedCandidates(final int requestedGroups, final int minRows) {
      this.requestedGroups = requestedGroups;
      this.minRows = minRows;
      this.spareRows = minRows;
    }

    /** Forgets what was offered, before the rows are offered again from the start (issue #15910). */
    private void restart() {
      groupKeys.clear();
      truncated = false;
      spareRows = minRows;
    }
  }

  /**
   * Everything one grouped query accumulates: the per-group cap, the rows admitted so far, the delta buffer merged
   * into the candidate stream (issue #6501), and the per-query skip counters.
   * <p>
   * One object rather than eight parameters because the two plans that can answer a grouped query - the graph walk
   * of {@link LSMVectorIndex#findNeighborsFromVectorGrouped} and the narrow-allow-list plan of {@link #preFilterGrouped} - have to
   * agree on every one of them, and while they travelled positionally the two call sites could drift apart in
   * silence. The only thing a plan now chooses is the order it offers candidates in; what "admit" means is here, and
   * is the same for both.
   * <p>
   * Candidates must be offered in ascending distance order, for the reason {@link GroupAdmissionState} documents:
   * the cap is first-come-first-served, so only a rank-ordered stream makes "first" mean "nearest".
   * <p>
   * Query-scoped, never shared, never thread-safe.
   */
  private final class GroupedSearchState {
    private final Set<RID>               allowedRIDs;
    private final Function<RID, Object>  groupKeyResolver;
    private final GroupAdmissionState    groups;
    private final Set<Object>            onlyGroups;
    /** Rows at or beyond this distance are never admitted (issue #8002); positive infinity for no bound. */
    private final float                  maxDistance;
    private final List<Pair<RID, Float>> results;

    // The delta buffer, scored once and drained in rank order. The cursor's payloads are positions in the snapshot,
    // which is pinned for the life of the query. Null when the buffer held nothing this query could use.
    private final List<DeltaVectorEntry> deltaSnapshot;
    private final ScoredCandidateCursor  deltaCursor;
    private final int                    deltaCandidates;

    // Only allocated when a delta merge is actually running. The merge is the one thing that can offer the same RID
    // twice - a vector left unreachable by a rebuild is re-queued into the buffer while its graph node survives (see
    // buildGraphFromScratch) - and a query with nothing to merge should not pay for a set that can never fire.
    private final RidHashSet admitted;

    // Null unless the walk feeds the BINARY rerank (issue #9633), which needs the group key of every admitted row.
    private final GroupedCandidates rerankCandidates;

    private int outOfBounds;
    private int deletedOrNull;
    private int groupFull;
    private int unresolvedGroup;
    private int duplicates;
    private int fromDelta;
    /** Candidates with a resolved group key offered to the cap, admitted or not. */
    private int offered;

    private GroupedSearchState(final int limit, final int groupSize, final Set<Object> onlyGroups, final float maxDistance,
        final int maxRows, final Set<RID> allowedRIDs, final Function<RID, Object> groupKeyResolver,
        final CandidateScorer scorer, final List<DeltaVectorEntry> deltaSnapshot, final GroupedCandidates rerankCandidates,
        final WorkGuard guard) {
      this.allowedRIDs = allowedRIDs;
      this.onlyGroups = onlyGroups;
      this.rerankCandidates = rerankCandidates;
      this.groupKeyResolver = groupKeyResolver;
      this.groups = onlyGroups == null ? new GroupAdmissionState(limit, groupSize) : new GroupAdmissionState(onlyGroups, groupSize);
      this.maxDistance = maxDistance;
      // maxRows, not limit * groupSize: the caller has already clamped that product in long and to what the index
      // can address (issue #6066) - recomputing it here in int would reopen the same overflow the caller closed.
      this.results = new ArrayList<>(maxRows);
      this.deltaSnapshot = deltaSnapshot;
      this.deltaCursor = scoreDeltaCandidates(scorer, allowedRIDs, deltaSnapshot, guard);
      this.deltaCandidates = deltaCursor == null ? 0 : deltaCursor.size();
      this.admitted = deltaCursor == null ? null : new RidHashSet(maxRows);
    }

    private boolean isFull() {
      // The BINARY rerank walks on past filled caps until it was offered the rows the ungrouped search would rerank: a
      // restricted search fills its few groups long before that (issue #14916)
      return groups.isFull() && (rerankCandidates == null || offered >= rerankCandidates.minRows);
    }

    private int distinctGroups() {
      return groups.distinctGroups();
    }

    private boolean mergesDelta() {
      return deltaCursor != null;
    }

    /** Delta candidates this query could have used, before the cap decided how many of them it actually wanted. */
    private int deltaCandidates() {
      return deltaCandidates;
    }

    /** Rows of the answer that came out of the delta buffer rather than the graph. */
    private int mergedFromDelta() {
      return fromDelta;
    }

    private List<Pair<RID, Float>> results() {
      return results;
    }

    /**
     * Offers one candidate to the cap. Both plans reach the cap through here - the RID-whitelist re-check, the
     * duplicate check, the group-key resolution and its failure handling, and the cap itself - so the graph-walk and
     * pre-filter plans cannot answer the same grouped query differently depending only on which one a narrow
     * allow-list happened to route to.
     */
    private void admit(final RID rid, final int vectorId, final float distance) {
      if (distance >= maxDistance)
        return;
      // Redundant for two of the three sources - scoreDeltaCandidates filters the cursor on the way in, and
      // preFilterGrouped's scoreOrdinal filtered before it sorted - and kept anyway, at one hash lookup per
      // candidate. Making it conditional on where the candidate came from is how the whitelist ends up enforced on
      // some paths and not others, which is the class of divergence this whole object exists to prevent.
      if (allowedRIDs != null && !allowedRIDs.isEmpty() && !allowedRIDs.contains(rid))
        return;

      // Caught before the cap sees it, so a row offered by both sides of the merge never spends two group slots. A
      // candidate the cap REJECTED is deliberately not remembered: the cap only ever gets fuller, so a second offer
      // of it is rejected again anyway, and remembering it would cost a set entry per skipped row.
      if (admitted != null && admitted.contains(rid)) {
        duplicates++;
        return;
      }

      final Object groupKey;
      try {
        groupKey = groupKeyResolver.apply(rid);
      } catch (final RuntimeException e) {
        // Same verdict the traversal-integrated filter gave an unresolvable candidate: drop it. Counted apart from
        // the cap hits so the log does not read a resolver fault as a full group.
        unresolvedGroup++;
        return;
      }
      // A record the resolver could not read right now (issue #10002) gets the same verdict, and must not reach the cap
      // below: it would read there as a full group and mark a BINARY rerank walk truncated for nothing.
      if (groupKey == GroupAdmissionState.UNRESOLVED) {
        unresolvedGroup++;
        return;
      }
      offered++;
      if (!groups.admit(groupKey)) {
        // A cap, not the restriction to a group set, turned the candidate away: a wider cap would have kept it. The BINARY
        // rerank keeps it while it has spare rows, since the one-bit order may have sent a group's nearest members past
        // its widened cap (issue #14916)
        final boolean capped = rerankCandidates != null && (onlyGroups == null || onlyGroups.contains(groupKey));
        if (!capped || rerankCandidates.spareRows == 0) {
          groupFull++;
          if (capped)
            rerankCandidates.truncated = true;
          return;
        }
        rerankCandidates.spareRows--;
      }

      if (admitted != null)
        admitted.add(rid);
      results.add(index.scoredNeighbor(rid, vectorId, index.vectorIndex(), distance));
      if (rerankCandidates != null)
        rerankCandidates.groupKeys.add(groupKey);
    }

    /**
     * Offers every delta candidate at least as near as {@code distance} to the cap, in rank order. Called just
     * before each graph candidate, so the two streams interleave by distance rather than one being appended to the
     * other - which is the whole point: the cap is first-come-first-served, so appending in either direction hands
     * a group slot to a row that did not earn it.
     */
    private void drainDeltaUpTo(final float distance) {
      if (deltaCursor == null)
        return;
      while (!deltaCursor.isEmpty() && deltaCursor.peekDistance() <= distance) {
        if (isFull())
          return;
        final float candidateDistance = deltaCursor.peekDistance();
        final int before = results.size();
        final DeltaVectorEntry entry = deltaSnapshot.get(deltaCursor.poll());
        admit(entry.rid, entry.vectorId, candidateDistance);
        if (results.size() > before)
          fromDelta++;
      }
    }

    /** Drains the rest of the buffer, for the point at which no graph candidate can outrank what is left. */
    private void drainDelta() {
      drainDeltaUpTo(Float.POSITIVE_INFINITY);
    }

    /**
     * Sorts the admitted rows and hands them over. The passes of a resumed walk are each score-ordered and start
     * below where the previous one stopped, so the rows are collected in rank order already - with one exception: a
     * resumed pass expands nodes the previous one left on the frontier, and a neighbour of a mediocre node can
     * outrank the worst row already admitted. That is the same greedy-stop approximation the ungrouped path lives
     * with, and it is far too rare to justify buffering every candidate and sorting before the cap; but the return
     * contract says "ascending by distance", so make it true. At most {@code limit * groupSize} entries, so the sort
     * is free.
     */
    private List<Pair<RID, Float>> finish() {
      if (rerankCandidates != null) {
        if (isFull())
          rerankCandidates.truncated = true;
        // Left in admission order, aligned with rerankCandidates.groupKeys: the rerank orders them on exact distances
        return results;
      }
      results.sort(Comparator.comparing(Pair::getSecond));
      return results;
    }
  }
}
