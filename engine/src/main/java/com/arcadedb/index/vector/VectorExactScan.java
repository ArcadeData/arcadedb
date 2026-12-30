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
import com.arcadedb.index.vector.VectorScorers.CandidateScorer;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.utility.Pair;
import com.arcadedb.utility.RidHashSet;
import com.arcadedb.utility.VectorApiSupport;
import io.github.jbellis.jvector.graph.RandomAccessVectorValues;
import io.github.jbellis.jvector.graph.similarity.ScoreFunction;
import io.github.jbellis.jvector.quantization.ImmutablePQVectors;
import io.github.jbellis.jvector.quantization.PQVectors;
import io.github.jbellis.jvector.quantization.ProductQuantization;
import io.github.jbellis.jvector.vector.VectorSimilarityFunction;
import io.github.jbellis.jvector.vector.types.ByteSequence;
import io.github.jbellis.jvector.vector.types.VectorFloat;
import io.github.jbellis.jvector.vector.types.VectorTypeSupport;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Set;

/**
 * The answers of one {@link LSMVectorIndex} that compare the query with candidates one by one instead of walking the graph: the scan of
 * the delta buffer every search merges, the brute-force scan that completes or replaces a walk, and the pre-filter plan that scores a
 * narrow allow-list directly.
 * <p>
 * It reaches the index only through methods and takes no lock: the caller holds the read lock and passes the ordinal map it pinned
 * with the graph, which a rebuild may replace (issue #4581). Moved unchanged out of {@link LSMVectorIndex} (#15592).
 */
final class VectorExactScan {
  private static final VectorTypeSupport vts = VectorApiSupport.jvectorProvider().getVectorTypeSupport();

  private final LSMVectorIndex index;
  private final VectorScorers  scorers;

  VectorExactScan(final LSMVectorIndex index, final VectorScorers scorers) {
    this.index = index;
    this.scorers = scorers;
  }

  /**
   * Whether {@code vectorId} is a tombstoned id of the committed index.
   * <p>
   * A row the calling transaction has queued but not yet committed carries {@code PENDING_VECTOR_ID}: ids are
   * minted by {@code allocateVectorId()} during commit replay, so it has none, and asking the tombstone set about
   * a placeholder would be asking the committed index about a row it has never seen (issue #7378).
   */
  static boolean isTombstoned(final int vectorId, final VectorLocationIndex locations) {
    return vectorId != TransactionVectorOverlay.PENDING_VECTOR_ID && locations.isDeleted(vectorId);
  }

  /**
   * Brute-force scan of delta vectors (inserted since last graph rebuild) and merge with graph search results.
   * <p>
   * The delta buffer holds every vector ingested since the last graph rebuild, so under sustained ingestion it
   * can grow to hundreds of thousands of entries. The scan therefore keeps a bounded top-k heap and prunes on
   * the current k-th distance instead of appending every candidate and sorting the whole list: allocation is
   * O(k) per query rather than O(delta), and the sort is O(delta log k) rather than O(delta log delta)
   * (issue #5391). Scoring an entry that still carries its payload allocates nothing at all; one whose payload
   * the buffer's heap budget declined costs a page read and one conversion here instead (issue #7357).
   * <p>
   * The scan honours the search's {@code guard} (issue #11110), as the graph walk does through
   * {@link LiveVectorBitsFilter}: it tests the allow-list once per buffered entry, and the buffer is not only the
   * vectors written since the last build but also every vector a build left unreachable, so a walk that ends early
   * hands the rest of the search to this loop. {@code null} for a scan nothing can stop.
   */
  void mergeWithDeltaScan(final VectorFloat<?> queryVectorFloat, final int k,
      final Set<RID> allowedRIDs, final List<Pair<RID, Float>> results, final TransactionVectorOverlay overlay,
      final WorkGuard guard) {
    // The buffer as the calling transaction sees it: its own uncommitted rows appended, the rows it superseded
    // dropped (issue #7378). Without an overlay this is the plain volatile snapshot and costs nothing extra.
    mergeWithDeltaScan(queryVectorFloat, k, allowedRIDs, results, index.mergedDelta(overlay), guard);
  }

  /** {@link #mergeWithDeltaScan} scoring the buffer with {@code scorer}, the scorer of the search it merges into. */
  private void mergeWithDeltaScan(final CandidateScorer scorer, final int k, final Set<RID> allowedRIDs,
      final List<Pair<RID, Float>> results, final TransactionVectorOverlay overlay, final WorkGuard guard) {
    mergeWithDeltaScan(scorer, k, allowedRIDs, results, index.mergedDelta(overlay), guard);
  }

  /**
   * {@link #mergeWithDeltaScan}'s body, over a buffer view the caller has already merged. Separate so a caller
   * that needs the merged list for itself - {@link #mergeWithDeltaScanApproximate}, which walks it again to resolve
   * the rows this scan admitted - does not pay for {@code augment()} twice per search: it is a pass over the whole
   * committed buffer plus an allocation sized to it, on the path whose contract is microseconds.
   */
  private void mergeWithDeltaScan(final VectorFloat<?> queryVectorFloat, final int k,
      final Set<RID> allowedRIDs, final List<Pair<RID, Float>> results, final List<DeltaVectorEntry> currentDelta,
      final WorkGuard guard) {
    mergeWithDeltaScan(scorers.exactScorer(queryVectorFloat, null), k, allowedRIDs, results, currentDelta, guard);
  }

  void mergeWithDeltaScan(final CandidateScorer scorer, final int k,
      final Set<RID> allowedRIDs, final List<Pair<RID, Float>> results, final List<DeltaVectorEntry> currentDelta,
      final WorkGuard guard) {
    if (currentDelta.isEmpty() || k <= 0)
      return;

    // Collect already-seen RIDs from graph results to avoid duplicates
    final RidHashSet seenRIDs = new RidHashSet(results.size());
    for (final Pair<RID, Float> r : results)
      seenRIDs.add(r.getFirst());

    // Max-heap on distance: the head is the current worst kept candidate, so the k-th best distance is O(1)
    // to read and the worst entry is O(log k) to evict.
    final PriorityQueue<Pair<RID, Float>> best = new PriorityQueue<>(Math.max(1, k),
        (a, b) -> Float.compare(b.getSecond(), a.getSecond()));
    best.addAll(results);
    while (best.size() > k)
      best.poll();

    // Hoisted out of the loop, all three of them, because this loop runs once per buffered vector per query and
    // the buffer reaches tens of thousands of entries (issue #6797):
    //  - vectorIndex() is a volatile read behind a materialization check, and one snapshot is also more correct
    //    than one read per entry - the tombstone question has to be asked of a single generation;
    //  - an index with no tombstones at all cannot answer isDeleted() true for anything, so the per-entry hash
    //    lookup can be skipped outright rather than performed and discarded;
    //  - the allow-list test is two branches when there is no allow-list, which is the common case.
    final VectorLocationIndex locations = index.vectorIndex();
    final boolean anyDeleted = locations.getDeletedCount() > 0;
    final boolean filtered = allowedRIDs != null && !allowedRIDs.isEmpty();
    final VectorSimilarityFunction similarity = index.getMetadata().similarityFunction;

    // The k-th best distance, kept unboxed. Reading it off the heap head per entry costs a pointer chase into a
    // Pair plus a Float unbox, which on a scan this long is not free.
    boolean heapFull = best.size() >= k;
    float worst = heapFull ? best.peek().getSecond() : Float.POSITIVE_INFINITY;

    boolean added = false;
    int compared = 0;
    int scanned = 0;
    for (final DeltaVectorEntry delta : currentDelta) {
      if (guard != null)
        guard.checkPeriodically(++scanned);
      if (filtered && !allowedRIDs.contains(delta.rid))
        continue;

      // An entry that still carries its payload takes exactly the path it always did. One whose payload the heap
      // budget declined costs a page read to score (issue #7357), which inverts the ordering argument below: a
      // read is orders of magnitude dearer than the two hash lookups, so for THAT entry they are worth asking
      // first even though they cannot change the admitted set. An entry that cannot be read back at all is
      // skipped like a tombstoned one, rather than scored against a vector that is not its own.
      if (delta.vector == null && (seenRIDs.contains(delta.rid) || (anyDeleted && isTombstoned(delta.vectorId, locations))))
        continue;
      final float score = scorer.delta(delta);
      if (Float.isNaN(score))
        continue;

      compared++;
      final float distance = LSMVectorIndex.scoreToDistance(similarity, score);

      // Prune before allocating: a candidate no better than the current k-th best cannot make the result set.
      // This is also why the two hash lookups below sit AFTER the prune rather than before it, where they used to
      // be: they are per-entry random memory accesses that only matter for a candidate that is actually going to
      // be admitted, and the prune rejects all but a handful of entries. The admitted set is identical either way
      // - the heap only advances when an entry is added, and neither check can make an entry admissible.
      if (heapFull && distance >= worst)
        continue;

      // Already returned by the graph walk. Reachable: a rebuild that leaves a node unreachable re-queues its
      // vector into the buffer while the node itself stays in the graph (see buildGraphFromScratch), so the same
      // RID can be offered by both sides of this merge.
      if (seenRIDs.contains(delta.rid))
        continue;

      // Check if deleted after being added to delta.
      //
      // Asked of the tombstone set, because a resident location cannot answer it: since issue #5516 a tombstoned
      // id keeps no location at all, so the `getLocation(id) != null && loc.deleted` this replaces was
      // permanently false and this guard did nothing at all.
      //
      // It is unreachable today for a second, better reason: remove() purges the delta buffer of every entry for
      // the RID it deletes, so no delta entry survives its own deletion on any path a test can drive - forcing a
      // tombstone in behind the buffer only makes the next rebuild republish the live entry the pages still
      // carry. It stays anyway, at the price of one bit, because it is what the line above says it does and
      // because the buffer and the tombstone set are maintained by different code paths.
      if (anyDeleted && isTombstoned(delta.vectorId, locations))
        continue;

      best.add(index.scoredNeighbor(delta.rid, delta.vectorId, locations, distance));
      if (best.size() > k)
        best.poll();
      heapFull = best.size() >= k;
      if (heapFull)
        worst = best.peek().getSecond();
      added = true;
    }

    // Counted, not assumed to be the buffer size: an allow-list rejects entries before they are ever compared,
    // and charging the amortization guard for work no core performed would make it rebuild sooner than the CPU
    // it is trading against justifies. The prune above is not subtracted - it skips the allocation, not the
    // comparison, which is the expensive half.
    index.rebuildPolicy().recordDeltaScanWork(compared);

    if (added) {
      results.clear();
      results.addAll(best);
      results.sort((a, b) -> Float.compare(a.getSecond(), b.getSecond()));
    }
  }

  /**
   * The {@link LSMVectorIndex#findNeighborsFromVectorApproximate} counterpart of {@link #mergeWithDeltaScan}: same merge, but the
   * rows it contributes are scored on the <em>same PQ scale</em> as the graph rows they are ranked against (issue
   * #6559 item 2).
   * <p>
   * <b>The defect.</b> The PQ path scores every graph candidate from the in-memory PQ codes - approximately, by
   * design, that being the whole point of a search that never touches a page. {@code mergeWithDeltaScan} scores the
   * delta buffer <em>exactly</em>. Merging the two and sorting them against each other ranked two different
   * measurements in one list: a delta row and a graph row at the same true distance did not get the same number, and
   * which of them won was decided by the graph row's quantization error rather than by the data - systematically,
   * since PQ error has structure, not as random noise that averages out. A caller thresholding on distance
   * ({@code maxDistance}, or its own cut-off) was applying one bar to two scales.
   * <p>
   * <b>The fix, and why it is shaped this way.</b> Both sides must carry the same error, and only the delta side can
   * be moved: making the graph side exact means reading the real vectors, which is precisely the disk I/O this path
   * exists to avoid. So a delta row is quantized with the index's own codebooks and then scored through the
   * <em>same</em> {@link VectorScorers#pqScoreFunction} decoder the graph rows were scored by, over a scratch store holding just
   * those rows. Going through that decoder rather than reconstructing the vector and
   * comparing it directly is deliberate: the two are the same quantity in exact arithmetic, but the decoder
   * assembles it from a partial-sums table in a different order and - for {@code COSINE}, against the global
   * centroid - so a hand-rolled equivalent lands a few parts in ten thousand away and puts the two sides back on
   * measurably different scales, which is the whole defect.
   * <p>
   * <b>Why the exact scan still runs first.</b> Encoding costs a comparison against all {@code clusterCount}
   * centroids of every subspace - order 256x one exact comparison - so quantizing the whole buffer would cost more
   * than the search it feeds, on the one path whose contract is microseconds, and would scale with a buffer that
   * runs to hundreds of thousands of entries under sustained ingestion. The cheap exact scan is therefore kept as a
   * <em>pruner</em> - it already ran here before this fix, at the same cost - and only the at-most-{@code k}
   * survivors are re-scored on the PQ scale.
   * <p>
   * <b>What that costs.</b> The <em>quantization</em> - the expensive part - is bounded by {@code k} and does not
   * grow with the buffer. Resolving those survivors back to their buffer entries adds one more walk of the buffer,
   * so the stage as a whole is O(buffer + k) on top of the O(buffer) scan stage 1 already performed; it is
   * emphatically not a buffer search per row, which would be O(k * buffer) and would reintroduce exactly the
   * scaling this design exists to avoid. The whole method returns before allocating anything when the buffer is
   * empty, which is the steady state this path is built for.
   * <p>
   * <b>The residue.</b> Selecting the head exactly and then ranking it approximately can admit a row that the PQ
   * scale would have placed just outside {@code k}, or drop one it would have placed just inside. That window is
   * bounded by the PQ error already present in every graph candidate on this path, and it moves rows between
   * adjacent ranks rather than between right and wrong - which is the trade an approximate search is, by contract.
   * The alternative - quantizing every candidate to remove it - costs the buffer scan described above.
   */
  void mergeWithDeltaScanApproximate(final VectorFloat<?> queryVectorFloat, final int k,
      final Set<RID> allowedRIDs, final List<Pair<RID, Float>> results, final TransactionVectorOverlay overlay,
      final ProductQuantization pq, final WorkGuard guard) {
    // pq is the codebook of the codes the caller's graph beam is scored with, pinned with them (issue #10786): every row
    // below has to be scored through the same codebook, and re-reading it here could pick up a rebuild's.
    if (pq == null) {
      // Not reached from the PQ search, which always has a codebook beside its codes. Exact scoring is the honest
      // fallback: it is what the graph side degrades to as well once PQ is gone, so the two stay on one scale.
      mergeWithDeltaScan(queryVectorFloat, k, allowedRIDs, results, index.mergedDelta(overlay), guard);
      return;
    }

    // Nothing in the buffer means nothing to rescore, and this has to be checked before anything is allocated: on
    // the pre-filter branch `results` arrives empty and every structure below would be built only to be thrown
    // away. mergeWithDeltaScan makes the same early return on the same condition, so skipping it changes nothing.
    //
    // One snapshot, used for both the guard and the resolve pass below. mergeWithDeltaScan takes its own, so a
    // rebuild landing between the two can leave it merging rows this one no longer holds; that is the case the
    // unresolved-row branch below already covers, and it degrades to an exact score rather than a wrong one.
    // Same view of the buffer stage 1 will scan, so the resolve pass below can find every row it admitted -
    // including the calling transaction's own pending rows (issue #7378). Built once and handed to stage 1 rather
    // than letting it build its own, which used to run augment() twice per search on this path.
    final List<DeltaVectorEntry> currentDelta = index.mergedDelta(overlay);
    if (currentDelta.isEmpty())
      return;

    // The graph rows, captured BEFORE the merge: mergeWithDeltaScan rebuilds `results` from its own heap, so a
    // position - or a prefix length - taken now means nothing afterwards. Identity by RID is what survives it.
    final RidHashSet graphRIDs = new RidHashSet(results.size());
    for (final Pair<RID, Float> row : results)
      graphRIDs.add(row.getFirst());

    // Stage 1 - the cheap exact prune, unchanged. Whatever it contributes is a superset of the rows that can matter.
    mergeWithDeltaScan(queryVectorFloat, k, allowedRIDs, results, currentDelta, guard);
    if (results.isEmpty())
      return;

    // Stage 2 - re-score, on the PQ scale, only the rows stage 1 admitted from the buffer. The graph rows already
    // carry PQ scores and must be left exactly as they are.
    //
    // Resolved by walking the buffer ONCE against a map of the rows that still need an entry, rather than searching
    // the buffer per row. The buffer has no index by RID, so a per-row search is a full scan of it, and doing that
    // for each of up-to-k rows would cost O(k * buffer) - which under the sustained ingestion this method's javadoc
    // describes is precisely the scaling the "prune first, quantize only the survivors" design exists to avoid.
    // One pass keeps the whole stage O(buffer + k), on top of the O(buffer) scan stage 1 already paid.
    //
    // Keyed on RID across the two forms deliberately: `results` holds bound RIDs and the buffer holds raw ones, and
    // RID's equals/hashCode are decided on bucket and offset alone, which binding does not change.
    final Map<RID, Integer> unresolved = new HashMap<>();
    for (int i = 0; i < results.size(); i++) {
      final RID rid = results.get(i).getFirst();
      if (!graphRIDs.contains(rid))
        unresolved.put(rid, i);
    }
    if (unresolved.isEmpty())
      return;

    // Parallel primitive/reference arrays rather than a list of holder objects: this runs on the microsecond path,
    // and both are at most `unresolved.size()` long.
    final int[] positions = new int[unresolved.size()];
    int rescored = 0;

    // The vectors, not the entries: an entry whose payload the buffer declined is read back here (issue #7357),
    // once, rather than at the encode loop below where the array index no longer says which entry it came from.
    // One that cannot be read back keeps the exact score the first stage gave it - see the note above on why a
    // row missing from the buffer is better left mis-scaled than dropped.
    final VectorFloat<?>[] vectors = new VectorFloat<?>[unresolved.size()];
    for (final DeltaVectorEntry entry : currentDelta) {
      final Integer position = unresolved.remove(entry.rid);
      if (position == null)
        continue;
      final VectorFloat<?> vector = index.deltaVectorOf(entry);
      if (vector == null)
        continue;
      positions[rescored] = position;
      vectors[rescored] = vector;
      rescored++;
      if (unresolved.isEmpty())
        break;
    }

    // Anything still unresolved is a row the buffer no longer holds - a rebuild drained it between the two stages.
    // Its exact score is the best information left and it is still a live row, so it keeps that score rather than
    // being dropped; only its scale is off, which is strictly better than losing the row.
    if (rescored == 0)
      return;

    // A scratch PQ store holding exactly these rows, so the decoder below is the same class, over the same
    // codebooks, assembling the same partial sums as the one that scored the graph beam - which is what makes the
    // two sides genuinely one scale rather than merely two similar ones. Sized to `rescored`, with every row in a
    // single chunk, so the allocation is `rescored * compressedVectorSize()` bytes: the MutablePQVectors used on
    // the build path (see buildAndPersistPQ) is the higher-level way to do this, but it rounds its backing store up
    // to 1024 vectors per chunk, which for the handful of rows here is the larger cost by far.
    final ByteSequence<?>[] chunk = { vts.createByteSequence(rescored * pq.compressedVectorSize()) };
    final PQVectors scratch = new ImmutablePQVectors(pq, chunk, rescored, rescored);
    for (int j = 0; j < rescored; j++)
      pq.encodeTo(vectors[j], scratch.get(j));

    final ScoreFunction.ApproximateScoreFunction pqScore = scorers.pqScoreFunction(scratch, queryVectorFloat);
    for (int j = 0; j < rescored; j++) {
      final int position = positions[j];
      results.set(position, LSMVectorIndex.rescored(results.get(position),
          LSMVectorIndex.scoreToDistance(index.getMetadata().similarityFunction, pqScore.similarityTo(j))));
    }

    // Re-sort: rescoring moved rows on the axis the list is ordered by, so the ascending-distance contract this
    // method inherits from mergeWithDeltaScan has to be re-established before the caller sees it.
    results.sort((a, b) -> Float.compare(a.getSecond(), b.getSecond()));
  }

  /**
   * The scan with no transaction overlay to account for - every candidate the committed index holds is eligible.
   * This is the signature the method had before issue #7378 added the overlay, kept because it is the meaningful
   * "nothing uncommitted" call and because {@code VectorPrefilterTest.AllowListBruteForceScan} and
   * {@code LSMVectorIndexBruteForceScanTest} call the scan by it.
   */
  void bruteForceScan(final VectorFloat<?> queryVectorFloat, final int k,
      final Set<RID> allowedRIDs, final List<Pair<RID, Float>> results,
      final RandomAccessVectorValues vectors, final int[] ordinalMap) {
    bruteForceScan(queryVectorFloat, k, allowedRIDs, results, vectors, ordinalMap, null, WorkGuard.forCommandDeadline(null));
  }

  /**
   * @param guard checked every 1024 ordinals: the scan reads one vector per ordinal, so it is O(index) reads long
   *              (issue #9896)
   */
  private void bruteForceScan(final VectorFloat<?> queryVectorFloat, final int k,
      final Set<RID> allowedRIDs, final List<Pair<RID, Float>> results,
      final RandomAccessVectorValues vectors, final int[] ordinalMap, final TransactionVectorOverlay overlay,
      final WorkGuard guard) {
    bruteForceScan(scorers.exactScorer(queryVectorFloat, vectors), k, allowedRIDs, results, ordinalMap, overlay, guard);
  }

  /**
   * Brute-force scan of all indexed vectors to supplement graph search results.
   * Called as a fallback when graph search returns too few results (issue #3722),
   * e.g., after a rebuild with corrupted pages produced a poorly connected graph.
   * Scores every candidate with {@code scorer}, the scorer of the search it completes.
   */
  void bruteForceScan(final CandidateScorer scorer, final int k, final Set<RID> allowedRIDs,
      final List<Pair<RID, Float>> results, final int[] ordinalMap, final TransactionVectorOverlay overlay,
      final WorkGuard guard) {
    // Collect already-seen RIDs to avoid duplicates
    final RidHashSet seenRIDs = new RidHashSet(results.size());
    for (final Pair<RID, Float> r : results)
      seenRIDs.add(r.getFirst());

    // Use the ordinal->vectorId snapshot captured together with the vectors snapshot by the caller.
    // Re-reading the index's volatile ordinalToVectorId here would risk indexing into an array that was
    // reassigned by a concurrent rebuild, pairing each ordinal's RID with a vector from a different
    // mapping (issue #4581).
    boolean added = false;

    if (allowedRIDs != null && !allowedRIDs.isEmpty() && allowedRIDs.size() < ordinalMap.length) {
      // Walk the allow-list instead of every ordinal (issue #5748). An allow-list narrower than k never meets the
      // caller's expected-result threshold, so the fallback fires on every query and the full ordinal walk costs
      // O(index) each time. Resolving each allowed RID to its ordinals costs O(allow-list * log index) and reads
      // only the vectors that can actually make the result set, which is where the time goes.
      // The guard on size() is the crossover: an allow-list wider than the index would pay more reverse lookups
      // than the plain scan pays ordinal steps, for the same answer.
      final int[] candidates = collectAllowedOrdinals(allowedRIDs, ordinalMap);
      for (int i = 0; i < candidates.length; i++) {
        guard.checkPeriodically(i);
        added |= scoreOrdinal(candidates[i], scorer, allowedRIDs, results, ordinalMap, seenRIDs, overlay);
      }
    } else {
      for (int ordinal = 0; ordinal < ordinalMap.length; ordinal++) {
        guard.checkPeriodically(ordinal);
        added |= scoreOrdinal(ordinal, scorer, allowedRIDs, results, ordinalMap, seenRIDs, overlay);
      }
    }

    if (added) {
      results.sort((a, b) -> Float.compare(a.getSecond(), b.getSecond()));
      if (results.size() > k)
        results.subList(k, results.size()).clear();
    }
  }

  /**
   * Completes the full answer of a walk that ran dry with the rows the graph could not lead it to (issue #16286).
   * <p>
   * A walk follows directed edges from the few nodes its descent ends on, so a node of level 0 those do not lead to is not met,
   * whatever the beam. {@link LSMVectorIndex#findUnreachableOrdinals} queues in the delta buffer only the nodes no layer leads to.
   * With {@code k} rows or more met elsewhere the answer looks complete, and a farther row holds the place of the one left out.
   * <p>
   * Scores only those rows: the ones the walk accepted were ranked by it, and the ones in the buffer by the merge. A walk that ran
   * dry has tested the members of its allow-list nearly all, and a {@link PredicateRidSet} remembers what it decided, so the scan
   * loads a record only for a node the walk did not meet. It is therefore not limited to a small graph.
   *
   * @param walk the filter of the walk, which {@linkplain LiveVectorBitsFilter#ranDry ran dry}
   */
  void completeDryWalk(final LiveVectorBitsFilter walk, final CandidateScorer scorer, final int k, final Set<RID> allowedRIDs,
      final List<Pair<RID, Float>> results, final int[] ordinalMap, final List<DeltaVectorEntry> delta,
      final TransactionVectorOverlay overlay, final WorkGuard guard) {
    final BitSet met = walk.acceptedOrdinals();
    if (met.cardinality() >= ordinalMap.length)
      return;

    final RidHashSet ranked = new RidHashSet(results.size() + delta.size());
    for (final Pair<RID, Float> row : results)
      ranked.add(row.getFirst());
    for (final DeltaVectorEntry entry : delta)
      ranked.add(entry.rid);

    boolean added = false;
    int looked = 0;
    for (int ordinal = met.nextClearBit(0); ordinal < ordinalMap.length; ordinal = met.nextClearBit(ordinal + 1)) {
      guard.checkPeriodically(++looked);
      added |= scoreOrdinal(ordinal, scorer, allowedRIDs, results, ordinalMap, ranked, overlay);
    }
    if (added) {
      results.sort((a, b) -> Float.compare(a.getSecond(), b.getSecond()));
      if (results.size() > k)
        results.subList(k, results.size()).clear();
    }
  }

  /**
   * Resolve an allow-list to the ordinals it occupies in {@code ordinalMap}, ascending.
   * <p>
   * {@code ordinalMap} is sorted ascending - every producer of {@code ordinalToVectorId} builds it with
   * {@code sorted()} because the ordinal order has to match the order the graph was persisted in - so the reverse
   * lookup is a binary search and needs no per-query map. The exception is the map a renumbering compaction translated
   * while the old graph is resident, which holds -1 entries: it is resolved through its {@link OrdinalLookup}
   * (issue #9241). A RID with no live vector id, or one whose vector was
   * ingested after the last rebuild and is therefore only in the delta buffer, simply contributes no ordinal.
   * <p>
   * The result is sorted so the caller scores in ordinal order, exactly the order the full scan uses. Distance ties
   * would otherwise be broken by the allow-list's iteration order and the two paths could truncate to different
   * RIDs at k.
   */
  int[] collectAllowedOrdinals(final Set<RID> allowedRIDs, final int[] ordinalMap) {
    // Start small and grow: the allow-list can be much larger than the number of RIDs actually resident in this
    // index, and sizing the array for it up front would allocate for entries that never materialize.
    int[] ordinals = new int[Math.min(allowedRIDs.size(), 256)];
    int count = 0;
    final VectorLocationIndex locations = index.vectorIndex();
    // A map translated by a renumbering compaction holds -1 for the vectors that are gone and is not sorted: it is resolved
    // through its lookup for as long as that graph is the resident one
    final OrdinalLookup lookup = index.ordinalLookupOf(ordinalMap);
    // A member of another bucket has no vector in this sub-index (issue #11765)
    final int bucketId = index.getMetadata().associatedBucketId;
    for (final RID rid : allowedRIDs) {
      if (bucketId >= 0 && rid.getBucketId() != bucketId)
        continue;
      for (final int vectorId : locations.getVectorIdsForRid(rid)) {
        final int ordinal =
            lookup != null ? lookup.ordinalOf(vectorId) : Arrays.binarySearch(ordinalMap, vectorId);
        if (ordinal < 0)
          continue;
        if (count == ordinals.length)
          ordinals = Arrays.copyOf(ordinals, count * 2);
        ordinals[count++] = ordinal;
      }
    }
    if (count < ordinals.length)
      ordinals = Arrays.copyOf(ordinals, count);
    Arrays.sort(ordinals);
    return ordinals;
  }

  /**
   * Score one ordinal into {@code results}, returning whether it was added. Both brute-force paths funnel through
   * here so the allow-list walk and the full scan cannot drift apart on the deleted, duplicate and unreadable-vector
   * guards.
   */
  boolean scoreOrdinal(final int ordinal, final CandidateScorer scorer, final Set<RID> allowedRIDs,
      final List<Pair<RID, Float>> results, final int[] ordinalMap, final RidHashSet seenRIDs,
      final TransactionVectorOverlay overlay) {
    final int vectorId = ordinalMap[ordinal];
    final VectorLocationIndex locations = index.vectorIndex();
    final RID rid = locations.getRid(vectorId);
    if (rid == null)
      return false;
    if (seenRIDs.contains(rid))
      return false;
    // The committed vector of a row the calling transaction has removed or re-embedded (issue #7378). The overlay
    // contributes the pending version, if there is one, through the delta merge instead.
    if (overlay != null && overlay.supersedes(rid))
      return false;
    // Redundant on the allow-list walk, which only ever resolves allowed RIDs, but it is what keeps the full scan
    // filtered when the crossover guard sends a wide allow-list here, and it is the single place the membership rule
    // lives for both paths.
    if (allowedRIDs != null && !allowedRIDs.isEmpty() && !allowedRIDs.contains(rid))
      return false;

    // An unreadable vector (see exactScorer) is skipped rather than scored
    final float score = scorer.ordinal(ordinal);
    if (Float.isNaN(score))
      return false;

    results.add(index.scoredNeighbor(rid, vectorId, locations,
        LSMVectorIndex.scoreToDistance(index.getMetadata().similarityFunction, score)));
    return true;
  }

  /**
   * The {@link ScoreFunction.ApproximateScoreFunction}-scored counterpart of {@link #scoreOrdinal}, for
   * {@link #preFilterApproximate} (issue #6514). Scores an ordinal via the caller's precomputed PQ score function
   * instead of {@link LSMVectorIndex#metadata}'s exact similarity function, and so needs no {@link RandomAccessVectorValues} - the
   * whole point of the PQ approximate path is answering without reading a single vector from disk or document, and a
   * pre-filter plan that fell back to exact per-candidate scoring here would quietly defeat that.
   */
  private boolean scoreOrdinalApproximate(final int ordinal, final ScoreFunction.ApproximateScoreFunction scoreFunction,
      final Set<RID> allowedRIDs, final List<Pair<RID, Float>> results, final int[] ordinalMap, final RidHashSet seenRIDs,
      final TransactionVectorOverlay overlay) {
    final int vectorId = ordinalMap[ordinal];
    final VectorLocationIndex locations = index.vectorIndex();
    final RID rid = locations.getRid(vectorId);
    if (rid == null)
      return false;
    if (seenRIDs.contains(rid))
      return false;
    // See scoreOrdinal (issue #7378).
    if (overlay != null && overlay.supersedes(rid))
      return false;
    if (allowedRIDs != null && !allowedRIDs.isEmpty() && !allowedRIDs.contains(rid))
      return false;

    final float score = scoreFunction.similarityTo(ordinal);
    results.add(index.scoredNeighbor(rid, vectorId, locations,
        LSMVectorIndex.scoreToDistance(index.getMetadata().similarityFunction, score)));
    return true;
  }

  /**
   * Pre-filter plan for {@link LSMVectorIndex#findNeighborsFromVectorApproximate} (issue #6514), the PQ-scored counterpart of the
   * issue #6502 plan in {@link LSMVectorIndex#findNeighborsFromVector}: below the same selectivity threshold, resolve the
   * allow-list to its ordinals and score them directly instead of paying for a {@code Bits}-filtered HNSW walk that
   * gets more expensive, not less, as the allow-list narrows.
   * <p>
   * Not a call to {@link #bruteForceScan}: that method scores through {@link #scoreOrdinal}, which reads the real
   * vector (from the graph file, a quantized page, or the document) to compute an exact score - exactly the
   * disk/document I/O this search path exists to avoid. {@link #scoreOrdinalApproximate} scores from the
   * already-in-memory PQ codes instead, the same way the caller's graph-walk beam does, so a query routed to this
   * plan by a narrow allow-list pays the same zero-I/O cost per candidate the graph walk would have, not the exact
   * path's.
   */
  private void preFilterApproximate(final ScoreFunction.ApproximateScoreFunction scoreFunction, final int k,
      final Set<RID> allowedRIDs, final List<Pair<RID, Float>> results, final int[] ordinalMap,
      final TransactionVectorOverlay overlay, final WorkGuard guard) {
    final RidHashSet seenRIDs = new RidHashSet(results.size());
    for (final Pair<RID, Float> r : results)
      seenRIDs.add(r.getFirst());

    final int[] candidates = collectAllowedOrdinals(allowedRIDs, ordinalMap);
    boolean added = false;
    // Checked as bruteForceScan checks its own candidates (issue #11110)
    for (int i = 0; i < candidates.length; i++) {
      guard.checkPeriodically(i);
      added |= scoreOrdinalApproximate(candidates[i], scoreFunction, allowedRIDs, results, ordinalMap, seenRIDs, overlay);
    }

    if (added) {
      results.sort((a, b) -> Float.compare(a.getSecond(), b.getSecond()));
      if (results.size() > k)
        results.subList(k, results.size()).clear();
    }
  }

  /**
   * The pre-filter plan of {@code allowedRIDs} when it is narrow enough, relative to {@code selectivitySetting}, to take
   * one instead of paying for a {@code Bits}-filtered HNSW walk (issue #6502, extended to the groupBy and
   * PQ-approximate paths by issue #6514), or null for the walk. Shared by all three call sites -
   * {@link LSMVectorIndex#findNeighborsFromVector}, {@link LSMVectorIndex#findNeighborsFromVectorGrouped} and
   * {@link LSMVectorIndex#findNeighborsFromVectorApproximate} - each gated on its own
   * {@code selectivitySetting}, so the clamp-to-1.0 and persisted-vectors-only reasoning below only has to be
   * right once instead of three times in step.
   * <p>
   * A {@link PredicateRidSet} (the {@code where} option) has no size of its own (issue #10921). One restricted by a short
   * {@code filter} lists the filter, so its members are scored before they are tested. Any other one is listed only when the
   * caller passes a {@code listingCap}: the walk found the predicate selective (see {@link LiveVectorBitsFilter}), and an index
   * lists no more than that many candidates of it. It is not listed up front, because an index lookup of a key reads every
   * value the key holds on a page before it applies a limit: a probe of a broad key costs as much as the walk it would decide.
   */
  PreFilterPlan preFilterPlan(final Set<RID> allowedRIDs, final int[] ordinalMap,
      final GlobalConfiguration selectivitySetting, final int listingCap) {
    if (allowedRIDs == null || allowedRIDs.isEmpty())
      return null;
    // Clamped to 1.0: the setting is documented as a fraction of the index, and an operator-supplied value above
    // that would route every allow-list query - however wide - through the ordinal-resolution walk instead of the
    // graph, which is exactly the pathology this plan exists to avoid on the OTHER side of the crossover.
    final float maxSelectivity = Math.min(1f, index.getDatabase().getConfiguration().getValueAsFloat(selectivitySetting));
    if (maxSelectivity <= 0f)
      return null;
    // Persisted/graph vectors only, same as findNeighborsFromVector's issue #3722 shortfall-budget calculation -
    // the delta buffer is not in this count. Under a large buffer relative to the graph this can overstate the
    // allow-list's selectivity against the true live set and bias toward the graph walk; per that calculation's
    // own reasoning, that only ever costs a missed optimization, never a wrong answer.
    final int availableVectors = Math.min(ordinalMap.length, index.vectorIndex().size());
    final float maxCandidates = availableVectors * maxSelectivity;
    if (allowedRIDs instanceof PredicateRidSet predicate) {
      final int cap = allowedRIDs.size() <= maxCandidates ? (int) maxCandidates : (int) Math.min(maxCandidates, listingCap);
      if (cap > 0) {
        final PredicateRidSet.Candidates candidates = predicate.listCandidates(index.getAssociatedBucketId(), cap);
        if (candidates != null)
          return new PreFilterPlan(candidates.rids(), candidates.exact() ? candidates.rids() : allowedRIDs);
      }
    }
    return allowedRIDs.size() <= maxCandidates ? new PreFilterPlan(allowedRIDs, allowedRIDs) : null;
  }

  /**
   * Whether the full answer of a walk over {@code ordinalMap} is completed by an exact scan (issues #14272, #15423): on a graph of
   * at most {@link LSMVectorIndex#EXACT_SCAN_MAX_VECTORS} ordinals, when neither the query nor the index sets {@code efSearch}.
   * Shared by the plain, the PQ and the grouped search so the three decide alike. A predicate is not scanned: it decides its
   * members one record at a time, and the scan would load every record of the index to evaluate it.
   */
  boolean completesWithExactScan(final int efSearch, final int[] ordinalMap, final Set<RID> allowedRIDs) {
    return efSearch <= 0 && !index.getMetadata().efSearchConfigured && ordinalMap.length <= LSMVectorIndex.EXACT_SCAN_MAX_VECTORS
        && !(allowedRIDs instanceof PredicateRidSet);
  }

  /**
   * Answers a plain k-NN search by its pre-filter plan: the allow-list scored directly, merged with the delta buffer.
   */
  List<Pair<RID, Float>> answerByPreFilter(final PreFilterPlan preFilter, final CandidateScorer scorer, final int k,
      final int[] ordinalMap, final TransactionVectorOverlay overlay, final WorkGuard guard) {
    index.metrics().incrementPreFilterSearches();
    if (preFilter.scored().isEmpty())
      return new ArrayList<>(0);
    final int scoredRows = preFilter.scoredRows(k);
    final List<Pair<RID, Float>> results = new ArrayList<>(Math.min(scoredRows, preFilter.scored().size() + 1));
    mergeWithDeltaScan(scorer, scoredRows, preFilter.scored(), results, overlay, guard);
    bruteForceScan(scorer, scoredRows, preFilter.scored(), results, ordinalMap, overlay, guard);
    return preFilter.nearestMembers(results, k);
  }

  /**
   * Answers a PQ search by its pre-filter plan: re-ranked, the exact path's (the PQ-scaled one returns PQ distances, issue
   * #6502); otherwise the PQ-scored one of issue #6514.
   */
  List<Pair<RID, Float>> answerApproximateByPreFilter(final PreFilterPlan preFilter, final boolean rerank,
      final VectorFloat<?> queryVectorFloat, final int k, final ScoreFunction.ApproximateScoreFunction scoreFunction,
      final RandomAccessVectorValues exactVectors, final int[] ordinalMap, final VectorProductQuantization.PQCodes codes,
      final TransactionVectorOverlay overlay, final WorkGuard guard) {
    if (rerank)
      return answerByPreFilter(preFilter, scorers.exactScorer(queryVectorFloat, exactVectors), k, ordinalMap, overlay, guard);
    index.metrics().incrementPreFilterSearches();
    if (preFilter.scored().isEmpty())
      return new ArrayList<>(0);
    final int scoredRows = preFilter.scoredRows(k);
    final List<Pair<RID, Float>> results = new ArrayList<>(Math.min(scoredRows, preFilter.scored().size() + 1));
    // PQ-scaled, not exact (issue #6559 item 2): preFilterApproximate scores its ordinals from the PQ codes, so delta rows
    // merged here are ranked against - and returned alongside - approximate scores.
    mergeWithDeltaScanApproximate(queryVectorFloat, scoredRows, preFilter.scored(), results, overlay, codes.quantization(), guard);
    preFilterApproximate(scoreFunction, scoredRows, preFilter.scored(), results, ordinalMap, overlay, guard);
    return preFilter.nearestMembers(results, k);
  }

  /** The nearest {@code k} of all the vectors, nearest first. */
  List<Pair<RID, Float>> scanWithoutGraph(final float[] queryVector, final int k, final Set<RID> allowedRIDs,
      final WorkGuard guard) {
    final int[] ordinalMap = index.ordinalToVectorId();
    final VectorLocationIndex locations = index.vectorIndex();
    final ScoredCandidateCursor nearest = scoreAllVectors(queryVector, ordinalMap, allowedRIDs, guard);
    final List<Pair<RID, Float>> results = new ArrayList<>(Math.min(k, nearest.size()));
    while (results.size() < k && !nearest.isEmpty()) {
      final float distance = nearest.peekDistance();
      final int vectorId = ordinalMap[nearest.poll()];
      final RID rid = locations.getRid(vectorId);
      if (rid != null)
        results.add(index.scoredNeighbor(rid, vectorId, locations, distance));
    }
    return results;
  }

  /**
   * The PQ search of a graph small enough to be scanned (issue #15423): every live ordinal is scored on its PQ codes, which reads
   * no stored vector, and the nearest are answered the way the walk answers its candidates. Without {@code reranker} they are
   * the nearest {@code k} on the PQ scale; with it the nearest {@code rerankK} are scored again by it and the nearest {@code k}
   * of those are kept, so the scan reads no more stored vectors than the walk re-ranks. Identical vectors have identical codes,
   * so rows that tie with the query on the PQ scale are offered ahead of every farther row, which a walk does not guarantee
   * (issue #14272).
   *
   * @param reranker the exact scorer of a re-ranked search, or null for the PQ scores alone
   */
  List<Pair<RID, Float>> scanApproximateGraph(final CandidateScorer pqScorer, final CandidateScorer reranker, final int k,
      final int rerankK, final Set<RID> allowedRIDs, final int[] ordinalMap, final TransactionVectorOverlay overlay,
      final WorkGuard guard) {
    final VectorLocationIndex locations = index.vectorIndex();
    final boolean filtered = allowedRIDs != null && !allowedRIDs.isEmpty();
    final float[] distances = new float[ordinalMap.length];
    final int[] ordinals = new int[ordinalMap.length];
    int size = 0;
    for (int ordinal = 0; ordinal < ordinalMap.length; ordinal++) {
      guard.checkPeriodically(ordinal);
      final RID rid = locations.getRid(ordinalMap[ordinal]);
      if (rid == null || (overlay != null && overlay.supersedes(rid)) || (filtered && !allowedRIDs.contains(rid)))
        continue;
      final float score = pqScorer.ordinal(ordinal);
      if (Float.isNaN(score))
        continue;
      distances[size] = LSMVectorIndex.scoreToDistance(index.getMetadata().similarityFunction, score);
      ordinals[size++] = ordinal;
    }
    final ScoredCandidateCursor nearest = new ScoredCandidateCursor(distances, ordinals, size);

    final int candidates = reranker != null ? Math.max(k, rerankK) : k;
    final List<Pair<RID, Float>> results = new ArrayList<>(Math.min(candidates, size));
    while (results.size() < candidates && !nearest.isEmpty()) {
      float distance = nearest.peekDistance();
      final int ordinal = nearest.poll();
      if (reranker != null) {
        // An unreadable vector (see exactScorer) is skipped rather than scored
        final float score = reranker.ordinal(ordinal);
        if (Float.isNaN(score))
          continue;
        distance = LSMVectorIndex.scoreToDistance(index.getMetadata().similarityFunction, score);
      }
      final int vectorId = ordinalMap[ordinal];
      final RID rid = locations.getRid(vectorId);
      if (rid != null)
        results.add(index.scoredNeighbor(rid, vectorId, locations, distance));
    }
    if (reranker != null) {
      results.sort((a, b) -> Float.compare(a.getSecond(), b.getSecond()));
      if (results.size() > k)
        results.subList(k, results.size()).clear();
    }
    return results;
  }

  /**
   * The distance of every vector from the query, payload being the ordinal. Kept in primitive arrays, so a row is built only for
   * the candidates a search takes off the cursor.
   */
  ScoredCandidateCursor scoreAllVectors(final float[] queryVector, final int[] ordinalMap, final Set<RID> allowedRIDs,
      final WorkGuard guard) {
    index.metrics().incrementBruteForceScans();
    final VectorLocationIndex locations = index.vectorIndex();
    final CandidateScorer scorer = scorers.candidateScorer(queryVector, vts.createFloatVector(queryVector),
        scorers.searchVectorValues(ordinalMap), ordinalMap);
    final boolean filtered = allowedRIDs != null && !allowedRIDs.isEmpty();
    final float[] distances = new float[ordinalMap.length];
    final int[] ordinals = new int[ordinalMap.length];
    int size = 0;
    for (int ordinal = 0; ordinal < ordinalMap.length; ordinal++) {
      guard.checkPeriodically(ordinal);
      if (filtered) {
        final RID rid = locations.getRid(ordinalMap[ordinal]);
        if (rid == null || !allowedRIDs.contains(rid))
          continue;
      }
      // An unreadable vector (see exactScorer) is skipped rather than scored
      final float score = scorer.ordinal(ordinal);
      if (Float.isNaN(score))
        continue;
      distances[size] = LSMVectorIndex.scoreToDistance(index.getMetadata().similarityFunction, score);
      ordinals[size++] = ordinal;
    }
    return new ScoredCandidateCursor(distances, ordinals, size);
  }

  /**
   * The allow-list a pre-filter plan scores, and the one its answer must belong to (issue #10921). They are the same set but
   * for the candidates an index listed for a predicate it does not answer whole: those are all scored, which reads no
   * record, and then tested nearest first until the plan holds enough members, so a record is loaded only for a candidate
   * that could make the answer. An empty {@code scored} set has no member: the plan answers nothing.
   */
  record PreFilterPlan(Set<RID> scored, Set<RID> members) {
    boolean testsMembers() {
      return members != scored;
    }

    /** How many rows the scan keeps: every candidate when they are tested afterwards, else {@code k}. */
    int scoredRows(final int k) {
      return testsMembers() ? (int) Math.min(Integer.MAX_VALUE, (long) scored.size() + k) : k;
    }

    /** The nearest {@code k} members of {@code ranked}, which is sorted nearest first. */
    List<Pair<RID, Float>> nearestMembers(final List<Pair<RID, Float>> ranked, final int k) {
      if (!testsMembers())
        return ranked;
      final List<Pair<RID, Float>> kept = new ArrayList<>(Math.min(k, ranked.size()));
      for (final Pair<RID, Float> candidate : ranked) {
        if (kept.size() >= k)
          break;
        if (members.contains(candidate.getFirst()))
          kept.add(candidate);
      }
      return kept;
    }
  }
}
