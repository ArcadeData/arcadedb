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
package com.arcadedb.index.sparsevector;

import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.database.TransactionIndexContext;
import com.arcadedb.engine.Bucket;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.engine.PaginatedComponent;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.index.Index;
import com.arcadedb.index.IndexBuildTestHooks;
import com.arcadedb.index.sparsevector.SegmentFormat.WeightQuantization;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.index.IndexException;
import com.arcadedb.index.IndexFactoryHandler;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.IndexReplayConclusion;
import com.arcadedb.index.StaleIndexException;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.lsm.LSMTreeIndex;
import com.arcadedb.index.lsm.LSMTreeIndexAbstract;
import com.arcadedb.index.vector.GroupAdmissionState;
import com.arcadedb.index.vector.GroupedTopUpPlanner;
import com.arcadedb.index.vector.PredicateRidSet;
import com.arcadedb.index.vector.VectorUtils;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.schema.IndexBuilder;
import com.arcadedb.schema.IndexMetadata;
import com.arcadedb.schema.LSMSparseVectorIndexMetadata;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.NumberUtils;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.logging.Level;

/**
 * Sparse vector index backed by the v2 {@link SparseVectorEngine} storage backend.
 * <p>
 * Storage model: an in-memory memtable + sealed {@code .sparseseg} segment files. Writes hit
 * the memtable first; once it crosses a flush threshold (or the database is closed), the
 * memtable is serialized as a new sealed segment. Background compaction merges small segments
 * into larger ones via N-way merge with newest-source-wins precedence. Top-K retrieval is
 * Block-Max MaxScore DAAT (see {@link BmwScorer}): terms whose combined maximum contribution
 * cannot reach the top-K watermark leave the traversal entirely and are only point-probed, and
 * per-segment block-max metadata + skip lists make selective queries skip whole posting-list
 * regions without decompressing them.
 * <p>
 * The wrapper requires two parallel array properties on the indexed type:
 * <ul>
 *   <li>An {@link Type#ARRAY_OF_INTEGERS} property holding the non-zero dimension ids.</li>
 *   <li>An {@link Type#ARRAY_OF_FLOATS} property holding the corresponding weights.</li>
 * </ul>
 * Both arrays must have the same length and dimension ids must be non-negative.
 * <p>
 * <b>Persistence layout.</b> The wrapper retains a thin {@link LSMTreeIndex} shell purely for
 * IndexInternal compliance (file id, schema integration, lifecycle hooks). The shell never
 * receives postings; all data lives in the engine's {@code .sparse-engine/} sibling directory.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class LSMSparseVectorIndex implements Index, IndexInternal {

  private final LSMTreeIndex                 underlyingIndex;
  private       LSMSparseVectorIndexMetadata sparseMetadata;
  private       TypeIndex                    typeIndex;
  private final PaginatedSparseVectorEngine  engine;
  /**
   * Pre-built key for the post-commit memtable-flush callback. Built once per index instance
   * because {@link #queueOrApply} registers the callback for every queued posting - hundreds per
   * record on learned-sparse corpora - and rebuilding the string there showed up as pure garbage
   * on bulk-load profiles (issue #5411).
   */
  private final String                       afterCommitFlushKey;
  /** What {@link #put} does with each posting of a record: queues it onto the transaction, or applies it when there is none. */
  private final PaginatedSparseVectorEngine.PostingSink queuePosting = (dim, rid, weight) -> queueOrApply(true, dim, rid, weight);

  /**
   * Ceiling on the rows a search may materialise BEYOND what the caller asked for: the ungrouped path's over-fetch
   * multiplier, and the grouped path's {@code limit * groupSize} product, neither of which may be turned into an
   * allocation by a caller passing two large numbers. Never applied to {@code k} itself - a caller that asks for
   * more rows than this and narrows nothing still gets them (PR #8001 review).
   */
  private static final int MAX_OVERFETCH_ROWS = 100_000;

  /** Candidates a filtered search fetches per row it wants on its first pass, to find that many members of the allow-list. */
  private static final int FILTER_OVERFETCH        = 8;

  /** The factor by which a filtered search widens {@link #FILTER_OVERFETCH} when the allow-list left its answer short. */
  private static final int FILTER_OVERFETCH_GROWTH = 8;

  /**
   * How much a rescored search widens its candidate budget when the answer came up short because candidates were
   * dropped - their record deleted by a commit that landed between the index answer and the record load (issue #9692).
   * The same geometric step the dense BINARY rerank uses (issue #9396): a commit removes the records before their index
   * entries, so the stale stretch is as wide as the commit's deletes and the budget has to step over it.
   */
  private static final int STALE_TOP_UP_GROWTH       = 4;

  /** How many times a rescored search that came up short of its answer widens its candidate budget and asks again. */
  private static final int STALE_TOP_UP_MAX_ATTEMPTS = 6;

  /**
   * Factory handler used by the schema to instantiate sparse vector indexes.
   */
  public static class LSMSparseVectorIndexFactoryHandler implements IndexFactoryHandler {
    @Override
    public IndexInternal create(final IndexBuilder builder) {
      if (builder.isUnique())
        throw new IllegalArgumentException("Sparse vector index cannot be unique");

      final Type[] keyTypes = builder.getKeyTypes();
      if (keyTypes == null || keyTypes.length != 2)
        throw new IllegalArgumentException(
            "Sparse vector index requires 2 properties: an indices array (ARRAY_OF_INTEGERS) and a weights array (ARRAY_OF_FLOATS)");
      if (keyTypes[0] != Type.ARRAY_OF_INTEGERS)
        throw new IllegalArgumentException(
            "Sparse vector index 1st property must be ARRAY_OF_INTEGERS, found: " + keyTypes[0]);
      if (keyTypes[1] != Type.ARRAY_OF_FLOATS)
        throw new IllegalArgumentException(
            "Sparse vector index 2nd property must be ARRAY_OF_FLOATS, found: " + keyTypes[1]);

      LSMSparseVectorIndexMetadata sparseMetadata = null;
      if (builder.getMetadata() instanceof LSMSparseVectorIndexMetadata m)
        sparseMetadata = m;

      return new LSMSparseVectorIndex(builder.getDatabase(), builder.getIndexName(), builder.getFilePath(),
          ComponentFile.MODE.READ_WRITE, builder.getPageSize(), builder.getNullStrategy(), sparseMetadata);
    }
  }

  /**
   * Loading time: wrap an already-loaded LSMTreeIndex.
   */
  public LSMSparseVectorIndex(final LSMTreeIndex index) {
    this(index, null);
  }

  /**
   * Loading time with optional metadata.
   */
  public LSMSparseVectorIndex(final LSMTreeIndex index, final LSMSparseVectorIndexMetadata metadata) {
    this.underlyingIndex = index;
    this.sparseMetadata = metadata;
    this.engine = openEngine(index, metadata);
    this.afterCommitFlushKey = "sparse-flush:" + index.getName();
  }

  /**
   * Creation time. Allocates the LSM-Tree shell that holds the index's IndexInternal scaffolding
   * and opens (or creates) the v2 sparse-vector engine in a sibling {@code .sparse-engine/}
   * directory.
   */
  public LSMSparseVectorIndex(final DatabaseInternal database, final String name, final String filePath,
      final ComponentFile.MODE mode, final int pageSize, final LSMTreeIndexAbstract.NULL_STRATEGY nullStrategy,
      final LSMSparseVectorIndexMetadata metadata) {
    this.sparseMetadata = metadata;
    // The underlying LSM-Tree is kept solely as a registration shell. Postings never enter it; the
    // composite key types match the legacy MVP layout so prior databases that still hold an empty
    // shell from before the v2 swap remain readable.
    this.underlyingIndex = new LSMTreeIndex(database, name, false, filePath, mode,
        new Type[] { Type.INTEGER, Type.LINK, Type.FLOAT }, pageSize, nullStrategy);
    this.engine = openEngine(this.underlyingIndex, metadata);
    // Created with the index, in the schema frame that creates it, so a replicated index ships them with its other files
    this.engine.createPostingLogs();
    this.afterCommitFlushKey = "sparse-flush:" + name;
  }

  @Override
  public Schema.INDEX_TYPE getType() {
    return Schema.INDEX_TYPE.LSM_SPARSE_VECTOR;
  }

  /**
   * Inserts a sparse vector for a record.
   * <p>
   * Original call (from {@code DocumentIndexer}): {@code keys[0]} is an {@code int[]} of dimension
   * ids and {@code keys[1]} is a {@code float[]} of weights. Each non-zero dim is queued for the
   * transaction or applied directly to the engine memtable depending on transaction status.
   * <p>
   * Replay call (from {@code TransactionIndexContext} at commit time): {@code keys[0]} is a
   * {@link SparsePostingReplayKey} produced by {@link #queueOrApply}. The typed marker (issue
   * #4073) replaces the prior {@code [Integer, RID, Float]} 3-tuple shape that required
   * {@code instanceof} chains to disambiguate from the original call shape.
   */
  @Override
  public void put(final Object[] keys, final RID[] rids) {
    if (rids == null || rids.length == 0)
      return;

    if (isReplayKey(keys)) {
      applyReplayPosting((SparsePostingReplayKey) keys[0], true);
      return;
    }

    forEachPosting(keys, rids, queuePosting);
  }

  /**
   * Hands every posting the record(s) {@code rids} have for the key {@code keys} (the indexed properties, as
   * {@code DocumentIndexer} derives them) to {@code sink}, after the checks a write of them makes. Shared by {@link #put}, which
   * queues the postings onto the transaction, and the in-place rebuild, which writes them into the segments it builds, so a
   * rebuild accepts and refuses exactly what a write does.
   */
  private void forEachPosting(final Object[] keys, final RID[] rids, final PaginatedSparseVectorEngine.PostingSink sink) {
    // Every check of the caller's data, the conversions of the two properties included, refuses it as the dense index does,
    // with an IllegalArgumentException that the server answers as the caller's mistake (issue #14526), not as an internal error
    final int[]   indices = dimensionsToIndex(keys[0], rids);
    final float[] values  = toFloatArray(keys[1]);
    if (indices == null || values == null)
      return;
    if (indices.length != values.length)
      throw new IllegalArgumentException(
          "Sparse vector indices and weights must have the same length (got " + indices.length + " and " + values.length + ")");

    // dimensions=0 leaves the index open ended (informational metadata only).
    final int declaredDimensions = sparseMetadata != null ? sparseMetadata.dimensions : 0;

    for (int i = 0; i < indices.length; i++) {
      final int dim = indices[i];
      if (dim < 0)
        throw new IllegalArgumentException("Sparse vector dimension must be >= 0, found: " + dim);
      if (declaredDimensions > 0 && dim >= declaredDimensions)
        throw new IllegalArgumentException(
            "Sparse vector dimension " + dim + " is out of range for index '" + getName()
                + "' with declared dimensions=" + declaredDimensions);
      final float w = values[i];
      if (w == 0.0f)
        continue;
      // BMW scoring assumes weights are non-negative finite numbers (the per-dim block-max upper
      // bound is the maximum stored weight, used as a pruning ceiling). Reject anything else at
      // write time so a misconfigured client cannot silently corrupt scoring.
      if (w < 0.0f || Float.isNaN(w) || Float.isInfinite(w))
        throw new IllegalArgumentException(
            "Sparse vector weight must be a non-negative finite number, found: " + w + " at dimension " + dim);

      for (final RID rid : rids)
        sink.put(dim, rid, w);
    }
  }

  @Override
  public void remove(final Object[] keys) {
    if (isReplayKey(keys)) {
      applyReplayPosting((SparsePostingReplayKey) keys[0], false);
      return;
    }
    // The wrapper's mandatory shape `(int[] indices, float[] values)` carries no RID, so we have
    // no way to identify which postings to retract. Document deletion in ArcadeDB always goes
    // through DocumentIndexer.removeFromIndex(record), which invokes the (rid)-aware overload
    // below; this branch is logged at WARNING so an unexpected caller (a future refactor of the
    // type-drop path, e.g.) does not silently leave stale entries behind.
    LogManager.instance().log(this, Level.WARNING,
        """
        %s.remove(keys) called without a RID; sparse vector index needs the per-RID variant. \
        No postings were removed. Caller should switch to remove(keys, rid).""", null, getName());
  }

  @Override
  public void remove(final Object[] keys, final Identifiable rid) {
    if (rid == null)
      return;
    if (isReplayKey(keys)) {
      // Replay path. The marker carries the per-posting RID (the same value Raft serialized into
      // the WAL); the {@code rid} parameter is intentionally unused on this branch since the
      // underlying LSM-Tree shell never sees these postings.
      applyReplayPosting((SparsePostingReplayKey) keys[0], false);
      return;
    }

    // As put() indexed them when the record was written, which for a record stored before issue #10789 was a truncation:
    // refusing here would leave its postings behind and the record impossible to delete
    final int[]   indices = toIntArray(keys[0], false);
    final float[] values  = toFloatArray(keys[1]);
    if (indices == null || values == null)
      return;
    if (indices.length != values.length)
      throw new IndexException(
          "Sparse vector indices and weights must have the same length on remove (got "
              + indices.length + " and " + values.length + ")");
    final RID actualRid = rid.getIdentity();

    for (int i = 0; i < indices.length; i++) {
      if (values[i] == 0.0f)
        continue;
      queueOrApply(false, indices[i], actualRid, values[i]);
    }
  }

  /**
   * Computes the top-K records by sparse dot product against the supplied query.
   * <p>
   * If the index was created with {@code modifier = "IDF"}, each query weight is scaled by the
   * inverse document frequency of its dimension before scoring (Robertson-Sparck-Jones BM25-style
   * IDF). Otherwise the score is the plain dot product.
   *
   * @param queryIndices non-negative dimension ids of the query
   * @param queryValues  weights matching {@code queryIndices}
   * @param k            number of neighbors to return; must be > 0
   * @param allowedRIDs  optional whitelist; null means no restriction. Applied as a post-filter: the
   *                     candidate fetch widens (x8 per step, up to {@code MAX_OVERFETCH_ROWS}) while
   *                     the whitelist leaves fewer than K, so members ranked low are still found
   *                     (issue #12716). A predicate whitelist (a {@code where}) that accepts few
   *                     records therefore tests, and loads the record of, up to that many candidates.
   *
   * @return ordered list of (RID, score) pairs from highest to lowest score, capped at {@code k}.
   */
  public List<RidScore> topK(final int[] queryIndices, final float[] queryValues, final int k, final Set<RID> allowedRIDs) {
    return topK(queryIndices, queryValues, k, allowedRIDs, transactionOverlay());
  }

  /**
   * {@link #topK(int[], float[], int, Set)} against an overlay the CALLER resolved (issue #7966).
   * <p>
   * The no-overlay overload resolves one from whatever transaction is bound to the thread it runs on, which is
   * right for a caller that searches on its own thread and wrong for one that fans out: on a
   * {@code SparseVectorScoringPool} worker there is no transaction to find, so the same query would read its own
   * writes on the serial plan and miss them on the parallel one. A fan-out caller resolves the overlay up front and
   * passes it here.
   *
   * @param overlay what this transaction has queued for this index, or {@code null} for the committed state alone
   */
  public List<RidScore> topK(final int[] queryIndices, final float[] queryValues, final int k, final Set<RID> allowedRIDs,
      final SparseTransactionOverlay overlay) {
    checkIsValid();
    checkQueryArrays(queryIndices, queryValues);
    if (k <= 0)
      throw new IndexException("k must be > 0");
    return topKWeighted(queryIndices, effectiveWeights(queryIndices, queryValues), k, allowedRIDs, overlay);
  }

  /**
   * {@link #topK(int[], float[], int, Set, SparseTransactionOverlay)} with the weights already scaled by
   * {@link #effectiveWeights(int[], float[])}. A fan-out caller (one search per bucket index of a type) resolves them ONCE
   * and hands the same array to every search: with the {@code IDF} modifier each resolution counts the postings under
   * every query dim in every bucket of the type, so one per search would multiply that cost by the number of buckets.
   *
   * @param effectiveWeights what {@link #effectiveWeights(int[], float[])} returned for {@code queryIndices}
   */
  public List<RidScore> topKWeighted(final int[] queryIndices, final float[] effectiveWeights, final int k,
      final Set<RID> allowedRIDs, final SparseTransactionOverlay overlay) {
    return topKWeighted(queryIndices, effectiveWeights, k, allowedRIDs, overlay, WorkGuard.forCommandDeadline(null));
  }

  /**
   * {@link #topKWeighted(int[], float[], int, Set, SparseTransactionOverlay)} bound by {@code guard}: the search stops with
   * the abort of the guard (the command's deadline, or the termination of its statement) before each attempt, while it scans
   * the postings and while it loads the candidates to rescore, instead of running to the end. A fan-out caller runs this on a
   * pool thread, so the guard must leave the interrupt flag of the thread alone (see {@link WorkGuard#withoutInterrupt()}).
   * The guard is also the one an embedded call gets when it passes none: the statement registered on the calling thread, if
   * any.
   */
  public List<RidScore> topKWeighted(final int[] queryIndices, final float[] effectiveWeights, final int k,
      final Set<RID> allowedRIDs, final SparseTransactionOverlay overlay, final WorkGuard guard) {
    checkIsValid();
    checkQueryArrays(queryIndices, effectiveWeights);
    if (k <= 0)
      throw new IndexException("k must be > 0");

    final List<RidScore> committed = committedTopK(queryIndices, effectiveWeights, k, allowedRIDs,
        overlay != null ? overlay.touchedRIDs() : null, overlay != null ? overlay.touchedCount() : 0, guard);

    if (overlay == null)
      return committed;

    // The transaction's own rows, scored from what it has queued, merged into the committed ones by score. Each side
    // is the top-k of its own population, so the merge is the top-k of the union. The pending side is exact: the
    // overlay holds the full-precision weights the transaction queued. The committed side is exact in its scores
    // when rescoring is on, but it is the top-k of the k * oversample candidates the quantized pass picked, so its
    // recall is bounded by rescoreOversample; with rescoring off it is exact only under the quantized scoring.
    return mergeByScore(committed, overlay.topK(queryIndices, effectiveWeights, allowedRIDs, k, guard), k);
  }

  /**
   * The committed top-{@code k}, exactly rescored when the index rescores (issue #8576), skipping every RID in
   * {@code pendingRIDs} and every RID outside a non-empty {@code allowedRIDs}.
   * <p>
   * The rescoring loads each candidate's record and drops the candidates whose record is gone, which a commit deleting
   * them between the index answer and the record load makes exactly the best-scored ones. So an answer that comes up
   * short of {@code k} because candidates were dropped asks the engine again with a wider candidate budget, against the
   * state committed by then, instead of answering short while the index holds more (issue #9692, the sparse twin of
   * the dense BINARY rerank's #9396). It stops as soon as {@code k} come back, when the engine returned fewer
   * candidates than asked (the index really holds fewer), when the budget cannot grow, or after
   * {@link #STALE_TOP_UP_MAX_ATTEMPTS}. With rescoring off nothing is loaded, so nothing is dropped here: a stale RID is
   * returned as it is and the caller resolving it is the one that tops it up.
   */
  private List<RidScore> committedTopK(final int[] queryIndices, final float[] effectiveWeights, final int k,
      final Set<RID> allowedRIDs, final Set<RID> pendingRIDs, final int touchedCount, final WorkGuard guard) {
    final boolean filtered = allowedRIDs != null && !allowedRIDs.isEmpty();
    // With exact rescoring on (issue #8576) the committed side keeps k * oversample candidates for it to choose from:
    // their quantized scores decide only who is a candidate, never the final order.
    final int oversample = rescoreOversample();
    int keep = oversampled(k, oversample);
    int previousFetchK = -1;
    // How many candidates a filtered search fetches per row it wants. A filter that leaves the answer short of it while the
    // index still holds more candidates widens it and asks again (see below)
    int filterFanout = FILTER_OVERFETCH;
    // How many members of the allow-list this index can return at most, counted the first time a widening is considered
    // (-1 until then): a fetch that already holds them all has nothing left to widen for
    int filterMembers = -1;
    List<RidScore> committed = List.of();
    for (int attempt = 0; attempt < STALE_TOP_UP_MAX_ATTEMPTS; attempt++) {
      guard.check();
      // Over-fetch when an allowedRIDs whitelist is in play to reduce the chance of returning fewer than K items
      // because the top-scored RIDs were filtered out: filterFanout candidates per row wanted, widened below while the
      // filter leaves the answer short. MAX_OVERFETCH_ROWS keeps worst-case work bounded even when the filter is very
      // selective.
      //
      // The overlay widens it by exactly the number of RIDs the transaction has touched (issue #7966): those are
      // dropped from the committed answer below - their committed vector is stale, and a deleted record must not
      // come back - so fetching k of them and discarding some would under-fill. Fetching k + touched cannot.
      final long widened = (long) keep + touchedCount;
      // The unfiltered branch stays UNCAPPED, as it was before the overflow guard went in (PR #8001 review). The
      // 100_000 ceiling belongs to the over-fetch: it bounds the multiplier applied to compensate for a selective
      // filter, not the caller's own k. Capping the unfiltered branch made this method quietly return at most
      // 100_000 rows to a caller that asked for more and would previously have got them all - a truncation with no
      // error to notice it by. The SQL function refuses a k that large long before it reaches here, but this method
      // is public and an embedded caller is not going through it.
      final int fetchK = filtered ? (int) Math.min(widened * filterFanout, MAX_OVERFETCH_ROWS) : (int) Math.min(widened, Integer.MAX_VALUE);
      // A budget the cap kept where it was would only fetch the same candidates again.
      if (fetchK == previousFetchK)
        break;
      previousFetchK = fetchK;

      final List<RidScore> raw;
      try {
        raw = engine.topK(queryIndices, effectiveWeights, fetchK, guard);
      } catch (final IOException e) {
        throw new IndexException("Sparse vector top-K failed", e);
      }

      final List<RidScore> candidates;
      if (!filtered && pendingRIDs == null)
        candidates = raw.size() <= keep ? raw : raw.subList(0, keep);
      else {
        final List<RidScore> out = new ArrayList<>(Math.min(keep, raw.size()));
        int examined = 0;
        for (final RidScore r : raw) {
          guard.checkPeriodically(++examined);
          if (filtered && !allowedRIDs.contains(r.rid()))
            continue;
          if (pendingRIDs != null && pendingRIDs.contains(r.rid()))
            continue;
          out.add(r);
          if (out.size() == keep)
            break;
        }
        candidates = out;
      }

      // A filter ranks no better than the candidates it is applied to: when it left fewer than `keep` of a budget the index
      // filled completely, the members of the list that are left sit further down the ranking than this fetch reached, and
      // answering now would be a short (or empty) answer while the index holds them. Widen the fetch and ask again, until
      // the answer is full, the index runs out of candidates, or the budget reaches MAX_OVERFETCH_ROWS, as the dense search
      // keeps walking until it holds k members of the list. A listed allow-list smaller than `keep` would otherwise always
      // widen to the cap, for members the first fetch already found: it stops once the fetch holds every member it lists here
      if (filtered && candidates.size() < keep && raw.size() >= fetchK && fetchK < MAX_OVERFETCH_ROWS
          && attempt + 1 < STALE_TOP_UP_MAX_ATTEMPTS) {
        if (filterMembers < 0)
          filterMembers = allowListMembersInBucket(allowedRIDs);
        if (candidates.size() < filterMembers) {
          filterFanout *= FILTER_OVERFETCH_GROWTH;
          continue;
        }
      }

      if (oversample == 0)
        return candidates.size() <= k ? candidates : candidates.subList(0, k);

      committed = rescoreExactly(candidates, queryIndices, effectiveWeights, k, guard);

      // rescoreExactly keeps every candidate whose record it found, so an answer below both k and the candidate count
      // means records were gone. Anything else is the real answer: k found, or the index holding fewer.
      final boolean shortBecauseDropped = committed.size() < k && committed.size() < candidates.size();
      // The engine had fewer than the budget AND the selection above used all of them: a filtered fetch is wider than
      // `keep`, so a short raw list alone does not mean the candidates ran out before `keep` did.
      final boolean indexExhausted = raw.size() < fetchK && candidates.size() < keep;
      if (!shortBecauseDropped || indexExhausted)
        break;
      // The cap bounds what the top-up ADDS, like oversampled() does. A first pass that already asked for more than it
      // (a k * oversample past MAX_OVERFETCH_ROWS) would otherwise be "widened" into a narrower one (PR #9698 review).
      final int wider = (int) Math.min((long) keep * STALE_TOP_UP_GROWTH, Math.max(k, MAX_OVERFETCH_ROWS));
      if (wider <= keep)
        break;
      keep = wider;
    }
    return committed;
  }

  /**
   * An upper bound of the members of {@code allowedRIDs} this index can return: those of a listed allow-list that live in its
   * bucket. The size of a {@link PredicateRidSet} is no count of what it accepts (a {@code where} decides one candidate at a
   * time, and testing a listed member would load its record), so it is taken as it is.
   */
  private int allowListMembersInBucket(final Set<RID> allowedRIDs) {
    if (allowedRIDs instanceof PredicateRidSet)
      return allowedRIDs.size();
    final int bucketId = getAssociatedBucketId();
    if (bucketId < 0)
      return allowedRIDs.size();
    int members = 0;
    for (final RID rid : allowedRIDs)
      if (rid.getBucketId() == bucketId)
        ++members;
    return members;
  }

  /** The exact-rescoring oversampling this index applies; see {@link LSMSparseVectorIndexMetadata#rescoreOversample}. */
  private int rescoreOversample() {
    return sparseMetadata != null ?
        sparseMetadata.effectiveRescoreOversample() :
        LSMSparseVectorIndexMetadata.DEFAULT_RESCORE_OVERSAMPLE;
  }

  /**
   * Replaces the index scores of {@code candidates} with exact ones, computed from each record's own full-precision
   * weights, and keeps the best {@code k} (issue #8576).
   * <p>
   * The segments store quantized weights (INT8 by default), so the scores the engine ranks by carry a quantization
   * error - and not a fixed one: every compaction merge re-quantizes the weights it carries onto the grid of a new
   * block, so how far a stored weight has drifted depends on how the data was committed and merged. Ranking the
   * final answer by the exact dot product makes it independent of all that: the quantized scores only pick the
   * candidates, which is why the caller fetches more of them than it returns. The records are the source of truth
   * for the weights and are loaded anyway to return the results, so no second copy of them is kept.
   * <p>
   * The score formula is the engine's, term for term: each query entry contributes on its own (a dimension asked
   * twice counts twice), with the same effective - IDF-scaled when so configured - query weights.
   * <p>
   * A candidate is dropped for ONE reason only: its record is gone. The stale top-ups of {@link #committedTopK},
   * {@code topKGrouped} and {@code committedForGroups} read "fewer out than in" as exactly that (issue #9692), so a new
   * reason to drop a candidate here has to be told apart from it there, or it turns into needless retries.
   */
  private List<RidScore> rescoreExactly(final List<RidScore> candidates, final int[] queryIndices,
      final float[] effectiveWeights, final int k, final WorkGuard guard) {
    if (candidates.isEmpty())
      return candidates;

    // The query sorted by dimension with duplicate entries summed, for a binary search per record weight. The index
    // rides in the low half so the sort needs no boxing.
    final long[] packed = new long[queryIndices.length];
    for (int i = 0; i < queryIndices.length; i++)
      packed[i] = ((long) queryIndices[i] << 32) | i;
    Arrays.sort(packed);
    final int[] dims = new int[packed.length];
    final double[] weights = new double[packed.length];
    int m = 0;
    for (final long p : packed) {
      final float w = effectiveWeights[(int) p];
      if (w == 0.0f)
        continue;
      final int dim = (int) (p >>> 32);
      if (m > 0 && dims[m - 1] == dim)
        weights[m - 1] += w;
      else {
        dims[m] = dim;
        weights[m++] = w;
      }
    }

    final DatabaseInternal db = underlyingIndex.getMutableIndex().getDatabase();
    final List<String> propertyNames = getPropertyNames();
    final String tokensProperty = propertyNames.get(0);
    final String weightsProperty = propertyNames.get(1);
    final boolean[] matched = new boolean[m];
    final List<RidScore> rescored = new ArrayList<>(candidates.size());
    // This can run on a SparseVectorScoringPool worker (the per-bucket fan-out of vector.sparseNeighbors), which has
    // no database context of its own. Established explicitly and torn down afterwards, create-only-if-absent, exactly
    // as PaginatedSparseVectorEngine's partitioned scoring does it and for the same reasons: the task may also run
    // inline on the caller's thread (caller-runs rejection), where an existing context must be neither re-initialised
    // (that would roll the caller's transaction back) nor removed.
    final boolean contextCreated = DatabaseContext.INSTANCE.getContextIfExists(db.getDatabasePath()) == null;
    if (contextCreated)
      DatabaseContext.INSTANCE.init(db);
    try {
      rescoreInto(candidates, rescored, db, tokensProperty, weightsProperty, dims, weights, m, matched, guard);
    } finally {
      if (contextCreated)
        DatabaseContext.INSTANCE.removeContext(db.getDatabasePath());
    }
    rescored.sort(BmwScorer.BY_SCORE_DESC);
    return rescored.size() <= k ? rescored : new ArrayList<>(rescored.subList(0, k));
  }

  private static void rescoreInto(final List<RidScore> candidates, final List<RidScore> rescored, final DatabaseInternal db,
      final String tokensProperty, final String weightsProperty, final int[] dims, final double[] weights, final int m,
      final boolean[] matched, final WorkGuard guard) {
    int loaded = 0;
    for (final RidScore candidate : candidates) {
      // One record load per candidate, and a caller can ask for as many candidates as the index holds
      guard.checkPeriodically(++loaded);
      final Document record;
      try {
        record = (Document) db.lookupByRID(candidate.rid(), true);
      } catch (final RecordNotFoundException e) {
        // Deleted after the index answered: there is nothing left to return for it.
        continue;
      }
      // Read as remove() reads them: the postings of a record stored before issue #10789 were written truncated
      final int[] tokens = toIntArray(record.get(tokensProperty), false);
      final float[] values = toFloatArray(record.get(weightsProperty));
      if (tokens == null || values == null || tokens.length != values.length) {
        // Not a shape put() would have indexed: keep the score the index gave rather than invent one.
        rescored.add(candidate);
        continue;
      }
      Arrays.fill(matched, false);
      double score = 0.0;
      // Backwards, so a dimension the record lists twice counts once, at its last weight: put() applies the entries
      // in order, and the later posting for the same (dimension, RID) is the one the index keeps.
      for (int j = tokens.length - 1; j >= 0; j--) {
        final int at = Arrays.binarySearch(dims, 0, m, tokens[j]);
        if (at >= 0 && !matched[at]) {
          matched[at] = true;
          score += weights[at] * values[j];
        }
      }
      rescored.add(new RidScore(candidate.rid(), (float) score));
    }
  }

  /**
   * The best {@code k} of two already-sorted, disjoint score lists, highest first. Disjoint by construction: the
   * committed side skips every RID the overlay holds.
   */
  private static List<RidScore> mergeByScore(final List<RidScore> committed, final List<RidScore> pending, final int k) {
    // Asserted rather than only documented (PR #8001 review): a caller that handed this an unsorted or overlapping
    // pair would not fail here, it would return a ranking that is quietly wrong - and Surefire runs this repository
    // with -ea, so a caller added without those properties trips this before it can ship. Not a hard check: the two
    // lists are the whole result set of a query, and re-validating them per query would pay O(n) on the hot path to
    // guard against a mistake only a code change can introduce.
    assert isDescending(committed) && isDescending(pending) : "mergeByScore() inputs must be sorted by score, highest first";
    assert disjoint(committed, pending) : "mergeByScore() inputs must be disjoint: the committed side skips every RID the overlay holds";

    if (pending.isEmpty())
      return committed;
    if (committed.isEmpty())
      return pending.size() <= k ? pending : pending.subList(0, k);

    final List<RidScore> merged = new ArrayList<>(Math.min(k, committed.size() + pending.size()));
    int c = 0;
    int p = 0;
    while (merged.size() < k && (c < committed.size() || p < pending.size())) {
      if (p == pending.size() || (c < committed.size() && committed.get(c).score() >= pending.get(p).score()))
        merged.add(committed.get(c++));
      else
        merged.add(pending.get(p++));
    }
    return merged;
  }

  private static boolean isDescending(final List<RidScore> scores) {
    for (int i = 1; i < scores.size(); i++)
      if (scores.get(i - 1).score() < scores.get(i).score())
        return false;
    return true;
  }

  private static boolean disjoint(final List<RidScore> a, final List<RidScore> b) {
    if (a.isEmpty() || b.isEmpty())
      return true;
    final Set<RID> seen = new HashSet<>(a.size() * 4 / 3 + 1);
    for (final RidScore r : a)
      seen.add(r.rid());
    for (final RidScore r : b)
      if (seen.contains(r.rid()))
        return false;
    return true;
  }

  /**
   * What {@link #removedSince} compares with, taken before a search scores (issue #15430). A search scores the postings of a RID
   * and reads its record afterwards: a commit in between can delete the record and give its RID to an inserted one, or give the
   * record another vector, and the record read is then not the one scored.
   */
  public long removalMark() {
    return engine.removalStamps().mark();
  }

  /**
   * Whether a commit may have taken the postings of {@code rid} out of this index after {@code mark} ({@link #removalMark()}) was
   * taken: the record read under {@code rid} may then not be the one a search that took the mark scored. "No" is exact, "yes" can
   * be the removal of another RID, and is answered by searching again (issue #15430).
   */
  public boolean removedSince(final RID rid, final long mark) {
    return engine.removalStamps().removedSince(rid, mark);
  }

  /**
   * What the transaction bound to THIS thread has queued for this index, or {@code null} when it has queued nothing
   * - which is every read-only query, and costs one map lookup (issue #7966).
   * <p>
   * Public because a caller that fans its per-bucket searches out to a pool has to resolve it here, on its own
   * thread, and hand it to the workers: see {@link #topK(int[], float[], int, Set, SparseTransactionOverlay)}.
   */
  public SparseTransactionOverlay transactionOverlay() {
    final TransactionContext tx = underlyingIndex.getMutableIndex().getDatabase().getTransactionIfExists();
    if (tx == null || tx.getStatus() != TransactionContext.STATUS.BEGUN)
      return null;

    // Cached on the transaction under the lane version, exactly as the dense overlay is (issue #7967, and the gap
    // named in the PR #8001 review). The overlay is a pure function of the lanes, and a sparse one is dearer to
    // build than a dense one: a learned-sparse record queues one entry per non-zero dimension, hundreds of them,
    // so a transaction that ingests and searches in turn was replaying its whole posting set per search.
    final TransactionIndexContext changes = tx.getIndexChanges();
    final Object cached = changes.cachedIndexView(this);
    if (cached != null)
      return cached == TransactionIndexContext.NO_VIEW ? null : (SparseTransactionOverlay) cached;

    final SparseTransactionOverlay built = SparseTransactionOverlay.of(changes.getUnorderedIndexKeys(getName()));
    changes.cacheIndexView(this, built);
    return built;
  }

  /**
   * Top-K with traversal-integrated {@code groupBy} (issue #4071). Equivalent shape to
   * {@link #topK} but pushes the grouping into the BMW DAAT loop: a per-group min-heap replaces
   * the global K-heap, the {@code allowedRIDs} filter is applied inline (no over-fetch), and the
   * pruning threshold tightens to the global per-group worst once every group has reached
   * {@code groupSize}.
   * <p>
   * Picks up the same IDF weighting as {@link #topK} when the index was created with
   * {@code modifier = "IDF"} so callers can swap the two methods without changing the scoring
   * model.
   *
   * @param queryIndices     non-negative dimension ids of the query
   * @param queryValues      weights matching {@code queryIndices}
   * @param limit            max number of distinct groups to return; must be {@code > 0}
   * @param groupSize        max records per group; must be {@code > 0}
   * @param allowedRIDs      optional whitelist; applied inside the BMW loop, no over-fetch needed
   * @param groupKeyResolver maps a candidate RID to its group key, or {@link GroupAdmissionState#UNRESOLVED} for a candidate
   *                         whose record it cannot read, which is skipped (issue #10002); {@code null} group keys are
   *                         allowed (single "null" bucket)
   *
   * @return ordered list of (RID, score) pairs from highest to lowest score; capped at
   *         {@code limit * groupSize}, with each distinct group key represented at most
   *         {@code groupSize} times.
   */
  public List<RidScore> topKGrouped(final int[] queryIndices, final float[] queryValues, final int limit, final int groupSize,
      final Set<RID> allowedRIDs, final Function<RID, Object> groupKeyResolver) {
    return topKGrouped(queryIndices, queryValues, limit, groupSize, allowedRIDs, groupKeyResolver, transactionOverlay());
  }

  /**
   * {@link #topKGrouped(int[], float[], int, int, Set, Function)} against an overlay the CALLER resolved, for the
   * same reason the ungrouped overload has one (issue #7966).
   */
  public List<RidScore> topKGrouped(final int[] queryIndices, final float[] queryValues, final int limit, final int groupSize,
      final Set<RID> allowedRIDs, final Function<RID, Object> groupKeyResolver, final SparseTransactionOverlay overlay) {
    checkIsValid();
    checkQueryArrays(queryIndices, queryValues);
    checkGroupedArguments(limit, groupSize, groupKeyResolver);
    return topKGroupedWeighted(queryIndices, effectiveWeights(queryIndices, queryValues), limit, groupSize, allowedRIDs,
        groupKeyResolver, overlay);
  }

  /**
   * {@link #topKGrouped(int[], float[], int, int, Set, Function, SparseTransactionOverlay)} with the weights already scaled
   * by {@link #effectiveWeights(int[], float[])}, resolved once by a fan-out caller (see
   * {@link #topKWeighted(int[], float[], int, Set, SparseTransactionOverlay)}).
   */
  public List<RidScore> topKGroupedWeighted(final int[] queryIndices, final float[] effectiveWeights, final int limit,
      final int groupSize, final Set<RID> allowedRIDs, final Function<RID, Object> groupKeyResolver,
      final SparseTransactionOverlay overlay) {
    return topKGroupedWeighted(queryIndices, effectiveWeights, limit, groupSize, allowedRIDs, groupKeyResolver, overlay,
        WorkGuard.forCommandDeadline(null));
  }

  /**
   * {@link #topKGroupedWeighted(int[], float[], int, int, Set, Function, SparseTransactionOverlay)} bound by {@code guard},
   * see {@link #topKWeighted(int[], float[], int, Set, SparseTransactionOverlay, WorkGuard)}.
   */
  public List<RidScore> topKGroupedWeighted(final int[] queryIndices, final float[] effectiveWeights, final int limit,
      final int groupSize, final Set<RID> allowedRIDs, final Function<RID, Object> groupKeyResolver,
      final SparseTransactionOverlay overlay, final WorkGuard guard) {
    checkIsValid();
    checkQueryArrays(queryIndices, effectiveWeights);
    checkGroupedArguments(limit, groupSize, groupKeyResolver);

    // Exact rescoring (issue #8576) widens both caps: which groups win and which members fill them are decided on the
    // exact scores, so the quantized pass only has to hand over enough of each.
    final int oversample = rescoreOversample();
    final long rows = (long) limit * groupSize;
    int widening = groupedWidening(rows, oversample);
    List<RidScore> committed = List.of();
    for (int attempt = 0; attempt < STALE_TOP_UP_MAX_ATTEMPTS; attempt++) {
      guard.check();
      final int groupsAsked = oversampled(limit, widening);
      final int membersAsked = oversampled(groupSize, widening);
      final List<RidScore> candidates;
      try {
        // The excluded set is applied INSIDE the DAAT loop rather than by filtering the result: a grouped search
        // counts admissions per group as it goes, so dropping rows afterwards would leave groups short of their cap
        // with candidates still available (issue #7966).
        candidates = engine.topKGrouped(queryIndices, effectiveWeights, groupsAsked, membersAsked, groupKeyResolver, allowedRIDs,
            overlay != null ? overlay.touchedRIDs() : null, guard);
      } catch (final IOException e) {
        throw new IndexException("Sparse vector grouped top-K failed", e);
      }
      if (oversample == 0) {
        committed = candidates;
        break;
      }

      final List<RidScore> rescored = rescoreExactly(candidates, queryIndices, effectiveWeights, Integer.MAX_VALUE, guard);
      committed = admitGroups(rescored, limit, groupSize, groupKeyResolver);

      // Candidates dropped because their record was gone (issue #9692) may have cost a group its members or its place:
      // ask again with both caps wider, as the ungrouped search does, unless the answer is already full or the engine
      // handed over everything it holds.
      if (rescored.size() == candidates.size() || committed.size() >= rows
          || groupedExhausted(candidates, groupKeyResolver, groupsAsked, membersAsked))
        break;
      final int wider = groupedWidening(rows, grownWidening(widening));
      if (wider <= widening)
        break;
      widening = wider;
    }

    if (overlay == null)
      return committed;

    // EVERY pending row, not the best limit * groupSize of them (PR #8001 review). A global-score cut here happens
    // BEFORE the per-group caps are applied, so it can spend the whole budget on the surplus of one good group and
    // starve another of its only candidate: with limit 2, groupSize 1 and pending A:0.99, A:0.98, B:0.50, a budget of
    // two returns both A rows, admission keeps one and rejects the other, and B is never offered - while the same
    // search after the commit returns A and B. Only the admission pass knows which rows a cap can still take, so it
    // is the only thing allowed to drop one. The overlay already scores its whole pending set to sort it, so this
    // costs list length rather than work, and the admission loop stops as soon as the groups are full.
    final List<RidScore> pending = overlay.topK(queryIndices, effectiveWeights, allowedRIDs, Integer.MAX_VALUE, guard);
    if (pending.isEmpty())
      return committed;

    // The committed pass chose ITS best `limit` groups, and a pending row can promote a group it ranked out, whose
    // committed members that pass therefore never returned. Those groups are asked for again (issue #8002), which is
    // what makes this answer the one the same search gives after the commit - the contract of issue #7966.
    final GroupedTopUpPlanner planner = new GroupedTopUpPlanner(limit, groupSize);
    addSource(planner, committed, groupKeyResolver, true);
    addSource(planner, pending, groupKeyResolver, false);
    // Accumulated over every top-up, like the SQL layer's merges do, although with a single capped source the planner
    // can name at most one. Disjoint from `committed`: a restricted search returns only groups the first pass left out.
    List<RidScore> committedRows = committed;
    for (final GroupedTopUpPlanner.TopUp topUp : planner.plan()) {
      // The committed rows are the only capped source registered here; the pending ones hold every row there is.
      assert topUp.source() == 0 : "only the committed source can need a top-up, got source " + topUp.source();
      final List<RidScore> topUpRows = committedForGroups(queryIndices, effectiveWeights, topUp.groupKeys(), groupSize,
          topUp.floor(), allowedRIDs, groupKeyResolver, overlay.touchedRIDs(), oversample, guard);
      if (committedRows == committed)
        committedRows = new ArrayList<>(committed);
      committedRows.addAll(topUpRows);
    }
    if (committedRows != committed)
      committedRows.sort(BmwScorer.BY_SCORE_DESC);

    final List<RidScore> merged = mergeByScore(committedRows, pending, Integer.MAX_VALUE);

    // The transaction's rows carry no group accounting of their own, so the caps are re-applied over the union. The
    // engine already enforced them on the committed half, which makes this pass idempotent there - the same
    // relationship the SQL layer's own re-application has with a single-bucket result.
    //
    // long, not int (PR #8001 review): limit and groupSize are validated as positive and nothing bounds them from
    // above, so their product overflows to a negative int at around 46341 each. It is a CAPACITY HINT for the list
    // below and nothing more: what bounds the admitted rows is the GroupAdmissionState, at most limit groups of
    // groupSize each, and an ArrayList given a small hint grows, it does not truncate.
    final int rowBudget = (int) Math.min((long) limit * groupSize, MAX_OVERFETCH_ROWS);
    final GroupAdmissionState groups = new GroupAdmissionState(limit, groupSize);
    final List<RidScore> out = new ArrayList<>(Math.min(merged.size(), rowBudget));
    for (final RidScore candidate : merged) {
      if (groups.isFull())
        break;
      if (groups.admit(groupKeyResolver.apply(candidate.rid())))
        out.add(candidate);
    }
    return out;
  }

  /**
   * The best {@code groupSize} members of each of a fixed set of groups, committed rows plus what the calling
   * transaction has queued (issue #8002). The second phase of a grouped search merged across several indexes: an
   * index that ranked a group winning overall out of its own top {@code limit} may still hold members that group
   * needs.
   *
   * @param groupKeys the groups to fill; no other group is ever returned
   * @param floor     only scores strictly above this matter to the caller; {@link Float#NEGATIVE_INFINITY} for none
   * @param overlay   what this transaction has queued for this index, or {@code null} for the committed state alone
   *
   * @return (RID, score) pairs sorted by score descending, at most {@code groupSize} per group, every one above
   *         {@code floor}
   */
  public List<RidScore> topKForGroups(final int[] queryIndices, final float[] queryValues, final Set<Object> groupKeys,
      final int groupSize, final float floor, final Set<RID> allowedRIDs, final Function<RID, Object> groupKeyResolver,
      final SparseTransactionOverlay overlay) {
    checkIsValid();
    checkQueryArrays(queryIndices, queryValues);
    if (groupSize <= 0)
      throw new IndexException("groupSize must be > 0");
    if (groupKeyResolver == null)
      throw new IndexException("groupKeyResolver must not be null");
    if (groupKeys == null || groupKeys.isEmpty())
      return List.of();
    return topKForGroupsWeighted(queryIndices, effectiveWeights(queryIndices, queryValues), groupKeys, groupSize, floor,
        allowedRIDs, groupKeyResolver, overlay);
  }

  /**
   * {@link #topKForGroups(int[], float[], Set, int, float, Set, Function, SparseTransactionOverlay)} with the weights
   * already scaled by {@link #effectiveWeights(int[], float[])}, resolved once by a fan-out caller (see
   * {@link #topKWeighted(int[], float[], int, Set, SparseTransactionOverlay)}).
   */
  public List<RidScore> topKForGroupsWeighted(final int[] queryIndices, final float[] effectiveWeights,
      final Set<Object> groupKeys, final int groupSize, final float floor, final Set<RID> allowedRIDs,
      final Function<RID, Object> groupKeyResolver, final SparseTransactionOverlay overlay) {
    return topKForGroupsWeighted(queryIndices, effectiveWeights, groupKeys, groupSize, floor, allowedRIDs, groupKeyResolver,
        overlay, WorkGuard.forCommandDeadline(null));
  }

  /**
   * {@link #topKForGroupsWeighted(int[], float[], Set, int, float, Set, Function, SparseTransactionOverlay)} bound by
   * {@code guard}, see {@link #topKWeighted(int[], float[], int, Set, SparseTransactionOverlay, WorkGuard)}.
   */
  public List<RidScore> topKForGroupsWeighted(final int[] queryIndices, final float[] effectiveWeights,
      final Set<Object> groupKeys, final int groupSize, final float floor, final Set<RID> allowedRIDs,
      final Function<RID, Object> groupKeyResolver, final SparseTransactionOverlay overlay, final WorkGuard guard) {
    checkIsValid();
    checkQueryArrays(queryIndices, effectiveWeights);
    if (groupSize <= 0)
      throw new IndexException("groupSize must be > 0");
    if (groupKeyResolver == null)
      throw new IndexException("groupKeyResolver must not be null");
    if (groupKeys == null || groupKeys.isEmpty())
      return List.of();

    final List<RidScore> committed = committedForGroups(queryIndices, effectiveWeights, groupKeys, groupSize, floor,
        allowedRIDs, groupKeyResolver, overlay != null ? overlay.touchedRIDs() : null, rescoreOversample(), guard);
    if (overlay == null)
      return committed;

    final List<RidScore> merged = mergeByScore(committed,
        overlay.topK(queryIndices, effectiveWeights, allowedRIDs, Integer.MAX_VALUE, guard), Integer.MAX_VALUE);
    final HashMap<Object, Integer> perGroup = new HashMap<>();
    final List<RidScore> out = new ArrayList<>();
    for (final RidScore candidate : merged) {
      if (candidate.score() <= floor)
        break;
      final Object key = groupKeyResolver.apply(candidate.rid());
      if (groupKeys.contains(key) && perGroup.merge(key, 1, Integer::sum) <= groupSize)
        out.add(candidate);
    }
    return out;
  }

  /**
   * The committed best {@code groupSize} members of each of {@code groupKeys} scoring above {@code floor}, exactly
   * rescored when the index rescores (issue #8576).
   * <p>
   * With rescoring the floor cannot be handed to the engine: it is an EXACT score (the caller took it from rescored
   * rows), and a member whose quantized score sits at or below it may still score above it exactly. So the engine
   * returns the best {@code groupSize * oversample} of each group unpruned, and the floor and the cap are applied to
   * the exact scores here.
   */
  private List<RidScore> committedForGroups(final int[] queryIndices, final float[] effectiveWeights,
      final Set<Object> groupKeys, final int groupSize, final float floor, final Set<RID> allowedRIDs,
      final Function<RID, Object> groupKeyResolver, final Set<RID> excludedRIDs, final int oversample, final WorkGuard guard) {
    final long rows = (long) groupKeys.size() * groupSize;
    int widening = rowWidening(rows, oversample);
    List<RidScore> out = List.of();
    for (int attempt = 0; attempt < STALE_TOP_UP_MAX_ATTEMPTS; attempt++) {
      guard.check();
      final int membersAsked = oversampled(groupSize, widening);
      final List<RidScore> candidates;
      try {
        candidates = engine.topKForGroups(queryIndices, effectiveWeights, groupKeys, membersAsked,
            oversample > 0 ? Float.NEGATIVE_INFINITY : floor, groupKeyResolver, allowedRIDs, excludedRIDs, guard);
      } catch (final IOException e) {
        throw new IndexException("Sparse vector grouped top-K failed", e);
      }
      if (oversample == 0)
        return candidates;

      final List<RidScore> rescored = rescoreExactly(candidates, queryIndices, effectiveWeights, Integer.MAX_VALUE, guard);
      final HashMap<Object, Integer> perGroup = new HashMap<>();
      out = new ArrayList<>((int) Math.min(rescored.size(), rows));
      for (final RidScore candidate : rescored) {
        if (candidate.score() <= floor)
          break;
        // Re-resolved, so a record gone since the engine resolved it reads UNRESOLVED now (issue #10002): only the
        // groups asked for are counted, as topKForGroups counts them
        final Object key = groupKeyResolver.apply(candidate.rid());
        if (groupKeys.contains(key) && perGroup.merge(key, 1, Integer::sum) <= groupSize)
          out.add(candidate);
      }

      // The same top-up as the grouped search (issue #9692): a group left short because its members' records were
      // gone asks again with a wider per-group cap, unless the engine already handed over every member it holds.
      if (rescored.size() == candidates.size() || out.size() >= rows
          // No group budget here: the groups are named by the caller, so only the per-group cap says whether more exist.
          || groupedExhausted(candidates, groupKeyResolver, Integer.MAX_VALUE, membersAsked))
        break;
      final int wider = rowWidening(rows, grownWidening(widening));
      if (wider <= widening)
        break;
      widening = wider;
    }
    return out;
  }

  /** The next widening a grouped stale top-up asks for, clamped rather than left to overflow an int. */
  private static int grownWidening(final int widening) {
    return (int) Math.min((long) Math.max(widening, 1) * STALE_TOP_UP_GROWTH, Integer.MAX_VALUE);
  }

  /**
   * Whether a grouped engine answer holds everything the index has for it: fewer groups than {@code groupsAsked} and
   * no group at its {@code membersAsked} cap, so asking again with wider caps cannot return anything new. Only called
   * once the answer is known to be short, so the group keys it resolves are paid for on that path alone.
   */
  private static boolean groupedExhausted(final List<RidScore> candidates, final Function<RID, Object> groupKeyResolver,
      final int groupsAsked, final int membersAsked) {
    final HashMap<Object, Integer> perGroup = new HashMap<>();
    for (final RidScore candidate : candidates) {
      final Object key = groupKeyResolver.apply(candidate.rid());
      // A record gone since the engine resolved it belongs to no group (issue #10002), so it cannot fill a cap
      if (key != GroupAdmissionState.UNRESOLVED && perGroup.merge(key, 1, Integer::sum) >= membersAsked)
        return false;
    }
    return perGroup.size() < groupsAsked;
  }

  /** The rows of {@code sorted} (best first) that fit {@code limit} groups of at most {@code groupSize} members. */
  private static List<RidScore> admitGroups(final List<RidScore> sorted, final int limit, final int groupSize,
      final Function<RID, Object> groupKeyResolver) {
    final GroupAdmissionState groups = new GroupAdmissionState(limit, groupSize);
    final List<RidScore> out = new ArrayList<>(Math.min(sorted.size(), (int) Math.min((long) limit * groupSize, MAX_OVERFETCH_ROWS)));
    for (final RidScore candidate : sorted) {
      if (groups.isFull())
        break;
      if (groups.admit(groupKeyResolver.apply(candidate.rid())))
        out.add(candidate);
    }
    return out;
  }

  /**
   * The factor a grouped search widens BOTH {@code limit} and {@code groupSize} by, so the rows it asks the engine for
   * grow by its square: reduced until that product stays within {@link #MAX_OVERFETCH_ROWS} (or the caller's own
   * {@code limit * groupSize}, when that is already larger). The SQL function sizes its memory guard on the caller's
   * {@code k * groupSize}, before this widening, so the widening has to bound itself.
   */
  static int groupedWidening(final long rows, final int oversample) {
    // Already at or past the budget: nothing to add. Returning here also keeps the product below from overflowing,
    // since past this point rows < MAX_OVERFETCH_ROWS and oversample <= MAX_RESCORE_OVERSAMPLE.
    if (rows >= MAX_OVERFETCH_ROWS)
      return Math.min(oversample, 1);
    int widening = oversample;
    final long budget = MAX_OVERFETCH_ROWS;
    while (widening > 1 && rows * widening * widening > budget)
      widening--;
    return widening;
  }

  /** As {@link #groupedWidening}, for a search that widens only the per-group cap, so the rows grow linearly. */
  static int rowWidening(final long rows, final int oversample) {
    // Already at or past the budget: nothing to add. Returning here also keeps the product below from overflowing,
    // since past this point rows < MAX_OVERFETCH_ROWS and oversample <= MAX_RESCORE_OVERSAMPLE.
    if (rows >= MAX_OVERFETCH_ROWS)
      return Math.min(oversample, 1);
    int widening = oversample;
    final long budget = MAX_OVERFETCH_ROWS;
    while (widening > 1 && rows * widening > budget)
      widening--;
    return widening;
  }

  /**
   * {@code count} widened by the rescoring oversample. The widening is bounded by {@link #MAX_OVERFETCH_ROWS} like the
   * ungrouped over-fetch, but the caller's own {@code count} never is: the cap limits what the oversample ADDS. So a
   * {@code count} already past {@link #MAX_OVERFETCH_ROWS} gets no extra candidates: its results are still rescored
   * exactly, but chosen from the quantized top {@code count} alone. Only an embedded caller can get there - the SQL
   * function refuses a {@code k} that large.
   */
  private static int oversampled(final int count, final int oversample) {
    return oversample > 1 ? (int) Math.min((long) count * oversample, Math.max(count, MAX_OVERFETCH_ROWS)) : count;
  }

  private static void addSource(final GroupedTopUpPlanner planner, final List<RidScore> rows,
      final Function<RID, Object> groupKeyResolver, final boolean capped) {
    final List<RID> rids = new ArrayList<>(rows.size());
    final float[] scores = new float[rows.size()];
    final List<Object> keys = new ArrayList<>(rows.size());
    for (int i = 0; i < rows.size(); i++) {
      final RidScore row = rows.get(i);
      rids.add(row.rid());
      scores[i] = row.score();
      keys.add(groupKeyResolver.apply(row.rid()));
    }
    planner.addSource(rids, scores, keys, capped);
  }

  private static void checkQueryArrays(final int[] queryIndices, final float[] queryValues) {
    if (queryIndices == null || queryValues == null)
      throw new IndexException("Query indices and values must not be null");
    if (queryIndices.length != queryValues.length)
      throw new IndexException(
          "Query indices and values must have the same length (got " + queryIndices.length + " and " + queryValues.length + ")");
  }

  private static void checkGroupedArguments(final int limit, final int groupSize, final Function<RID, Object> groupKeyResolver) {
    if (limit <= 0)
      throw new IndexException("limit must be > 0");
    if (groupSize <= 0)
      throw new IndexException("groupSize must be > 0");
    if (groupKeyResolver == null)
      throw new IndexException("groupKeyResolver must not be null");
  }

  /**
   * The query weights actually scored: the caller's, times each dim's IDF when the index was created with
   * {@code modifier = "IDF"}. The IDF is a property of the TYPE INDEX (its document frequency over every bucket index, against
   * the record count of the buckets of those indexes, the buckets of a sub-type included), so it is the same whichever bucket
   * index resolves it, and a caller searching several bucket indexes resolves it once and passes the result to the
   * {@code *Weighted} searches instead of letting each one count again. As it is made of what every one of those buckets
   * holds, the record count asks the read permission of each of them, the super type's buckets included when a sub-type is
   * searched.
   * <p>
   * Every bucket index of the type counts its own postings, concurrently on the {@link SparseVectorScoringPool} as the
   * per-bucket searches of a fan-out are, so the counting takes about what counting one bucket's postings does. It runs on
   * the calling thread alone when the caller holds uncommitted changes (a worker could not see a segment its transaction
   * flushed) or is itself a pool worker.
   * <p>
   * Inside a transaction both counts are the transaction's view: {@code N} counts its pending rows, so {@code df} counts the
   * vectors its overlay leaves the touched rows with instead of their committed postings (issue #14709).
   */
  public float[] effectiveWeights(final int[] queryIndices, final float[] queryValues) {
    return effectiveWeights(queryIndices, queryValues, WorkGuard.forCommandDeadline(null));
  }

  /**
   * {@link #effectiveWeights(int[], float[])} bound by {@code guard}: counting the postings under a query dim walks all of
   * them, on every bucket index of the type, and stops with the abort of the guard. The counts run on pool threads, which
   * read a copy of the guard that leaves the interrupt flag alone.
   */
  public float[] effectiveWeights(final int[] queryIndices, final float[] queryValues, final WorkGuard guard) {
    checkIsValid();
    checkQueryArrays(queryIndices, queryValues);
    final boolean useIDF = sparseMetadata != null
        && LSMSparseVectorIndexMetadata.MODIFIER_IDF.equals(sparseMetadata.modifier);
    if (!useIDF)
      return queryValues.clone();

    final WorkGuard countGuard = guard.withoutInterrupt();
    final List<LSMSparseVectorIndex> typeIndexes = bucketIndexesOfType();
    final List<Callable<long[]>> counts = new ArrayList<>(typeIndexes.size());
    for (final LSMSparseVectorIndex bucketIndex : typeIndexes) {
      // Resolved here, on the caller's thread, for the reason the searches resolve theirs here: a pool worker sees no transaction.
      // N counts the transaction's rows, so df has to count them too (issue #14709)
      final SparseTransactionOverlay overlay = bucketIndex.transactionOverlay();
      counts.add(() -> bucketIndex.countPostings(queryIndices, queryValues, overlay, countGuard));
    }
    final DatabaseInternal database = underlyingIndex.getMutableIndex().getDatabase();
    final boolean serial = SparseVectorScoringPool.callerHoldsUncommittedChanges(database.getDatabasePath());

    final long[] documentFrequency = new long[queryIndices.length];
    for (final long[] partial : SparseVectorScoringPool.runAll(database, counts, serial, guard))
      for (int i = 0; i < documentFrequency.length; i++)
        documentFrequency[i] += partial[i];

    final long n = totalDocuments(typeIndexes);
    final float[] effectiveWeights = new float[queryValues.length];
    for (int i = 0; i < queryValues.length; i++)
      if (queryValues[i] != 0.0f)
        effectiveWeights[i] = queryValues[i] * idf(n, documentFrequency[i]);
    return effectiveWeights;
  }

  /**
   * Every bucket index of the type index this index belongs to, itself included (the buckets of a sub-type too): the
   * population an IDF document frequency and {@code N} are counted over. Just this index when it is not part of a type's indexes.
   */
  private List<LSMSparseVectorIndex> bucketIndexesOfType() {
    final IndexInternal[] bucketIndexes = typeIndex != null ? typeIndex.getIndexesOnBuckets() : null;
    if (bucketIndexes == null)
      return List.of(this);
    final List<LSMSparseVectorIndex> siblings = VectorUtils.collectSubIndexesOnce(bucketIndexes, LSMSparseVectorIndex.class, null);
    return siblings.contains(this) ? siblings : List.of(this);
  }

  /**
   * The live postings of THIS bucket index under each query dim, aligned with {@code queryIndices}: the part of a document
   * frequency one bucket index holds. A dim with a zero weight is not scored and is not counted (0), and a dim repeated in
   * the query is counted once. O(df) per distinct dim. With an {@code overlay}, the count is the transaction's view: the rows
   * it touched are counted by the vector it leaves them with rather than by their committed postings.
   */
  private long[] countPostings(final int[] queryIndices, final float[] queryValues, final SparseTransactionOverlay overlay,
      final WorkGuard guard) {
    final long[] counts = new long[queryIndices.length];
    final HashMap<Integer, Long> dfCache = new HashMap<>();
    for (int i = 0; i < queryIndices.length; i++) {
      final int qDim = queryIndices[i];
      if (qDim < 0)
        throw new IndexException("Query dimension must be >= 0, found: " + qDim);
      if (queryValues[i] == 0.0f)
        continue;
      Long df = dfCache.get(qDim);
      if (df == null) {
        guard.check();
        df = countPostings(qDim, guard);
        if (overlay != null)
          df += overlay.countWithDim(qDim) - countLivePostings(qDim, overlay.touchedRIDsInPostingOrder(), guard);
        dfCache.put(qDim, df);
      }
      counts[i] = df;
    }
    return counts;
  }

  /** Counts live postings under one dimension via the engine's merged cursor. O(df). */
  private long countPostings(final int dim, final WorkGuard guard) {
    try {
      return engine.countDim(dim, guard);
    } catch (final IOException e) {
      throw new IndexException("Failed to count postings for dim " + dim, e);
    }
  }

  /** How many of {@code sortedRids} hold a committed live posting under one dimension. */
  private long countLivePostings(final int dim, final RID[] sortedRids, final WorkGuard guard) {
    try {
      return engine.countLive(dim, sortedRids, guard);
    } catch (final IOException e) {
      throw new IndexException("Failed to count postings for dim " + dim, e);
    }
  }

  /**
   * Robertson-Sparck-Jones IDF as used by Qdrant's IDF modifier and BM25 scoring.
   * Returns {@code ln((N - df + 0.5) / (df + 0.5) + 1)}, which is non-negative for any
   * non-negative {@code N} and {@code df}.
   */
  private static float idf(final long n, final long df) {
    final double numerator = (double) (n - df) + 0.5;
    final double denominator = (double) df + 0.5;
    return (float) Math.log((numerator / denominator) + 1.0);
  }

  /**
   * {@code N} of the IDF formula: the records of the buckets whose postings the document frequency is counted over, so both
   * count one population. The type's own record count left out the records of a sub-type, whose postings a parent index
   * holds, and the weight of a dim the sub-type holds more often than the parent has records went negative (issue #14525).
   */
  private long totalDocuments(final List<LSMSparseVectorIndex> typeIndexes) {
    final DatabaseInternal database = underlyingIndex.getMutableIndex().getDatabase();
    long total = 0;
    for (final LSMSparseVectorIndex bucketIndex : typeIndexes)
      total += database.getSchema().getBucketById(bucketIndex.getAssociatedBucketId()).count();
    return total;
  }

  /**
   * Read-only handle to the wrapped LSM-Tree shell. The shell is a registration scaffolding only;
   * it does not contain postings - those live in {@link SparseSegmentComponent} files owned by
   * the engine.
   */
  public LSMTreeIndex getUnderlyingIndex() {
    return underlyingIndex;
  }

  public LSMSparseVectorIndexMetadata getSparseMetadata() {
    return sparseMetadata;
  }

  public PaginatedSparseVectorEngine getEngine() {
    return engine;
  }

  // --------------------------- internals ---------------------------

  private static PaginatedSparseVectorEngine openEngine(final LSMTreeIndex shell,
      final LSMSparseVectorIndexMetadata metadata) {
    // Already-written segments are self-describing (each header stores its own quantization code), so
    // the metadata quantization only governs how NEW segments (memtable flushes and compactions) are
    // encoded. A null metadata (legacy load path) falls back to the INT8 default.
    final SegmentParameters params = metadata == null ?
        SegmentParameters.defaults() :
        SegmentParameters.builder().weightQuantization(metadata.weightQuantization).build();
    return new PaginatedSparseVectorEngine(shell.getMutableIndex().getDatabase(), shell.getName(), params);
  }

  /**
   * Either queues the operation onto the active transaction (so it is applied at commit time
   * along with all other index changes that participate in lock ordering and recovery), or
   * applies it directly when no transaction is in flight.
   * <p>
   * <b>Memtable bounding.</b> The post-commit callback registered via
   * {@link TransactionContext#addAfterCommitCallbackIfAbsent} fires once per transaction (keyed
   * by index name) and asks the engine to flush iff the memtable has accumulated at least
   * {@link PaginatedSparseVectorEngine#DEFAULT_MEMTABLE_FLUSH_THRESHOLD} postings. Without this
   * hook a long bulk-load grows the memtable unbounded toward OOM; the threshold lets small
   * individual commits coalesce into a single segment instead of producing one segment per
   * commit. A clean shutdown still flushes via {@link #flush()} (called from
   * {@code LocalDatabase.closeInternal}) regardless of the memtable size.
   */
  private void queueOrApply(final boolean add, final int dim, final RID rid, final float weight) {
    final TransactionContext tx = underlyingIndex.getMutableIndex().getDatabase().getTransactionIfExists();
    if (tx != null && tx.getStatus() == TransactionContext.STATUS.BEGUN) {
      // Before the commit, holding none of its locks: the posting logs exist and are replayed, and the backpressure a write
      // owes is paid here rather than at the publication, which runs under the commit's locks (issue #11239)
      engine.beforeTransactionalWrite();
      tx.addIndexOperation(this,
          add ? TransactionIndexContext.IndexKey.IndexKeyOperation.ADD
              : TransactionIndexContext.IndexKey.IndexKeyOperation.REMOVE,
          new Object[] { new SparsePostingReplayKey(dim, rid, weight) }, rid);
      // Pre-built callback key: this runs once per POSTING (hundreds per record on learned-sparse
      // corpora), so building the string here would concatenate millions of times per bulk load.
      tx.addAfterCommitCallbackIfAbsent(afterCommitFlushKey, engine::maybeFlush);
      return;
    }
    // #7933: no open transaction to queue onto, but the commit of one may still be in flight. Before #8983 an UPDATE
    // indexed here: commit1stPhase() drained its deferred writes through updateRecordNoLock, which re-ran
    // DocumentIndexer with the status no longer BEGUN, BEFORE the page versions are validated. That flush no longer
    // indexes (save() queued the changes), but this deferral stays for any other write that reaches the index while
    // a commit is in flight: applying straight through would leak what an aborted transaction must not leave behind.
    // record() carries a tripwire for a posting arriving after its transaction concluded. Should it ever fire, it
    // surfaces from inside commit1stPhase() - here, or through indexChanges.commit() below - not from wherever the
    // conclusion ran, which is where a reader would go looking first.
    final SparseVectorReplayBuffer buffer = replayBuffer(tx);
    if (buffer != null) {
      buffer.record(dim, rid, weight, !add);
      return;
    }

    if (add)
      engine.put(dim, rid, weight);
    else
      engine.remove(dim, rid);
  }

  /**
   * Takes delivery of a single posting carried through commit replay via {@link SparsePostingReplayKey}.
   * <p>
   * <b>Deferred, not applied (issue #7933).</b> The replay runs inside {@code commit1stPhase()} BEFORE the page
   * versions are validated, so a transaction that then loses the MVCC check has already replayed every one of its
   * postings - and this index's replay writes into the engine's process-wide {@link Memtable}, which no rollback
   * can reach. Buffering here and publishing from {@link SparseVectorReplayBuffer#publishIndexReplay()} - which
   * {@code TransactionContext.reset()} calls, and which a rolled back transaction never reaches - is what keeps an
   * aborted transaction's postings and tombstones out of the index. See {@link SparseVectorReplayBuffer} for why
   * deferring rather than journalling-and-undoing is the only correct answer for this index.
   * <p>
   * The direct branch is for a replay with no transaction driving it. Nothing in the engine does that today -
   * {@code TransactionIndexContext.commit()} is the only caller of {@code putReplay}/{@code removeReplay} - but a
   * marker reaching {@link #put} outside a commit must still land somewhere rather than be silently dropped.
   */
  private void applyReplayPosting(final SparsePostingReplayKey key, final boolean add) {
    // See the note in queueOrApply on where record()'s tripwire surfaces if it ever fires.
    final SparseVectorReplayBuffer buffer = replayBuffer();
    if (buffer != null) {
      buffer.record(key.dim(), key.rid(), key.weight(), !add);
      return;
    }

    if (add)
      engine.put(key.dim(), key.rid(), key.weight());
    else
      engine.remove(key.dim(), key.rid());
  }

  /**
   * This transaction's deferred-posting buffer, created and registered on first use, or null when no transaction is
   * replaying - in which case the caller applies straight through.
   * <p>
   * Gated on the commit being IN FLIGHT rather than merely on a transaction being present: that is what tells a
   * write which a conclusion is about to be applied to apart from one issued in an ordinary open transaction, whose
   * posting would be buffered against a conclusion that is not coming. {@code LSMVectorIndex.replayableTransaction()}
   * makes the same test for the same reason.
   * <p>
   * {@code getTransactionIfExists()} rather than {@code getTransaction()}: the latter THROWS
   * {@code TransactionException} on a thread with no database context rather than answering null, which would make
   * the null branch dead code and raise on a caller that legitimately has no transaction instead of letting it
   * write straight through (#7934 review). Same correction applied to {@link #queueOrApply}, whose own null check
   * had been dead for the same reason since it was written.
   */
  private SparseVectorReplayBuffer replayBuffer() {
    return replayBuffer(underlyingIndex.getMutableIndex().getDatabase().getTransactionIfExists());
  }

  /**
   * As {@link #replayBuffer()}, for a caller that has already resolved the thread's transaction. Resolving it costs
   * a thread-local lookup plus the database-identity checks {@code getTransactionIfExists()} makes, and this runs
   * once per POSTING - hundreds per record on a learned-sparse corpus - so the one caller that has the answer in
   * hand passes it rather than asking again (#7934 review).
   *
   * @param tx the thread's transaction, or null if it has none
   */
  private SparseVectorReplayBuffer replayBuffer(final TransactionContext tx) {
    if (tx == null || !isCommitInFlight(tx.getStatus()))
      return null;

    final IndexReplayConclusion registered = tx.getIndexReplayConclusion(this);
    if (registered != null)
      return (SparseVectorReplayBuffer) registered;

    final SparseVectorReplayBuffer created = new SparseVectorReplayBuffer(engine, tx);
    tx.addIndexReplayConclusion(this, created);
    // Registered here as well as in queueOrApply, and keyed so the two never register it twice: a transaction whose
    // ONLY sparse writes are deferred updates (which never pass through the BEGUN branch) would otherwise leave the
    // memtable to be bounded by some later transaction's commit.
    tx.addAfterCommitCallbackIfAbsent(afterCommitFlushKey, engine::maybeFlush);
    return created;
  }

  /**
   * Whether a commit is under way on {@code status}, and so will conclude and apply that conclusion to this index.
   * <p>
   * Only {@code COMMIT_1ST_PHASE} is reachable today: both routes into the buffer run there, and nothing in
   * {@code commit2ndPhase()}/{@code publishCommittedPages()} writes to an index. The 2nd phase is admitted anyway
   * because the cost of being wrong is asymmetric (#7934 review): a status this test does not recognise falls
   * through to the direct-apply branch, which publishes into the shared memtable ahead of the conclusion and is
   * precisely the defect issue #7933 fixes, while a status it recognises too eagerly merely defers a write to the
   * end of the very commit that issued it. So the question asked is "is a commit in flight", not "is this the one
   * phase that writes indexes today".
   * <p>
   * Admitting the 2nd phase cannot strand a buffer that nothing will conclude, which is the one way the eager
   * reading would be the safer of the two: {@code reset()} publishes and clears the registrations and then, two
   * lines later and before it releases anything, sets the status to {@code INACTIVE}. There is no instant at which
   * a write sees {@code COMMIT_2ND_PHASE} on a transaction whose conclusion has already run.
   */
  private static boolean isCommitInFlight(final TransactionContext.STATUS status) {
    return status == TransactionContext.STATUS.COMMIT_1ST_PHASE || status == TransactionContext.STATUS.COMMIT_2ND_PHASE;
  }

  // --------------------------- pure delegation below ---------------------------

  @Override
  public IndexCursor get(final Object[] keys) {
    return get(keys, -1);
  }

  @Override
  public IndexCursor get(final Object[] keys, final int limit) {
    // Direct exact lookup is meaningless for sparse-vector retrieval: the shell LSMTreeIndex
    // never receives any postings (the engine owns them in `.sparseseg` files), so a delegation
    // would silently return an empty cursor and a caller mistaking that for "no matches" would
    // get a wrong answer. Fail loudly instead - callers should use the `vector.sparseNeighbors`
    // SQL function (or {@link PaginatedSparseVectorEngine#topK}) for retrieval.
    throw new UnsupportedOperationException(
        """
        Direct posting lookup is not supported on LSM_SPARSE_VECTOR indexes; \
        use vector.sparseNeighbors(...) for top-K retrieval""");
  }

  /**
   * {@inheritDoc}
   * <p>
   * Delegates to {@link PaginatedSparseVectorEngine#livePostings()}, not to {@code totalPostings()}: the latter is
   * the sizing metric and counts tombstones, which is precisely the one thing {@link Index#countEntries()} says the
   * answer must not do, so the count settled on a residual after deletions instead of dropping (issue #7140).
   * As that contract warns, this walks the whole structure - never call it on a query path.
   */
  @Override
  public long countEntries() {
    checkIsValid();
    try {
      return engine.livePostings();
    } catch (final IOException e) {
      throw new IndexException("Error on counting the live entries of index '" + getName() + "'", e);
    }
  }

  /**
   * Settles the index into one sealed segment: seals the memtable first, then merges every segment (issue #8576).
   * <p>
   * The memtable is part of what a caller asking for a compaction means by "the index": leaving it out left up to a
   * flush threshold's worth of postings unsealed - and unquantized, so scored at a different precision than the
   * rest - until the next flush or close, which made the "settled" answers depend on where the last commits fell.
   *
   * @return true if a segment was sealed or merged
   */
  @Override
  public boolean compact() throws IOException, InterruptedException {
    final boolean flushed = engine.flush() != -1L;
    return engine.compactAll() != -1L || flushed;
  }

  @Override
  public IndexMetadata getMetadata() {
    return underlyingIndex.getMetadata();
  }

  /**
   * The dimensionality, the scoring modifier and the weight quantization live here, not on the underlying LSM-Tree, so
   * a site carrying this definition into a new index file has to read them from this instance (issue #5723).
   */
  @Override
  public IndexMetadata getMetadataForNewFile() {
    return sparseMetadata != null ? sparseMetadata : underlyingIndex.getMetadata();
  }

  @Override
  public boolean isCompacting() {
    return underlyingIndex.isCompacting();
  }

  /**
   * Delegated rather than left at the interface default: a sparse-vector posting key is a dimension identifier, so
   * the key-order mismatch of #5802 should never arise here - but that is an invariant about the keys, not a property
   * of this class, and answering {@code null} unconditionally would hide the mismatch if it ever did.
   * <p>
   * Also folds in {@link PaginatedSparseVectorEngine#segmentTrust()} (issue #6566): a segment merged before the
   * recency-epoch fix of #6379 can still return a document that was deleted, and until now the only way to learn
   * that was the once-per-instance WARNING log line at open/refresh time - unqueryable once the moment passed, and
   * with no way to confirm a {@code REBUILD INDEX} actually cleared it. This makes the same condition answer through
   * the surface every other index upgrade warning already uses: {@code schema:indexes}, {@code schema:index:<name>},
   * Studio, and the HTTP admin API, all of which read {@link IndexInternal#getUpgradeWarning()} today.
   * <p>
   * Deliberately says nothing about WHAT to run: {@link #getName()} on this class is the physical per-bucket
   * sub-index name, not the logical index {@code REBUILD INDEX} takes, and the contract on
   * {@link IndexInternal#getUpgradeWarning()} is explicit that implementations say what is lost and why, not what to
   * type - the caller ({@code LocalSchema.reportUpgradeWarning()}) resolves the logical name itself and appends the
   * actual command, the same way {@link com.arcadedb.index.geospatial.LSMTreeGeoIndex#getUpgradeWarning()} leaves it
   * (PR #6720 review: embedding a second, physical-named "Run 'REBUILD INDEX ...'" here would have shown an operator
   * two different targets in the same message).
   */
  @Override
  public String getUpgradeWarning() {
    final String delegated = underlyingIndex.getUpgradeWarning();
    final PaginatedSparseVectorEngine.SegmentTrustSnapshot trust = engine.segmentTrust();
    if (trust.untrusted() == 0)
      return delegated;
    final String own = "%d of %d segment(s) carry a precedence that predates the recency-epoch fix (issue #6379); a "
        + "document deleted before those segments were merged may still be returned by queries.".formatted(
        trust.untrusted(), trust.total());
    return delegated == null ? own : delegated + " " + own;
  }

  @Override
  public boolean scheduleCompaction() {
    return underlyingIndex.scheduleCompaction();
  }

  @Override
  public String getMostRecentFileName() {
    return underlyingIndex.getMostRecentFileName();
  }

  @Override
  public void setMetadata(final IndexMetadata metadata) {
    underlyingIndex.setMetadata(metadata);
  }

  @Override
  public void setMetadata(final JSONObject indexJSON) {
    underlyingIndex.setMetadata(indexJSON);

    final LSMSparseVectorIndexMetadata m = new LSMSparseVectorIndexMetadata(
        underlyingIndex.getMetadata().typeName,
        underlyingIndex.getPropertyNames() != null ?
            underlyingIndex.getPropertyNames().toArray(new String[0]) : new String[0],
        underlyingIndex.getMetadata().associatedBucketId);
    m.fromJSON(indexJSON);
    this.sparseMetadata = m;
  }

  @Override
  public boolean setStatus(final INDEX_STATUS[] expectedStatuses, final INDEX_STATUS newStatus) {
    return underlyingIndex.setStatus(expectedStatuses, newStatus);
  }

  @Override
  public IndexInternal getAssociatedIndex() {
    return null;
  }

  @Override
  public String getTypeName() {
    return underlyingIndex.getTypeName();
  }

  @Override
  public List<String> getPropertyNames() {
    return underlyingIndex.getPropertyNames();
  }

  @Override
  public void flush() {
    // LocalDatabase.closeInternal calls flush() on every IndexInternal before close so any
    // memtable-resident postings land in a sealed component while the database transaction
    // pipeline is still wired up. Page WAL durability for in-flight transactions is already in
    // place; this is the "graceful shutdown" entry point.
    engine.flush();
  }

  @Override
  public void close() {
    engine.close();
    underlyingIndex.close();
  }

  @Override
  public void drop() {
    // Reclaim all .sparseseg component files this index owns. engine.close() alone would seal
    // the memtable into a *new* segment and leave every existing one (plus the just-flushed one)
    // registered with the FileManager - the files would survive after this drop() returns,
    // leaking disk and confusing the next reopen.
    engine.dropAll();
    underlyingIndex.drop();
  }

  @Override
  public String getName() {
    return underlyingIndex.getName();
  }

  @Override
  public Map<String, Long> getStats() {
    final Map<String, Long> stats = new HashMap<>();
    stats.put("memtablePostings", engine.memtablePostings());
    stats.put("totalPostings", engine.totalPostings());
    // One snapshot for both, so the two numbers can never straddle a compaction landing in between (PR #6720 review).
    final PaginatedSparseVectorEngine.SegmentTrustSnapshot trust = engine.segmentTrust();
    stats.put("segmentCount", (long) trust.total());
    // Issue #6566: a queryable counterpart to the once-per-instance WARNING log line, so a monitoring system (or an
    // operator re-checking after a REBUILD INDEX) can ask "is this index still affected" rather than grep for it.
    stats.put("untrustedSegments", (long) trust.untrusted());
    return stats;
  }

  @Override
  public LSMTreeIndexAbstract.NULL_STRATEGY getNullStrategy() {
    return underlyingIndex.getNullStrategy();
  }

  @Override
  public void setNullStrategy(final LSMTreeIndexAbstract.NULL_STRATEGY nullStrategy) {
    underlyingIndex.setNullStrategy(nullStrategy);
  }

  @Override
  public int getFileId() {
    return underlyingIndex.getFileId();
  }

  @Override
  public boolean isUnique() {
    return false;
  }

  /**
   * Sparse postings ride the transaction's append-only lane (issue #5411). Both preconditions
   * hold: the index is never unique (see {@link LSMSparseVectorIndexFactoryHandler}), and it has
   * no in-transaction read path - {@link #get(Object[])} rejects direct lookups outright, and
   * top-K retrieval reads the engine's memtable + segments, never the transaction overlay.
   * <p>
   * The win is structural rather than constant-factor: one record contributes one entry per
   * non-zero dimension, so the ordered lane's {@code O(log n)} key comparison plus per-key
   * {@code HashMap} were paid hundreds of times per record. On a 100k x 130-nnz load that put
   * ~87% of build wall-clock inside {@code TransactionIndexContext} against ~14% in the memtable
   * doing the actual work. Insertion-order replay also expresses the intended semantics directly
   * ("the last operation on a posting wins") instead of relying on dedup-map overwrite plus the
   * ordered lane's two-phase REMOVE-then-ADD split.
   */
  @Override
  public boolean isTransactionKeyOrderRequired() {
    return false;
  }

  @Override
  public PaginatedComponent getComponent() {
    return underlyingIndex.getComponent();
  }

  @Override
  public Type[] getKeyTypes() {
    // The types of the two INDEXED PROPERTIES, as LSMVectorIndex answers, not those of the registration shell underneath: the
    // schema hands this answer back to the factory when it gives the index a new bucket (ALTER TYPE ... BUCKET +) or a sub type
    // (CREATE TYPE ... EXTENDS), and the factory refuses anything but (ARRAY_OF_INTEGERS, ARRAY_OF_FLOATS)
    return new Type[] { Type.ARRAY_OF_INTEGERS, Type.ARRAY_OF_FLOATS };
  }

  @Override
  public byte[] getBinaryKeyTypes() {
    return underlyingIndex.getBinaryKeyTypes();
  }

  @Override
  public int getAssociatedBucketId() {
    return underlyingIndex.getAssociatedBucketId();
  }

  @Override
  public boolean supportsOrderedIterations() {
    return false;
  }

  @Override
  public boolean isAutomatic() {
    // Delegated rather than re-derived from getPropertyNames(): the list is never null (IndexMetadata coerces a
    // missing one to empty), so the local test was the same always-true answer issue #5780 removed.
    return underlyingIndex.isAutomatic();
  }

  @Override
  public int getPageSize() {
    return underlyingIndex.getPageSize();
  }

  @Override
  public List<Integer> getFileIds() {
    // The posting logs belong to the file set: a commit that appends to them locks them like the rest of the index, and so
    // does an explicit LOCK (issue #11239)
    final List<Integer> logs = engine.getPostingLogFileIds();
    if (logs.isEmpty())
      return underlyingIndex.getFileIds();
    final List<Integer> shell = underlyingIndex.getFileIds();
    final List<Integer> all = new ArrayList<>(shell.size() + logs.size());
    all.addAll(shell);
    all.addAll(logs);
    return all;
  }

  @Override
  public void setTypeIndex(final TypeIndex typeIndex) {
    this.typeIndex = typeIndex;
  }

  @Override
  public TypeIndex getTypeIndex() {
    return typeIndex;
  }

  /**
   * Indexes every record already stored in the associated bucket (issue #8536).
   * <p>
   * Must NOT delegate to the shell's {@link LSMTreeIndex#build}: that scan hands each record to the indexer with the
   * shell as the target, and the shell is a registration stub postings never enter, so it counted every record while
   * leaving the engine the search reads empty. The records are handed to the indexer with THIS index as the target
   * instead, so each one travels {@link #put} exactly as a live insert does - queued onto the build's transaction and
   * replayed into the engine at each batch commit - which also keeps the postings in the WAL and on the replication
   * stream rather than in a memtable a follower never sees.
   */
  @Override
  public long build(final int buildIndexBatchSize, final boolean sharesCallerTransaction,
      final BuildIndexCallback callback) {
    final DatabaseInternal db = underlyingIndex.getMutableIndex().getDatabase();
    final List<String> propertyNames = getPropertyNames();
    if (propertyNames == null || propertyNames.isEmpty())
      throw new IndexException("Cannot build index '" + getName() + "' because metadata information are missing");

    if (!setStatus(new INDEX_STATUS[] { INDEX_STATUS.AVAILABLE }, INDEX_STATUS.UNAVAILABLE))
      throw new NeedRetryException("Error on building index '" + getName() + "' because not available");

    final AtomicLong total = new AtomicLong();
    try {
      final String bucketName = db.getSchema().getBucketById(getAssociatedBucketId()).getName();
      LogManager.instance().log(this, Level.INFO, "Building sparse vector index '%s' on %s...", getName(),
          getTypeName() + propertyNames);
      final long startTime = System.currentTimeMillis();

      db.scanBucket(bucketName, record -> {
        final Document source = IndexInternal.buildSourceRecord(db, record, sharesCallerTransaction);
        db.getIndexer().addToIndex(LSMSparseVectorIndex.this, record.getIdentity(), source);
        IndexBuildTestHooks.recordIndexed(LSMSparseVectorIndex.this, record.getIdentity());
        final long indexed = total.incrementAndGet();

        IndexInternal.commitBuildBatch(db, indexed, buildIndexBatchSize, sharesCallerTransaction);

        if (callback != null)
          callback.onDocumentIndexed(source, indexed);
        return true;
      }, (rid, exception) -> {
        if (exception instanceof RuntimeException re)
          throw re;
        throw new IndexException("Error on building index '" + getName() + "' at record " + rid, exception);
      });

      LogManager.instance().log(this, Level.INFO, "Completed building sparse vector index '%s': processed %d records in %dms",
          getName(), total.get(), System.currentTimeMillis() - startTime);
    } finally {
      setStatus(new INDEX_STATUS[] { INDEX_STATUS.UNAVAILABLE }, INDEX_STATUS.AVAILABLE);
    }

    return total.get();
  }

  /**
   * Rebuilds the index from the records of {@code bucket}, its own, without dropping it: the new postings are written into new
   * segments beside the current ones, and one swap retires the current segments, the memtables and the posting logs in their
   * favour (see {@link PaginatedSparseVectorEngine#rebuildFrom}). Until the swap the index answers from its previous content,
   * and a process death before it leaves that content (the segments written so far are the postings of the records as they are
   * now, so they only repeat it); a death after it reopens on the new one. Dropping the index first, as the build of a new one
   * does, left a process killed in between with no index at all.
   * <p>
   * The caller (see {@code InPlaceIndexRebuild}) holds the database read lock and the commit locks of the bucket and of this
   * index's files, so nothing is written to the bucket or to the index while this runs.
   *
   * @return the number of records scanned
   */
  public long rebuildInPlace(final Bucket bucket, final BuildIndexCallback callback) {
    return rebuildInPlace(bucket, callback, engine.memtableFlushThreshold());
  }

  /** {@link #rebuildInPlace(Bucket, BuildIndexCallback)} writing {@code chunkPostings} postings to each new segment. */
  long rebuildInPlace(final Bucket bucket, final BuildIndexCallback callback, final long chunkPostings) {
    checkIsValid();
    final DatabaseInternal db = underlyingIndex.getMutableIndex().getDatabase();
    final AtomicLong total = new AtomicLong();
    // The encoding the metadata says now: the engine's own parameters are the ones it opened with
    final WeightQuantization quantization =
        sparseMetadata != null ? sparseMetadata.weightQuantization : engine.parameters().weightQuantization();
    engine.rebuildFrom(sink -> db.transaction(() -> db.scanBucket(bucket.getName(), record -> {
      final Document document = (Document) record;
      final RID[] rids = { document.getIdentity() };
      // A record's postings reach the sink once per dimension, with the weight a write of it leaves (the last of a repeated
      // dimension): a chunk sealed between two of them would hold the first, and a stop before the swap would reopen on it
      final Map<Integer, Float> finalWeights = new LinkedHashMap<>();
      db.getIndexer().forEachIndexKey(LSMSparseVectorIndex.this, document,
          keys -> forEachPosting(keys, rids, (dim, rid, weight) -> finalWeights.put(dim, weight)));
      for (final Map.Entry<Integer, Float> posting : finalWeights.entrySet())
        sink.put(posting.getKey(), rids[0], posting.getValue());
      IndexBuildTestHooks.recordIndexed(LSMSparseVectorIndex.this, document.getIdentity());
      final long indexed = total.incrementAndGet();
      if (callback != null)
        callback.onDocumentIndexed(document, indexed);
      return true;
    }, (rid, exception) -> {
      if (exception instanceof RuntimeException re)
        throw re;
      throw new IndexException("Error on rebuilding index '" + getName() + "' at record " + rid, exception);
    }), false, 1, null, null), quantization, chunkPostings);
    return total.get();
  }

  @Override
  public void updateTypeName(final String newTypeName) {
    underlyingIndex.updateTypeName(newTypeName);
  }

  @Override
  public boolean isValid() {
    return underlyingIndex.isValid();
  }

  /**
   * Refuses to answer on an instance a drop or a {@code REBUILD INDEX} has retired, with the message the {@code TypeIndex} and the
   * other bucket indexes give, so the caller knows to fetch the index again by name. Its engine is closed with it, and failed
   * with an untyped "engine is closed" instead (issue #10897).
   */
  private void checkIsValid() {
    if (!isValid())
      throw new StaleIndexException("Index '" + getName() + "' is not valid. Probably has been drop or rebuilt");
  }

  @Override
  public JSONObject toJSON() {
    final JSONObject json = new JSONObject();
    json.put("type", getType());
    // never getBucketById(): an orphan whose bucket association was lost must still serialize (issue #11569)
    json.put("bucket", IndexInternal.bucketNameForJSON(underlyingIndex.getMutableIndex().getDatabase().getSchema(),
        getAssociatedBucketId(), underlyingIndex.getName()));
    json.put("properties", getPropertyNames());
    json.put("nullStrategy", getNullStrategy());
    json.put("unique", isUnique());
    if (sparseMetadata != null) {
      json.put("dimensions", sparseMetadata.dimensions);
      json.put("modifier", sparseMetadata.modifier);
      json.put("weightQuantization", sparseMetadata.weightQuantization.name());
      // Written only when chosen: an index that never set it keeps following the per-quantization default.
      if (sparseMetadata.rescoreOversample != LSMSparseVectorIndexMetadata.RESCORE_OVERSAMPLE_AUTO)
        json.put("rescoreOversample", sparseMetadata.rescoreOversample);
    }
    return json;
  }

  // --------------------------- helpers ---------------------------

  /**
   * Detects a transaction-commit replay frame: a single-element {@code Object[]} whose only
   * element is a {@link SparsePostingReplayKey}. Anything else is the original DocumentIndexer
   * call shape (parallel arrays of indices and weights).
   */
  private static boolean isReplayKey(final Object[] keys) {
    return keys != null && keys.length == 1 && keys[0] instanceof SparsePostingReplayKey;
  }

  /**
   * The dimension ids {@link #put} indexes for {@code rids}. A declared {@code ARRAY_OF_INTEGERS} property already holds
   * an {@code int[]}, but a record written before its property was declared keeps the list it was given, and indexing
   * {@code [0, 2.5]} as dimension 2, or {@code 3000000000} as a wrapped int, would answer for a dimension the record does
   * not hold (issue #10789): such a record is refused, naming the record and the property, as {@code vector.sparseCreate}
   * refuses the same list.
   */
  private int[] dimensionsToIndex(final Object value, final RID[] rids) {
    try {
      return toIntArray(value, true);
    } catch (final ArithmeticException e) {
      throw new IllegalArgumentException(
          "Sparse vector index '" + getName() + "' cannot index record " + (rids.length == 1 ? rids[0] : Arrays.toString(rids))
              + ": property '" + getPropertyNames().getFirst() + "' holds " + e.getMessage()
              + ", but a dimension must be a whole number in the int range");
    }
  }

  /**
   * A value that is not a list of numbers is the caller's data, refused with an {@link IllegalArgumentException} (issue #14526).
   *
   * @param exact true to refuse with an {@link ArithmeticException} an element that is not a whole number in the int range;
   *              false to truncate it as {@link Number#intValue()} does, which is how every record stored before issue
   *              #10789 was indexed, and therefore how its postings are found again
   */
  private static int[] toIntArray(final Object o, final boolean exact) {
    if (o == null)
      return null;
    if (o instanceof int[] arr)
      return arr;
    if (o instanceof Integer[] arr) {
      final int[] out = new int[arr.length];
      for (int i = 0; i < arr.length; i++) {
        if (arr[i] == null)
          throw new IllegalArgumentException("Sparse vector indices must be numbers, found: null");
        out[i] = arr[i];
      }
      return out;
    }
    if (o instanceof long[] arr) {
      final int[] out = new int[arr.length];
      for (int i = 0; i < arr.length; i++)
        out[i] = exact ? toDimension(arr[i]) : (int) arr[i];
      return out;
    }
    if (o instanceof List<?> list) {
      final int[] out = new int[list.size()];
      for (int i = 0; i < out.length; i++) {
        final Object e = list.get(i);
        if (!(e instanceof Number n))
          throw new IllegalArgumentException("Sparse vector indices must be numbers, found: " + e);
        out[i] = exact ? toDimension(n) : n.intValue();
      }
      return out;
    }
    throw new IllegalArgumentException(
        "Sparse vector indices must be int[], Integer[], long[] or List<Number>, found: " + o.getClass().getName());
  }

  private static int toDimension(final Number value) {
    try {
      return NumberUtils.toIntWhole(value);
    } catch (final ArithmeticException e) {
      // Only a carrier of the rejected value, worded for the message dimensionsToIndex builds around it
      throw new ArithmeticException(NumberUtils.describeRejectedNumber(value));
    }
  }

  /** A value that is not a list of numbers is the caller's data, refused with an {@link IllegalArgumentException} (issue #14526). */
  private static float[] toFloatArray(final Object o) {
    if (o == null)
      return null;
    if (o instanceof float[] arr)
      return arr;
    if (o instanceof Float[] arr) {
      final float[] out = new float[arr.length];
      for (int i = 0; i < arr.length; i++) {
        // Unboxed blindly, a null element was a NullPointerException
        if (arr[i] == null)
          throw new IllegalArgumentException("Sparse vector weights must be numbers, found: null");
        out[i] = arr[i];
      }
      return out;
    }
    if (o instanceof List<?> list) {
      final float[] out = new float[list.size()];
      for (int i = 0; i < out.length; i++) {
        final Object e = list.get(i);
        if (!(e instanceof Number n))
          throw new IllegalArgumentException("Sparse vector weights must be numbers, found: " + e);
        out[i] = n.floatValue();
      }
      return out;
    }
    throw new IllegalArgumentException(
        "Sparse vector weights must be float[], Float[] or List<Number>, found: " + o.getClass().getName());
  }
}
