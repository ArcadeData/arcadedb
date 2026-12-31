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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.CallerUser;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.RID;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.engine.OwnTransaction;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.index.IndexException;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.sql.executor.OperationHeapLimit;
import com.arcadedb.query.sql.executor.QueryHeapBudget;
import com.arcadedb.query.sql.executor.QueryHeapTracker;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.utility.IntHashSet;
import com.arcadedb.utility.LongHashSet;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.logging.Level;

/**
 * Page-component-backed orchestrator for the {@code LSM_SPARSE_VECTOR} storage backend. Each sealed
 * segment lives as a {@link SparseSegmentComponent} owned by ArcadeDB's {@code FileManager};
 * flushes and compactions run inside {@code database.transaction(...)} so the page WAL captures
 * every byte of the new segment alongside the regular transaction record - no separate fsync,
 * no flush-on-commit hook, no sparse-vector-specific recovery code.
 * <p>
 * <b>Durability of the memtable (issue #11239).</b> The postings a commit publishes are appended to one of two
 * {@link SparsePostingLog}s, in the commit's own transaction, so the page WAL makes them durable with the records they belong
 * to. The memtables are decoded from the committed pages of the logs, one memtable per log (issue #11257): at the end of each
 * commit that appended, at the first use after an open, and on a replicated database after the apply of every entry that wrote
 * to a log, so the followers hold the postings the leader has not sealed yet, and a follower promoted to leader goes on from
 * them. A flush closes the log the commits append to, so they move to the other one, seals the memtable of the closed log and
 * resets that log once the segment is on disk. A follower never flushes: the segment and the reset come from the leader.
 * <p>
 * <b>Concurrency.</b> Writes ({@link #put}, {@link #remove}) are lock-free against the memtable.
 * Reads ({@link #topK}) take an atomic snapshot of the current memtable + segment set; the
 * snapshot is stable for the duration of the query even if a flush or compaction commits a new
 * publication mid-query. Flush, compaction, and engine close serialize on a single mutator lock
 * to keep the segment-set publication ordering well-defined.
 * <p>
 * <b>Tombstone semantics: per dim.</b> A tombstone removes the posting of one (dim, RID) pair; the BMW DAAT
 * scorer ({@link BmwScorer}) and the test-only brute-force reference scorer score a document on the dims that
 * still hold a live posting for it (issue #9343). A document delete tombstones all the dims of the document, and
 * an UPDATE of the document's dims (remove of the old postings, put of the new ones, same RID) leaves it
 * answering on the new dims only. See the per-method notes on
 * {@link #put(int, com.arcadedb.database.RID, float)} and {@link #remove(int, com.arcadedb.database.RID)}.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public final class PaginatedSparseVectorEngine implements AutoCloseable {

  /**
   * Memtable posting count above which {@link #maybeFlush()} flushes to a sealed segment. Picked
   * so a memtable-heavy phase consumes O(100 MiB) heap rather than scaling unbounded with insert
   * volume; large enough that small individual commits don't each spawn their own segment file.
   */
  static final long DEFAULT_MEMTABLE_FLUSH_THRESHOLD = 1_000_000L;

  /**
   * Backpressure factor: once {@code memtable.totalPostings() >= memtableFlushThreshold * factor},
   * {@link #put} briefly waits on {@link #mutatorLock} so any in-progress flush has a chance to
   * swap the memtable out before we add another posting to it. <b>Soft block, not a rejection</b>:
   * the put always eventually proceeds; the wait is bounded by the in-progress flush duration (or
   * is essentially free when no flush is running). It exists to bound memtable pressure under a
   * high write rate: with the soft trigger ({@code maybeFlush}) firing per commit, sustained write
   * rate exceeding flush rate would otherwise let the memtable grow unbounded between flushes and
   * eventually OOM. We deliberately do <i>not</i> call {@link #flush} from {@code put}: the
   * commit-replay path runs inside an outer {@code database.transaction(...)}, and a nested
   * transaction in the flush path would deadlock or corrupt state. Letting {@code maybeFlush}
   * (post-commit callback) drive flushes keeps the call site safe; the soft-block here just
   * ensures puts don't outrun those flushes.
   * <p>
   * <b>No hard cap; OOM risk under maybeFlush starvation.</b> The check-then-lock dance is not
   * atomic: if a flush is in flight the put queues behind it, but if the lock is uncontended
   * (no flush running) the put proceeds even when the memtable has already crossed the
   * threshold. So a workload that writes faster than the post-commit {@code maybeFlush}
   * callback can drain - typically because the {@code DatabaseAsyncExecutor} pool is saturated
   * by other work and the callback is queued, or because flushes are themselves slow on a
   * write-amplifying compaction cycle - can grow the memtable to {@code k * flushThreshold} for
   * arbitrary {@code k}, and eventually OOM. There is no hard rejection path here. Operators
   * monitoring {@code memtablePostings} on the Studio Server tab should treat sustained values
   * past {@code 2 * flushThreshold} as a signal to investigate flush throughput, not as a
   * "backpressure absorbed it" event. A genuine hard cap (rejecting writes) would require
   * surfacing the rejection through the wrapper's commit pipeline; that is intentionally not in
   * this PR.
   */
  static final long MEMTABLE_BACKPRESSURE_FACTOR = 2L;

  /**
   * Size-tiered compaction parameters. After a successful {@link #flush()} the engine groups
   * active segments into geometric tiers by posting count and, if at least
   * {@link #DEFAULT_TIER_FANOUT} segments of one tier sit next to each other in
   * {@link #RECENCY_ORDER}, merges the oldest {@code fanout} of that run into one. The merged
   * segment lives in the next tier up by virtue of its larger posting count, so subsequent
   * flushes at tier 0 don't keep re-merging it - this is the classic size-tiered compaction
   * strategy (STCS) ArcadeDB-flavoured for sparse vectors. The adjacency requirement is what
   * keeps a partial merge from outranking a segment it skipped (issue #6379); in the steady
   * state a uniform flush size produces, a tier's members are adjacent anyway, so it costs
   * nothing there.
   * <p>
   * <b>Why size-tiered.</b> The earlier count-tiered policy ("after every flush, if total
   * segments &gt; T, merge the oldest M") capped the segment count but kept rewriting the
   * already-large compacted segment over and over - write amplification scaled with corpus
   * size. Size-tiered amortizes write amplification at {@code O(log_fanout(N/base))} per
   * posting and keeps query merge fan-in bounded: at steady state each tier holds at most
   * {@code fanout - 1} segments, so total active segments is roughly
   * {@code (fanout - 1) * log_fanout(N / base)}. For 10M postings, base = 1M, fanout = 4
   * that is ≈5 segments; for 1B postings ≈15.
   */
  static final int  DEFAULT_TIER_FANOUT        = 4;
  /**
   * Tier 0 boundary: any segment with this many or fewer postings lives in tier 0. Subsequent
   * tiers boundary geometrically by {@link #DEFAULT_TIER_FANOUT}. Aligned with
   * {@link #DEFAULT_MEMTABLE_FLUSH_THRESHOLD} so a default-shaped flush always lands in tier 0.
   */
  static final long DEFAULT_TIER_BASE_POSTINGS = DEFAULT_MEMTABLE_FLUSH_THRESHOLD;

  /**
   * Tombstone-ratio threshold for the secondary compaction trigger (Tier 2 follow-up to #4068).
   * If size-tiered compaction has not picked up a segment but at least one segment carries
   * {@code tombstones / totalPostings >= TOMBSTONE_RATIO_TRIGGER}, the gate falls through to a
   * file-count-bounded compaction that includes the high-tombstone segment plus enough older
   * neighbors (up to {@link #DEFAULT_TIER_FANOUT}) to merge them into one. This is what
   * eventually drains delete-heavy indexes whose segments would otherwise never grow into the
   * next tier and accumulate tombstones forever. The merge runs with
   * {@code dropAllTombstones=false} so the user-visible state is preserved exactly: tombstones
   * with a matching insert in an OLDER segment outside the input set still shadow that insert
   * after the merge. The win is purely in segment count (multi-segment-with-tombstones collapse
   * into one, BMW DAAT pays a smaller per-query merge cost).
   * <p>
   * <b>Legacy segments.</b> Segments built before the manifest gained a
   * {@code totalTombstones} slot read 0L for their tombstone count and are therefore never
   * picked by this trigger - even if their actual on-disk tombstone ratio is high. There is no
   * automatic migration: rebuilding the count would require an O(dims) trailer scan per legacy
   * segment on first open, which is not free for high-vocab corpora. Operators on a database
   * that pre-dates this commit and that historically saw a delete-heavy workload should run
   * {@code REBUILD INDEX <name>} once to compact every segment into a fresh size-tiered shape;
   * subsequent flushes write the new manifest slot and the trigger applies normally.
   */
  static final double TOMBSTONE_RATIO_TRIGGER = 0.30;

  /**
   * Blocks a parallel range must hold, at minimum, for the split to be worth making (issue #4085).
   * The cuts are taken at block boundaries of the query's widest dim, so a dim with fewer than
   * {@code partitions * MIN_BLOCKS_PER_PARTITION} blocks cannot be carved into ranges that are both
   * distinct and balanced; the partition count is clipped to fit, and falls back to serial when even
   * two ranges do not.
   */
  static final int MIN_BLOCKS_PER_PARTITION = 4;

  /**
   * Precedence order of the active segments: oldest first, newest last. Everything that resolves
   * two versions of the same RID - {@link #openMergedCursor} via {@link DimCursor}'s
   * "higher source index wins", and {@link #mergeIntoBuilder} via its input index - reads this
   * order, so the {@link #segments} array is kept sorted by it at every publication point.
   * <p>
   * <b>The key is the recency epoch, not the segment id (issue #6379).</b> The id is only a
   * never-reused allocator for the component file name, and a compaction necessarily allocates a
   * brand-new highest one. Ordering on the id therefore let a merged segment leapfrog a segment it
   * had <i>not</i> consumed: if that skipped segment held the tombstone for a live posting the
   * merge carried forward from an older input, the merged output outranked the tombstone and the
   * deleted document came back - permanently, because the next full compaction then dropped the
   * tombstone as the loser. The epoch fixes the ordering by staying put: a flush takes its id as
   * its epoch (a freshly sealed memtable is genuinely the newest thing there is), while a merge
   * inherits the epoch of its <i>newest input</i> and so lands exactly where that input sat.
   * <p>
   * Inheriting the newest input's epoch is only sound because {@link #compactInputs} also
   * guarantees the inputs are a <i>contiguous</i> run in this order - see
   * {@link #contiguousClosure}. With a gap, a merged posting that came from the oldest input would
   * still be stamped with the newest input's epoch and would still outrank whatever sat in the
   * gap; contiguity is what removes the gap rather than papering over it.
   * <p>
   * The tie-break on segment id is defensive only: a merge consumes every input whose epoch it
   * could have inherited, so two active segments never share an epoch. It costs nothing and keeps
   * the order total (hence the publication deterministic) if a future policy ever breaks that.
   */
  private static final Comparator<PaginatedSegmentReader> RECENCY_ORDER = Comparator
      .comparingLong(PaginatedSegmentReader::recencyEpoch)
      .thenComparingLong(PaginatedSegmentReader::segmentId);

  /**
   * Ceiling on how far an explicit {@code sparseVectorScoringMaxPartitions} may oversubscribe the
   * scoring pool. The setting exists to opt out of the load gate, not out of arithmetic: each range
   * costs a full cursor stack, and past a small multiple of the pool there is no thread free to run
   * it, so the extra ranges buy queueing and memory rather than parallelism.
   */
  static final int EXPLICIT_PARTITION_OVERSUBSCRIPTION = 4;

  /**
   * Ranges a query that has exactly {@code sparseVectorScoringMinPostingsForPartitioning} postings is
   * split into on the default path; the range count then grows with the posting mass (see
   * {@link #rangesByMass}).
   */
  static final int RANGES_AT_MIN_POSTINGS = 2;

  /**
   * Ranges a query of {@code totalPostings} postings can fill on the default (adaptive) path, one per
   * {@code minPostings / RANGES_AT_MIN_POSTINGS} postings (issue #9482). The threshold says when the
   * fan-out starts to pay for itself, so a range smaller than its share of it does not: a query just
   * past the threshold is split in two rather than across the whole pool, and the workers it leaves
   * alone stay free for the next query. Wide queries are unaffected - the pool size or the block
   * layout is the limit long before this one is.
   */
  static int rangesByMass(final long totalPostings, final long minPostings) {
    final long perRange = Math.max(1L, minPostings / RANGES_AT_MIN_POSTINGS);
    return (int) Math.min(Integer.MAX_VALUE, totalPostings / perRange);
  }

  /**
   * A decided split: where the cuts go, and how many workers were actually claimed for it.
   * <p>
   * The two travel together because they are not derivable from each other. An explicit partition
   * count is honoured in full but its claim saturates at the pool ceiling, so the reservation can be
   * smaller than {@code boundaries.length} - and releasing the wrong number is not a visible failure,
   * it is a counter that drifts until splitting stops happening for reasons nobody can see. Carrying
   * the figure the pool actually recorded is what makes the reserve and the release the same number
   * by construction rather than by two places computing it alike.
   */
  record PartitionPlan(RID[] boundaries, int reservedWorkers) {
  }

  /** How the errors of the heap limits name what a search holds. */
  private static final String CURSOR_HEAP_OPERATION = "sparse vector query dimensions";

  /**
   * Queries that took the partitioned path (issue #4085). Whether a query is split depends on how
   * busy the scoring pool was at that instant, so this is the only way to tell after the fact which
   * shape actually ran - results are identical either way by design, which is exactly what makes the
   * choice invisible without a counter.
   */
  private final AtomicLong partitionedQueries = new AtomicLong();

  /**
   * {@link #countDim} calls, i.e. the document-frequency passes the IDF modifier makes. A search over several bucket
   * indexes is meant to resolve its weights once, not once per bucket, and only a counter can show that after the fact.
   */
  private final AtomicLong countDimCalls = new AtomicLong();

  /** {@link #countDim} calls that walked the postings: the part of {@link #countDimCalls} the cache did not answer. */
  private final AtomicLong countDimWalks = new AtomicLong();

  /** Dims whose document frequency {@link #countDim} keeps for one state of the index; past it, further dims are counted every time. */
  static final int DF_CACHE_MAX_DIMS = 8192;

  private volatile DfCache dfCache;

  private final DatabaseInternal  database;
  private final String            indexName;
  private final SegmentParameters params;
  private final long              memtableFlushThreshold;
  private final long              memtableBackpressureThreshold;
  private final int               tierFanout;
  private final long              tierBasePostings;

  private final AtomicReference<Memtable>                  memtable     = new AtomicReference<>(new Memtable());
  private final AtomicReference<PaginatedSegmentReader[]>  segments     = new AtomicReference<>(new PaginatedSegmentReader[0]);
  /**
   * When the postings of a RID were last taken out (issue #15430), stamped wherever a tombstone reaches a memtable a search reads,
   * once it is visible there.
   */
  private final SparseRemovalStamps                        removalStamps = new SparseRemovalStamps();
  /**
   * The memtable a {@link #flush} has swapped out and not yet published as a segment, or null (issue #9209). Readers
   * look at it between the live memtable and the segments, so the postings of a memtable being flushed never vanish
   * from a query. Written under {@link #mutatorLock}, or under {@link #memtableLock} when the engine has posting logs: it is
   * then the memtable decoded from the log the commits no longer append to.
   */
  private final AtomicReference<Memtable>                  sealedMemtable = new AtomicReference<>();
  private final AtomicLong                                 nextSegmentId = new AtomicLong(1L);
  /**
   * Number of flushes and compactions of THIS engine that are running or queued on {@link #mutatorLock} (issue #9210).
   * A local mutation publishes its own result under the lock, so a query that finds its segment files changed by one
   * has nothing to reconcile and answers from the current snapshot rather than waiting for it to finish.
   */
  private final AtomicInteger                              localMutations = new AtomicInteger();
  /**
   * Latches once the pre-#6379 warning has been emitted for this engine instance, so the same line
   * can be raised from the follower refresh path without repeating on every query.
   */
  private final AtomicBoolean                              untrustedEpochWarned = new AtomicBoolean();
  private final ReentrantLock                              mutatorLock  = new ReentrantLock();
  // Content fingerprint of the FileManager's view of <i>this index's</i> sparse-segment files,
  // captured at the end of the last successful {@link #refreshSegmentsFromFileManager}. Lets the
  // next refresh short-circuit when nothing has changed (the common case under steady-state
  // querying) without paying the full reconcile cost on every {@code topK}.
  // <p>
  // Stored as a {@code long} packed as {@code (count << 32) | sumOfFileIds}: count alone
  // (the previous heuristic) missed the HA-compaction case where a SCHEMA_ENTRY adds a merged
  // segment and retires its inputs in one step, leaving the file count unchanged. Adding the
  // sum-of-ids catches that: any add or remove changes the sum even when the count is balanced.
  // Initialized to a sentinel that no real fingerprint can equal so the first call always runs
  // the full reconcile.
  private final AtomicLong lastObservedFileFingerprint = new AtomicLong(Long.MIN_VALUE);
  // Snapshot of {@link FileManager#getModificationCount()} at the last successful refresh. The
  // refresh hot path checks this O(1) counter <i>before</i> the per-file fingerprint walk: when
  // the FileManager has not added or removed a file since this engine last observed it, the
  // sparse-segment subset cannot have changed either, so we can return without paying the
  // O(total registered files) walk. Without this guard, every {@code topK} on a database with N
  // indexes pays an N-scaled cost just to confirm the segment set is stable.
  private final AtomicLong lastObservedFileManagerMods = new AtomicLong(Long.MIN_VALUE);

  // Test seam: runs inside a flush (memtable swapped out, segment file not yet created) and a compaction (output file
  // registered, merge not started), both under mutatorLock.
  private volatile Runnable mutationHookForTest;

  // The ids of the segments a rebuild has written and not published yet, under mutatorLock. A refresh of this thread's own query
  // (a callback of the rebuild) must not take them for segments of the index: the swap publishes them, and retires the others
  private final LongHashSet stagedRebuildSegments = new LongHashSet(8);

  private volatile boolean closed;

  /**
   * The two posting logs that make a committed posting durable before it is sealed (issue #11239), or nulls while this
   * engine has none: an index created before them gets its pair on its first write on a database that is not replicated
   * ({@link #createPostingLogs}). See {@link SparsePostingLog}.
   */
  private final    SparsePostingLog[] postingLogs        = new SparsePostingLog[2];
  /** The file ids of {@link #postingLogs}, empty until both exist: what the index adds to its file set. */
  private volatile List<Integer>      postingLogFileIds  = List.of();
  /**
   * The log the commits append to, whose memtable is the live one. Follows the committed headers (see
   * {@link #syncMemtablesWithLogs()}): a flush moves it by closing the log.
   */
  private volatile int                activeLog;
  /** The generation stamped on the next log that starts receiving postings: above every generation either log carries. */
  private final    AtomicLong         nextLogGeneration  = new AtomicLong(1L);
  /**
   * Set at open when the engine found its logs, cleared once their state is read and their postings are in the memtables. Done
   * lazily, at the first write or read: the engine is built by the schema load, which runs BEFORE the WAL recovery restores the
   * log pages a crash left only in the WAL.
   */
  private volatile boolean            logStatePending;
  private final    Object             postingLogMonitor  = new Object();
  /**
   * Guards what the memtables are made of when the engine has posting logs (issue #11257): {@link #logMemtables},
   * {@link #flushingMemtable}, {@link #sealedGenerations}, the decode cursors of the logs, and the publication of the first two
   * to the readers. Taken last: under a commit's file locks, and never while waiting for anything.
   */
  private final    Object             memtableLock       = new Object();
  /** The postings decoded from each log and not sealed by this node yet, or null. The active log's one is the live memtable. */
  private final    Memtable[]         logMemtables       = new Memtable[2];
  /**
   * A memtable a flush seals that no log's slot holds any more, or null: the live one, when both logs hold postings and the
   * commits stay on the same log (see {@link #flushLogged()}).
   */
  private          Memtable           flushingMemtable;
  /** The logs to reset once {@link #flushingMemtable} is in a segment. */
  private          int                flushingResetMask;
  /** The log whose slot {@link #flushingMemtable} was taken from. */
  private          int                flushingFromLog;
  /**
   * For each log, the generation whose postings a segment of this node carries since its memtable was sealed, or 0: they are not
   * decoded into a memtable again. Only the node that sealed them knows; another node keeps them until the log is reset.
   */
  private final    long[]             sealedGenerations  = new long[2];
  /** Bit mask of the logs whose postings a segment already carries but whose reset did not commit, retried by the next flush. */
  private final    AtomicInteger      logsToReset        = new AtomicInteger();

  public PaginatedSparseVectorEngine(final DatabaseInternal database, final String indexName, final SegmentParameters params) {
    this(database, indexName, params, DEFAULT_MEMTABLE_FLUSH_THRESHOLD,
        DEFAULT_TIER_FANOUT, DEFAULT_TIER_BASE_POSTINGS);
  }

  PaginatedSparseVectorEngine(final DatabaseInternal database, final String indexName, final SegmentParameters params,
      final long memtableFlushThreshold) {
    this(database, indexName, params, memtableFlushThreshold,
        DEFAULT_TIER_FANOUT, DEFAULT_TIER_BASE_POSTINGS);
  }

  PaginatedSparseVectorEngine(final DatabaseInternal database, final String indexName, final SegmentParameters params,
      final long memtableFlushThreshold, final int tierFanout, final long tierBasePostings) {
    if (tierFanout < 2)
      throw new IllegalArgumentException("tierFanout must be >= 2 (compaction merges at least two segments)");
    if (tierBasePostings < 1L)
      throw new IllegalArgumentException("tierBasePostings must be >= 1");
    this.database = database;
    this.indexName = indexName;
    this.params = params;
    this.memtableFlushThreshold = memtableFlushThreshold;
    this.memtableBackpressureThreshold = Math.multiplyExact(memtableFlushThreshold, MEMTABLE_BACKPRESSURE_FACTOR);
    this.tierFanout = tierFanout;
    this.tierBasePostings = tierBasePostings;
    loadExistingSegments();
    discoverPostingLogs();
  }

  /** The postings a memtable holds before it is sealed, and a chunk of a rebuild. */
  long memtableFlushThreshold() {
    return memtableFlushThreshold;
  }

  /**
   * The encoding parameters new segments are written with (posting-weight quantization, block/skip
   * layout, RID compression). Frozen at engine-open time from the index metadata.
   */
  public SegmentParameters parameters() {
    return params;
  }

  /**
   * Flush the memtable iff its posting count is at or above the configured threshold; cheap no-op
   * otherwise. Called from the wrapper's post-commit callback so a long bulk-load amortizes
   * memtable cost into a few sealed segments instead of growing unbounded toward OOM.
   */
  public void maybeFlush() {
    ensurePostingLogReplayed();
    // Only the live memtable decides: a sealed one is present during every normal flush, and a failed flush's leftover is
    // retried by the next flush this threshold triggers.
    if (memtable.get().totalPostings() >= memtableFlushThreshold)
      flush();
  }

  // --- writes ---------------------------------------------------------------

  /**
   * Adds (or updates) a posting for {@code (dim, rid)} with {@code weight}.
   * <p>
   * <b>Tombstone semantics.</b> The engine's only delete primitive is the per-(dim, rid)
   * tombstone produced by {@link #remove(int, RID)}, and it removes that one posting only (issue #9343): the
   * BMW scorers and the test-only brute-force reference scorer score a document on the dims that still hold a
   * live posting for it. Replacing the dims of a document is therefore a {@code remove} of the old postings
   * and a {@code put} of the new ones, in any order across dims.
   */
  public void put(final int dim, final RID rid, final float weight) {
    ensureOpen();
    ensurePostingLogReplayed();
    // Advisory backpressure - yields to a concurrent flush so the put lands in the swapped-out
    // memtable when one is in flight, but does NOT block until the memtable drops below the
    // threshold. After the lock release, the put adds to the (still possibly oversized) current
    // memtable. The advisory shape is intentional: a hard block here would risk a nested-transaction
    // deadlock (the commit-replay path runs inside an outer transaction). See
    // {@link #applyBackpressureIfNeeded} for the full design rationale.
    applyBackpressureIfNeeded();
    memtable.get().put(dim, rid, weight);
  }

  /**
   * Tombstones the posting for {@code (dim, rid)}. See the tombstone-semantics note on
   * {@link #put(int, RID, float)}: only that dim of the document is removed. The wrapper's
   * {@link LSMSparseVectorIndex#remove(Object[], com.arcadedb.database.Identifiable)} expansion tombstones
   * <i>all</i> dims of a document together to delete it as a whole.
   */
  public void remove(final int dim, final RID rid) {
    ensureOpen();
    ensurePostingLogReplayed();
    // Advisory backpressure - same contract as in {@link #put}: yields to a concurrent flush but
    // does not hard-block.
    applyBackpressureIfNeeded();
    memtable.get().remove(dim, rid);
    removalStamps.stamp(rid);
  }

  /** When the postings of the RIDs were last taken out of this engine (issue #15430). */
  SparseRemovalStamps removalStamps() {
    return removalStamps;
  }

  /**
   * Backpressure hook for {@link #put} and {@link #remove}. When the memtable has accumulated
   * more than {@link #memtableBackpressureThreshold} live entries and a flush is in flight (i.e.
   * another thread holds {@link #mutatorLock}), the calling thread briefly joins the lock queue
   * so its write happens after the in-progress flush has swapped the memtable.
   * <p>
   * <b>Advisory only - no-op when no flush is running.</b> The lock take/release is essentially
   * free when uncontended, so a put past the threshold proceeds immediately if no flush is in
   * flight. The mechanism only resists writes that race a concurrent flush; it does not block
   * writes that simply outpace the per-commit {@link #maybeFlush} callback (e.g. when the
   * post-commit callback is delayed by {@code DatabaseAsyncExecutor} pool saturation).
   * <p>
   * <b>Capacity planning.</b> The threshold is {@code MEMTABLE_BACKPRESSURE_FACTOR (=2) *
   * memtableFlushThreshold}. In an extreme write burst where flush latency exceeds the time to
   * add another {@code memtableFlushThreshold} postings, the memtable can transiently exceed
   * {@code 2 * memtableFlushThreshold} entries before the next post-commit callback drains it.
   * Sized your {@code memtableFlushThreshold} so that {@code 2x * postingBytes} fits comfortably
   * in heap with the worst-case concurrent transaction count.
   * <p>
   * Without this, sustained write rate exceeding flush rate would let the memtable grow
   * unbounded between {@link #maybeFlush} calls, and eventually OOM. See
   * {@link #MEMTABLE_BACKPRESSURE_FACTOR} for the design rationale.
   */
  void applyBackpressureIfNeeded() {
    if (memtable.get().totalPostings() < memtableBackpressureThreshold)
      return;
    // Wait for any in-progress flush (or the next one to take the lock if maybeFlush is queued)
    // to publish its memtable swap. Re-entrant: if this thread is already inside a flush() on
    // the same engine (e.g. a future caller invokes put() from a flush sub-callback), the
    // ReentrantLock just bumps the hold count and immediately decrements it on unlock; the outer
    // flush retains the lock throughout - no deadlock, no unintended early release.
    mutatorLock.lock();
    mutatorLock.unlock();
  }

  // --- reads ----------------------------------------------------------------

  public List<RidScore> topK(final int[] queryDims, final float[] queryWeights, final int k) throws IOException {
    return topK(queryDims, queryWeights, k, WorkGuard.forCommandDeadline(null));
  }

  /**
   * {@link #topK(int[], float[], int)} bound by {@code guard}: the scan stops with the abort of the guard (the command's
   * deadline, or the termination of its statement) instead of running to the end of the postings. The ranges of a split query
   * are scored on pool threads, which read a copy of the guard that leaves the interrupt flag alone, and the abort of any of
   * them is the one this call throws.
   */
  public List<RidScore> topK(final int[] queryDims, final float[] queryWeights, final int k, final WorkGuard guard)
      throws IOException {
    ensureOpen();
    if (k <= 0)
      return List.of();
    if (queryDims.length != queryWeights.length)
      throw new IllegalArgumentException("queryDims and queryWeights must have equal length");

    final SparseQueryTerms terms = queryTerms(queryDims, queryWeights);
    final int[] dims = terms.dims();
    final float[] weights = terms.weights();

    refreshSegmentsFromFileManager();

    final MemSnapshot mtSnapshot = captureMemtables();
    final PaginatedSegmentReader[] segSnapshot = segments.get();

    // Splitting off globally: return before touching the pool at all. getInstance() would build a
    // ThreadPoolExecutor that this JVM has just been told it will never use, which an embedded
    // deployment that disabled the feature should not be paying for.
    if (GlobalConfiguration.SPARSE_VECTOR_SCORING_MAX_PARTITIONS.getValueAsInteger() == 1)
      return rangeTopK(dims, weights, k, mtSnapshot, segSnapshot, null, null, guard);

    // Registered for the whole call, split or not: the split decision is made against how many
    // queries are running, and a query that stays serial still occupies its caller's thread.
    final SparseVectorScoringPool pool = SparseVectorScoringPool.getInstance();
    pool.queryStarted();
    try {
      final PartitionPlan plan = planPartitionBoundaries(dims, segSnapshot);
      if (plan != null) {
        partitionedQueries.incrementAndGet();
        pool.querySplit();
        try {
          return parallelTopK(dims, weights, k, mtSnapshot, segSnapshot, plan.boundaries(), guard);
        } finally {
          // Hand back exactly what the pool recorded, not what the split asked for: leaking it would
          // permanently shrink what later queries believe is free, and over-releasing would let them
          // over-claim. Either way the damage is a silent drift in a number nothing else checks.
          pool.releaseWorkers(plan.reservedWorkers());
        }
      }

      return rangeTopK(dims, weights, k, mtSnapshot, segSnapshot, null, null, guard);
    } finally {
      pool.queryFinished();
    }
  }

  /**
   * One range of a (possibly partitioned) top-K: opens a cursor stack of its own and scores
   * {@code [startInclusive, endExclusive)}. With both bounds null this is the whole query, which is
   * the serial path.
   * <p>
   * Every piece of per-query state lives in the cursor stack built here, so this method is safe to
   * run concurrently on the scoring pool for disjoint ranges: the segment readers it reads through
   * cache their per-dim metadata behind a CAS and their pages behind the shared page cache, and the
   * memtable is a {@code ConcurrentSkipListMap}. Nothing else is shared.
   */
  private List<RidScore> rangeTopK(final int[] queryDims, final float[] queryWeights, final int k, final MemSnapshot mtSnapshot,
      final PaginatedSegmentReader[] segSnapshot, final RID startInclusive, final RID endExclusive, final WorkGuard guard)
      throws IOException {
    // A range that starts on a bound already reached opens no cursor at all
    guard.check();
    final OperationHeapLimit heap = cursorHeap(guard);
    final DimCursor[] cursors = new DimCursor[queryDims.length];
    try {
      openCursors(cursors, queryDims, mtSnapshot, segSnapshot, heap, guard);
      return BmwScorer.topK(queryDims, queryWeights, cursors, k, startInclusive, endExclusive, guard);
    } finally {
      closeCursors(cursors);
      heap.release();
    }
  }

  /**
   * The dimensions a search opens cursors for: each one once, and no more of them than
   * {@link GlobalConfiguration#QUERY_MAX_HEAP_ELEMENTS_ALLOWED_PER_OP} allows.
   */
  private SparseQueryTerms queryTerms(final int[] queryDims, final float[] queryWeights) {
    final SparseQueryTerms terms = SparseQueryTerms.of(queryDims, queryWeights);
    OperationHeapLimit.of(database, CURSOR_HEAP_OPERATION).check(terms.dims().length);
    return terms;
  }

  /**
   * What the cursors of one traversal are charged to: the heap budget of the query {@code guard} belongs to, or one of its
   * own for a call that runs outside a command.
   */
  private static OperationHeapLimit cursorHeap(final WorkGuard guard) {
    QueryHeapTracker tracker = null;
    if (QueryHeapBudget.isEnabled()) {
      tracker = guard.getQueryHeapTracker();
      if (tracker == null)
        tracker = new QueryHeapTracker();
    }
    return OperationHeapLimit.ofBytes(tracker, CURSOR_HEAP_OPERATION);
  }

  private void openCursors(final DimCursor[] cursors, final int[] queryDims, final MemSnapshot mtSnapshot,
      final PaginatedSegmentReader[] segSnapshot, final OperationHeapLimit heap, final WorkGuard guard) throws IOException {
    for (int i = 0; i < queryDims.length; i++) {
      guard.checkPeriodically(i);
      cursors[i] = openMergedCursor(queryDims[i], mtSnapshot, segSnapshot);
      if (cursors[i] != null)
        heap.charge(cursors[i].estimatedHeapBytes(params.blockSize()));
    }
  }

  private static void closeCursors(final DimCursor[] cursors) {
    for (final DimCursor c : cursors)
      if (c != null)
        c.close();
  }

  /** Number of {@link #topK} calls that were split into parallel RID ranges. */
  public long partitionedQueryCount() {
    return partitionedQueries.get();
  }

  private boolean callerHoldsUncommittedChanges() {
    return SparseVectorScoringPool.callerHoldsUncommittedChanges(database.getDatabasePath());
  }

  /**
   * Decide whether to split this query into parallel RID ranges, and where the cuts go (issue #4085).
   * Returns the interior boundaries - {@code partitions - 1} of them - or {@code null} to stay on the
   * caller thread.
   * <p>
   * <b>Why this is gated rather than always on.</b> Each range runs its own traversal with its own
   * top-K watermark. A range sees a fraction of the corpus, so its watermark rises more slowly than
   * the serial scan's and it prunes less: the partitioned query is faster in wall-clock but burns
   * more CPU in total (measured at ~1.16x for a 2-way split and ~1.89x for 8-way on a learned-sparse
   * corpus). Spending that on an idle machine is free latency; spending it on a machine already
   * running other queries takes throughput away from them.
   * <p>
   * Five things turn it off:
   * <ul>
   *   <li>an explicit {@code maxPartitions == 1};</li>
   *   <li>the caller is already a scoring-pool worker - a nested fan-out on a pool with a bounded
   *       queue deadlocks, since the outer tasks hold every worker while waiting on inner tasks that
   *       nothing is left to run;</li>
   *   <li>the caller holds uncommitted page changes, which a worker's own transaction cannot see;</li>
   *   <li>the query is too small for the fan-out to pay for itself;</li>
   *   <li>no worker can be claimed - either another query holds them all, or enough queries are
   *       already in flight to keep the pool's worth of threads busy without any help. That last one
   *       is the load signal that matters and the one the pool's own counters miss, since a query
   *       runs on its caller's thread and only touches the pool if it decides to split.</li>
   * </ul>
   * Boundaries are taken from the block index of the query's widest dim, so each range holds roughly
   * the same number of that dim's postings. That is a better proxy for "same amount of work" than
   * cutting the RID space into equal spans, which goes lopsided as soon as a range of RIDs has been
   * deleted or was never dense. Reading them touches in-memory block metadata only - no page reads.
   * <p>
   * It is a balance heuristic, not a guarantee, and it reads one dim of one segment. On an index with
   * several live segments - a freshly loaded one, before compaction has merged them - that segment's
   * layout need not represent the global RID distribution, and the ranges can come out uneven.
   * Correctness does not depend on it: the ranges still partition the RID space disjointly and every
   * document is still scored exactly once. Only the speedup suffers, and it shows up as one range
   * finishing long after its siblings.
   */
  PartitionPlan planPartitionBoundaries(final int[] queryDims, final PaginatedSegmentReader[] segSnapshot)
      throws IOException {
    final int configured = GlobalConfiguration.SPARSE_VECTOR_SCORING_MAX_PARTITIONS.getValueAsInteger();
    if (configured == 1 || segSnapshot.length == 0)
      return null;
    if (SparseVectorScoringPool.isPoolThread())
      return null;
    if (callerHoldsUncommittedChanges())
      return null;

    long totalPostings = 0L;
    PaginatedDimMetadata widest = null;
    for (final PaginatedSegmentReader r : segSnapshot) {
      for (final int dim : queryDims) {
        final PaginatedDimMetadata md = r.dimMetadata(dim);
        if (md == null)
          continue;
        totalPostings += md.postingCount();
        if (widest == null || md.postingCount() > widest.postingCount())
          widest = md;
      }
    }
    if (widest == null)
      return null;
    final long minPostings = GlobalConfiguration.SPARSE_VECTOR_SCORING_MIN_POSTINGS_FOR_PARTITIONING.getValueAsLong();
    if (totalPostings < minPostings)
      return null;

    final SparseVectorScoringPool pool = SparseVectorScoringPool.getInstance();
    // How many ranges the block layout can carry: below MIN_BLOCKS_PER_PARTITION blocks each, the
    // cuts stop being distinct RIDs and the ranges stop being balanced enough to be worth making.
    final int byLayout = widest.blockCount() / MIN_BLOCKS_PER_PARTITION;
    if (byLayout < 2)
      return null;

    // The caller scores one range itself, so only the other ranges need a worker. Claiming them up
    // front - rather than sizing the split from how idle the pool looks - is what keeps concurrent
    // queries from all deciding to split against the same instantaneously-free capacity.
    final int partitions;
    final int reserved;
    if (configured > 1) {
      // An explicit setting is an operator opting into the CPU cost, so the split itself is granted
      // whether or not the pool is busy - it never yields. Clamped for sanity all the same: the knob
      // is "do not throttle me", not "let me open a thousand cursor stacks", and past a small
      // multiple of the pool there are no threads left to run them anyway.
      partitions = Math.min(Math.min(configured, byLayout), pool.getMaxParallelism() * EXPLICIT_PARTITION_OVERSUBSCRIPTION);
      // The claim, unlike the split, is capped at what the pool can hold, and may come back smaller
      // than asked or zero. Claiming more would suppress splitting for every concurrent query for
      // this one's whole duration, on the strength of ranges that are queued rather than running.
      reserved = pool.reserveWorkers(partitions - 1);
      pool.warnExplicitSplitUnderLoad(partitions);
    } else {
      final int wanted = Math.min(Math.min(pool.getMaxParallelism(), byLayout), rangesByMass(totalPostings, minPostings)) - 1;
      final int granted = pool.tryReserveWorkers(wanted);
      if (granted < 1) {
        // Nothing free: every worker is already promised to another query. Staying serial here is the
        // point of the reservation - splitting anyway is what costs throughput under load.
        return null;
      }
      partitions = granted + 1;
      reserved = granted;
    }

    // Everything past the claim hands it back unless it reaches the caller. The boundary walk
    // touches in-memory block metadata only and cannot currently throw, but this method reads
    // segment metadata and is declared to throw, so a future edit that adds a page read here would
    // otherwise leak the claim permanently - silently shrinking what every later query believes is
    // free, with nothing failing to point at it.
    //
    // Written as a handed-off flag rather than a catch clause on purpose. Enumerating exception
    // types is how this guard fails quietly: the obvious "catch (RuntimeException | Error)" does not
    // intercept the IOException that the page read it was written for would actually throw. A
    // finally covers every abrupt exit - checked, unchecked, Error - and any future early return
    // that forgets about the claim.
    boolean handedOff = false;
    try {
      final RID[] boundaries = new RID[partitions - 1];
      final int blocks = widest.blockCount();
      for (int i = 1; i < partitions; i++) {
        final int b = (int) ((long) blocks * i / partitions);
        boundaries[i - 1] = new RID(widest.blockFirstBucketId(b), widest.blockFirstPosition(b));
      }
      handedOff = true;
      return new PartitionPlan(boundaries, reserved);
    } finally {
      if (!handedOff)
        pool.releaseWorkers(reserved);
    }
  }

  /**
   * Score every range concurrently on {@link SparseVectorScoringPool} and merge the per-range top-K
   * lists into the global one.
   * <p>
   * The merge is exact, not approximate: the ranges partition the RID space, so every document is
   * scored exactly once and by the same query, and a document's score does not depend on which range
   * it landed in. Only pruning differs between the two shapes, and pruning never changes a score - it
   * only decides which documents are cheap enough to skip.
   * <p>
   * Drains every future even when one fails, so a failed query does not leave siblings running and
   * competing for page reads behind it, and shares one deadline across the whole fan-out so N wedged
   * ranges cannot cost N timeouts. Same shape as the per-bucket fan-out in
   * {@code SQLFunctionVectorSparseNeighbors}.
   */
  private List<RidScore> parallelTopK(final int[] queryDims, final float[] queryWeights, final int k,
      final MemSnapshot mtSnapshot, final PaginatedSegmentReader[] segSnapshot, final RID[] boundaries, final WorkGuard guard)
      throws IOException {
    final int partitions = boundaries.length + 1;
    final ExecutorService pool = SparseVectorScoringPool.getInstance().getExecutorService();
    // What the pool threads read: the same bound, without consuming the interrupt flag that belongs to their task
    final WorkGuard workerGuard = guard.withoutInterrupt();
    // Ranges [1, partitions) go to workers; the caller scores range 0 itself rather than blocking on
    // them all. That is one more range running concurrently for the same claimed capacity, and it
    // keeps a thread that would otherwise be parked doing the work it came to do.
    final List<Future<List<RidScore>>> futures = new ArrayList<>(partitions - 1);
    for (int i = 1; i < partitions; i++) {
      final RID start = boundaries[i - 1];
      final RID end = i == partitions - 1 ? null : boundaries[i];
      futures.add(pool.submit(CallerUser.bind(database, () -> {
        // A worker thread carries no database context of its own, and the block decoder borrows its
        // scratch buffer from one, so without this the first page read fails with "Transaction
        // context not found on current thread". Establishing it explicitly rather than relying on
        // LocalDatabase.checkDatabaseIsOpen, which creates one as a side effect for any thread that
        // reaches a checked database method first: that is what keeps the per-bucket fan-out working
        // today, and it is luck rather than design - the scoring path does not otherwise need it.
        //
        // Create-only-if-absent, and tear down only what this task created, exactly as
        // checkDatabaseIsOpen does it. This task does NOT always run on a worker: the pool's queue is
        // bounded and its rejection policy is caller-runs, so once the queue fills, a submitted range
        // executes inline on the submitting thread - which is the user's, inside the user's
        // transaction. An unconditional init() there takes DatabaseContext.init's "ROLLBACK PREVIOUS
        // TXS" branch and silently rolls the caller's transaction back, and the removeContext below
        // would then wipe the context the rest of the query still needs. The identical init/remove
        // pair in FetchFromTypeExecutionStep is safe only because its pool has an unbounded queue and
        // never runs a task on the caller.
        //
        // The context stays a fresh one rather than the caller's: TransactionContext caches the pages
        // it hands out in plain HashMaps, so several workers sharing one would corrupt it. Reading
        // committed pages through a fresh context is equivalent here because a caller holding
        // uncommitted changes is not allowed to fan out at all - see planPartitionBoundaries.
        //
        // When the query runs as a user, CallerUser has made the context already and bound the user to it.
        final boolean contextCreated = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath()) == null;
        if (contextCreated)
          DatabaseContext.INSTANCE.init(database);
        try {
          return rangeTopK(queryDims, queryWeights, k, mtSnapshot, segSnapshot, start, end, workerGuard);
        } finally {
          if (contextCreated)
            DatabaseContext.INSTANCE.removeContext(database.getDatabasePath());
        }
      })));
    }

    final int timeoutSeconds = GlobalConfiguration.SPARSE_VECTOR_SCORING_TIMEOUT_SECONDS.getValueAsInteger();
    final long deadlineNs = timeoutSeconds > 0 ? System.nanoTime() + TimeUnit.SECONDS.toNanos(timeoutSeconds) : Long.MAX_VALUE;
    final List<List<RidScore>> ranges = new ArrayList<>(partitions);
    IOException failure = null;
    // The abort of the command's guard, from whichever range met it first: it reaches the caller as it is, and not as the
    // failure of a range
    RuntimeException abort = null;

    // The caller's own range, scored while the workers run. Its failure is handled with the others so
    // one bad range never leaves siblings running behind a caller that has already given up.
    try {
      ranges.add(rangeTopK(queryDims, queryWeights, k, mtSnapshot, segSnapshot, null, boundaries[0], guard));
    } catch (final IOException io) {
      failure = io;
    } catch (final RuntimeException e) {
      if (WorkGuard.isAbort(e))
        abort = e;
      else
        failure = new IOException("sparse-vector range scoring failed", e);
    }

    for (final Future<List<RidScore>> f : futures) {
      try {
        // A range that has already finished is always harvested, deadline or not. The caller scores
        // its own range before getting here, so it can legitimately consume the whole budget on work
        // that succeeded; failing the query then, while every worker range sits complete and waiting
        // to be read, would be a timeout reported for nothing that is actually outstanding. The
        // deadline governs waiting, not collecting. The wait also ends with the abort of the command's guard, so a
        // range queued behind other work of the pool does not keep the caller past it.
        ranges.add(SparseVectorScoringPool.awaitGuarded(f, deadlineNs, timeoutSeconds > 0, guard));
      } catch (final InterruptedException ie) {
        Thread.currentThread().interrupt();
        for (final Future<?> other : futures)
          other.cancel(true);
        final IndexException interrupted = new IndexException("Interrupted during sparse-vector top-K range fan-out", ie);
        throw SparseVectorScoringPool.abortOr(abort, interrupted);
      } catch (final TimeoutException te) {
        for (final Future<?> other : futures)
          other.cancel(true);
        final IndexException timedOut = new IndexException("Sparse-vector top-K range fan-out timed out after " + timeoutSeconds
            + "s (configurable via " + GlobalConfiguration.SPARSE_VECTOR_SCORING_TIMEOUT_SECONDS.getKey() + ")", te);
        throw SparseVectorScoringPool.abortOr(abort, timedOut);
      } catch (final RuntimeException e) {
        if (!WorkGuard.isAbort(e))
          throw e;
        // The bound is reached while ranges are still outstanding: they stop at their own next check, and the ones
        // that never started are dropped. Not interrupted - an interrupt reaching a thread in a file read is no way to stop it
        for (final Future<?> other : futures)
          other.cancel(false);
        if (abort == null)
          abort = e;
        break;
      } catch (final ExecutionException ee) {
        final Throwable cause = ee.getCause();
        if (WorkGuard.isAbort(cause)) {
          // isAbort only accepts runtime exceptions
          if (abort == null)
            abort = (RuntimeException) cause;
        } else if (failure == null)
          failure = cause instanceof IOException io ? io : new IOException("sparse-vector range scoring failed", cause);
        else
          failure.addSuppressed(cause);
      }
    }
    if (abort != null) {
      if (failure != null)
        abort.addSuppressed(failure);
      throw abort;
    }
    if (failure != null)
      throw failure;

    return BmwScorer.mergeRanges(ranges, k);
  }

  /**
   * Top-K with traversal-integrated {@code groupBy} / {@code groupSize} (issue #4071). Replaces the
   * MVP's {@code topK} + over-fetch + post-filter pattern with a per-group min-heap inside the BMW
   * DAAT loop.
   * <p>
   * <b>Not range-split</b>, unlike {@link #topK} (issue #4085). Merging grouped results is not the
   * same problem as merging plain ones: the group budget is global, so two ranges that each filled
   * their {@code limit} groups can hold more distinct keys between them than the query asked for, and
   * picking which to drop needs the per-group worst scores rather than a flat best-k. That merge
   * already exists a layer up, in the per-bucket fan-out, and pushing it down here is a separate
   * piece of work rather than a line of this one. {@code groupKeyResolver} is consulted once per scored document; {@code allowedRIDs}
   * is applied inline so callers no longer need to over-fetch to compensate for selective filters.
   *
   * @see BmwScorer#topKGrouped
   */
  public List<RidScore> topKGrouped(final int[] queryDims, final float[] queryWeights, final int limit,
      final int groupSize, final Function<RID, Object> groupKeyResolver, final Set<RID> allowedRIDs) throws IOException {
    return topKGrouped(queryDims, queryWeights, limit, groupSize, groupKeyResolver, allowedRIDs, null);
  }

  /**
   * {@link #topKGrouped(int[], float[], int, int, Function, Set)} with a set of RIDs the traversal must skip, for a
   * caller superseding their committed copy with its own uncommitted one (issue #7966).
   *
   * @see BmwScorer#topKGrouped(int[], float[], BmwScorer.CursorSource, int, int, Function, Set, Set)
   */
  public List<RidScore> topKGrouped(final int[] queryDims, final float[] queryWeights, final int limit,
      final int groupSize, final Function<RID, Object> groupKeyResolver, final Set<RID> allowedRIDs,
      final Set<RID> excludedRIDs) throws IOException {
    return topKGrouped(queryDims, queryWeights, limit, groupSize, groupKeyResolver, allowedRIDs, excludedRIDs,
        WorkGuard.forCommandDeadline(null));
  }

  /**
   * {@link #topKGrouped(int[], float[], int, int, Function, Set, Set)} bound by {@code guard}, see
   * {@link #topK(int[], float[], int, WorkGuard)}.
   */
  public List<RidScore> topKGrouped(final int[] queryDims, final float[] queryWeights, final int limit,
      final int groupSize, final Function<RID, Object> groupKeyResolver, final Set<RID> allowedRIDs,
      final Set<RID> excludedRIDs, final WorkGuard guard) throws IOException {
    ensureOpen();
    if (limit <= 0 || groupSize <= 0)
      return List.of();
    if (queryDims.length != queryWeights.length)
      throw new IllegalArgumentException("queryDims and queryWeights must have equal length");

    final SparseQueryTerms terms = queryTerms(queryDims, queryWeights);
    return groupedSearch(terms.dims(), guard, cursors -> BmwScorer.topKGrouped(terms.dims(), terms.weights(), cursors, limit,
        groupSize, groupKeyResolver, allowedRIDs, excludedRIDs, guard));
  }

  /**
   * The best {@code groupSize} members of each of a fixed set of groups (issue #8002). Used by a caller merging the
   * grouped answers of several sources, when this one ranked a group that wins overall out of its own top
   * {@code limit}: it may still hold members that group needs.
   *
   * @see BmwScorer#topKForGroups
   */
  public List<RidScore> topKForGroups(final int[] queryDims, final float[] queryWeights, final Set<Object> groupKeys,
      final int groupSize, final float floor, final Function<RID, Object> groupKeyResolver, final Set<RID> allowedRIDs,
      final Set<RID> excludedRIDs) throws IOException {
    return topKForGroups(queryDims, queryWeights, groupKeys, groupSize, floor, groupKeyResolver, allowedRIDs, excludedRIDs,
        WorkGuard.forCommandDeadline(null));
  }

  /**
   * {@link #topKForGroups(int[], float[], Set, int, float, Function, Set, Set)} bound by {@code guard}, see
   * {@link #topK(int[], float[], int, WorkGuard)}.
   */
  public List<RidScore> topKForGroups(final int[] queryDims, final float[] queryWeights, final Set<Object> groupKeys,
      final int groupSize, final float floor, final Function<RID, Object> groupKeyResolver, final Set<RID> allowedRIDs,
      final Set<RID> excludedRIDs, final WorkGuard guard) throws IOException {
    ensureOpen();
    if (groupKeys == null || groupKeys.isEmpty() || groupSize <= 0)
      return List.of();
    if (queryDims.length != queryWeights.length)
      throw new IllegalArgumentException("queryDims and queryWeights must have equal length");

    final SparseQueryTerms terms = queryTerms(queryDims, queryWeights);
    return groupedSearch(terms.dims(), guard, cursors -> BmwScorer.topKForGroups(terms.dims(), terms.weights(), cursors,
        new BmwScorer.FixedGroups(groupKeys, groupSize, floor), groupKeyResolver, allowedRIDs, excludedRIDs, guard));
  }

  @FunctionalInterface
  private interface GroupedSearch {
    List<RidScore> run(BmwScorer.CursorSource cursors) throws IOException;
  }

  /**
   * Runs a grouped search against one snapshot of the memtable and segments. The search may traverse more than once
   * (issue #8002), and every traversal must read the same snapshot, so the cursors are opened from it on demand.
   */
  private List<RidScore> groupedSearch(final int[] queryDims, final WorkGuard guard, final GroupedSearch search)
      throws IOException {
    refreshSegmentsFromFileManager();

    final MemSnapshot mtSnapshot = captureMemtables();
    final PaginatedSegmentReader[] segSnapshot = segments.get();

    // Grouped queries never split, but they are still load: they run a full traversal on their
    // caller's thread and compete for the same cores. Leaving them unregistered would let a plain
    // topK arriving alongside heavy grouped traffic see an idle gate, split, and take throughput
    // from them - which is precisely what the gate exists to prevent, merely from a source it could
    // not see. Registered only when splitting is enabled at all, for the same reason as topK.
    final boolean registerLoad = GlobalConfiguration.SPARSE_VECTOR_SCORING_MAX_PARTITIONS.getValueAsInteger() != 1;
    final SparseVectorScoringPool pool = registerLoad ? SparseVectorScoringPool.getInstance() : null;
    if (pool != null)
      pool.queryStarted();

    final OperationHeapLimit heap = cursorHeap(guard);
    try {
      return search.run(() -> {
        // A second traversal opens its cursors after the first closed its own
        heap.release();
        final DimCursor[] cursors = new DimCursor[queryDims.length];
        try {
          openCursors(cursors, queryDims, mtSnapshot, segSnapshot, heap, guard);
        } catch (final IOException | RuntimeException e) {
          closeCursors(cursors);
          throw e;
        }
        return cursors;
      });
    } finally {
      heap.release();
      if (pool != null)
        pool.queryFinished();
    }
  }

  /**
   * Number of distinct live (non-tombstone) postings under one dim across the memtable + active
   * segments, after newest-source-wins merging. Used to compute IDF document frequency.
   * <p>
   * The answer is a function of the live set alone, so it is kept per dim for as long as the live set is the one it was
   * counted over (see {@link DfCache}): an IDF search counts the postings of every query dim in every bucket of the type,
   * which is the most expensive part of a query on the frequent dims, and a read-mostly index asks for the same dims again
   * and again.
   */
  public long countDim(final int dim) throws IOException {
    return countDim(dim, WorkGuard.forCommandDeadline(null));
  }

  /**
   * {@link #countDim(int)} bound by {@code guard}: the walk over the postings of the dim stops with its abort. A count
   * the walk did not finish is not cached.
   */
  public long countDim(final int dim, final WorkGuard guard) throws IOException {
    countDimCalls.incrementAndGet();
    final MemSnapshot mt = captureMemtables();
    final PaginatedSegmentReader[] segSnapshot = segments.get();

    // The versions are read AFTER the snapshot and BEFORE the walk: a change racing the walk may be in the count and is
    // then caught by the bumped version on the next call, whereas a count can never be filed under a version newer than
    // the postings it read.
    final Memtable sealed = mt.sealed();
    final long activeVersion = mt.active().liveSetVersion();
    final long sealedVersion = sealed != null ? sealed.liveSetVersion() : 0L;
    DfCache cache = dfCache;
    if (cache == null || !cache.isFor(mt.active(), sealed, segSnapshot, activeVersion, sealedVersion)) {
      cache = new DfCache(mt.active(), sealed, segSnapshot, activeVersion, sealedVersion);
      dfCache = cache;
    }
    final Long cached = cache.counts.get(dim);
    if (cached != null)
      return cached;

    countDimWalks.incrementAndGet();
    final DimCursor c = openMergedCursor(dim, mt, segSnapshot);
    if (c == null)
      return 0L;
    long df = 0L;
    int steps = 0;
    try {
      c.start();
      while (!c.isExhausted()) {
        guard.checkPeriodically(++steps);
        if (!c.isTombstone())
          df++;
        if (!c.advance())
          break;
      }
    } finally {
      c.close();
    }
    if (cache.counts.size() < DF_CACHE_MAX_DIMS)
      cache.counts.put(dim, df);
    return df;
  }

  /**
   * How many of {@code sortedRids} hold a live posting under {@code dim} (issue #14709): the part of {@link #countDim} a
   * transaction rewrites or deletes. Forward seeks only, so O(rids x log(postings)) rather than a walk over the dim.
   *
   * @param sortedRids RIDs in posting order (bucket, then position)
   */
  public long countLive(final int dim, final RID[] sortedRids, final WorkGuard guard) throws IOException {
    final DimCursor c = openMergedCursor(dim, captureMemtables(), segments.get());
    if (c == null)
      return 0L;
    long live = 0L;
    try {
      for (int i = 0; i < sortedRids.length; i++) {
        guard.checkPeriodically(i + 1);
        final RID rid = sortedRids[i];
        if (!c.seekTo(rid))
          break;
        if (c.currentBucketId() == rid.getBucketId() && c.currentPosition() == rid.getPosition() && !c.isTombstone())
          ++live;
      }
    } finally {
      c.close();
    }
    return live;
  }

  /**
   * Document frequencies counted over one state of the index: these two memtables, this array of segments, and the live
   * set of each memtable as of these versions. Memtables and the segment array are replaced, never edited in place (a
   * flush, a compaction, a follower catching up each publish new ones), and a memtable counts every change of its live set
   * in {@link Memtable#liveSetVersion()}, so a state that matches on all five is the state the counts were made over.
   * Anything else replaces the whole cache rather than patching it.
   */
  private static final class DfCache {
    final Memtable                         active;
    final Memtable                         sealed;
    final PaginatedSegmentReader[]         segments;
    final long                             activeVersion;
    final long                             sealedVersion;
    final ConcurrentHashMap<Integer, Long> counts = new ConcurrentHashMap<>();

    DfCache(final Memtable active, final Memtable sealed, final PaginatedSegmentReader[] segments, final long activeVersion,
        final long sealedVersion) {
      this.active = active;
      this.sealed = sealed;
      this.segments = segments;
      this.activeVersion = activeVersion;
      this.sealedVersion = sealedVersion;
    }

    boolean isFor(final Memtable activeNow, final Memtable sealedNow, final PaginatedSegmentReader[] segmentsNow,
        final long activeVersionNow, final long sealedVersionNow) {
      return active == activeNow && sealed == sealedNow && segments == segmentsNow && activeVersion == activeVersionNow
          && sealedVersion == sealedVersionNow;
    }
  }

  /** Number of {@link #countDim} calls made on this engine, cached or not. */
  long countDimCallCount() {
    return countDimCalls.get();
  }

  /** Number of {@link #countDim} calls that walked the postings of the dim, i.e. were not answered from the cache. */
  long countDimWalkCount() {
    return countDimWalks.get();
  }

  // --- maintenance ----------------------------------------------------------

  /**
   * Flush the current memtable to a new sealed segment. Returns the new segment id, or
   * {@code -1L} if the memtable was empty (or this server is a Raft follower - followers receive
   * segments from the leader via the standard component-shipping path).
   * <p>
   * <b>Tombstone-only memtables are persisted, not dropped.</b> Unlike
   * {@link #compactInputs} - which drops a fully-tombstoned merged segment because the inputs
   * still hold the masking tombstones - flush is the only place a memtable's tombstones land on
   * disk. Skipping a tombstone-only flush would silently lose the masks, and the older segments'
   * live postings under those RIDs would resurface on the next query. So a positive return here
   * does not imply "live data was added"; it means "a segment was sealed and registered" and the
   * segment is allowed to contain only tombstones. {@code wroteAnything}-shape suppression is
   * intentionally <i>not</i> applied. Callers that need to distinguish "real new data" from
   * "tombstones-only" should consult {@link Memtable#tombstoneCount} on the snapshot before the
   * flush, not the return value.
   * <p>
   * The build runs inside {@link DatabaseInternal#runWithCompactionReplication}: the file
   * registration and page allocations are captured by the file-manager recording session so that
   * a {@code SCHEMA_ENTRY} carrying the new component metadata + a synthetic WAL of its pages is
   * shipped to followers atomically with the leader's local commit. On a standalone (non-HA)
   * database the override is a no-op wrapper and the inner transaction is the durability point.
   * <p>
   * <b>Lock acquisition.</b> {@code mutatorLock.lock()} blocks indefinitely. In normal operation
   * the lock is held only for the duration of one flush or compaction (microseconds for
   * {@code ensureOpen} checks, seconds at most for a 1M-posting flush write), so the wait is
   * bounded. The pathological case is a stalled compaction thread or a deadlocked HA recording
   * session; those would warrant an interruptible wait or a timeout, but the cost is path-specific
   * (post-commit callback wants to retry, close-time flush wants to give up, explicit flush wants
   * to throw) and no current caller has a workload where that pathology has been observed. If
   * profiling or a real incident surfaces the case, switch to {@link ReentrantLock#tryLock(long,
   * java.util.concurrent.TimeUnit)} with a path-specific fallback.
   */
  public long flush() {
    ensureOpen();
    ensurePostingLogReplayed();
    if (isPostingLogEnabled() && database.isFollower()) {
      // The memtables of a follower are decoded from the posting logs the leader writes (issue #11257): the leader seals them,
      // and the segment and the reset of the log reach this node with the entry that publishes them. A flush of this node's
      // leadership that failed may have left a memtable out of its slot: back in it
      restoreFlushingMemtable();
      return -1L;
    }
    localMutations.incrementAndGet();
    mutatorLock.lock();
    try {
      if (isPostingLogEnabled())
        return flushLogged();

      // A sealed memtable left by a flush that failed is retried before anything else: its postings are committed and
      // still readable, and dropping them would lose them for good.
      final Memtable retained = sealedMemtable.get();
      final Memtable old = retained != null ? retained : memtable.get();
      if (retained != null)
        LogManager.instance().log(this, Level.WARNING,
            "Retrying the flush of %d postings of sparse vector engine '%s' left by a failed flush", null,
            retained.totalPostings(), indexName);
      else {
        if (old.isEmpty())
          return -1L;
        // Readers capture the live memtable, then the sealed one, then the segments. Exposing the sealed memtable BEFORE
        // the swap and clearing it only AFTER the segment is published means every posting is reachable from one of the
        // three at every instant (issue #9209); a reader that sees a posting twice merges the copies by recency.
        sealedMemtable.set(old);
        memtable.set(new Memtable());
      }
      final long segmentId = sealIntoSegment(old, () -> sealedMemtable.set(null), 0);
      if (segmentId == -1L) {
        // A follower receives its segments from the leader and never keeps a memtable of its own to retry.
        sealedMemtable.set(null);
        return -1L;
      }
      // A retried memtable is older than the live one; callers that ask for a flush expect the live one sealed too.
      if (retained != null && !memtable.get().isEmpty())
        flush();
      return segmentId;
    } finally {
      // A flush that threw leaves the sealed memtable in place: it is still read, and the next flush or the close
      // retries it.
      mutatorLock.unlock();
      localMutations.decrementAndGet();
    }
  }

  /**
   * The flush of an engine with posting logs (issues #11239, #11257), under {@link #mutatorLock}. What it seals is a memtable
   * decoded from a log the commits no longer append to, so the memtable holds exactly the postings of that log and the log can
   * be reset once the segment is on disk:
   * <ul>
   *   <li>the memtable of the other log, when there is one: a flush that failed left it, or the open replayed a closed log;</li>
   *   <li>otherwise the live memtable, after the log it was decoded from is CLOSED in a transaction of its own, which moves the
   *   commits to the other log. On a replicated database that transaction is an entry of the log like any other, so every
   *   node moves to the other log at the same position, and a commit that a follower prepared against the closed log fails its
   *   page version check (see {@link SparsePostingLog});</li>
   *   <li>the live memtable as it is, the commits staying on the same log, when that log holds nothing (the memtable holds writes
   *   that were not logged) or when the other log still holds postings a segment already carries (its reset did not commit):
   *   there is no empty log to move to, and only the other one is reset.</li>
   * </ul>
   */
  private long flushLogged() {
    catchUpWithPostingLogs();
    Memtable toSeal;
    int sealedLog = -1;
    int resetMask;
    synchronized (memtableLock) {
      final int older = 1 - activeLog;
      if (flushingMemtable != null) {
        toSeal = flushingMemtable;
        resetMask = flushingResetMask;
      } else if (logMemtables[older] != null && !logMemtables[older].isEmpty()) {
        toSeal = logMemtables[older];
        sealedLog = older;
        resetMask = 1 << older;
      } else {
        toSeal = null;
        resetMask = 0;
      }
    }
    final boolean retained = toSeal != null;
    if (retained)
      LogManager.instance().log(this, Level.FINE, "Sparse vector engine '%s' seals %d postings of a posting log it no longer appends to",
          null, indexName, toSeal.totalPostings());
    else {
      if (memtable.get().isEmpty()) {
        // Nothing to seal, but the resets a previous flush could not commit are retried
        resetPostingLogsInOwnSession(logsToReset.get());
        return -1L;
      }
      final int current = activeLog;
      if (postingLogs[current].isActive() && !postingLogs[1 - current].isActive()) {
        if (!closePostingLog(current))
          return -1L;
        // Decodes what committed before the close and moves the live memtable to the other log
        catchUpWithPostingLogs();
        synchronized (memtableLock) {
          if (activeLog == current || logMemtables[current] == null)
            // Not moved: the close is not what the committed header says, nothing to seal from it
            return -1L;
          toSeal = logMemtables[current];
          sealedLog = current;
          resetMask = 1 << current;
        }
      } else {
        // Sealed as it is, the commits staying on the same log: either that log holds nothing (what the memtable has came from
        // writes that were not logged), or the other log still holds postings a segment carries, and only that one is reset
        synchronized (memtableLock) {
          toSeal = logMemtables[current] != null ? logMemtables[current] : memtable.get();
          flushingMemtable = toSeal;
          flushingFromLog = current;
          flushingResetMask = postingLogs[1 - current].isActive() ? 1 << (1 - current) : 0;
          resetMask = flushingResetMask;
          logMemtables[current] = new Memtable();
          publishMemtables();
        }
      }
    }

    final Memtable sealing = toSeal;
    final int sealingLog = sealedLog;
    final long segmentId = sealIntoSegment(sealing, () -> {
      synchronized (memtableLock) {
        if (sealingLog >= 0 && logMemtables[sealingLog] == sealing) {
          logMemtables[sealingLog] = null;
          sealedGenerations[sealingLog] = postingLogs[sealingLog].getDecodedGeneration();
        }
        if (flushingMemtable == sealing) {
          flushingMemtable = null;
          flushingResetMask = 0;
        }
        publishMemtables();
      }
    }, resetMask);
    if (segmentId == -1L) {
      // Not the leader any more: nothing was sealed, the memtables keep what they hold, and the next leader seals it
      restoreFlushingMemtable();
      return -1L;
    }
    if (retained && !memtable.get().isEmpty())
      flushLogged();
    return segmentId;
  }

  /**
   * Puts the memtable a flush took out of its log's slot back into it, when no segment will carry it: this node is no longer
   * the leader, and only the leader seals. Merged under what the slot received since, which is newer, rather than rebuilt from
   * the logs: it can hold postings that were never logged. Left in place, it would hide the other log's memtable from the
   * readers (see {@link #publishMemtables()}).
   */
  private void restoreFlushingMemtable() {
    synchronized (memtableLock) {
      final Memtable older = flushingMemtable;
      if (older == null)
        return;
      final Memtable newer = logMemtables[flushingFromLog];
      if (newer != null && newer != older)
        for (final int dim : newer.sortedDims()) {
          final Iterator<MemtablePosting> postings = newer.iterateDim(dim);
          while (postings.hasNext()) {
            final MemtablePosting posting = postings.next();
            if (posting.tombstone())
              older.remove(dim, posting.rid());
            else
              older.put(dim, posting.rid(), posting.weight());
          }
        }
      logMemtables[flushingFromLog] = older;
      flushingMemtable = null;
      flushingResetMask = 0;
      publishMemtables();
    }
  }

  /**
   * Builds the segment of {@code old}, publishes its reader, runs {@code onPublished}, resets the posting logs of
   * {@code resetMask} in the same replicated session, then runs the size-tiered compaction. Under {@link #mutatorLock}.
   *
   * @return the id of the segment, or -1 when this node is not the leader and built nothing
   */
  private long sealIntoSegment(final Memtable old, final Runnable onPublished, final int resetMask) {
    final int logsSealedByThisFlush = resetMask | logsToReset.get();
    final long segmentId = nextSegmentId.getAndIncrement();
    final SparseSegmentComponent[] componentRef = new SparseSegmentComponent[1];
    final boolean ranOnLeader;
    try {
      ranOnLeader = database.getWrappedDatabaseInstance().runWithCompactionReplication(() -> {
        runMutationHookForTest();
        componentRef[0] = buildSegmentComponent(segmentId, old);
        // Open the reader and publish it under {@link #mutatorLock} (held by the caller) AND
        // inside the recording session, so:
        //   - the segments-array publication is a single set() with no observable gap where a
        //     concurrent {@link #topK} could see a missing segment;
        //   - {@link #refreshSegmentsFromFileManager} won't race the publication: at this point
        //     the file is on disk + registered, and the publication below puts its id into
        //     knownIds, so the refresh path's "skip if knownIds contains this id" guard prevents
        //     the duplicate-reader bug that otherwise lands on the next query.
        try {
          appendSegment(new PaginatedSegmentReader(componentRef[0]));
          // Published: the segment now carries the postings, so the sealed memtable can stop being read.
          onPublished.run();
        } catch (final IOException e) {
          // Build succeeded (component is registered with the FileManager) but reader open
          // failed - drop the orphan so it does not leak into the next refresh scan and
          // surface as a phantom segment whose header fails validation. Best-effort drop;
          // if it also fails, attach to the suppressed chain rather than masking the real
          // cause.
          try {
            dropComponent(componentRef[0]);
          } catch (final RuntimeException dropFailure) {
            e.addSuppressed(dropFailure);
          }
          throw new IndexException("Failed to open freshly-flushed sparse segment '" + indexName + "_seg" + segmentId + "'",
              e);
        }
        // Inside the session: on a replicated leader the reset rides the entry that ships the segment
        resetPostingLogs(logsSealedByThisFlush);
        return Boolean.TRUE;
      });
    } catch (final InterruptedException e) {
      // Restore the interrupt flag so callers higher up the stack can detect cancellation.
      Thread.currentThread().interrupt();
      throw new IndexException("Failed to flush sparse vector engine '" + indexName + "'", e);
    } catch (final IOException e) {
      throw new IndexException("Failed to flush sparse vector engine '" + indexName + "'", e);
    }
    if (!ranOnLeader)
      return -1L;
    // Size-tiered auto-compaction gate. Run synchronously under {@code mutatorLock} (which
    // {@link #compactInputs} reacquires reentrantly): a long bulk-load that fires back-to-back
    // flushes would otherwise leave the engine with one segment per flush, and BMW DAAT would
    // pay a per-segment merge cost on every query. Cascade in case the merged segment promotes
    // its tier to also-overflowing - the loop terminates because each pass moves at least one
    // segment up a tier and tiers are bounded by the corpus size.
    while (compactSizeTiered() != -1L)
      ;
    return segmentId;
  }

  /**
   * Force a full compaction of every active segment into one. Returns the new segment id, or
   * {@code -1L} if there is nothing to compact (zero or one segment, the merge produced an
   * empty result, or this server is a Raft follower - followers receive the merged segment from
   * the leader instead of compacting independently).
   */
  public long compactAll() {
    return compactInputs(/* dropAllTombstones */ true, active -> active.length < 2 ? null
        : sortedCopy(active));
  }

  /** Compact the {@code count} oldest segments into one. */
  public long compactOldest(final int count) {
    if (count < 2)
      return -1L;
    return compactInputs(/* dropAllTombstones */ false, active -> {
      if (active.length < count)
        return null;
      final PaginatedSegmentReader[] sortedAll = sortedCopy(active);
      return Arrays.copyOf(sortedAll, count);
    });
  }

  /**
   * One pass of size-tiered compaction. Groups active segments by geometric tier on posting
   * count and, if any tier holds at least {@link #tierFanout} segments <i>adjacent to each other
   * in {@link #RECENCY_ORDER}</i>, merges the oldest {@code tierFanout} of that run into one.
   * Returns the new merged segment id, or {@code -1L} if no tier overflowed (so the caller's
   * cascading loop can stop).
   * <p>
   * <b>Why adjacency, and what it costs (issue #6379).</b> A merge output inherits the epoch of
   * its newest input, which is only correct when nothing the merge skipped sits between its
   * inputs - otherwise a posting carried forward from the oldest input outranks a newer version
   * of the same RID in the skipped segment, and a deleted document comes back. Picking a tier's
   * oldest {@code tierFanout} members regardless of what sits between them is exactly that
   * pattern: a small tombstone-carrying flush lands in a lower tier than the fat data segments
   * around it and gets skipped. Restricting the pick to a run costs nothing in the steady state a
   * bulk-load produces - equal-sized flushes arrive consecutively, so a tier's members already
   * <i>are</i> adjacent - and where sizes interleave, the segment that broke the run is merged by
   * a later pass instead of being jumped over. {@link #contiguousClosure} enforces the invariant
   * independently, so a run this method fails to find is a missed compaction, never a wrong
   * answer.
   * <p>
   * <b>Sentinel conflation, intentional.</b> Three "stop the cascade" cases all return
   * {@code -1L}: (a) no tier overflowed, (b) this server is a Raft follower (followers receive
   * segments via Raft replication instead of compacting locally), and (c) the merged segment
   * was empty. The {@code while (compactSizeTiered() != -1L)} loop in {@link #flush}
   * intentionally collapses them - in all three cases there is no productive work this engine
   * can do on this pass. Case (c) is virtually unreachable from this entry point because
   * {@code compactSizeTiered} passes {@code dropAllTombstones=false}, so any input dim with at
   * least one posting (live or tombstone) emits at least one entry into the merged segment;
   * if a future variant of the policy drops tombstones, the cascade may want a richer return
   * type so an empty merge in tier {@code N} doesn't stop the cascade from inspecting tiers
   * {@code N+1, N+2, ...}.
   * <p>
   * Tier assignment is purely a function of {@code totalPostings()}, so no on-disk metadata
   * change is needed; the merged segment naturally promotes itself into the next tier up by
   * virtue of having more postings than its inputs.
   */
  public long compactSizeTiered() {
    return compactInputs(/* dropAllTombstones */ false, active -> {
      if (active.length < tierFanout)
        return null;
      // Everything below indexes into recency order, because that is the order a merge input set
      // has to be contiguous in.
      final PaginatedSegmentReader[] ordered = sortedCopy(active);

      // Primary trigger: the lowest-tier run of at least {@code tierFanout} adjacent same-tier
      // segments, so write amplification stays minimal. Tiers are computed once into a parallel
      // array - {@link #tierOf} is a double log per call and the run scan reads each entry twice.
      final int[] tiers = new int[ordered.length];
      for (int i = 0; i < ordered.length; i++)
        tiers[i] = tierOf(ordered[i].totalPostings());
      int bestStart = -1;
      int bestTier = 0;
      for (int i = 0; i < ordered.length; ) {
        int j = i + 1;
        while (j < ordered.length && tiers[j] == tiers[i])
          j++;
        if (j - i >= tierFanout && (bestStart < 0 || tiers[i] < bestTier)) {
          bestStart = i;
          bestTier = tiers[i];
        }
        i = j;
      }
      if (bestStart >= 0)
        return Arrays.copyOfRange(ordered, bestStart, bestStart + tierFanout);

      // Secondary trigger: tombstone-ratio cleanup. A delete-heavy index where segments never
      // grow into the next tier would otherwise accumulate small tombstone-rich segments that BMW
      // DAAT must still walk on every query. Once the corpus has at least {@code tierFanout}
      // segments AND at least one of them is past {@link #TOMBSTONE_RATIO_TRIGGER}, merge the
      // window of {@code tierFanout} adjacent segments that ends at the offender, so the merge
      // collapses file count. Gating on {@code active.length >= tierFanout} (already enforced by
      // the early return above) prevents the 2-segment ping-pong where every flush re-merges the
      // same pair.
      // <p>
      // Tier mixing here is intentional: the trigger's goal is file-count reduction (drain the
      // delete-heavy index of small tombstone-rich segments BMW DAAT must walk on every query),
      // not the write-amplification minimisation that the primary branch optimises for. The next
      // flush will rebalance the tier distribution naturally.
      int heaviestIdx = -1;
      double heaviestRatio = 0.0;
      for (int i = 0; i < ordered.length; i++) {
        final long total = ordered[i].totalPostings();
        if (total <= 0L)
          continue;
        final double ratio = (double) ordered[i].tombstoneCount() / (double) total;
        if (ratio >= TOMBSTONE_RATIO_TRIGGER && ratio > heaviestRatio) {
          heaviestIdx = i;
          heaviestRatio = ratio;
        }
      }
      if (heaviestIdx >= 0) {
        // The window ends at the offender and reaches backwards, because the offender's tombstones
        // can only mask postings that precede them - reaching forwards would merge segments whose
        // space the offender cannot reclaim. Near the oldest end there are fewer than
        // {@code tierFanout - 1} older neighbours to take, so the window starts at 0 and extends
        // past the offender instead; that is the only case where it holds anything newer.
        // <p>
        // No upper clamp is needed: the window is {@code [start, start + tierFanout)} with
        // {@code start = max(0, heaviestIdx - (tierFanout - 1))}, so it ends either at
        // {@code heaviestIdx + 1 <= ordered.length} or at {@code tierFanout <= ordered.length}
        // (the early return above guarantees the latter bound).
        final int start = Math.max(0, heaviestIdx - (tierFanout - 1));
        return Arrays.copyOfRange(ordered, start, start + tierFanout);
      }

      // Tertiary trigger: shape guard. Requiring the primary trigger's inputs to be adjacent
      // (issue #6379) means an interleaved size distribution - a half-full flush at close time, a
      // tombstone-only flush, a merge output landing mid-array - can leave every tier's members
      // non-adjacent and stall compaction for as long as the interleaving persists. Left alone
      // that is unbounded segment growth, which costs a file handle and a cursor per segment on
      // every query; the guard bounds it without handing the operator a new knob to tune, by
      // firing only once the active count exceeds the shape a healthy size-tiered index would
      // have. It merges the cheapest adjacent window, so it pays the least write amplification
      // available to it, and it strictly reduces the segment count, so the cascade terminates.
      if (active.length <= healthyShapeCeiling(totalSegmentPostings(ordered)))
        return null;
      int cheapestStart = 0;
      long cheapestCost = Long.MAX_VALUE;
      long windowCost = 0L;
      for (int i = 0; i < ordered.length; i++) {
        windowCost += ordered[i].totalPostings();
        if (i < tierFanout - 1)
          continue;
        if (windowCost < cheapestCost) {
          cheapestCost = windowCost;
          cheapestStart = i - (tierFanout - 1);
        }
        windowCost -= ordered[i - (tierFanout - 1)].totalPostings();
      }
      // Names the window by segment id, not by array position: the position is an index into an
      // internal snapshot that means nothing once this call returns, while the ids are what an
      // operator can match against the component files on disk and against later log lines.
      LogManager.instance().log(this, Level.FINE,
          "Sparse-vector index '%s' holds %d segments with no same-tier run of %d to merge; collapsing the cheapest "
              + "adjacent window, segments %d..%d (%d postings)",
          null, indexName, active.length, tierFanout, ordered[cheapestStart].segmentId(),
          ordered[cheapestStart + tierFanout - 1].segmentId(), cheapestCost);
      return Arrays.copyOfRange(ordered, cheapestStart, cheapestStart + tierFanout);
    });
  }

  /** True if any input's precedence predates the recency-epoch fix, so the merge must inherit the doubt. */
  private static boolean anyEpochUntrusted(final PaginatedSegmentReader[] inputs) {
    for (final PaginatedSegmentReader r : inputs)
      if (r.epochUntrusted())
        return true;
    return false;
  }

  private static long totalSegmentPostings(final PaginatedSegmentReader[] ordered) {
    long total = 0L;
    for (final PaginatedSegmentReader r : ordered)
      total += r.totalPostings();
    return total;
  }

  /**
   * How many active segments a healthy size-tiered shape holds for {@code totalPostings}: at most
   * {@code tierFanout - 1} per tier (a tier that reaches {@code tierFanout} is merged away), across
   * the {@code tierOf(totalPostings) + 1} tiers the corpus spans. This is the same figure the
   * class-level size-tiered note derives, expressed as code so the shape guard above has a
   * threshold nobody has to tune. Floored at {@code tierFanout} so the guard can never fire on a
   * segment set too small for a merge to be worth making.
   */
  private int healthyShapeCeiling(final long totalPostings) {
    return Math.max(tierFanout, (tierFanout - 1) * (tierOf(totalPostings) + 1));
  }

  private int tierOf(final long postings) {
    if (postings <= tierBasePostings)
      return 0;
    // log_fanout(postings / base). Floor by integer division on the log values.
    return (int) (Math.log((double) postings / (double) tierBasePostings) / Math.log(tierFanout));
  }

  /** Copy of {@code in} sorted oldest-first by {@link #RECENCY_ORDER}. */
  private static PaginatedSegmentReader[] sortedCopy(final PaginatedSegmentReader[] in) {
    final PaginatedSegmentReader[] out = Arrays.copyOf(in, in.length);
    Arrays.sort(out, RECENCY_ORDER);
    return out;
  }

  /**
   * Widen {@code inputs} to the smallest contiguous run of {@code active} in {@link #RECENCY_ORDER}
   * that contains all of them, so the merge can safely inherit its newest input's epoch.
   * <p>
   * This is the invariant {@link #compactInputs} refuses to merge without (issue #6379), and it is
   * enforced here rather than trusted to the selectors because the consequence of getting it wrong
   * is silent and permanent: a merged segment that leapfrogs a segment it skipped resurrects
   * whatever that segment had deleted, and the next full compaction then discards the tombstone as
   * the loser. Every selector in this class already returns a run, so the widening branch is
   * unreachable in practice - it exists so that a future policy which does not return one can only
   * over-merge, never corrupt. The {@code WARNING} makes that over-merge observable instead of
   * quietly paying the write amplification forever.
   * <p>
   * The {@code sortedCopy} below deliberately re-sorts a snapshot the selectors have usually
   * already sorted. Threading their {@code ordered} array through here to save the second
   * {@code O(n log n)} on a handful of segments would make this check trust the caller for the
   * very ordering it exists to verify, which is the one thing it must not do. Package-private for
   * the regression test that pins the widening branch, since no production caller can reach it.
   */
  PaginatedSegmentReader[] contiguousClosure(final PaginatedSegmentReader[] active,
      final PaginatedSegmentReader[] inputs) {
    final PaginatedSegmentReader[] ordered = sortedCopy(active);
    final LongHashSet inputIds = new LongHashSet(Math.max(8, inputs.length * 2));
    for (final PaginatedSegmentReader r : inputs)
      inputIds.add(r.segmentId());

    int first = -1;
    int last = -1;
    int found = 0;
    for (int i = 0; i < ordered.length; i++) {
      if (!inputIds.contains(ordered[i].segmentId()))
        continue;
      if (first < 0)
        first = i;
      last = i;
      found++;
    }
    if (found != inputIds.size())
      throw new IllegalStateException("Sparse-vector compaction of '" + indexName + "' named " + inputIds.size()
          + " distinct segment(s) but only " + found + " are active; the input set must come from the live snapshot");
    // Counted against the DISTINCT ids above, so a selector that named the same segment twice is
    // reported as what it is rather than as a phantom missing from the snapshot.
    if (inputIds.size() != inputs.length)
      throw new IllegalStateException("Sparse-vector compaction of '" + indexName + "' listed " + inputs.length
          + " input(s) but only " + inputIds.size() + " are distinct; a segment cannot be merged with itself");

    final int span = last - first + 1;
    if (span > inputs.length)
      // Named by segment id for the same reason the shape guard's line is: an operator can match an
      // id against the component files on disk, while an epoch is an internal ordinal they have no
      // other way to see. That matters more here than there - this is a WARNING, so it is the line
      // someone actually reads.
      LogManager.instance().log(this, Level.WARNING,
          "Sparse-vector compaction of '%s' picked %d segment(s) with %d non-selected segment(s) in between; widening to the "
              + "contiguous run of segments %d..%d so the merged segment cannot outrank a segment it skipped",
          null, indexName, inputs.length, span - inputs.length, ordered[first].segmentId(),
          ordered[last].segmentId());
    return Arrays.copyOfRange(ordered, first, last + 1);
  }

  /**
   * Merge the segments {@code pickInputs} selects out of the live snapshot into one.
   * <p>
   * <b>The merged segment gets a new id but not a new precedence (issue #6379).</b> {@code newId}
   * is drawn from the monotonic allocator because it names a file that must not collide with an
   * input's file while both exist; the merged segment's place in {@link #RECENCY_ORDER} instead
   * comes from {@code mergedEpoch}, the epoch of its newest input. The two together are what stop
   * a partial merge from outranking a segment it left alone - see {@link #RECENCY_ORDER} for why
   * ordering on the id resurrected deleted documents, and {@link #contiguousClosure} for the
   * adjacency half of the same invariant.
   */
  private long compactInputs(final boolean dropAllTombstones,
      final Function<PaginatedSegmentReader[], PaginatedSegmentReader[]> pickInputs) {
    ensureOpen();
    localMutations.incrementAndGet();
    mutatorLock.lock();
    try {
      final PaginatedSegmentReader[] active = segments.get();
      final PaginatedSegmentReader[] picked = pickInputs.apply(active);
      if (picked == null || picked.length < 2)
        return -1L;
      // Oldest-first and gap-free: mergeIntoBuilder resolves aligned RIDs by input index, and the
      // merged segment inherits the last entry's epoch, so both depend on this ordering.
      final PaginatedSegmentReader[] inputs = contiguousClosure(active, picked);
      final long mergedEpoch = inputs[inputs.length - 1].recencyEpoch();
      // Doubt is inherited, not re-derived. Absorbing a pre-#6379 segment into one with a fresh id
      // would otherwise erase the only evidence that this index still needs a REBUILD - and since
      // flush() cascades compactSizeTiered() on every call, that can happen within the first few
      // writes after an upgrade, long before anyone reads the log line.
      final boolean mergedUntrusted = anyEpochUntrusted(inputs);

      final long newId = nextSegmentId.getAndIncrement();
      final SparseSegmentComponent[] componentRef = new SparseSegmentComponent[1];
      final boolean[] wroteAnything = { false };
      final boolean ranOnLeader;
      try {
        ranOnLeader = database.getWrappedDatabaseInstance().runWithCompactionReplication(() -> {
          componentRef[0] = createComponent(newId);
          runMutationHookForTest();
          try {
            // No enclosing database.transaction(): the builder streams merged pages straight to
            // disk in RAM-bounded chunks (issue #5189) so a compacted segment past the WALFile
            // 2 GB per-transaction ceiling - the FP32-at-10M case - compacts fine. HA replicates
            // the finished file via serializeFilePagesAsWal reading its on-disk pages.
            try (final SparseSegmentBuilder b = new SparseSegmentBuilder(componentRef[0], params, segmentBuildChunkBytes())) {
              b.setSegmentId(newId);
              b.setRecencyEpoch(mergedEpoch);
              b.setEpochUntrusted(mergedUntrusted);
              final long[] parentIds = new long[inputs.length];
              for (int i = 0; i < inputs.length; i++)
                parentIds[i] = inputs[i].segmentId();
              b.setParentSegments(parentIds);
              try {
                wroteAnything[0] = mergeIntoBuilder(b, inputs, dropAllTombstones);
              } catch (final IOException e) {
                throw new IndexException("Failed to merge sparse segments during compaction", e);
              }
              b.finish();
            }
          } catch (final RuntimeException buildFailure) {
            // Same orphan-protection as flush(): drop the partial component so the next
            // refreshSegmentsFromFileManager scan doesn't try to open an empty file.
            try {
              dropComponent(componentRef[0]);
            } catch (final RuntimeException dropFailure) {
              buildFailure.addSuppressed(dropFailure);
            }
            throw buildFailure;
          }
          // Build succeeded; from here on any throw needs to drop {@code componentRef[0]} so the
          // partial-but-registered component does not leak into the FileManager. Track ownership
          // with a {@code componentHandled} flag: it flips to {@code true} when the component is
          // either explicitly disposed (empty-merge path drops it; reader-open failure drops it)
          // or successfully transferred to the segments array via {@link #replaceSegments}. The
          // outer {@code finally} block reads the flag and drops {@code componentRef[0]} only if
          // nothing else has - covering the previously-unguarded gap of "drain throws" or
          // "replaceSegments throws".
          final boolean[] componentHandled = { false };
          try {
            // Drain the page cache's async writer so the synthetic WAL HA ships in this same
            // recording session sees the final on-disk pages instead of zeros. If the bounded wait gives up
            // (#4928), shipping would send zeros to followers: abort, the flush retries later.
            if (!database.getPageManager().waitAllPagesOfDatabaseAreFlushed(database))
              throw new IOException("Sparse-vector flush aborted: pages are still pending flush after the no-progress timeout");
            // Open the reader and swap segments under {@link #mutatorLock} (held by the caller) AND
            // inside the recording session, in a single CAS. Doing the retire-old + add-new step in
            // one {@link #replaceSegments} call closes the ghost-window where a concurrent
            // {@link #topK} could otherwise see neither the inputs nor the merged segment, and stops
            // {@link #refreshSegmentsFromFileManager} from racing in to open the new component
            // before this thread publishes it (which would land a duplicate reader for the same
            // segment id and double-count scores).
            if (!wroteAnything[0]) {
              // Empty merge (everything was tombstoned): drop the empty new component and the
              // inputs together. The recording session sees the create+delete pair on the new
              // component as a wash, and the inputs go away cleanly on followers too.
              dropComponent(componentRef[0]);
              componentHandled[0] = true;
              replaceSegments(inputs, /* maybeNew */ null);
            } else {
              final PaginatedSegmentReader newReader;
              try {
                newReader = new PaginatedSegmentReader(componentRef[0]);
              } catch (final IOException e) {
                // Defensive: a successful build + drain should never produce a reader that fails
                // header validation, but if it does, drop the orphan and surface the real cause.
                dropComponent(componentRef[0]);
                componentHandled[0] = true;
                throw new IndexException(
                    "Failed to open freshly-compacted sparse segment '" + indexName + "_seg" + newId + "'", e);
              }
              replaceSegments(inputs, newReader);
              componentHandled[0] = true;
            }
          } finally {
            if (!componentHandled[0]) {
              try {
                dropComponent(componentRef[0]);
              } catch (final RuntimeException ignored) {
                // best-effort: an in-flight throwable will already be carrying the primary cause
              }
            }
          }
          return Boolean.TRUE;
        });
      } catch (final InterruptedException e) {
        // Restore the interrupt flag so callers higher up the stack can detect cancellation.
        Thread.currentThread().interrupt();
        throw new IndexException("Failed to compact sparse vector engine '" + indexName + "'", e);
      } catch (final IOException e) {
        throw new IndexException("Failed to compact sparse vector engine '" + indexName + "'", e);
      }
      if (!ranOnLeader)
        return -1L;
      if (!wroteAnything[0])
        return -1L;
      return newId;
    } finally {
      mutatorLock.unlock();
      localMutations.decrementAndGet();
    }
  }

  /**
   * Receives the postings of a rebuild, in scan order, the postings of one record together: a later {@code (dim, rid)} replaces an
   * earlier one, as a write of the record does.
   */
  @FunctionalInterface
  public interface PostingSink {
    void put(int dim, RID rid, float weight);
  }

  /**
   * Replaces everything the engine holds - segments, memtables, posting logs - with the postings {@code fill} produces: the
   * {@code REBUILD INDEX} of the index, without dropping it.
   * <p>
   * What the memtables and the logs hold is sealed first, so from here on every committed posting is in a segment. The new
   * postings are then written into new segments - in chunks of the flush threshold, so a rebuild holds one chunk in memory, not
   * the corpus - and published together, in one swap that retires every previous segment. A reader sees the previous content or
   * the new one, never a mix. A process death before the swap leaves the previous segments and the new ones written so far:
   * those hold the postings of the records as they are, so the answers do not change (a posting a segment of the previous
   * content carries for a record that no longer has it stays in it, as before). A chunk is sealed only between two records,
   * never inside one, so it holds the weight a write of the record leaves for a dimension the record repeats, never an earlier
   * one. A death while the previous segments are dropped leaves the rest of them next to the new ones, the same state. A
   * rebuild that fails drops the new segments and leaves the previous content.
   * <p>
   * The caller holds the commit locks of the index's files and of the records' bucket: no commit adds to the index while this
   * runs, which is what makes the postings of {@code fill} the whole content. The new segments are encoded with the engine's
   * parameters, as every flush and compaction of it is: a chunk encoded otherwise would be re-encoded by the first merge.
   * <p>
   * The lock of the engine's mutations is held for the whole scan. Queries of other threads are not held by it (they answer
   * from the published segments), but a flush or a compaction of this engine waits for the end of the rebuild.
   *
   * @param fill scans the records and hands each posting to the sink it is given; it runs under the lock of the engine's
   *             mutations, and what it throws aborts the rebuild
   *
   * @return the number of postings written into the new segments
   */
  public long rebuildFrom(final Consumer<PostingSink> fill) {
    return rebuildFrom(fill, memtableFlushThreshold);
  }

  /** {@link #rebuildFrom(Consumer)} with the postings a chunk holds before it is sealed, at the next record. */
  long rebuildFrom(final Consumer<PostingSink> fill, final long chunkPostings) {
    ensureOpen();
    ensurePostingLogReplayed();
    localMutations.incrementAndGet();
    mutatorLock.lock();
    try {
      flush();
      if (!memtable.get().isEmpty() || sealedMemtable.get() != null)
        throw new NeedRetryException(
            "Cannot rebuild the sparse vector index '" + indexName + "': it still holds postings that are not in a segment");

      final List<PaginatedSegmentReader> rebuilt = new ArrayList<>();
      final long[] postings = { 0L };
      final boolean ranOnLeader;
      try {
        ranOnLeader = database.getWrappedDatabaseInstance().runWithCompactionReplication(() -> {
          runMutationHookForTest();
          final Memtable[] chunk = { new Memtable() };
          final RID[] lastRid = { null };
          try {
            fill.accept((dim, rid, weight) -> {
              // A full chunk is sealed when the next record starts, so the postings of one record are always in one chunk, where
              // a repeated dimension resolves to its last weight as a write of the record does
              if (!rid.equals(lastRid[0])) {
                if (chunk[0].totalPostings() >= chunkPostings) {
                  postings[0] += chunk[0].totalPostings();
                  rebuilt.add(sealRebuildChunk(chunk[0]));
                  chunk[0] = new Memtable();
                }
                lastRid[0] = rid;
              }
              chunk[0].put(dim, rid, weight);
            });
            if (!chunk[0].isEmpty()) {
              postings[0] += chunk[0].totalPostings();
              rebuilt.add(sealRebuildChunk(chunk[0]));
            }
          } catch (final Throwable failure) {
            // Nothing was published: the segments written so far are not part of the index, and would be taken for it at the next open
            for (final PaginatedSegmentReader reader : rebuilt)
              try {
                dropComponent(reader.component());
              } catch (final RuntimeException dropFailure) {
                failure.addSuppressed(dropFailure);
              }
            throw failure;
          } finally {
            stagedRebuildSegments.clear();
          }
          // The swap: one publication of the new segments with the retirement of every previous one. The previous segments are
          // dropped in recency order, oldest first, so a death part way leaves the newest of them: a tombstone that masks a
          // posting of a deleted record is never dropped before the posting it masks
          replaceSegmentsWith(segments.get(), rebuilt);
          return Boolean.TRUE;
        });
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new IndexException("Failed to rebuild sparse vector engine '" + indexName + "'", e);
      } catch (final IOException e) {
        throw new IndexException("Failed to rebuild sparse vector engine '" + indexName + "'", e);
      }
      if (!ranOnLeader)
        return -1L;
      // The chunks are sized by the flush threshold, as flushes are: the same merge keeps the shape of the index healthy
      while (compactSizeTiered() != -1L)
        ;
      return postings[0];
    } finally {
      mutatorLock.unlock();
      localMutations.decrementAndGet();
    }
  }

  /** Writes {@code chunk}, a part of what a rebuild produces, as a segment of its own and opens it; not published yet. */
  private PaginatedSegmentReader sealRebuildChunk(final Memtable chunk) {
    final long segmentId = nextSegmentId.getAndIncrement();
    stagedRebuildSegments.add(segmentId);
    final SparseSegmentComponent component = buildSegmentComponent(segmentId, chunk);
    try {
      return new PaginatedSegmentReader(component);
    } catch (final IOException e) {
      dropComponent(component);
      throw new IndexException("Failed to open freshly-built sparse segment '" + indexName + "_seg" + segmentId + "'", e);
    }
  }

  // --- introspection --------------------------------------------------------

  public long memtablePostings() {
    ensurePostingLogReplayed();
    final Memtable sealed = sealedMemtable.get();
    return memtable.get().totalPostings() + (sealed != null ? sealed.totalPostings() : 0L);
  }

  /**
   * <b>Total entries across the memtable and all sealed segments, including tombstones.</b>
   * This is the on-disk + in-memory entry count, not the live-document count - a value
   * suitable for sizing/operational metrics ("how big is this index"), not for telling a user
   * how many documents would match a query that hits this index. Use {@link #livePostings()} for
   * the latter; this stays the cheap upper bound the compaction triggers are sized against.
   */
  public long totalPostings() {
    long total = memtablePostings();
    for (final PaginatedSegmentReader r : segments.get())
      total += r.totalPostings();
    return total;
  }

  /**
   * Number of distinct LIVE postings across the memtable and every sealed segment: a posting deleted but not yet
   * purged by a compaction does not count, and a RID present in several sources counts once, under the newest
   * source that holds it. This is what {@link com.arcadedb.index.Index#countEntries()} promises (#5601) and what
   * {@link #totalPostings()} - which the index used to answer with - does not give, so the count settled on a
   * residual after deletions instead of dropping (issue #7140).
   * <p>
   * The walk is the per-dim merge {@link #countDim} already performs for IDF, run over the union of the dims held
   * by the memtable and by each segment. Cost is O(total dims x sources), the same order as a compaction: this is
   * exactly the "every LSM-based implementation walks the whole structure, never call it on a query path" case the
   * {@code countEntries()} contract warns about, not a cheap accessor.
   * <p>
   * <b>Snapshot.</b> {@link #flush} swaps the memtable BEFORE it publishes the sealed segment, so reading the two
   * fields independently - as {@link #topK} does, where the worst case is a transiently incomplete result set -
   * can miss every posting of the memtable being flushed. A count that is silently short by a whole memtable is
   * not a tolerable approximation, so both references are captured under {@link #mutatorLock}, which every
   * publisher holds. The lock is released before the scan itself: it only has to make the pair coherent, and
   * holding it across an O(total dims) walk would block flushes and compactions for the duration.
   * {@link #refreshSegmentsFromFileManager()} runs first for the same reason {@code topK} calls it - on a Raft
   * follower, segments arrive through component shipping and only become visible to this engine on that refresh,
   * so without it the count would stay stale until the next query.
   * <p>
   * What the lock does NOT buy is isolation from writes that land DURING the walk: the captured memtable is the
   * live object, and a concurrent {@code put}/{@code remove} on its {@code ConcurrentSkipListMap} can be observed
   * or missed depending on where the scan has reached. That is deliberate and is what every sibling
   * implementation does - {@link com.arcadedb.index.lsm.LSMTreeIndex#countEntries()} walks a live cursor the same
   * way, and {@link com.arcadedb.index.Index#countEntries()} promises a live count, not a point-in-time one under
   * concurrent mutation. Buying that isolation would mean either copying the memtable or holding out every writer
   * for the whole O(total dims) walk, and a maintenance counter is not worth stalling commits for. The bug this
   * lock closes is the different one: a memtable being flushed disappearing from BOTH reads at once, which is a
   * whole memtable missing from the answer rather than a few concurrent entries.
   */
  public long livePostings() throws IOException {
    ensureOpen();
    refreshSegmentsFromFileManager();

    final MemSnapshot mtSnapshot;
    final PaginatedSegmentReader[] segSnapshot;
    mutatorLock.lock();
    try {
      mtSnapshot = captureMemtables(); // a flush that failed leaves its memtable sealed, and its postings count
      segSnapshot = segments.get();
    } finally {
      mutatorLock.unlock();
    }

    // The union of the dims any source holds. IntHashSet rather than a boxed Set: a wide corpus reaches millions of
    // dims, and this would otherwise be one Integer allocation each.
    final IntHashSet dims = new IntHashSet(mtSnapshot.active().dimCount() + 16);
    for (final int dim : mtSnapshot.active().sortedDims())
      dims.add(dim);
    if (mtSnapshot.sealed() != null)
      for (final int dim : mtSnapshot.sealed().sortedDims())
        dims.add(dim);
    for (final PaginatedSegmentReader r : segSnapshot)
      for (final int dim : r.dims())
        dims.add(dim);

    long live = 0L;
    for (final int dim : dims.toArray()) {
      final DimCursor c = openMergedCursor(dim, mtSnapshot, segSnapshot);
      if (c == null)
        continue;
      try {
        c.start();
        while (!c.isExhausted()) {
          if (!c.isTombstone())
            ++live;
          if (!c.advance())
            break;
        }
      } finally {
        c.close();
      }
    }
    return live;
  }

  /**
   * Number of tombstones currently held in the memtable. Tracked exactly (not estimated) by
   * {@link Memtable} on every {@link Memtable#put} / {@link Memtable#remove}, so this is cheap
   * and accurate at the memtable level. Sealed segments do not surface their tombstone count
   * directly - it is stored per-dim in the trailer (as {@code postingCount - df}) but not
   * aggregated in the segment header.
   */
  public long memtableTombstones() {
    ensurePostingLogReplayed();
    final Memtable sealed = sealedMemtable.get();
    return memtable.get().tombstoneCount() + (sealed != null ? sealed.tombstoneCount() : 0L);
  }

  public int segmentCount() {
    return segments.get().length;
  }

  /**
   * A consistent point-in-time pairing of the active segment count and how many of those segments are untrusted,
   * taken from a single {@link #segments} snapshot. Reading the two counters separately (as an earlier version of
   * this fix did) can observe them straddling a compaction that lands in between the two reads - harmless for either
   * number alone, but a formatted message that combines them ("N of M segments...") could then say something that
   * was never true at any instant, such as more untrusted segments than active ones (PR #6720 review).
   *
   * @param total     active segment count, matching {@link #segmentCount()}
   * @param untrusted how many of those carry a persisted precedence that predates the recency-epoch fix (issue #6379)
   */
  public record SegmentTrustSnapshot(int total, int untrusted) {
  }

  /**
   * {@link #segmentTrust()}'s untrusted half, re-derived from the live {@link #segments} snapshot on every call
   * instead of latched by {@link #untrustedEpochWarned} the way {@link #warnOnPreRecencyEpochSegments} is. A log
   * line can only be read once, at the moment it is emitted; this can be asked again at any time - including after
   * a {@code REBUILD INDEX}, to confirm the remedy actually worked (issue #6566). O(active segment count), the same
   * cost as {@link #segmentCount()} - cheap enough for {@link com.arcadedb.index.IndexInternal#getUpgradeWarning()}'s
   * "called on every listing" contract, which is what surfaces this to {@code schema:indexes} / Studio / the HTTP
   * admin API.
   */
  public int untrustedSegmentCount() {
    return segmentTrust().untrusted();
  }

  /** See {@link SegmentTrustSnapshot}. */
  public SegmentTrustSnapshot segmentTrust() {
    final PaginatedSegmentReader[] active = segments.get();
    int untrusted = 0;
    for (final PaginatedSegmentReader r : active)
      if (r.epochUntrusted())
        untrusted++;
    return new SegmentTrustSnapshot(active.length, untrusted);
  }

  /**
   * Ids of the active segments, sorted ascending.
   * <p>
   * <b>Not parallel to {@link #segmentEpochs()}.</b> This one sorts; that one preserves the array's
   * own precedence order. Since #6379 the two orders genuinely differ - a merged segment's epoch is
   * below its own id, so it can sit earlier in precedence than its id would suggest - so zipping
   * the two results pairs an id with some other segment's epoch.
   */
  public long[] segmentIds() {
    final PaginatedSegmentReader[] active = segments.get();
    final long[] out = new long[active.length];
    for (int i = 0; i < active.length; i++)
      out[i] = active[i].segmentId();
    Arrays.sort(out);
    return out;
  }

  /**
   * Recency epochs of the active segments, in the array's own (oldest-first) order rather than
   * sorted, so a caller can see the exact precedence {@link #openMergedCursor} will apply. Unlike
   * {@link #segmentIds}, these are the ordinals that decide which segment wins on an aligned RID
   * (issue #6379); a compacted segment reports the epoch of its newest input, not its own id.
   * <p>
   * The two results are <b>not</b> positionally related - see {@link #segmentIds}.
   */
  public long[] segmentEpochs() {
    final PaginatedSegmentReader[] active = segments.get();
    final long[] out = new long[active.length];
    for (int i = 0; i < active.length; i++)
      out[i] = active[i].recencyEpoch();
    return out;
  }

  void setMutationHookForTest(final Runnable hook) {
    mutationHookForTest = hook;
  }

  private void runMutationHookForTest() {
    final Runnable hook = mutationHookForTest;
    if (hook != null)
      hook.run();
  }

  /**
   * Test-only accessor for the engine's mutator lock. Used by the backpressure regression test
   * to exercise the soft-block path: the test takes the lock from a worker thread to simulate an
   * in-flight flush, then verifies that a put past the threshold blocks until release. Reflection
   * was the previous workaround; a typed package-private accessor keeps the field name from
   * leaking into test code that would otherwise silently break on a rename. The lock is fully
   * encapsulated for production: nothing on the public API exposes it.
   */
  ReentrantLock mutatorLockForTest() {
    return mutatorLock;
  }

  /**
   * Test-only view of the live segment snapshot, in {@link #RECENCY_ORDER}. Used by the
   * compaction-recency regression test to hand {@link #contiguousClosure} a deliberately gapped
   * input set - something no production selector produces, which is precisely why the widening
   * branch needs a test of its own.
   */
  PaginatedSegmentReader[] segmentsForTest() {
    return segments.get();
  }

  // --- lifecycle ------------------------------------------------------------

  @Override
  public void close() {
    if (closed)
      return;
    mutatorLock.lock();
    try {
      if (closed)
        return;
      // Final flush so writes since the last flush are durable. Routes through the same
      // {@code runWithCompactionReplication} hook the regular {@link #flush} uses, so a
      // close-time memtable on the leader gets replicated to followers via the standard
      // SCHEMA_ENTRY pipeline (HA replication smoke test would otherwise show the leader
      // permanently ahead of followers if a database was closed without an explicit prior
      // flush). On standalone the override is a no-op wrapper, so the inner transaction is
      // the durability point as before.
      // <p>
      // Wrapped in a top-level try/catch: by the time {@code close()} runs, the database may
      // already have torn down enough of the transaction pipeline that a fresh
      // {@code database.transaction(...)} would throw. We swallow that into a {@code SEVERE}
      // log instead of letting it abort the close - the data in the unflushed memtable is
      // already lost from the engine's perspective, and an exception here would leave other
      // components' close() unrun.
      // The postings a log holds must be in a memtable before anything resets that log
      boolean everyPostingSealed = true;
      try {
        ensurePostingLogReplayed();
      } catch (final RuntimeException e) {
        everyPostingSealed = false;
        LogManager.instance().log(this, Level.WARNING,
            "Close of sparse vector engine '%s': its posting logs could not be replayed and are kept for the next open: %s",
            null, indexName, e.getMessage());
      }
      final Memtable retained = sealedMemtable.getAndSet(null); // left by a flush that failed
      final Memtable live = memtable.getAndSet(new Memtable());
      for (final Memtable old : retained == null ? new Memtable[] { live } : new Memtable[] { retained, live }) {
        if (old.isEmpty())
          continue;
        everyPostingSealed &= sealAtClose(old);
      }
      // Every posting the logs hold is in a segment now: reset them, so the next open does not replay them again. Kept when
      // a seal failed, and then the next open replays them instead of losing them. The log the commits append to is not reset
      // (see resetPostingLogs): a clean close flushed the index first, which moved the commits to an empty log, and what an
      // engine closed without that flush leaves in it is replayed at the next open over the segment sealed here, harmlessly
      if (everyPostingSealed)
        resetPostingLogsInOwnSession(3 | logsToReset.get());
      // Component lifetime is owned by FileManager; nothing else to release here.
      segments.set(new PaginatedSegmentReader[0]);
      closed = true;
    } finally {
      mutatorLock.unlock();
    }
  }

  /**
   * Seals {@code old} into a segment at close.
   *
   * @return false when it could not be sealed: its postings are then left to the posting logs, if the engine has them
   */
  private boolean sealAtClose(final Memtable old) {
    try {
      final long segmentId = nextSegmentId.getAndIncrement();
      // close() does not need to publish a reader (the engine is being torn down) - we just
      // want the memtable to be sealed durably. {@link #buildSegmentComponent} registers the
      // component with the FileManager and drains the page cache; on a subsequent reopen,
      // {@link #loadExistingSegments} will pick the file up from disk. The return value
      // (the registered component) is intentionally unused here for that reason.
      return database.getWrappedDatabaseInstance().runWithCompactionReplication(() -> {
        buildSegmentComponent(segmentId, old);
        return Boolean.TRUE;
      });
    } catch (final InterruptedException e) {
      // Restore the interrupt flag for the close-time path too. We still swallow the throw
      // into a SEVERE because close() must keep going for the rest of the shutdown sequence;
      // the interrupt status is what lets the caller's later blocking calls notice.
      Thread.currentThread().interrupt();
      LogManager.instance().log(this, Level.SEVERE,
          "Close-time flush of sparse vector engine '%s' interrupted; %d memtable postings left to its posting logs: %s",
          null, indexName, old.totalPostings(), e);
    } catch (final IOException | RuntimeException e) {
      // Database may be mid-teardown; tolerate it but make it loud. A posting log, when the engine has one, still holds them
      LogManager.instance().log(this, Level.SEVERE,
          "Close-time flush of sparse vector engine '%s' failed; %d memtable postings left to its posting logs: %s",
          null, indexName, old.totalPostings(), e);
    }
    return false;
  }

  /**
   * Drop every sealed segment component owned by this engine and clear the in-memory state.
   * Called from {@link LSMSparseVectorIndex#drop()} so dropping the index also reclaims the
   * {@code .sparseseg} files; without this the FileManager would keep the components and the
   * files would leak on disk once the wrapping LSM-Tree shell is dropped.
   * <p>
   * Discards the memtable too: a drop is a permanent destruction, the postings have nowhere
   * useful to land. After this call the engine is closed.
   */
  public void dropAll() {
    if (closed)
      return;
    mutatorLock.lock();
    try {
      if (closed)
        return;
      // Throw away unsealed memtable state - a drop voids any pending writes.
      synchronized (memtableLock) {
        logMemtables[0] = null;
        logMemtables[1] = null;
        flushingMemtable = null;
        memtable.set(new Memtable());
        sealedMemtable.set(null);
      }
      // Drop every active segment via the FileManager so the on-disk file is reclaimed and the
      // schema's files list no longer references the component.
      for (final PaginatedSegmentReader r : segments.get()) {
        try {
          dropComponent(r.component());
        } catch (final RuntimeException ignored) {
          // best-effort: swallow per-segment drop failures so a single bad file doesn't strand
          // the rest of the cleanup; subsequent reopen will skip them via header validation.
        }
      }
      // Pick up any orphan components missed because they were registered but never made it into
      // {@code segments} (e.g. a partial flush that crashed before swap). Walk the FileManager
      // for sparseseg files matching this index's strict {@code <name>_seg<digits>} pattern
      // and drop those too. The strict pattern matters here: we don't want to delete files
      // belonging to a sibling index whose name happens to be a prefix of ours.
      for (final var componentFile : database.getFileManager().getFiles()) {
        if (!isOurSegmentFile(componentFile))
          continue;
        final var component = database.getSchema().getFileByIdIfExists(componentFile.getFileId());
        if (component instanceof SparseSegmentComponent ssc) {
          try {
            dropComponent(ssc);
          } catch (final RuntimeException ignored) {
            // best-effort: see comment above
          }
        }
      }
      // The posting logs too (issue #11239): a drop voids what they hold as it voids the memtable
      logStatePending = false;
      for (int i = 0; i < postingLogs.length; i++) {
        final SparsePostingLog log = postingLogs[i];
        if (log == null)
          continue;
        try {
          database.getFileManager().dropFile(log.getFileId());
        } catch (final IOException | RuntimeException ignored) {
          // best-effort: see comment above
        }
        postingLogs[i] = null;
      }
      postingLogFileIds = List.of();
      segments.set(new PaginatedSegmentReader[0]);
      closed = true;
    } finally {
      mutatorLock.unlock();
    }
  }

  // --- posting logs (issues #11239, #11257) ----------------------------------

  /** The file ids of the posting logs, empty while the engine has none. Part of the index's file set. */
  public List<Integer> getPostingLogFileIds() {
    return postingLogFileIds;
  }

  /**
   * Creates the two posting logs if this engine has none yet: at index creation, and on the first write to an index created
   * before them. The caller makes sure no replication is involved, or runs it in a frame that ships the new files.
   */
  public void createPostingLogs() {
    if (!postingLogFileIds.isEmpty() || closed)
      return;
    synchronized (postingLogMonitor) {
      if (!postingLogFileIds.isEmpty() || closed)
        return;
      try {
        for (int i = 0; i < postingLogs.length; i++) {
          if (postingLogs[i] != null)
            continue;
          final String name = postingLogName(i);
          final SparsePostingLog log = new SparsePostingLog(database, name, database.getDatabasePath() + File.separator + name,
              ComponentFile.MODE.READ_WRITE, params.pageSize());
          ((LocalSchema) database.getSchema().getEmbedded()).registerFile(log);
          postingLogs[i] = log;
        }
        // Never during an open (index creation, or a first write): nothing is left to recover into these files. What the
        // memtables hold already, written before the logs existed, stays where it is: the live one is the first log's
        synchronized (memtableLock) {
          for (final SparsePostingLog log : postingLogs) {
            log.readCommittedHeader();
            log.startDecoding(0L);
            log.attach(this);
          }
          activeLog = 0;
          logMemtables[0] = memtable.get();
          logMemtables[1] = null;
          flushingMemtable = sealedMemtable.get();
          flushingResetMask = 0;
          logStatePending = false;
        }
      } catch (final IOException e) {
        throw new IndexException("Cannot create the posting logs of sparse vector index '" + indexName + "'", e);
      }
      postingLogFileIds = List.of(postingLogs[0].getFileId(), postingLogs[1].getFileId());
    }
  }

  /** Whether commits log their postings: the engine has its logs, on a standalone database and on every node of a cluster. */
  boolean isPostingLogEnabled() {
    return !postingLogFileIds.isEmpty();
  }

  /**
   * Opens the appender of {@code tx} on the log the commits append to, or answers null when this commit does not log its
   * postings: logging off, a commit past its 1st phase or without the WAL, or one that does not hold both logs' locks (a late
   * joiner, an explicit lock taken before the logs existed). A commit without the WAL logs nothing on purpose: its pages reach
   * the disk only through the asynchronous flush, and a WAL-logged append on a page whose WAL-less version never got there would
   * open a version gap that stops the recovery of every later transaction.
   */
  SparsePostingLog.Appender openPostingLogAppender(final TransactionContext tx) {
    if (!isPostingLogEnabled() || tx.getStatus() != TransactionContext.STATUS.COMMIT_1ST_PHASE || !tx.isUseWAL())
      return null;
    final List<Integer> fileIds = postingLogFileIds;
    for (final int fileId : fileIds)
      if (!tx.isFileLockedByCommit(fileId))
        return null;
    ensurePostingLogReplayed();
    final int target = activeLog;
    final long newGeneration = nextLogGeneration.get();
    final SparsePostingLog.Appender appender = postingLogs[target].openAppender(tx, newGeneration);
    // Closed by a flush since this node last read it (on a replicated database, possibly by another node): the other log
    return appender != null ? appender : postingLogs[1 - target].openAppender(tx, newGeneration);
  }

  /**
   * Publishes the postings of a committed transaction. Runs before the commit releases its file locks, and with both posting-log
   * locks among them when it logged. A commit that logged publishes nothing itself: its postings are decoded from the log
   * (issue #11257), past what an earlier decode already took, which on a replicated database can already include them. Takes no
   * engine lock but {@link #memtableLock}: the backpressure a write owes is paid before the commit, see
   * {@link LSMSparseVectorIndex}.
   */
  void applyCommitted(final int[] dims, final RID[] rids, final float[] weights, final int size,
      final SparsePostingLog.Appender appender) {
    ensureOpen();
    ensurePostingLogReplayed();
    if (appender != null) {
      catchUpWithPostingLogs();
      return;
    }
    final Memtable target = memtable.get();
    long[] removed = null;
    for (int i = 0; i < size; i++)
      if (Float.isNaN(weights[i])) {
        target.remove(dims[i], rids[i]);
        if (removed == null)
          removed = SparseRemovalStamps.newSlotSet();
        SparseRemovalStamps.add(removed, rids[i]);
      } else
        target.put(dims[i], rids[i], weights[i]);
    if (removed != null)
      removalStamps.stamp(removed);
  }

  /**
   * Called for each posting a transaction queues, before its commit: gives an index created before the posting logs its pair
   * when nothing replicates the database, replays the logs if the open left them pending, and pays the backpressure the write
   * owes. None of it may wait at the publication, which runs under the commit's locks a flush needs.
   */
  void beforeTransactionalWrite() {
    if (postingLogFileIds.isEmpty() && !database.getWrappedDatabaseInstance().isReplicated())
      createPostingLogs();
    ensurePostingLogReplayed();
    applyBackpressureIfNeeded();
  }

  /**
   * Decodes into the memtables what the posting logs committed since the last decode (issue #11257): after a commit of this node
   * that appended, after a flush closed or reset a log, and on a replicated database after the apply of an entry that wrote to a
   * log, whichever node it came from ({@link SparsePostingLog#onPagesApplied()}). A failure is logged and the memtables are
   * rebuilt from the logs at the next use, since they may miss postings the logs hold.
   */
  void catchUpWithPostingLogs() {
    if (postingLogFileIds.isEmpty() || closed)
      return;
    synchronized (memtableLock) {
      // The first use replays everything, and a close or a drop leaves nothing to decode into
      if (logStatePending || closed)
        return;
      try {
        syncMemtablesWithLogs();
      } catch (final IOException | RuntimeException e) {
        logStatePending = true;
        LogManager.instance().log(this, Level.WARNING,
            "Sparse vector engine '%s': its posting logs could not be decoded, the memtables are rebuilt from them at the next use: %s",
            null, indexName, e.getMessage());
      }
    }
  }

  /**
   * Loads the state of the posting logs and decodes their committed postings into the memtables, once, at the first use after
   * the open, or after a decode failed. Not at the open itself: the schema, and with it this engine, is loaded BEFORE the WAL
   * recovery replays the pages a crash left only in the WAL, so the header and the tail of a log read then can be older than what
   * the commits wrote. A commit that logged meanwhile is decoded by this replay or by the decode that ends it, never by both: the
   * cursors tell.
   */
  private void ensurePostingLogReplayed() {
    if (!logStatePending)
      return;
    synchronized (memtableLock) {
      if (!logStatePending || closed)
        return;
      try {
        for (int i = 0; i < postingLogs.length; i++) {
          postingLogs[i].startDecoding(0L);
          logMemtables[i] = null;
          sealedGenerations[i] = 0L;
        }
        final long replayed = syncMemtablesWithLogs();
        logStatePending = false;
        if (replayed > 0)
          LogManager.instance().log(this, Level.INFO,
              "Sparse vector engine '%s': %d postings committed and not sealed yet replayed from its posting logs", null, indexName,
              replayed);
      } catch (final IOException e) {
        throw new IndexException("Cannot replay the posting logs of sparse vector index '" + indexName + "'", e);
      }
    }
  }

  /**
   * Brings the memtables in line with the committed state of the posting logs, under {@link #memtableLock}:
   * <ul>
   *   <li>a log whose generation is not the one decoded (reset, or restarted with a new one) drops the memtable of the old one:
   *   a log is reset only once a segment carries what it held;</li>
   *   <li>the log the commits append to is the active one, else the one that is not closed; its memtable is the live one, and
   *   the other log's, when it holds postings no segment of this node carries, the sealed one;</li>
   *   <li>each log decodes its entries past its cursor into its memtable.</li>
   * </ul>
   *
   * @return the entries decoded
   */
  private long syncMemtablesWithLogs() throws IOException {
    for (int i = 0; i < postingLogs.length; i++) {
      final SparsePostingLog log = postingLogs[i];
      log.readCommittedHeader();
      final long generation = log.isActive() ? log.getGeneration() : 0L;
      if (log.getDecodedGeneration() != generation) {
        if (log.getDecodedGeneration() != 0L) {
          // The generation decoded is gone. A log that starts its first one keeps its memtable: what that holds was not logged
          logMemtables[i] = null;
          sealedGenerations[i] = 0L;
        }
        log.startDecoding(generation);
      }
    }

    final SparsePostingLog first = postingLogs[0];
    final SparsePostingLog second = postingLogs[1];
    int live = activeLog;
    if (first.isAppendable() && second.isAppendable())
      // Two active logs: the newest one takes the commits
      live = second.getGeneration() > first.getGeneration() ? 1 : 0;
    else if (first.isAppendable() || second.isAppendable())
      live = first.isAppendable() ? 0 : 1;
    else if (first.isActive() != second.isActive())
      // One closed, the other empty: the commits go to the empty one
      live = first.isActive() ? 1 : 0;
    activeLog = live;

    long decoded = 0L;
    // The RIDs whose postings the decode takes out, stamped once the memtables that hold their tombstones are published
    final long[] removed = SparseRemovalStamps.newSlotSet();
    for (int i = 0; i < postingLogs.length; i++) {
      final SparsePostingLog log = postingLogs[i];
      Memtable target = logMemtables[i];
      if (target == null) {
        if (i != live && (log.getDecodedGeneration() == 0L || sealedGenerations[i] == log.getDecodedGeneration()))
          continue;
        target = new Memtable();
      }
      final long fromThisLog = log.decodeInto(target, removed);
      decoded += fromThisLog;
      if (logMemtables[i] == null && (i == live || fromThisLog > 0L)) {
        logMemtables[i] = target;
        sealedGenerations[i] = 0L;
      }
    }
    nextLogGeneration.accumulateAndGet(Math.max(first.getGeneration(), second.getGeneration()) + 1L, Math::max);
    publishMemtables();
    removalStamps.stamp(removed);
    return decoded;
  }

  /**
   * Hands the memtables to the readers: the live one is the active log's, the sealed one the memtable a flush seals or the other
   * log's. The sealed one first, so a posting is reachable from one of the two at every instant (issue #9209).
   */
  private void publishMemtables() {
    final Memtable live = logMemtables[activeLog];
    final Memtable older = flushingMemtable != null ? flushingMemtable : logMemtables[1 - activeLog];
    if (sealedMemtable.get() != older)
      sealedMemtable.set(older);
    if (live != null && memtable.get() != live)
      memtable.set(live);
  }

  /**
   * Finds the posting logs at open, by name. Both or none: a crash between the creation of the two leaves one, which is empty,
   * and {@link #createPostingLogs} adds the other. Their state is read at the first use, see {@link #ensurePostingLogReplayed()}.
   */
  private void discoverPostingLogs() {
    for (int i = 0; i < postingLogs.length; i++) {
      final ComponentFile file = database.getFileManager().getFileByComponentName(postingLogName(i));
      if (file != null && database.getSchema().getFileByIdIfExists(file.getFileId()) instanceof SparsePostingLog log)
        postingLogs[i] = log;
    }
    if (postingLogs[0] == null || postingLogs[1] == null)
      return;
    logStatePending = true;
    postingLogs[0].attach(this);
    postingLogs[1].attach(this);
    postingLogFileIds = List.of(postingLogs[0].getFileId(), postingLogs[1].getFileId());
  }

  private String postingLogName(final int log) {
    return indexName + "_plog" + log;
  }

  /** Bit mask of the posting logs holding postings (bit 0 and bit 1), for tests. Loads their state first, as any use does. */
  int activePostingLogsForTest() {
    ensurePostingLogReplayed();
    catchUpWithPostingLogs();
    return activePostingLogMask();
  }

  /** Whether a memtable a flush took out of its log's slot is still waiting for a segment, for tests. */
  boolean hasFlushingMemtableForTest() {
    synchronized (memtableLock) {
      return flushingMemtable != null;
    }
  }

  private int activePostingLogMask() {
    int mask = 0;
    for (int i = 0; i < postingLogs.length; i++)
      if (postingLogs[i] != null && postingLogs[i].isActive())
        mask |= 1 << i;
    return mask;
  }

  private List<Integer> lockPostingLogs(final Object requester) {
    return database.getTransactionManager().tryLockFiles(postingLogFileIds,
        database.getConfiguration().getValueAsLong(GlobalConfiguration.COMMIT_LOCK_TIMEOUT), requester);
  }

  /**
   * Closes the log the commits append to, in a transaction of its own, so the next commits append to the other one (issue
   * #11257). On a replicated database it is an entry of the Raft log, which every node applies at the same position.
   *
   * @return false when the close did not commit: a commit holding the logs, or a concurrent append that won the header; the
   * next flush tries again
   */
  private boolean closePostingLog(final int log) {
    return runOnPostingLogs(context -> postingLogs[log].closeToAppends(context), "close");
  }

  /**
   * Marks the logs of {@code mask} that hold postings empty, in one WAL-logged transaction, once the segments that now carry
   * their postings are on disk. A failure leaves them for the next flush, which is safe: a log replayed over a segment that
   * holds the same postings only re-applies them, in the order they were committed.
   * <p>
   * Never the log the commits append to: a commit can append to it at any time, behind the postings sealed, and its entries would
   * be marked empty with the rest. That log is closed and then reset by a later flush.
   */
  private void resetPostingLogs(final int mask) {
    if (postingLogFileIds.isEmpty() || logStatePending)
      return;
    final int resettable = mask & ~(1 << activeLog);
    final int toReset = resettable & activePostingLogMask();
    if (toReset == 0) {
      logsToReset.getAndUpdate(m -> m & ~resettable);
      return;
    }
    // The segment pages bypass the WAL: once the logs are reset they are the only copy of these postings
    if (!database.getFileManager().syncFiles()) {
      logsToReset.getAndUpdate(m -> m | toReset);
      LogManager.instance().log(this, Level.WARNING,
          "Sparse vector engine '%s': the posting logs are kept because the files could not be synced to disk", null, indexName);
      return;
    }
    final boolean reset = runOnPostingLogs(context -> {
      for (int i = 0; i < postingLogs.length; i++)
        if ((toReset & (1 << i)) != 0)
          postingLogs[i].reset(context);
    }, "reset");
    if (reset)
      logsToReset.getAndUpdate(m -> m & ~toReset);
    else
      logsToReset.getAndUpdate(m -> m | toReset);
  }

  private interface PostingLogChange {
    void apply(TransactionContext context) throws IOException;
  }

  /**
   * Runs {@code change} in a WAL-logged transaction of its own and decodes the logs after it. A failure is logged at WARNING and
   * leaves {@code change} undone.
   *
   * @return whether the transaction committed
   * <p>
   * The transaction takes both logs' commit locks itself, with the identity it commits with, read from it once it began: its
   * commit then re-enters them instead of waiting on them, whichever context {@code begin()} handed out (the thread's inactive
   * one, or a fresh one pushed while the thread is still inside a commit's callbacks), and no commit of this node appends between
   * the decision and the change.
   */
  private boolean runOnPostingLogs(final PostingLogChange change, final String what) {
    final DatabaseInternal db = database.getWrappedDatabaseInstance();
    final OwnTransaction tx = OwnTransaction.begin(db);
    Object requester = null;
    List<Integer> locked = null;
    boolean committed = false;
    try {
      final TransactionContext context = db.getTransaction();
      requester = context.getRequester();
      locked = lockPostingLogs(requester);
      change.apply(context);
      tx.commit();
      committed = true;
    } catch (final IOException | RuntimeException e) {
      tx.rollbackIfMine();
      // A commit holding the logs, or an append of another node that won the header: expected, and retried like a failure
      LogManager.instance().log(this, e instanceof NeedRetryException ? Level.FINE : Level.WARNING,
          "Sparse vector engine '%s': the %s of its posting logs failed and is retried by the next flush: %s", null, indexName,
          what, e.getMessage());
    } finally {
      if (locked != null)
        database.getTransactionManager().unlockFilesInOrder(locked, requester);
    }
    catchUpWithPostingLogs();
    return committed;
  }

  /**
   * Resets the logs {@code mask} names in a session of their own, for a flush with nothing to seal and for the close. Under
   * {@link #mutatorLock}.
   */
  private void resetPostingLogsInOwnSession(final int mask) {
    if (mask == 0 || postingLogFileIds.isEmpty() || logStatePending)
      return;
    try {
      database.getWrappedDatabaseInstance().runWithCompactionReplication(() -> {
        resetPostingLogs(mask);
        return Boolean.TRUE;
      });
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
    } catch (final IOException | RuntimeException e) {
      LogManager.instance().log(this, Level.WARNING,
          "Sparse vector engine '%s': the reset of its posting logs failed, they are replayed at the next open: %s", null,
          indexName, e.getMessage());
    }
  }

  // --- internals ------------------------------------------------------------

  private void ensureOpen() {
    if (closed)
      throw new IllegalStateException("engine is closed");
  }

  /** Component name pattern: {@code <indexName>_seg<segmentId>}. */
  private String segmentComponentName(final long segmentId) {
    return indexName + "_seg" + segmentId;
  }

  /**
   * Allocate a fresh {@link SparseSegmentComponent} for the given segment id, register it with
   * the schema's file manager, and return it. Caller is responsible for the surrounding
   * transaction (the component's pages must be allocated inside one).
   */
  private SparseSegmentComponent createComponent(final long segmentId) {
    final String name = segmentComponentName(segmentId);
    final String filePath = database.getDatabasePath() + File.separator + name;
    try {
      final SparseSegmentComponent c = new SparseSegmentComponent(database, name, filePath, ComponentFile.MODE.READ_WRITE,
          params.pageSize());
      ((LocalSchema) database.getSchema().getEmbedded()).registerFile(c);
      return c;
    } catch (final IOException e) {
      throw new IndexException("Failed to allocate sparse segment component '" + name + "'", e);
    }
  }

  private void dropComponent(final SparseSegmentComponent component) {
    // Null-safe: callers in error-cleanup paths (flush() / compactInputs()) capture the freshly
    // created component into a one-element {@code componentRef[0]} array and then drop in
    // catch/finally blocks. If {@link #createComponent} itself threw before the assignment ran,
    // {@code componentRef[0]} stays {@code null} - skipping silently here is what the cleanup
    // path expects, and it lets the cleanup site avoid a defensive null check at every site.
    if (component == null)
      return;
    try {
      database.getFileManager().dropFile(component.getFileId());
    } catch (final IOException e) {
      throw new IndexException("Failed to drop sparse segment component '" + component.getName() + "'", e);
    }
  }

  /**
   * Builds a sealed segment from {@code old} and persists it as a new {@link SparseSegmentComponent}.
   * Shared by {@link #flush} and {@link #close}: both run the same recipe (allocate the component,
   * write all dims through {@link SparseSegmentBuilder}, drain the page cache so the synthetic
   * WAL HA serializes after this step sees on-disk pages instead of zeros from the async write
   * cache, drop the component on builder failure to avoid orphan files). Caller is responsible
   * for executing this inside {@code runWithCompactionReplication} and for any post-build
   * publication step ({@code appendSegment} on flush, no-op on close).
   * <p>
   * Returns the registered component so the caller can open a {@link PaginatedSegmentReader}
   * over it under the same recording session.
   */
  /**
   * RAM budget (in bytes) for segment pages buffered before a batched disk flush during a
   * build/compaction. Reuses {@code INDEX_COMPACTION_RAM_MB} - the same knob the LSM compactor
   * uses - so both compactors share one operator-facing tuning point, and caps it at 30% of max
   * heap (also matching the LSM compactor) so an over-large configured value cannot itself OOM.
   */
  private long segmentBuildChunkBytes() {
    final long configured = database.getConfiguration().getValueAsLong(GlobalConfiguration.INDEX_COMPACTION_RAM_MB) * 1024L * 1024L;
    final long maxUsable = Runtime.getRuntime().maxMemory() * 30 / 100;
    return Math.max(params.pageSize(), Math.min(configured, maxUsable));
  }

  private SparseSegmentComponent buildSegmentComponent(final long segmentId, final Memtable old) {
    final SparseSegmentComponent component = createComponent(segmentId);
    try {
      // No enclosing database.transaction(): the builder streams pages straight to disk in
      // RAM-bounded chunks (issue #5189), so a segment larger than the WALFile 2 GB per-transaction
      // ceiling - or larger than heap - builds fine. HA still replicates it via
      // serializeFilePagesAsWal reading the finished on-disk file.
      try (final SparseSegmentBuilder b = new SparseSegmentBuilder(component, params, segmentBuildChunkBytes())) {
        b.setSegmentId(segmentId);
        for (final int dim : old.sortedDims()) {
          final Iterator<MemtablePosting> it = old.iterateDim(dim);
          if (!it.hasNext())
            continue;
          b.startDim(dim);
          while (it.hasNext()) {
            final MemtablePosting p = it.next();
            if (p.tombstone())
              b.appendTombstone(p.rid());
            else
              b.appendPosting(p.rid(), p.weight());
          }
          b.endDim();
        }
        b.finish();
      }
    } catch (final RuntimeException buildFailure) {
      // The build aborted (e.g. dim_index page overflow when a single segment has more unique
      // dims than fit in one page). createComponent already registered the segment file with the
      // FileManager, so leaving it would expose an empty file to the next
      // refreshSegmentsFromFileManager scan and crash queries. Drop it before propagating.
      try {
        dropComponent(component);
      } catch (final RuntimeException dropFailure) {
        buildFailure.addSuppressed(dropFailure);
      }
      throw buildFailure;
    }
    // Drain the page cache so the synthetic WAL HA's runWithCompactionReplication ships in this
    // recording session sees on-disk pages instead of zeros from the async writer. If the bounded wait
    // gives up (#4928), shipping would send zeros to followers: abort, compaction retries later.
    if (!database.getPageManager().waitAllPagesOfDatabaseAreFlushed(database)) {
      // The component is registered and no caller has it yet: left, the pages that finish later would make a refresh admit it
      final IndexException aborted = new IndexException(
          "Sparse-vector compaction aborted: pages are still pending flush after the no-progress timeout");
      try {
        dropComponent(component);
      } catch (final RuntimeException dropFailure) {
        aborted.addSuppressed(dropFailure);
      }
      throw aborted;
    }
    return component;
  }

  /**
   * Lightweight resync of the in-memory segments snapshot against the FileManager. On a Raft
   * leader the engine's {@code segments} array is populated by {@link #appendSegment} after each
   * flush; on a follower, {@code SparseSegmentComponent} files arrive via {@code SCHEMA_ENTRY}
   * replication and are registered in the FileManager + {@link com.arcadedb.schema.LocalSchema}'s
   * {@code files} list, but no code path updates this engine's snapshot. Calling this at the
   * start of each query keeps follower visibility correct without requiring a separate
   * notification path.
   * <p>
   * <b>Concurrency.</b> The whole reconcile-and-publish runs under {@link #mutatorLock} (the
   * same lock {@link #flush} and {@link #compactInputs} take to swap segment arrays). Without
   * the lock, a TOCTOU window opened between the initial {@code segments.get()} snapshot and
   * the final {@code segments.set(...)}: a concurrent flush or compaction that committed in
   * that window would be silently overwritten by this method's stale view, dropping the
   * just-published segment from the in-memory array until the next refresh re-discovered it
   * from disk. Holding the lock serializes refreshes against mutating operations and is cheap
   * in practice - the steady-state common case has no new files to open and the lock is held
   * for microseconds. The expensive {@link PaginatedSegmentReader} construction (page-0 read
   * for newly-discovered components) only happens when a follower actually receives a new
   * segment via replication, which is rare relative to query rate.
   */
  private void refreshSegmentsFromFileManager() {
    // Fastest path: the FileManager has a global modification counter that bumps on every
    // registerFile / dropFile. If it has not advanced since our last successful refresh, no file
    // - of any kind, for any index - has been added or removed, so our sparse-segment subset is
    // necessarily current and we can skip the per-file walk entirely. This is the common case on
    // a steady-state querying database; it turns refresh into one volatile read.
    final long observedMods = database.getFileManager().getModificationCount();
    if (observedMods == lastObservedFileManagerMods.get())
      return;
    // Slower fallback: compute a content fingerprint of the FileManager's view of THIS index's
    // sparse-segment files (count + sum of file IDs). The walk is O(total files) but does only
    // cheap operations (string compare on file extension and component-name prefix, int add) -
    // no schema lookups, no reader allocations. When the fingerprint matches the last successful
    // refresh, our snapshot is current and we can return without taking the lock. The fingerprint
    // catches the HA-compaction case where a SCHEMA_ENTRY adds a merged segment and retires its
    // inputs in one step (file count unchanged, but the sum of file IDs changes) - the previous
    // count-only fast path would have stalled visibility of the new segment until the next
    // change-of-count event.
    final long observedFingerprint = computeFileFingerprint();
    if (observedFingerprint == lastObservedFileFingerprint.get()) {
      // FileManager moved but its files do not concern us - cache the mod count so we do not
      // re-walk for unrelated FileManager activity until the next mutation.
      lastObservedFileManagerMods.set(observedMods);
      return;
    }

    // A flush or compaction of this engine registers its output file at the start and publishes it, with the segment
    // array, under the lock when it is done (issue #9210). That file is not news to this query: the published array is
    // a consistent snapshot until then, and the mutation reconciles itself. Waiting for it would hold every query for
    // the length of a compaction. Nothing is recorded as observed, so the first query after it runs the reconcile.
    // The count includes mutations still queued on the lock, so a change that is NOT the mutation's own (a segment
    // replicated to a follower) can wait one query behind a queued local mutation: staleness of one query, never a loss.
    if (!mutatorLock.tryLock()) {
      if (localMutations.get() > 0)
        return;
      mutatorLock.lock();
    }
    try {
      // Re-check under lock to skip the reconcile when a concurrent refresh on another thread
      // computed the SAME fingerprint and finished writing it back before we acquired the lock.
      // This catches the common "two queries race to refresh after the same flush" pattern.
      // <p>
      // It does <i>not</i> catch the case where a concurrent flush() committed a NEW fingerprint
      // while we were waiting for the lock - {@code observedFingerprint} would be the old (stale)
      // value, not the new high-water mark, so this comparison is false and we fall through to a
      // (technically redundant) reconcile. The {@code knownIds} guard in the reconcile loop makes
      // that wasted-work path safe (no duplicate readers), so the worst case is a re-walk, not a
      // correctness bug.
      if (observedFingerprint == lastObservedFileFingerprint.get())
        return;

      final PaginatedSegmentReader[] current = segments.get();
      final LongHashSet knownIds = new LongHashSet(Math.max(8, current.length * 2));
      for (final PaginatedSegmentReader r : current)
        knownIds.add(r.segmentId());

      boolean changed = false;
      final List<PaginatedSegmentReader> updated = new ArrayList<>(current.length);
      for (final PaginatedSegmentReader r : current)
        updated.add(r);

      for (final var componentFile : database.getFileManager().getFiles()) {
        if (!isOurSegmentFile(componentFile))
          continue;
        // Written by the rebuild this thread is running, and published by its swap, not before
        if (!stagedRebuildSegments.isEmpty() && stagedRebuildSegments.contains(parseSegmentId(componentFile.getComponentName())))
          continue;
        final var component = database.getSchema().getFileByIdIfExists(componentFile.getFileId());
        if (!(component instanceof SparseSegmentComponent ssc))
          continue;
        // On followers the sparseseg file briefly exists between createNewFiles and the WAL apply
        // that fills its pages, so a freshly-arrived component can fail header validation for a
        // moment. Skip it; the next query will pick it up once pages are written. Log at FINE so
        // an operator troubleshooting "follower is missing data" can see the skip when they raise
        // log levels - the steady-state path silently produces no log lines.
        final PaginatedSegmentReader reader;
        try {
          reader = new PaginatedSegmentReader(ssc);
        } catch (final IOException e) {
          LogManager.instance().log(this, Level.FINE,
              "Skipping unreadable sparse segment '%s' (file id %d) during refresh; will retry on the next query: %s",
              ssc.getName(), componentFile.getFileId(), e.getMessage());
          continue;
        }
        if (knownIds.contains(reader.segmentId()))
          continue;
        updated.add(reader);
        changed = true;
      }

      // Drop any segments that the FileManager no longer knows about (a follower may apply a
      // SCHEMA_ENTRY that retires segments via removeFiles).
      for (int i = updated.size() - 1; i >= 0; i--) {
        if (!fileManagerHasComponent(updated.get(i).component())) {
          updated.remove(i);
          changed = true;
        }
      }

      if (changed) {
        // Precedence order, which is the epoch order - NOT the id order (issue #6379). A follower
        // rebuilding its snapshot purely from the shipped files has to arrive at the same "newest
        // wins" order the leader published, and a compacted segment's id deliberately sits above
        // the epoch it carries.
        updated.sort(RECENCY_ORDER);
        segments.set(updated.toArray(new PaginatedSegmentReader[0]));
        warnOnPreRecencyEpochSegments(updated);
        // Priming the allocator is a separate question from ordering: it must clear every id
        // already spent on a file name, so it takes the maximum id rather than the last element.
        long highest = 0L;
        for (final PaginatedSegmentReader r : updated)
          if (r.segmentId() > highest)
            highest = r.segmentId();
        if (nextSegmentId.get() <= highest)
          nextSegmentId.set(highest + 1L);
      }
      // Re-compute the fingerprint under the lock and commit it as the new high-water mark; if a
      // concurrent flush() racing this refresh added a file mid-reconcile we capture that here.
      // The mod-count high-water mark is captured AFTER the fingerprint so a concurrent
      // registerFile that bumps the counter but lands a file matching our prefix is still picked
      // up by the next refresh (the fingerprint will differ).
      lastObservedFileFingerprint.set(computeFileFingerprint());
      lastObservedFileManagerMods.set(database.getFileManager().getModificationCount());
    } finally {
      mutatorLock.unlock();
    }
  }

  private boolean fileManagerHasComponent(final SparseSegmentComponent ssc) {
    try {
      return database.getFileManager().existsFile(ssc.getFileId());
    } catch (final RuntimeException ignored) {
      return false;
    }
  }

  /**
   * Walk the FileManager and accumulate a 64-bit content fingerprint over THIS index's segment
   * files. Each file id is run through a splitmix64 mixer and the mixed values are summed, then
   * the count is mixed in. This is order-invariant (multiset semantics on the file id set), is
   * not subject to XOR cancellation under balanced add/remove (which is why we replaced an
   * earlier XOR-of-ids), and does not silently overflow the way a plain {@code sum} could in a
   * pathological scenario where the running sum brushes {@code Long.MAX_VALUE}. Cheap per-file
   * operations only: extension compare and component-name prefix-and-digits match, no schema
   * lookups, no reader opens.
   */
  private long computeFileFingerprint() {
    // getFiles() returns a thread-safe snapshot of the FileManager's file list (since #4371),
    // so iteration here is safe even though this method is called without holding mutatorLock.
    // Files registered after the snapshot is taken are invisible to this pass; the next bump of
    // FileManager#getModificationCount will trigger a re-walk that picks them up.
    final var files = database.getFileManager().getFiles();
    final int size = files.size();
    long count = 0L;
    long mixedSum = 0L;
    for (int i = 0; i < size; i++) {
      final var componentFile = files.get(i);
      if (!isOurSegmentFile(componentFile))
        continue;
      count++;
      mixedSum += splitmix64(componentFile.getFileId());
    }
    return splitmix64(count) ^ mixedSum;
  }

  /** splitmix64 finalizer; see Steele/Lea/Flood (2014). Used as a 64-bit avalanche mixer. */
  private static long splitmix64(long x) {
    x = (x ^ (x >>> 30)) * 0xbf58476d1ce4e5b9L;
    x = (x ^ (x >>> 27)) * 0x94d049bb133111ebL;
    return x ^ (x >>> 31);
  }

  /**
   * True iff {@code componentFile} is one of THIS index's segment files. Anchors the match on the
   * canonical name pattern {@code <indexName>_seg<digits>} so an unrelated index whose name is a
   * prefix of ours (e.g. {@code "myIndex"} vs {@code "myIndexV2"}) cannot accidentally land in
   * our segment set: simply checking {@code startsWith(indexName + "_seg")} would let
   * {@code myIndexV2_seg42} match a {@code myIndex} engine because the suffix is non-empty.
   */
  private boolean isOurSegmentFile(final ComponentFile componentFile) {
    if (componentFile == null)
      return false;
    if (!SparseSegmentComponent.FILE_EXT.equals(componentFile.getFileExtension()))
      return false;
    final String name = componentFile.getComponentName();
    if (name == null)
      return false;
    final String prefix = indexName + "_seg";
    if (!name.startsWith(prefix))
      return false;
    if (name.length() == prefix.length())
      return false;
    for (int i = prefix.length(); i < name.length(); i++) {
      final char c = name.charAt(i);
      if (c < '0' || c > '9')
        return false;
    }
    return true;
  }

  /**
   * Discover existing components belonging to this index by name pattern, sort them into
   * {@link #RECENCY_ORDER}, and prime {@link #nextSegmentId} above the highest known id.
   */
  private void loadExistingSegments() {
    final List<PaginatedSegmentReader> readers = new ArrayList<>();
    // Highest id seen across BOTH readable segments and unreadable orphan files, used to prime
    // nextSegmentId so a fresh build never reuses an id whose file still exists on disk.
    long highestSegmentFileId = 0L;

    // Walk every registered file by id; sparse segment components whose name strictly matches
    // {@code <indexName>_seg<digits>} belong to this engine.
    for (final var componentFile : database.getFileManager().getFiles()) {
      if (!isOurSegmentFile(componentFile))
        continue;
      final long parsedId = parseSegmentId(componentFile.getComponentName());
      if (parsedId > highestSegmentFileId)
        highestSegmentFileId = parsedId;
      final var component = database.getSchema().getFileByIdIfExists(componentFile.getFileId());
      if (component instanceof SparseSegmentComponent ssc) {
        try {
          readers.add(new PaginatedSegmentReader(ssc));
        } catch (final IOException e) {
          // A partial/unreadable segment file is a never-published orphan from a hard crash
          // mid-build: the build streams pages to disk outside any transaction (issue #5189), so a
          // JVM kill can leave a file whose page-0 header was never back-patched. It was never part
          // of a queried segment set, so skipping it loses no committed data - and its id is kept
          // out of the reusable range (above) so a fresh build cannot collide with its file name.
          LogManager.instance().log(this, Level.WARNING,
              "Skipping unreadable sparse segment '%s' (likely a crash-interrupted build); it will be ignored: %s",
              null, ssc.getName(), e.getMessage());
        }
      }
    }
    // Precedence order (epoch), not id order - see RECENCY_ORDER.
    readers.sort(RECENCY_ORDER);
    warnOnPreRecencyEpochSegments(readers);
    if (!readers.isEmpty())
      segments.set(readers.toArray(new PaginatedSegmentReader[0]));
    long highestReadable = 0L;
    for (final PaginatedSegmentReader r : readers)
      if (r.segmentId() > highestReadable)
        highestReadable = r.segmentId();
    final long floor = Math.max(highestReadable, highestSegmentFileId);
    if (floor > 0L)
      nextSegmentId.set(floor + 1L);
  }

  /**
   * Count the segments whose precedence predates the recency-epoch fix, and say so once at open
   * time.
   * <p>
   * Reads the persisted, inherited {@link PaginatedSegmentReader#epochUntrusted()} rather than
   * re-deriving the condition from each segment's shape. An earlier version tested
   * {@code parents > 0 && epoch == id}, which identifies a legacy merge exactly - but only until
   * one is absorbed by an ordinary compaction, which gives the result a fresh id and so a shape
   * that no longer matches, while the suspect ordering rides along inside it unchanged. Since
   * {@link #flush} cascades {@link #compactSizeTiered} on every call, that could happen within the
   * first few writes after an upgrade, silencing the warning before anyone had a chance to act on
   * it. Marking the doubt and propagating it through merges is what makes the diagnosis survive the
   * index continuing to be used.
   * <p>
   * Worth a {@code WARNING} because nothing else surfaces it: such an index answers queries without
   * complaint while a deleted document is visible again, and no amount of reading the data tells an
   * operator that a rebuild is what fixes it.
   * <p>
   * Raised from the follower-side {@link #refreshSegmentsFromFileManager} as well as from
   * {@link #loadExistingSegments}, because a follower that receives an untrusted segment by
   * replication - rather than finding one on disk at open - is serving the same suspect ordering
   * and would otherwise say nothing, leaving only the leader's log to go on. That path runs on
   * every query, so {@link #untrustedEpochWarned} latches the line to once per engine instance
   * instead of once per refresh.
   * <p>
   * Deliberately says nothing about WHAT to run: {@link #indexName} here is the physical per-bucket
   * sub-index name (as passed from {@code LSMSparseVectorIndex.openEngine()}), not the logical
   * index {@code REBUILD INDEX} takes - the same distinction issue #6566's PR #6720 review fixed on
   * {@link com.arcadedb.index.sparsevector.LSMSparseVectorIndex#getUpgradeWarning()}. This class has
   * no access to the logical {@code TypeIndex} name to get that right, so it leaves the remedy to
   * the surface that does: {@code getUpgradeWarning()} folds in {@link #untrustedSegmentCount()} for
   * exactly this condition, and {@code LocalSchema.reportUpgradeWarning()} logs it - separately from
   * this line - with the correct logical name and command (PR #6720 review, second round: an earlier
   * version of this fix left this WARNING's own remedy clause wrong, so a reopen logged two lines for
   * the same condition, one with a target that does not work).
   */
  private void warnOnPreRecencyEpochSegments(final List<PaginatedSegmentReader> readers) {
    int stale = 0;
    for (final PaginatedSegmentReader r : readers)
      if (r.epochUntrusted())
        stale++;
    if (stale == 0)
      return;
    if (!untrustedEpochWarned.compareAndSet(false, true))
      return;
    LogManager.instance().log(this, Level.WARNING,
        "Sparse-vector index '%s' holds %d segment(s) whose precedence predates the recency-epoch fix (issue #6379); a "
            + "document deleted before those segments were merged may still be returned by queries.",
        null, indexName, stale);
  }

  /**
   * Parse the numeric segment id out of a {@code <indexName>_seg<digits>} component name.
   * {@link #isOurSegmentFile} has already validated the pattern, so the suffix is all digits;
   * returns {@code -1} defensively if it somehow isn't (never expected from a real segment file).
   */
  private long parseSegmentId(final String componentName) {
    if (componentName == null)
      return -1L;
    final int suffixStart = indexName.length() + "_seg".length();
    if (suffixStart >= componentName.length())
      return -1L;
    try {
      return Long.parseLong(componentName.substring(suffixStart));
    } catch (final NumberFormatException e) {
      return -1L;
    }
  }

  // Both writers below run under {@link #mutatorLock}; the only concurrent reader is {@link #topK}
  // which takes a lock-free snapshot via {@code segments.get()}. A plain {@code segments.set(...)}
  // is therefore enough - the AtomicReference still provides the safe-publication barrier we need
  // for readers without the misleading-CAS-loop suggestion of contention between writers.
  // Both leave the array in RECENCY_ORDER, which is what openMergedCursor reads as "oldest first,
  // newest last".

  /**
   * Publish a freshly flushed segment. Appending is the ordered insert for this caller and only
   * this caller: a flush takes its epoch from the same monotonic allocator that names it, and that
   * allocator has already issued every epoch any active segment could be carrying (a merge only
   * ever re-uses one of its inputs' epochs), so the new segment is by construction the newest.
   * {@link #replaceSegments} has no such guarantee and sorts instead.
   */
  private void appendSegment(final PaginatedSegmentReader newSeg) {
    final PaginatedSegmentReader[] curr = segments.get();
    final PaginatedSegmentReader[] next = Arrays.copyOf(curr, curr.length + 1);
    next[curr.length] = newSeg;
    segments.set(next);
  }

  /**
   * Retire {@code toRemove} and, if the merge produced one, publish {@code maybeNew} in their
   * place. The merged segment carries the epoch of its newest input, so it belongs where that
   * input sat, <b>not</b> at the end of the array where its brand-new segment id would have put it
   * (issue #6379) - hence the sort rather than an append.
   */
  private void replaceSegments(final PaginatedSegmentReader[] toRemove, final PaginatedSegmentReader maybeNew) {
    replaceSegmentsWith(toRemove, maybeNew == null ? List.of() : List.of(maybeNew));
  }

  /** {@link #replaceSegments} for the several segments a rebuild publishes at once. */
  private void replaceSegmentsWith(final PaginatedSegmentReader[] toRemove, final List<PaginatedSegmentReader> added) {
    final LongHashSet removeIds = new LongHashSet(Math.max(8, toRemove.length * 2));
    for (final PaginatedSegmentReader r : toRemove)
      removeIds.add(r.segmentId());

    final PaginatedSegmentReader[] curr = segments.get();
    final List<PaginatedSegmentReader> next = new ArrayList<>(curr.length + added.size());
    for (final PaginatedSegmentReader r : curr) {
      if (!removeIds.contains(r.segmentId()))
        next.add(r);
    }
    next.addAll(added);
    next.sort(RECENCY_ORDER);
    segments.set(next.toArray(new PaginatedSegmentReader[0]));

    // Drop the underlying component files (and FileManager refs) for retired segments.
    for (final PaginatedSegmentReader r : toRemove)
      dropComponent(r.component());
  }

  /**
   * The memtables a reader sees: the live one and, while a flush is publishing, the one being flushed (issue #9209).
   */
  private record MemSnapshot(Memtable active, Memtable sealed) {
  }

  /**
   * Captures the memtables for a read. MUST run before the reader captures {@link #segments}: {@link #flush} publishes
   * the segment before it clears the sealed memtable, so a reader that sees the sealed memtable gone sees the segment.
   */
  private MemSnapshot captureMemtables() {
    ensurePostingLogReplayed();
    while (true) {
      final Memtable active = memtable.get();
      final Memtable sealed = sealedMemtable.get();
      // Two flushes between the two reads would pair a stale live memtable with the NEWER sealed one, and the stale
      // one would be read as the newest source. The live memtable still being the same one proves no swap came between.
      if (memtable.get() == active) {
        // Refreshed again after the capture: a follower drops the memtable of a log once the reset of that log is applied, and
        // the segment carrying its postings is registered before it (issue #11257). Free when no file changed
        refreshSegmentsFromFileManager();
        return new MemSnapshot(active, sealed == active ? null : sealed);
      }
    }
  }

  /**
   * Build a merged {@link DimCursor} from the memtable and segment snapshot for one dim.
   * <p>
   * Sources are added unstarted; {@link DimCursor#start} is responsible for starting every
   * source and marking exhausted ones as not-live. This keeps the lifecycle contract uniform
   * across source types - a previous version eagerly started the memtable cursor here so it
   * could check {@code isExhausted} before adding to the list, while segment cursors were left
   * for DimCursor to start, which had the same observable behaviour but was easy to misread as
   * a hidden ordering requirement.
   */
  private DimCursor openMergedCursor(final int dim, final MemSnapshot mt, final PaginatedSegmentReader[] segSnapshot)
      throws IOException {
    final List<SourceCursor> sources = new ArrayList<>(segSnapshot.length + 2);
    for (final PaginatedSegmentReader r : segSnapshot) {
      final PaginatedSegmentDimCursor c = r.openCursor(dim);
      if (c != null)
        sources.add(c);
    }
    // Skip the memtable source entirely when the memtable has no entry (live or tombstone)
    // for this dim. {@link MemtableSourceCursor#start} would handle the empty case by marking
    // itself exhausted, so correctness is fine either way - but a non-contributing source still
    // costs one slot in {@link DimCursor#materializeMin}'s per-advance scan, and dims that are
    // not in the memtable are the common case (queries typically touch ~10 dims while the
    // memtable holds postings for thousands).
    // The memtable being flushed (issue #9209) sits between the segments and the live memtable: it is newer than every
    // published segment and older than whatever has landed since the swap.
    if (mt != null && mt.sealed() != null && mt.sealed().containsDim(dim))
      sources.add(new MemtableSourceCursor(mt.sealed(), dim));
    if (mt != null && mt.active().containsDim(dim))
      sources.add(new MemtableSourceCursor(mt.active(), dim));
    if (sources.isEmpty())
      return null;
    return new DimCursor(dim, sources);
  }

  /**
   * N-way merge across {@code inputs} (oldest-first), emitting per-dim postings into {@code b}.
   * Returns {@code true} if at least one posting was emitted.
   */
  private boolean mergeIntoBuilder(final SparseSegmentBuilder b, final PaginatedSegmentReader[] inputs,
      final boolean dropAllTombstones) throws IOException {
    final IntHashSet allDimsSet = new IntHashSet();
    for (final PaginatedSegmentReader r : inputs)
      for (final int d : r.dims())
        allDimsSet.add(d);
    final int[] allDims = allDimsSet.toArray();
    Arrays.sort(allDims);

    boolean wroteAnything = false;
    for (final int dim : allDims) {
      final List<DimSource> sources = new ArrayList<>(inputs.length);
      try {
        for (int i = 0; i < inputs.length; i++) {
          final PaginatedSegmentDimCursor c = inputs[i].openCursor(dim);
          if (c == null)
            continue;
          c.start();
          if (c.isExhausted()) {
            c.close();
            continue;
          }
          sources.add(new DimSource(c, i));
        }
        if (sources.isEmpty())
          continue;

        boolean dimOpened = false;
        // O(n * k) merge: each step scans the live source list twice (min-RID then newest-aligned).
        // For STCS-bounded {@code tierFanout} (default 4) the constant is negligible. A
        // {@code compactAll()} on a heavily fragmented index, or any future raise of
        // {@code tierFanout} past ~16, would be better served by a min-heap keyed by current RID
        // (O(log n) per step) - tracked as a future optimization, not done here because the STCS
        // ceiling caps the practical input width and the linear loop is cache-friendly enough at
        // those sizes that the heap's pointer-chasing tends to lose on small {@code n}.
        while (!sources.isEmpty()) {
          // Find the smallest currentRid across live sources.
          RID minRid = sources.get(0).cursor.currentRid();
          for (int i = 1; i < sources.size(); i++) {
            final RID r = sources.get(i).cursor.currentRid();
            if (SparseSegmentBuilder.compareRid(r, minRid) < 0)
              minRid = r;
          }

          // Pick the newest source aligned at minRid (newest = highest priority index).
          DimSource newest = null;
          for (final DimSource s : sources) {
            if (minRid.equals(s.cursor.currentRid())) {
              if (newest == null || s.priority > newest.priority)
                newest = s;
            }
          }

          final boolean tombstone = newest.cursor.isTombstone();
          if (tombstone && dropAllTombstones) {
            // skip
          } else {
            if (!dimOpened) {
              b.startDim(dim);
              dimOpened = true;
            }
            if (tombstone)
              b.appendTombstone(minRid);
            else
              b.appendPosting(minRid, newest.cursor.currentWeight());
          }

          // Advance every cursor aligned at minRid; drop those that exhaust. {@code it.remove()}
          // pulls the closed cursor out of {@code sources}, which is what makes the {@code finally}
          // block double-close-safe: only cursors still in the list reach it. (Even without
          // {@code it.remove()}, {@link PaginatedSegmentDimCursor#close} is idempotent - it only
          // sets {@code exhausted = true} and {@code currentRid = null} - so a redundant call is
          // harmless. The list mutation is for correctness during the next outer-loop iteration,
          // not for close safety.)
          for (final Iterator<DimSource> it = sources.iterator(); it.hasNext(); ) {
            final DimSource s = it.next();
            if (minRid.equals(s.cursor.currentRid())) {
              if (!s.cursor.advance()) {
                s.cursor.close();
                it.remove();
              }
            }
          }
        }

        if (dimOpened) {
          b.endDim();
          wroteAnything = true;
        }
      } finally {
        for (final DimSource s : sources)
          s.cursor.close();
      }
    }
    return wroteAnything;
  }

  private static final class DimSource {
    final PaginatedSegmentDimCursor cursor;
    final int                       priority; // higher = newer

    DimSource(final PaginatedSegmentDimCursor cursor, final int priority) {
      this.cursor = cursor;
      this.priority = priority;
    }
  }
}
