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
package com.arcadedb.engine;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Binary;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.database.RID;
import com.arcadedb.exception.LockTimeoutException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.exception.SerializationException;
import com.arcadedb.exception.TransactionException;
import com.arcadedb.exception.WALVersionGapException;
import com.arcadedb.graph.olap.GraphAnalyticalViewRegistry;
import com.arcadedb.index.columnar.ColumnarIndexManager;
import com.arcadedb.index.fulltext.FullTextCorpusDeltas;
import com.arcadedb.log.LogManager;
import com.arcadedb.schema.FullTextIndexMetadata;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.VertexType;
import com.arcadedb.utility.IntHashSet;
import com.arcadedb.utility.LockException;
import com.arcadedb.utility.LockManager;
import com.arcadedb.utility.RidHashSet;

import java.io.*;
import java.nio.channels.ClosedByInterruptException;
import java.nio.channels.ClosedChannelException;
import java.nio.file.Files;
import java.nio.file.StandardCopyOption;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Predicate;
import java.util.logging.Level;

public class TransactionManager {
  private static final long MAX_LOG_FILE_SIZE = 64 * 1024 * 1024;
  private static final int  WRITE_WAL_TIMEOUT = 30_000;
  // #8649: refused recomputes in a row after which the applies wait for a running recompute again. One is the normal
  // cost of a catch-up; a second one means the replication is not leaving the bucket a quiet window by itself
  static final         long PATIENT_AFTER_REFUSED_RECOMPUTES = 2;
  // #8649: after a patient wait timed out, the applies stay impatient for this many recompute scans (and never less
  // than the commit timeout), which bounds the share of the apply thread spent behind scans that outgrow the wait
  private static final long PATIENT_BACKOFF_FACTOR           = 4;
  /**
   * On-disk record of the highest assigned transaction id, written on close and whenever a runtime
   * WAL rotation drops log files (issue #5277), read on open. Lets {@link #getLastTransactionId()}
   * return a meaningful value even after the WAL is gone - on a clean shutdown (which purges it) or
   * on a force-kill after the rotation dropped it. Used by the HA bootstrap path (issue #4147) so a
   * peer can report its database recency without having to scan WAL files. Public because the HA
   * snapshot transfer ships this marker alongside the data files (issue #5277).
   */
  public static final String LAST_TX_ID_FILE_NAME = "last-tx-id.bin";
  /**
   * The most WAL files a database's pool holds (issue #15054): the ceiling of {@link GlobalConfiguration#TX_WAL_FILES}, and the cap
   * {@link #walFilePoolSize} applies to a value that reached the configuration without that check (a programmatic
   * {@code ContextConfiguration.setValue}). A stored 2147483647 made every open of the database fail with an
   * {@code OutOfMemoryError} on the pool array.
   */
  public static final int MAX_WAL_FILES = 1_024;
  private static final long HOUSEKEEPING_PERIOD_MS = 1000;
  private static final long SLOW_GROUP_COMMIT_FLUSH_MS = 1000;

  private final DatabaseInternal             database;
  /**
   * One slot per concurrent WAL file ({@link GlobalConfiguration#TX_WAL_FILES}). A slot holds no file until the first
   * commit that writes to it opens one, and the housekeeping empties a slot whose file nobody wrote for
   * {@link GlobalConfiguration#TX_WAL_IDLE_TIMEOUT} (issue #10234): a database that is only read holds no WAL file.
   */
  private       WALFile[]                    activeWALFilePool;
  private final List<WALFile>                inactiveWALFilePool = Collections.synchronizedList(new ArrayList<>());
  /**
   * Guards the transitions of a pool slot between empty and holding a file - the commit that opens a file for an empty
   * slot, the housekeeping that rotates or releases one, and the close or kill that empties them all - so that a
   * commit never opens a file a close has already retired the pool past ({@link #walPoolRetired}).
   */
  private final Object                       walSlotLock         = new Object();
  // Guarded by walSlotLock: set by close()/kill(), after which no commit opens a WAL file on this instance again
  private       boolean                      walPoolRetired;
  private final String                       logContext;
  private volatile ScheduledFuture<?>        housekeeping;
  private final AtomicLong                   transactionIds      = new AtomicLong();
  // ISSUE #11713: MOVED BEFORE AND AFTER A COMMIT'S PAGES ARE PUBLISHED, SEE getPublishedCommits()
  private final AtomicLong                   publishingCommits   = new AtomicLong();
  private final AtomicLong                   publishedCommits    = new AtomicLong();
  // Sequence of the transactions that published unidirectional edges, and the last one that did for each target bucket (#8986)
  private final AtomicLong                   unidirectionalEdgeSequence = new AtomicLong();
  private final Map<Integer, Long>           unidirectionalEdgeLastCommit = new ConcurrentHashMap<>();
  // The relationships committed by a match-or-create, by stripe of their key (#11482)
  private final MergedEdgeRegistry           mergedEdges                  = new MergedEdgeRegistry();
  // Sequence of the transactions that deleted records, and for each stripe of vertex RIDs the last one that deleted a vertex in it
  // (#11592). Allocated on the first vertex delete: most databases never delete one. 16K stripes, 128KB; a stripe shared by two
  // vertices only costs a retry
  private static final int                   VERTEX_DELETE_STRIPES = 1 << 14;
  private final AtomicLong                   vertexDeleteSequence = new AtomicLong();
  private volatile AtomicLongArray           vertexDeletedAt;
  // For each stripe of vertex bucket pages, the sequence the last replicated apply that wrote one of them took once its pages were
  // published, and how many applies are writing one of them now (#11592). An entry carries page images, not the records it
  // deleted: a vertex it deleted, or gave to a new vertex, is one whose page it wrote. Allocated on the first such apply
  private volatile ReplicatedVertexPages     replicatedVertexPages;
  private final AtomicLong                   vertexPageAppliesStarted = new AtomicLong();
  // Sequence of the bucket indexes bound to their type, and the number each of them took (#10588): what a transaction that began
  // before an index existed asks at its commit to know which indexes it owes entries to. Moved too by the registration of the
  // listeners of a materialized view (#15582) and by a change of the partitioning of a type (#16118), which ask the same question of the
  // transactions open across them
  private final AtomicLong                   indexRegistrationSequence = new AtomicLong();
  private final Map<String, Long>            indexRegisteredAt   = new ConcurrentHashMap<>();
  // While a schema load publishes indexes it binds for the first time, see indexesBeingRegistered() (#16289)
  private volatile boolean                   registeringIndexes;
  // The number the last change of the partitioning of a type took from the sequence above (#16118)
  private volatile long                      lastPartitioningChange;
  // #14770: the sequence of the last constraint declared on a property, see constraintDeclared()
  private volatile long                      lastConstraintDeclaration;
  // The last of them that came with a reload of the schema
  private volatile long                      lastReloadedDeclaration;
  private final AtomicLong                   logFileCounter      = new AtomicLong();
  private final LockManager<Integer, Object> fileIdsLockManager  = new LockManager<>();
  private final AtomicLong                   statsPagesWritten   = new AtomicLong();
  /**
   * Group commit (arcadedb.txWalGroupCommit). A commit queues its WAL record in deferredWALWrites under its file locks and
   * takes a ticket from walWriteSequence in the same step; the record is written to its file by the next flush pass, after
   * the locks are released (#10509: a write under the locks waited for the running flush on some systems, and the commits
   * queued on the locks behind it). A written record's file joins unsyncedWALFiles. walDurableSequence is the highest
   * ticket every pass so far wrote and flushed. walSyncInProgress lets one pass run at a time, which is what makes the
   * flushes shared: while one thread writes and flushes, the commits that arrive wait for it, and the first of them to find
   * no pass running runs the next one for all.
   */
  private final AtomicLong                   walWriteSequence    = new AtomicLong();
  private volatile long                      walDurableSequence  = 0;
  private final AtomicReference<CountDownLatch> walSyncInProgress = new AtomicReference<>();
  private final Set<WALFile>                 unsyncedWALFiles    = ConcurrentHashMap.newKeySet();
  // Guarded by its own monitor, which also covers the ticket a record takes: the records are in ticket order, and the order
  // of the tickets is the order the commits held their file locks in, so a transaction is never written before one it read.
  // Not bounded, and it does not need to be: every queued record belongs to a commit still waiting for its flush, so it holds
  // at most one record per committing thread, and a failed flush fences the database before more can queue
  private final ArrayDeque<DeferredWALWrite> deferredWALWrites = new ArrayDeque<>();
  // Writes the queued records one batch at a time, so two batches never interleave in the files
  private final ReentrantLock                deferredWALWriteLock = new ReentrantLock();
  // Commits between their two columnar marks (spec 6.2) whose WAL record is still queued above, so no WAL file counts them in
  // WALFile.columnarMarksStarted() yet: the record lands in a file only at the next flush pass, which may run, and see its pages
  // flushed, before the second mark. cleanWALFiles drops no file while one is pending, since the record may be in any of them
  // #11352: counted per retire epoch rather than database-wide, so a file is held back only by the commits that started before it
  // was retired. The epoch is raised each time a WAL file leaves the active pool; a commit counts itself under the epoch it started in.
  // A counter at zero of an epoch before the current one is tombstoned (QUEUED_MARKS_RETIRED) and removed by cleanWALFiles
  private final ConcurrentSkipListMap<Long, AtomicInteger> queuedColumnarMarks = new ConcurrentSkipListMap<>();
  private final AtomicLong                     walRetireEpoch       = new AtomicLong();
  // Test hook: runs before each file a group-commit pass or forceWALFiles() flushes, so a test can make the flush fail. Per instance, so tests
  // running concurrently in one JVM do not see each other's
  volatile WALSyncFaultInjector              walSyncFaultInjector;
  private final AtomicLong                   statsGroupCommits   = new AtomicLong();
  private final AtomicLong                   statsGroupSyncs     = new AtomicLong();
  private final AtomicLong                   statsGroupCommitPageWaits = new AtomicLong();
  private final AtomicLong                   statsBytesWritten   = new AtomicLong();
  private final AtomicLong                   statsForcedWrites   = new AtomicLong();
  /**
   * Serializes the housekeeping pass (rotation and retirement of WAL files) against the code that replaces or
   * retires the pool outside the commit path: recovery ({@link #checkIntegrity()}), {@link #close} and
   * {@link #kill}. The timer only TRIES it and skips the tick when it is busy, so a long recovery never queues passes
   * behind it. An ordinary commit never takes it: it only reads the pool reference.
   */
  private final ReentrantLock                walMaintenanceLock  = new ReentrantLock();
  // Guarded by walMaintenanceLock: once set by close()/kill(), no housekeeping pass runs on this instance again.
  private       boolean                      housekeepingStopped;
  /**
   * Set when an exception escaped a replay: the WAL files it left behind are the only record of transactions it did
   * not apply, and the pool slots still name their paths, so {@link #close} preserves them even when its caller asked
   * for a clean close. Only a drop may delete them.
   */
  private volatile boolean                   recoveryInputUnreplayed;
  /**
   * Whether a crash recovery of this instance ended without replaying every transaction (issue #11250): a WAL gap
   * aborted it and preserved the files, or an exception escaped it. The database is then not known to hold what its commits
   * promised, and a caller with another copy to heal from (an HA node and its leader) has to be able to ask.
   */
  private volatile boolean                   lastRecoveryIncomplete;
  /**
   * True once this open has reconstructed {@link #getLastTransactionId()} from real evidence - either the marker
   * persisted at a previous clean close, or WAL replay - rather than falling through to the "no transaction has
   * ever been committed" default of -1 for a reason that says nothing about whether one actually has. That default
   * is legitimate for a genuinely empty database, but it is the SAME value a database with real history reports
   * when its recency marker is lost or corrupted with no WAL left to recover it from (a clean close removes the
   * WAL, so the marker is the only durable record at that point) - and unlike the marker itself, this counter is
   * not required to be monotonic across that failure: it restarts from 0 and climbs back through every value it
   * held before, including ones a persisted derived structure (see {@code GraphAnalyticalViewCSRPersistence},
   * issue #6583) may have recorded as its freshness certificate. A consumer that only compares the numeric value
   * would eventually see a stale certificate become numeric equal again and silently accept it. Callers relying on
   * this counter for "has anything changed since X" must additionally check this flag and refuse to trust an
   * equality match while it is false.
   */
  private volatile boolean                   recencySignalReliable;
  /**
   * The thread replaying this database's own WAL while it opens, set around each {@link #applyChanges} call of that loop
   * and {@code null} otherwise. A transaction applied on any other thread was written on another node. Only the latter
   * reaches a live search state: a vector index has no graph resident during recovery, and the first search after the open
   * reconciles what it loads against the pages (#9857). A field rather than a parameter so the replay keeps going through
   * the one overridable {@link #applyChanges}, and a thread rather than a flag so a replicated apply running on another
   * thread at the same time can never be mistaken for the replay.
   */
  private volatile Thread                    ownWALReplayThread;
  /**
   * The versions of every page the WAL files being replayed carry an entry for, keyed by file id and page number (see
   * {@link #pageKey}). Only set while {@link #recoverWALFiles} runs, and read by {@link #applyChangesPages} on the replay
   * thread to tell whether an entry older than the page on disk can be re-applied safely (#11151).
   */
  private volatile Map<Long, IntHashSet>    recoveryPageVersions;
  /**
   * The pages (see {@link #pageKey}) the running replay has already applied an entry to. Touched by the replay thread only.
   * Once a page is in it, its version on disk is the replay's own work, and an entry older than that is not a torn-page
   * repair candidate but a leftover of another timeline (the transaction ids of the WAL this instance wrote while opening
   * restart at 1, so they interleave with the crashed run's), which must stay skipped.
   */
  private final Set<Long>                   recoveryAppliedPages = new HashSet<>();
  /**
   * The pages (see {@link #pageKey}) the running replay already warned about a gap in the WAL chain for (#11152), so a page
   * with many skipped entries is reported once. Touched by the replay thread only.
   */
  private final Set<Long>                   recoveryGapWarnedPages = new HashSet<>();
  /**
   * Per page (see {@link #pageKey}) of the running replay: the version on disk its WAL chain was checked against and the highest
   * version up to it that the WAL holds no entry of, 0 when it holds them all (#12225). An older entry has a complete chain when it
   * is at or above that version, so the chain of a page is walked once, not once per entry. Touched by the replay thread only.
   */
  private final Map<Long, long[]>           recoveryChainGaps = new HashMap<>();
  /**
   * The WAL versions the last crash recovery looked up to tell whether an older entry has a complete chain (#12225). Touched by
   * the replay thread only, read by tests.
   */
  private long                              recoveryChainProbes;
  /**
   * Per page (see {@link #pageKey}) of the running crash recovery: the image the #11151 repairs of its older entries built and
   * nobody wrote yet (#12225). A complete chain ends on the entry at the version on disk, which the same replay reaches next and
   * applies at an equal version, starting from this image: the page is written once, not once per older entry. What a replay
   * that stops before that entry leaves here is written when its loop ends ({@link #writePendingRecoveryRepairs}). Touched by
   * the replay thread only.
   */
  private final Map<Long, MutablePage>      recoveryPendingRepairs = new HashMap<>();
  /** The bytes {@link #recoveryPendingRepairs} holds. Touched by the replay thread only. */
  private long                              recoveryPendingRepairBytes;
  /**
   * Whether the running crash recovery wrote a page of the schema dictionary, which is then read again from its pages once, when
   * the replay is over: nothing the replay does resolves a name. Touched by the replay thread only.
   */
  private boolean                           recoveryDictionaryChanged;
  /** The pages the last crash recovery wrote to the data files (#12225). Touched by the replay thread only, read by tests. */
  private long                              recoveryPageWrites;
  /**
   * The most {@link #recoveryPendingRepairs} may hold (#12225). A page can wait there from its first older entry to its last one,
   * as far apart as the WAL is long, so a WAL touching many pages would otherwise hold them all on the heap. Over it, every held
   * image is written, as each repair did before, and the map starts again: never more writes than one per repair. Not final so a
   * test can shrink it, as {@link #applyChangesHookForTesting} is set: the replay runs inside the open, before any instance field
   * could be. Any value is correct, it only decides how often the held images are written, never what is written.
   */
  static volatile long                       recoveryPendingRepairsMaxBytes = 64L * 1024 * 1024;
  /**
   * Held SHARED for the whole of {@link #applyChanges}, and EXCLUSIVELY by the snapshot t0 barrier
   * ({@code PageManager.openSnapshot}, issue #6075). Replicated and crash-recovery replay is the one writer that
   * reaches the data files outside the asynchronous flush pipeline, so parking the flush thread does not park it;
   * without this lock a multi-page apply could straddle t0 and leave the snapshot with some of that transaction's
   * pages and not the others. The shared side is one uncontended acquisition per REPLAYED TRANSACTION - never on
   * the local commit path - so it is nowhere near a hot path.
   */
  private final ReentrantReadWriteLock       applyLock           = new ReentrantReadWriteLock();
  /**
   * Test-only seam run by {@link #applyChanges}, with the publication open, once the first page of the entry is in the read cache and
   * the index or bucket it belongs to has taken it in, before the others (Task 14 of #10662): the twin of
   * {@code PageManager.publishPagesHookForTesting} for the replicated apply, which does not hold the page-manager lock. Null in production.
   */
  static volatile Runnable                   applyChangesHookForTesting;
  /**
   * Test-only seam run by {@link #applyChanges} after each page of the entry is applied, the in-memory state of its component
   * included, and before the next page (issue #13323). Null in production.
   */
  static volatile Runnable                   pageAppliedHookForTesting;

  /** The relationships committed by a match-or-create since a given sequence (#11482). */
  public MergedEdgeRegistry getMergedEdges() {
    return mergedEdges;
  }

  /** The sequence a delete takes before it scans for the unidirectional edges ending in its vertices (#8986). */
  public long getUnidirectionalEdgeSequence() {
    return unidirectionalEdgeSequence.get();
  }

  /** Whether a transaction published unidirectional edges ending in {@code bucketId} after {@code sequence} was taken. */
  public boolean hasUnidirectionalEdgesCommittedSince(final int bucketId, final long sequence) {
    return unidirectionalEdgeLastCommit.getOrDefault(bucketId, 0L) > sequence;
  }

  /**
   * Called after a transaction published unidirectional edges ending in {@code targetBuckets}, and while the files of
   * those buckets are still locked by it, so a delete holding their lock sees the sequence moved or the edges.
   */
  public void unidirectionalEdgesCommitted(final IntHashSet targetBuckets) {
    final long sequence = unidirectionalEdgeSequence.incrementAndGet();
    // merge(max): with an explicit lock list two commits can reach here out of order
    targetBuckets.forEach(bucketId -> unidirectionalEdgeLastCommit.merge(bucketId, sequence, Math::max));
  }

  /** The sequence a transaction takes at its begin: a vertex deleted by a commit after it is one it may have read alive (#11592). */
  public long getVertexDeleteSequence() {
    return vertexDeleteSequence.get();
  }

  /**
   * Why {@link #vertexChangeSince} cannot rule out that the vertex a transaction read alive was replaced under its RID (#11592). A
   * commit refused for it is retried the same way whatever the cause; the cause only words the refusal, so whoever reads it is pointed
   * at what happened (#12123).
   */
  public enum VertexChange {
    /** Nothing since the sequence was taken: the vertex is the one the transaction read. */
    NONE,
    /** A commit deleted a vertex with this RID, or one sharing its stripe. */
    DELETED,
    /** The bucket of the RID is gone, and the vertex with it. */
    BUCKET_DROPPED,
    /**
     * A replicated apply wrote the page of the RID (or one sharing its stripe), or is writing it now. The entry carries page images,
     * not the records it deleted, so the vertex may be the same one or a new one under its RID: nothing tells the two apart.
     */
    PAGE_REPLICATED
  }

  /**
   * Whether a vertex with this RID (or one sharing its stripe) was deleted by a commit after {@code sequence} was taken, or a
   * replicated apply wrote the page of the RID (or one sharing its stripe) after it or is writing it now. The RID can be holding a
   * vertex created after the delete, which no image of the record tells apart from the one deleted (#11592). A delete is reported
   * before a replicated write, so a vertex both deleted and on a replicated page reads as deleted.
   *
   * @return {@link VertexChange#NONE} when neither happened, otherwise which one did
   */
  public VertexChange vertexChangeSince(final RID rid, final long sequence) {
    final AtomicLongArray deletedAt = vertexDeletedAt;
    if (deletedAt != null && deletedAt.get(vertexDeleteStripe(rid.getBucketId(), rid.getPosition())) > sequence)
      return VertexChange.DELETED;
    final ReplicatedVertexPages replicated = replicatedVertexPages;
    if (replicated == null)
      return VertexChange.NONE;
    // a bucket that is gone took the vertex with it
    if (!(database.getSchema().getFileByIdIfExists(rid.getBucketId()) instanceof LocalBucket bucket))
      return VertexChange.BUCKET_DROPPED;
    return replicated.writtenSince(vertexDeleteStripe(rid.getBucketId(), rid.getPosition() / bucket.getMaxRecordsInPage()),
        sequence) ? VertexChange.PAGE_REPLICATED : VertexChange.NONE;
  }

  /**
   * How many replicated (or recovered) entries reaching a vertex bucket started being applied (#11592). Moved after the entry's pages
   * are marked and before the first one is written, so a commit that checked a vertex before an apply marked its page and read that
   * page after the apply wrote it reads a different count after the read than before the check.
   */
  public long getVertexPageAppliesStarted() {
    return vertexPageAppliesStarted.get();
  }

  /**
   * Called after a transaction published the deletes of {@code deleted}, and while their files are still locked, so a transaction
   * that writes one of those RIDs and holds its lock at the commit sees the stripe moved (#11592).
   */
  public void recordsDeleted(final RidHashSet deleted) {
    final Schema schema = database.getSchema();
    final long sequence = vertexDeleteSequence.incrementAndGet();
    deleted.forEach((bucketId, position) -> {
      if (!(schema.getTypeByBucketId(bucketId) instanceof VertexType))
        return;
      AtomicLongArray deletedAt = vertexDeletedAt;
      if (deletedAt == null)
        synchronized (vertexDeleteSequence) {
          deletedAt = vertexDeletedAt;
          if (deletedAt == null)
            vertexDeletedAt = deletedAt = new AtomicLongArray(VERTEX_DELETE_STRIPES);
        }
      // max: with an explicit lock list two commits can reach here out of order
      deletedAt.accumulateAndGet(vertexDeleteStripe(bucketId, position), sequence, Math::max);
    });
  }

  /**
   * Called before a replicated (or recovered) entry writes its first page: the stripes of the vertex bucket pages it carries are
   * marked as being written, so a transaction committing while the entry is applied cannot merge an edge-list head of a vertex on
   * one of them (#11592). A follower prepares the commits of its own transactions (commit1stPhase) before it forwards them, so the
   * entries it applies refuse those too, but only for a vertex on a page they wrote.
   *
   * @return the stripes marked, to hand to {@link #replicatedVertexPagesApplied}, or null when the entry reaches no vertex bucket
   */
  private int[] replicatedVertexPagesApplying(final WALFile.WALTransaction tx) {
    if (tx.pages == null)
      return null;
    final Schema schema = database.getSchema();
    int[] stripes = null;
    int count = 0;
    for (final WALFile.WALPage page : tx.pages)
      if (schema.getTypeByBucketId(page.fileId) instanceof VertexType) {
        if (stripes == null)
          stripes = new int[tx.pages.length];
        stripes[count++] = vertexDeleteStripe(page.fileId, page.pageNumber);
      }
    if (stripes == null)
      return null;

    ReplicatedVertexPages replicated = replicatedVertexPages;
    if (replicated == null)
      synchronized (vertexDeleteSequence) {
        replicated = replicatedVertexPages;
        if (replicated == null)
          replicatedVertexPages = replicated = new ReplicatedVertexPages();
      }
    final int[] marked = count == stripes.length ? stripes : Arrays.copyOf(stripes, count);
    replicated.applying(marked);
    vertexPageAppliesStarted.incrementAndGet();
    return marked;
  }

  /**
   * Called after the entry {@link #replicatedVertexPagesApplying} marked the stripes of was written to the pages, also when it threw
   * (part of it can be published): a transaction that began before the sequence taken here may have read alive a vertex the entry
   * deleted, and one that began after it read what the entry wrote (#11592).
   */
  private void replicatedVertexPagesApplied(final int[] stripes) {
    replicatedVertexPages.applied(stripes, vertexDeleteSequence.incrementAndGet());
  }

  /** The stripes of vertex bucket pages replicated applies wrote, and the ones they are writing (#11592). */
  private static final class ReplicatedVertexPages {
    private final AtomicLongArray    writtenAt = new AtomicLongArray(VERTEX_DELETE_STRIPES);
    private final AtomicIntegerArray writing   = new AtomicIntegerArray(VERTEX_DELETE_STRIPES);

    private void applying(final int[] stripes) {
      for (final int stripe : stripes)
        writing.incrementAndGet(stripe);
    }

    private void applied(final int[] stripes, final long sequence) {
      // the sequence goes in before the mark comes off, so a check that finds the stripe no longer written finds the sequence
      for (final int stripe : stripes) {
        writtenAt.accumulateAndGet(stripe, sequence, Math::max);
        writing.decrementAndGet(stripe);
      }
    }

    private boolean writtenSince(final int stripe, final long sequence) {
      // the mark first: see applied
      return writing.get(stripe) > 0 || writtenAt.get(stripe) > sequence;
    }
  }

  private static int vertexDeleteStripe(final int bucketId, final long position) {
    return (int) ((bucketId * 0x9E3779B97F4A7C15L + position) & (VERTEX_DELETE_STRIPES - 1));
  }

  /**
   * The sequence a transaction takes when it begins, to know at its commit whether an index was bound to its type since (issue
   * #10588). A volatile read, so it is one compare on the commit path.
   */
  public long getIndexRegistrationSequence() {
    return indexRegistrationSequence.get();
  }

  /**
   * {@link #getIndexRegistrationSequence()} for a transaction that begins. One that begins while a schema load publishes new indexes
   * counts as older than them (issue #16289): it can write before they are published and read after.
   */
  public long getIndexRegistrationSequenceAtBegin() {
    // The sequence first: read after the announcement moved it, the flag is still up or the end of the publication moves it again
    final long sequence = indexRegistrationSequence.get();
    return registeringIndexes ? sequence - 1 : sequence;
  }

  /**
   * Called once a bucket index is bound to its type and so staged by every write that follows, under the schema's write lock. AFTER
   * the binding and not before: a transaction that began between the two would otherwise hold the new sequence, save its record
   * without the index there to queue an entry, and never learn at its commit that it owes one.
   * <p>
   * Every transaction that began before this call and writes to the index's bucket is owed an entry for it at its commit, because
   * the build scans the committed state and could not see what it had written (see
   * {@code LocalSchema#reconcileIndexesRegisteredSince}).
   */
  public void indexRegistered(final String indexName) {
    indexRegisteredAt.put(indexName, indexRegistrationSequence.incrementAndGet());
  }

  /**
   * Called by a schema load right BEFORE it publishes bucket indexes it binds to their type for the first time: the way a replica gets
   * the indexes its leader creates (issue #16289). {@link #indexRegistered} is enough on the node that runs the {@code CREATE INDEX}
   * because the database write lock keeps the readers out until it is done. A load publishes under the readers and the writers, so until
   * {@link #indexesRegistered} every transaction that wrote to the bucket of one of these indexes counts as having written before it.
   */
  public void indexesBeingRegistered(final Collection<String> indexNames) {
    registeringIndexes = true;
    for (final String indexName : indexNames)
      indexRegisteredAt.put(indexName, Long.MAX_VALUE);
    indexRegistrationSequence.incrementAndGet();
  }

  /**
   * Called once the indexes given to {@link #indexesBeingRegistered} are published, or are not going to be.
   *
   * @param published tells whether an index of that name is there now
   */
  public void indexesRegistered(final Collection<String> indexNames, final Predicate<String> published) {
    for (final String indexName : indexNames)
      if (published.test(indexName))
        indexRegistered(indexName);
      else
        indexUnregistered(indexName);
    registeringIndexes = false;
  }

  /**
   * Called when a schema load finds an index under another name than the previous load did: the new name has the registration too, and
   * the old one keeps it for the readers of the previous schema, until {@link #retainIndexRegistrations}.
   */
  public void indexRenamedByLoad(final String oldName, final String newName) {
    final Long sequence = indexRegisteredAt.get(oldName);
    if (sequence != null)
      indexRegisteredAt.put(newName, sequence);
  }

  /** Called when a schema load replaced the schema: forgets the registrations of the indexes that are gone. */
  public void retainIndexRegistrations(final Predicate<String> exists) {
    if (!indexRegisteredAt.isEmpty())
      indexRegisteredAt.keySet().removeIf(exists.negate());
  }

  /**
   * Called once the listeners of a REFRESH INCREMENTAL materialized view are registered on its source types, under the schema's
   * write lock, AFTER the registration for the reason {@link #indexRegistered} gives (issue #15582). A transaction that wrote to a
   * source bucket before this call saved those records with no listener of the view to capture them, and owes the view the pass
   * that reads them, which its commit asks for (see {@code LocalSchema#reconcileMaterializedViewsRegisteredSince}). Shares the
   * sequence of the index registrations, so a transaction pays no second read of its own at its begin, its first write to a bucket
   * and its commit.
   *
   * @return the sequence the registration took
   */
  public long materializedViewListenersRegistered() {
    return indexRegistrationSequence.incrementAndGet();
  }

  /**
   * Called when a type starts to map its records to its buckets in another way, under the schema's write lock (issue #16118). A
   * transaction that created a record before this call placed it by the previous mapping, and checks at its commit that the record is
   * where the new one looks for it (see {@code TransactionContext#refuseRecordsMisplacedByAPartitioningChange}). Shares the sequence
   * of the index registrations for the reason {@link #materializedViewListenersRegistered} gives.
   *
   * @return the sequence the change took
   */
  public long partitioningChanged() {
    final long sequence = indexRegistrationSequence.incrementAndGet();
    lastPartitioningChange = sequence;
    return sequence;
  }

  /** The sequence of the last {@link #partitioningChanged()} of any type, 0 when there was none since the database was opened. */
  public long getLastPartitioningChange() {
    return lastPartitioningChange;
  }

  /**
   * Called when a property is declared, or a constraint of one is, under the schema's write lock (issue #14770). The statement checked the
   * committed records, and a transaction that wrote records before this call checks its own at its commit (see
   * {@code TransactionContext#refuseRecordsViolatingADeclaration}). Shares the sequence of the index registrations for the reason
   * {@link #materializedViewListenersRegistered} gives.
   *
   * @return the sequence the declaration took
   */
  public long constraintDeclared() {
    final long sequence = indexRegistrationSequence.incrementAndGet();
    lastConstraintDeclaration = sequence;
    return sequence;
  }

  /** As {@link #constraintDeclared()}, for what a reload of the schema declared: it replaces the types, instead of changing them. */
  public long constraintDeclaredByReload() {
    final long sequence = constraintDeclared();
    lastReloadedDeclaration = sequence;
    return sequence;
  }

  /** The sequence of the last {@link #constraintDeclaredByReload()}, 0 when there was none since the database was opened. */
  public long getLastReloadedDeclaration() {
    return lastReloadedDeclaration;
  }

  /** The sequence of the last {@link #constraintDeclared()} of any property, 0 when there was none since the database was opened. */
  public long getLastConstraintDeclaration() {
    return lastConstraintDeclaration;
  }

  /** Called when an index is renamed (a type rename, a vector index compaction): the registration goes with it. */
  public void indexRenamed(final String oldName, final String newName) {
    if (oldName == null || newName == null || oldName.equals(newName))
      return;

    final Long sequence = indexRegisteredAt.remove(oldName);
    if (sequence != null)
      indexRegisteredAt.put(newName, sequence);
  }

  /** Called when an index is dropped, so the registrations do not outlive the indexes they describe. */
  public void indexUnregistered(final String indexName) {
    indexRegisteredAt.remove(indexName);
  }

  /** The sequence the bucket index took when it was bound to its type, -1 when it was not since the database was opened. */
  public long getIndexRegisteredAt(final String indexName) {
    final Long sequence = indexRegisteredAt.get(indexName);
    return sequence != null ? sequence : -1L;
  }

  /** The indexes bound to their type after {@code sequence} was taken, and still there, with the sequence each took. */
  public Map<String, Long> getIndexesRegisteredSince(final long sequence) {
    final Map<String, Long> registered = new HashMap<>();
    for (final Map.Entry<String, Long> entry : indexRegisteredAt.entrySet())
      if (entry.getValue() > sequence)
        registered.put(entry.getKey(), entry.getValue());
    return registered;
  }

  public TransactionManager(final DatabaseInternal database) {
    this.database = database;

    this.logContext = LogManager.instance().getContext();

    // Restore the last assigned transaction id from disk (written on the previous close). Lets
    // freshly-opened databases that have no pending WAL still report a meaningful recency value to
    // the HA bootstrap protocol (issue #4147). Falls through to 0 when the file is missing
    // (legitimate: empty database, or pre-#4147 backup).
    final long persistedLastTxId = readPersistedLastTransactionId();
    if (persistedLastTxId >= 0)
      transactionIds.set(persistedLastTxId + 1);
    this.recencySignalReliable = persistedLastTxId >= 0;

    if (database.getMode() == ComponentFile.MODE.READ_WRITE) {
      createWALFilePool();

      // Volatile, because the field is assigned from the return value of the call that schedules the first tick, which runs on
      // another thread a second later: housekeepingTick() reads it, and a tick that finds it still null only skips the cancel
      // of a closed database, which the next tick does.
      //
      // #10234: ONE SCHEDULER FOR THE WAL HOUSEKEEPING OF EVERY DATABASE OF THE JVM, NOT A TIMER THREAD PER DATABASE: A
      // SERVER WITH THOUSANDS OF DATABASES HELD A THREAD FOR EACH. Its threads are daemon, as the timer's was since #5418:
      // a leaked (never closed) Database must not keep the JVM alive. The housekeeping is best-effort background work;
      // the durable part of the shutdown runs in TransactionManager.close(), reached through the JVM shutdown hook
      // installed by DatabaseFactory, which completes before daemon threads are stopped.
      housekeeping = HousekeepingScheduler.INSTANCE.scheduleWithFixedDelay(this::housekeepingTick, HOUSEKEEPING_PERIOD_MS,
          HOUSEKEEPING_PERIOD_MS, TimeUnit.MILLISECONDS);
    }
  }

  /**
   * The scheduler every {@link TransactionManager} of the JVM runs its WAL housekeeping on (issue #10234), created on
   * first use. A pass is short - a size check per WAL file, and a data fsync only when a file is retired - so a couple of
   * threads serve any number of databases; there are two so that one database's fsync does not hold back the passes of
   * all the others. The trade-off is accepted on purpose: the work is best effort, and a pass held back by another database
   * only lets a WAL file grow past its rotation size, or stay open past its idle timeout, for that long. The cancelled task
   * of a closed database is removed from the queue at once. Never shut down: its threads are daemon, so they end with the
   * JVM, and an embedded application opening and closing databases keeps reusing them.
   */
  private static final class HousekeepingScheduler {
    private static final int                         THREADS  = 2;
    private static final ScheduledThreadPoolExecutor INSTANCE = create();

    private static ScheduledThreadPoolExecutor create() {
      final AtomicInteger counter = new AtomicInteger();
      final ScheduledThreadPoolExecutor executor = new ScheduledThreadPoolExecutor(THREADS, runnable -> {
        final Thread thread = new Thread(runnable, "ArcadeDB WAL Housekeeping-" + counter.incrementAndGet());
        thread.setDaemon(true);
        return thread;
      });
      executor.setRemoveOnCancelPolicy(true);
      executor.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
      return executor;
    }
  }

  private void housekeepingTick() {
    try {
      if (!database.isOpen() || database.isFencedForRecovery()) {
        // DB CLOSED, OR FENCED AND WAITING FOR A CLOSE/REOPEN TO RUN RECOVERY (#5053): CANCEL THE TASK. A fenced
        // database never clears the fence on its own, so there is nothing left for this task to do until close()
        // creates a fresh TransactionManager (and task) on reopen. Leaving the task running would otherwise hit
        // checkDatabaseIsOpen()'s fenced check every second and log a misleading SEVERE stack trace on top of the
        // real fencing failure already logged.
        if (housekeeping != null)
          housekeeping.cancel(false);
        return;
      }

      if (logContext != null)
        LogManager.instance().setContext(logContext);

      final long beginTime = System.nanoTime();
      runWALHousekeeping();
      // THE SCHEDULER IS SHARED BY EVERY DATABASE: A PASS LONGER THAN THE PERIOD HOLDS BACK THE OTHERS, SAY SO
      final long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - beginTime);
      if (elapsedMs > HOUSEKEEPING_PERIOD_MS)
        LogManager.instance()
            .log(this, elapsedMs > 10 * HOUSEKEEPING_PERIOD_MS ? Level.WARNING : Level.FINE,
                "WAL housekeeping of database '%s' took %dms, longer than its %dms period: the passes of the other databases "
                    + "sharing the scheduler waited meanwhile", null, database.getName(), elapsedMs, HOUSEKEEPING_PERIOD_MS);
    } catch (final Throwable e) {
      // NEVER LET IT ESCAPE: AN EXCEPTION OUT OF A PERIODIC TASK SILENTLY SUPPRESSES EVERY LATER RUN OF IT
      LogManager.instance().log(this, Level.SEVERE, "Error on transaction manager task", e);
    } finally {
      if (logContext != null)
        LogManager.instance().setContext(null);
    }
  }

  /**
   * Whether the periodic housekeeping of this instance is still scheduled. Package-visible for tests, which used to
   * look for this instance's own timer thread.
   */
  boolean isHousekeepingScheduled() {
    return housekeeping != null && !housekeeping.isDone();
  }

  /**
   * Test-support hook (issue #10234): the release of idle WAL files alone, the file retired into the inactive list and not
   * yet dropped after the fsync of the data files. A crash right after it leaves the file on disk for the recovery of the
   * next open.
   */
  void releaseIdleWALFilesForTesting() {
    releaseIdleWALFiles();
  }

  /** Test-support hook: stops the periodic housekeeping, as a test that drives every pass by hand needs. */
  void cancelHousekeepingForTesting() {
    if (housekeeping != null)
      housekeeping.cancel(false);
  }

  /** Test-support hook (issue #12225): the WAL versions the last crash recovery looked up for the chain of older entries. */
  long getRecoveryChainProbesForTesting() {
    return recoveryChainProbes;
  }

  /** Test-support hook (issue #12225): the pages the last crash recovery wrote to the data files. */
  long getRecoveryPageWritesForTesting() {
    return recoveryPageWrites;
  }

  public void close(final boolean drop) {
    close(drop, false);
  }

  /**
   * One pass of the periodic WAL housekeeping: rotates the files past {@link #MAX_LOG_FILE_SIZE} and drops the retired
   * ones whose pages all reached the disk. Package-visible so tests can drive a pass deterministically instead of
   * waiting for the timer. Skipped, not queued, while recovery, {@link #close} or {@link #kill} owns the pool: the
   * next tick retries, and after a close or kill there is nothing left to do.
   */
  void runWALHousekeeping() {
    if (!walMaintenanceLock.tryLock())
      return;
    try {
      if (housekeepingStopped || activeWALFilePool == null)
        return;

      checkWALFiles();
      releaseIdleWALFiles();
      // Runtime WAL rotation: fsync the data files before a rotated WAL is dropped, so a power loss cannot lose pages
      // that were only write()'n to the OS cache (issue #4509).
      cleanWALFiles(true, false, true);
    } finally {
      walMaintenanceLock.unlock();
    }
  }

  /**
   * Cancels the housekeeping timer and waits for a pass already running to finish. Waiting on the lock rather than on
   * a flag the pass raises itself closes the window in which a tick had passed its "is the database open" check but
   * had not yet announced itself: that pass then ran concurrently with the pool retirement below, and could rotate a
   * brand-new WAL file into a slot this close had already emptied.
   * <p>
   * Recovery holds the same lock for the whole replay, so a close or kill from another thread (a shutdown hook, a test
   * teardown) now waits for a running recovery to finish instead of retiring the pool under it.
   */
  private void stopHousekeeping() {
    if (housekeeping != null)
      housekeeping.cancel(false);

    walMaintenanceLock.lock();
    try {
      housekeepingStopped = true;
    } finally {
      walMaintenanceLock.unlock();
    }
  }

  /**
   * @param preserveWalFiles when true (a close after {@code waitAllPagesOfDatabaseAreFlushed} gave up, #4928)
   *                         the WAL files are closed but NOT deleted: they still protect pages that never
   *                         reached the disk, and together with the preserved lock file they make the next
   *                         open run recovery and replay them. A normal clean close deletes them as before.
   *                         Independently of this flag, a non-drop close also preserves the WAL when any WAL
   *                         file still has UNACKED pages: a page whose flush failed and was contained (#4928)
   *                         leaves the flush pipeline without ever calling notifyPageFlushed, so the pending
   *                         ack - not the pipeline emptiness the caller's wait observes - is the ground truth
   *                         that the WAL still holds the only durable copy of something. Such a page is never
   *                         re-flushed in-process; deleting its WAL on a later clean close would silently
   *                         lose the committed change.
   *
   * @return whether the WAL files were preserved for recovery (the caller then also keeps the lock file, so
   *     the next open replays them).
   */
  public boolean close(final boolean drop, final boolean preserveWalFiles) {
    // A group commit's record still queued (its pages never reached a flush that would have written it first) is written and
    // flushed before the files close. When that fails the WAL is kept, as for unacked pages
    boolean deferredWALWritesLost = false;
    if (!drop && getPendingWALSyncTicket() > 0)
      try {
        awaitWALDurable(walWriteSequence.get());
      } catch (final IOException | RuntimeException e) {
        deferredWALWritesLost = true;
        LogManager.instance().log(this, Level.SEVERE, "Cannot write the group commits of database '%s' to the WAL on close", e,
            database.getName());
      }

    stopHousekeeping();

    fileIdsLockManager.close();

    // Persist (or clean up) the lastTxId marker before WAL files are deleted on close, so the
    // recency signal survives a clean shutdown for the HA bootstrap path (issue #4147).
    if (drop) {
      final File f = lastTxIdFile();
      if (f != null && f.exists())
        f.delete();
    } else if (database.getMode() == ComponentFile.MODE.READ_WRITE) {
      // Not for a READ_ONLY handle: its lastTxId is the one of its open, so a read-write process that committed since would
      // have its marker rewound (#10507)
      writePersistedLastTransactionId();
    }

    // MOVE ALL WAL FILES AS INACTIVE
    retireWALFilePool();

    // Ground-truth durability check BEFORE the files are closed below: any unacked page means some WAL
    // entry is the only durable copy of a committed change (e.g. a contained flush failure, #4928).
    boolean pendingAcks = false;
    if (!drop)
      for (final WALFile file : List.copyOf(inactiveWALFilePool))
        if (file.getPendingPagesToFlush() > 0) {
          pendingAcks = true;
          break;
        }
    final boolean preserve = preserveWalFiles || (!drop && (pendingAcks || recoveryInputUnreplayed || deferredWALWritesLost));

    for (int retry = 0; retry < 20 && !cleanWALFiles(drop, false); ++retry) {
      try {
        Thread.sleep(100);
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        break;
      }
    }

    if (!cleanWALFiles(drop, drop)) {
      LogManager.instance()
          .log(this, Level.WARNING, "Error on removing all transaction files. Remained: %s", null, inactiveWALFilePool);
      return preserve;
    } else if (preserve) {
      // #4928: pages never reached the disk (the bounded wait gave up, or a contained flush failure left
      // unacked WAL entries). The WAL content on disk is the only durable copy of those pages: deleting it
      // here (as a clean close does) would silently lose the most recent transactions. The files were closed
      // above; leave them (and the caller leaves the lock file) so the next open runs recovery and replays.
      LogManager.instance().log(this, Level.SEVERE,
          "Preserving the WAL files of database '%s': not all pages reached the disk (%s), the next open will recover them",
          null, database.getName(), recoveryInputUnreplayed ?
              "a replay of this WAL did not complete" :
              preserveWalFiles ? "caller requested preservation" : "unacked WAL pages");
    } else if (database.getMode() == ComponentFile.MODE.READ_WRITE) {
      // Not for a READ_ONLY handle: it owns no WAL, so a .wal file it finds is a writer's, or a crashed writer's that a read-write
      // open has to replay, and a handle that does not own the directory must not delete from it (#10507)
      // DELETE ALL THE WAL FILES AT OS-LEVEL. By this point every file THIS instance's own pool tracked
      // has already been dropped one by one above; anything a directory scan still finds here is, under
      // normal single-process operation, a genuine orphan this same database left behind on an earlier
      // unclean shutdown - nothing has it open, and deleting it is safe.
      //
      // #7479: on a database directory a second embedded process/instance also has open (the reported
      // case: a per-process advisory lock a Docker Desktop bind mount does not enforce across the
      // container boundary), that scan finds the OTHER instance's still-active WAL files too. Deleting
      // those by name alone corrupted the still-running instance exactly as reported - "No such file or
      // directory" on every WAL check from then on. Try an exclusive lock on each file first: an orphan
      // nobody holds open acquires it and is deleted as before; a file another instance still has open
      // fails the lock and is left alone, with one clear warning instead of silent data loss elsewhere.
      final File dir = new File(database.getDatabasePath());
      final File[] walFiles = dir.listFiles((dir1, name) -> name.endsWith(".wal"));
      int unremovable = 0;
      if (walFiles != null)
        for (final File walFile : walFiles)
          if (WALFile.deleteIfNotHeldByAnotherInstance(walFile) == WALFile.SweepOutcome.ERROR)
            ++unremovable;

      // A file skipped because another instance still holds it is expected and already logged its own
      // warning above: it must not also inflate this count, or an operator sees two warnings for what is,
      // in that case, correct behaviour rather than an actual error.
      if (unremovable > 0)
        LogManager.instance()
            .log(this, Level.WARNING, "Error on removing all transaction files. Remained: %s", null, unremovable);
    }
    return preserve;
  }

  /**
   * Test-support hook (issue #7479): exposes {@link WALFile#deleteIfNotHeldByAnotherInstance(File)} through this
   * manager, so a test can drive it against one file in isolation instead of a whole database's {@code close()}.
   */
  WALFile.SweepOutcome deleteWALFileForTesting(final File walFile) {
    return WALFile.deleteIfNotHeldByAnotherInstance(walFile);
  }

  public Binary createTransactionBuffer(final long txId, final List<MutablePage> pages) {
    return WALFile.writeTransactionToBuffer(pages, txId);
  }

  public void writeTransactionToWAL(final List<MutablePage> pages, final WALFile.FlushType sync, final long txId,
      final Binary bufferChanges) {
    // A transaction that does not queue its WAL record must not reach the WAL before a group commit's record it may have read:
    // recovery would find its page versions with the previous one missing, and stop there. A commit that flushes its own WAL
    // waits for the queued records to be written and flushed, one that does not flush them at least writes them first - in
    // both cases BEFORE this append, so a failure here leaves no WAL record of this transaction behind. The caller still holds
    // its file locks, so with group commits pending this commit pays for writing their records (not for flushing them, with
    // txWalFlush 0): the price of mixing commits that flush the WAL with commits that do not on the same database
    final long pending = getPendingWALSyncTicket();
    if (pending > 0)
      try {
        if (sync != WALFile.FlushType.NO)
          awaitWALDurable(pending);
        else
          writeDeferredWALWrites();
      } catch (final IOException e) {
        throw new TransactionException("Cannot write the WAL of the group commits before writing transaction " + txId, e);
      }
    writeTransactionToWAL(pages, sync, txId, bufferChanges, false);
  }

  /**
   * The ticket of the last group-commit WAL record when it is not durable yet, 0 when every one is: what a page published
   * now must wait for before reaching its data file, since its transaction may have read any of those records.
   * <p>
   * The two reads are not atomic, and do not need to be because of one ordering this depends on: a group commit takes its ticket
   * when it queues its WAL record, BEFORE it publishes its pages or releases its file locks ({@link #queueTransactionToWAL}).
   * A transaction can depend on it only by reading those pages or taking those locks, so it reads a sequence that already
   * covers it. A change that publishes before taking the ticket breaks this.
   */
  public long getPendingWALSyncTicket() {
    final long written = walWriteSequence.get();
    return written > walDurableSequence ? written : 0;
  }

  /**
   * Queues the transaction's WAL record, which the next flush pass writes and flushes, after the caller released its file locks
   * (arcadedb.txWalGroupCommit). The caller must call {@link #awaitWALDurable(long)} with the ticket returned before it tells
   * anybody the transaction is committed, and outside its file locks, which is the point. The pages it publishes must carry
   * the ticket ({@link MutablePage#setWALSyncTicket(long)}), so none of them reaches its data file before its WAL record is
   * durable.
   *
   * @return the ticket of this record, always greater than 0
   */
  public long queueTransactionToWAL(final List<MutablePage> pages, final WALFile.FlushType sync, final long txId,
      final Binary bufferChanges) {
    final DeferredWALWrite write = new DeferredWALWrite(pages, sync, txId, bufferChanges);
    synchronized (deferredWALWrites) {
      deferredWALWrites.add(write);
      statsGroupCommits.incrementAndGet();
      return walWriteSequence.incrementAndGet();
    }
  }

  /**
   * Writes the queued WAL records, in the order they were queued, without flushing them. Their files join unsyncedWALFiles.
   * On a failure the record that failed and the ones after it go back to the head of the queue for the next pass: a record
   * is never skipped, at worst written twice, and recovery replays the second copy as already applied.
   *
   * @return the highest ticket written or flushed so far: every record up to it is written, its file in unsyncedWALFiles or
   *     flushed by an earlier pass
   */
  private long writeDeferredWALWrites() throws IOException {
    deferredWALWriteLock.lock();
    try {
      final long target;
      final DeferredWALWrite[] writes;
      synchronized (deferredWALWrites) {
        target = walWriteSequence.get();
        if (deferredWALWrites.isEmpty())
          return target;
        writes = deferredWALWrites.toArray(new DeferredWALWrite[0]);
        deferredWALWrites.clear();
      }

      for (int i = 0; i < writes.length; i++) {
        final DeferredWALWrite write = writes[i];
        try {
          final WALSyncFaultInjector injector = walSyncFaultInjector;
          if (injector != null)
            injector.beforeWrite(write.txId);
          writeTransactionToWAL(write.pages, write.sync, write.txId, write.buffer, true);
        } catch (final IOException e) {
          requeueDeferredWALWrites(writes, i);
          throw e;
        } catch (final RuntimeException e) {
          requeueDeferredWALWrites(writes, i);
          throw new IOException("Cannot write transaction " + write.txId + " to the WAL", e);
        }
      }
      return target;
    } finally {
      deferredWALWriteLock.unlock();
    }
  }

  /** Puts back the records from {@code from} on, at the head of the queue and in their order, for the next pass. */
  private void requeueDeferredWALWrites(final DeferredWALWrite[] writes, final int from) {
    synchronized (deferredWALWrites) {
      for (int j = writes.length - 1; j >= from; j--)
        deferredWALWrites.addFirst(writes[j]);
    }
  }

  /**
   * Returns once every WAL write up to {@code ticket} is on disk, flushing the WAL files that hold unflushed writes when
   * no flush already covers it. Every file with a pending write is flushed, not only the one this ticket wrote to: a
   * transaction may have read the pages of another, published but still unflushed in a different file, and must not be
   * durable without it - recovery would find a page version with the one before it missing.
   * <p>
   * The flushes are serialized, and that is the group commit: the commits that arrive while a flush runs wait for it, and
   * the first of them to find none running flushes once for all of them. A write that takes its ticket while a pass runs is
   * not covered by that pass (its target was read at the start) and waits for the next one: up to two flushes of latency,
   * the price of sharing them. There is no timeout: a flush that hangs holds every commit waiting for it, as an fsync that
   * hangs holds a commit without group commit.
   */
  public void awaitWALDurable(final long ticket) throws IOException {
    boolean interrupted = false;
    try {
      while (ticket > walDurableSequence) {
        final CountDownLatch running = walSyncInProgress.get();
        if (running != null) {
          // a flush is running: it may cover this ticket, and when it does not, the next pass is started below. Waiting on
          // the pass rather than on a lock releases every commit it covers at once: a monitor woke them one at a time
          try {
            running.await();
          } catch (final InterruptedException e) {
            // the WAL write is done and the flush is near: finish waiting, and give the interrupt back afterwards
            interrupted = true;
          }
          continue;
        }

        final CountDownLatch pass = new CountDownLatch(1);
        if (!walSyncInProgress.compareAndSet(null, pass))
          continue;
        try {
          if (ticket > walDurableSequence)
            syncUnsyncedWALFiles();
        } finally {
          walSyncInProgress.set(null);
          pass.countDown();
        }
      }
    } finally {
      if (interrupted)
        Thread.currentThread().interrupt();
    }
  }

  /**
   * A commit whose WAL record is queued by the group commit ({@link #queueTransactionToWAL}) reached its first columnar mark: no WAL
   * file holds the record yet, so none is dropped until {@link #queuedColumnarMarksEnded(long)} (spec 6.2, the queued twin of
   * {@link WALFile#columnarMarksStarted()}). Called before the pages are published.
   *
   * @return the retire epoch the commit is counted under: the caller passes it to the matching {@code queuedColumnarMarksEnded}
   */
  public long queuedColumnarMarksStarted() {
    while (true) {
      final long epoch = walRetireEpoch.get();
      final AtomicInteger counter = queuedColumnarMarks.computeIfAbsent(epoch, e -> new AtomicInteger());
      if (counter.incrementAndGet() > 0) {
        // counted before any retirement that followed: a file retired meanwhile must see this commit, so otherwise try again
        if (walRetireEpoch.get() == epoch)
          return epoch;
        counter.decrementAndGet();
      } else
        // the counter was pruned between the lookup and the increment: it is out of the map, the next lookup makes a new one
        counter.decrementAndGet();
    }
  }

  /** The second columnar mark of a commit of {@link #queuedColumnarMarksStarted()} ran, or the commit failed: called once, in a finally. */
  public void queuedColumnarMarksEnded(final long epoch) {
    queuedColumnarMarks.get(epoch).decrementAndGet();
  }

  /**
   * Moves a file to the inactive pool, stamping the retire epoch first: a commit with a queued record that started its marks before
   * this call may still land in the file, one that started after cannot, since the file is no longer written to (#11352).
   */
  private void addToInactivePool(final WALFile file) {
    file.setRetireEpoch(walRetireEpoch.incrementAndGet());
    inactiveWALFilePool.add(file);
  }

  /**
   * Whether a commit that started its marks before the file was retired is still between them. Also prunes the counters of past
   * epochs that reached zero, so the map holds the epochs with a commit in flight and the current one.
   */
  private boolean heldByQueuedColumnarMarks(final WALFile file) {
    final long current = walRetireEpoch.get();
    // the clamp is only a safety net: a file of the inactive pool always carries its stamp
    for (final Map.Entry<Long, AtomicInteger> entry : queuedColumnarMarks.headMap(Math.min(file.getRetireEpoch(), current + 1)).entrySet()) {
      final AtomicInteger counter = entry.getValue();
      if (counter.get() > 0)
        return true;
    }
    return false;
  }

  /** Removes the counters of epochs before the current one that no commit is in: a tombstone stops a late increment from using one. */
  private void pruneQueuedColumnarMarks() {
    final long current = walRetireEpoch.get();
    for (final Map.Entry<Long, AtomicInteger> entry : queuedColumnarMarks.headMap(current).entrySet())
      if (entry.getValue().compareAndSet(0, Integer.MIN_VALUE / 2))
        queuedColumnarMarks.remove(entry.getKey());
  }

  /**
   * Forces every open WAL file of the pool, active and retired, to the disk: once this returns, every transaction appended before the
   * call is durable whatever {@code arcadedb.txWalFlush} says. The columnar projections call it before each manifest publish (final
   * review B-I4), so a published projection is never more durable than the commits it holds. Never called on a database without a
   * COLUMNAR index. The files are listed under {@link #walMaintenanceLock} and {@link #walSlotLock}, which every move of a file from
   * a slot to the retired pool holds, so none is missed; they are forced after both are released, without any WAL file monitor (a
   * commit never waits for it), and only when something was appended since their last force ({@link WALFile#forceIfDirty()}).
   *
   * @throws IOException when an open file cannot be forced, now or at an earlier call (the failure sticks to the file)
   */
  public void forceWALFiles() throws IOException {
    // Group commit (#10509) queues a WAL record and writes it to its file only in the next flush pass, after the commit published its
    // pages: an apply pass may already hold those pages, so the queued records are written and flushed first, or the projection
    // published next could hold a commit no WAL file has
    final long pending = getPendingWALSyncTicket();
    if (pending > 0)
      awaitWALDurable(pending);
    final List<WALFile> files = new ArrayList<>();
    walMaintenanceLock.lock();
    try {
      synchronized (walSlotLock) {
        final WALFile[] active = activeWALFilePool;
        if (active != null)
          for (final WALFile file : active)
            if (file != null)
              files.add(file);
        files.addAll(Arrays.asList(inactiveWALFilePool.toArray(new WALFile[0])));
      }
    } finally {
      walMaintenanceLock.unlock();
    }
    for (final WALFile file : files)
      forceWALFile(file);
  }

  private void forceWALFile(final WALFile file) throws IOException {
    try {
      final WALSyncFaultInjector injector = walSyncFaultInjector;
      if (injector != null)
        injector.beforeSync(file);
      file.forceIfDirty();
    } catch (final IOException | RuntimeException e) {
      file.markForceFailed();
      retireFailedWALFile(file);
      throw e;
    }
  }

  /**
   * A WAL file whose force failed (round 3 Minor 2) leaves its slot at once, as an idle one does ({@link #releaseIdleWALFiles}): no
   * commit appends to it any more, and the housekeeping drops it after its pages are on disk and the data files synced, which is when
   * the projection publishes it held back can resume. Nothing when the file left its slot meanwhile.
   */
  private void retireFailedWALFile(final WALFile file) {
    walMaintenanceLock.lock();
    try {
      synchronized (walSlotLock) {
        final WALFile[] pool = activeWALFilePool;
        if (walPoolRetired || pool == null)
          return;
        for (int i = 0; i < pool.length; ++i)
          if (pool[i] == file) {
            pool[i] = null;
            file.setActive(false);
            addToInactivePool(file);
            LogManager.instance().log(this, Level.SEVERE, "WAL file '%s' of database '%s' failed an fsync: retired, no commit appends to it"
                + " any more", null, file, database.getName());
            return;
          }
      }
    } finally {
      walMaintenanceLock.unlock();
    }
  }

  /**
   * The WAL rule of a page write under group commit: returns once the WAL writes up to {@code ticket} are durable, counting
   * the page writes that had to wait for them.
   */
  public void awaitWALDurableForPageWrite(final long ticket) throws IOException {
    if (ticket <= walDurableSequence)
      return;
    statsGroupCommitPageWaits.incrementAndGet();
    awaitWALDurable(ticket);
  }

  /** One pass of the group commit's flush. Only one runs at a time: see {@link #awaitWALDurable(long)}. */
  private void syncUnsyncedWALFiles() throws IOException {
    final long start = System.nanoTime();
    // TAKEN BEFORE THE FILES ARE: every record with a ticket up to here is written, its file in unsyncedWALFiles, or was
    // flushed by an earlier pass. A file is removed BEFORE its flush, so a write landing meanwhile puts it back for the next
    // pass
    final long target = writeDeferredWALWrites();
    for (final WALFile file : new ArrayList<>(unsyncedWALFiles)) {
      unsyncedWALFiles.remove(file);
      try {
        final WALSyncFaultInjector injector = walSyncFaultInjector;
        if (injector != null)
          injector.beforeSync(file);
        file.syncIfUnsynced();
      } catch (final IOException | RuntimeException e) {
        // still owed (syncIfUnsynced raised the file's flags again, metadata request included): a later pass must not move
        // walDurableSequence past these writes without flushing them. The files after this one in the snapshot are still in
        // the set, since a file leaves it only right before its own flush. A later pass that succeeds does make them durable
        // and moves past them: safe, because the commit whose wait failed has fenced the database by then, so nothing new
        // commits on top and the failed commit itself was reported as failed
        unsyncedWALFiles.add(file);
        throw e;
      }
    }
    walDurableSequence = target;
    statsGroupSyncs.incrementAndGet();

    // every commit waiting for this pass waited this long too: say so when the disk is that slow
    final long elapsedMs = (System.nanoTime() - start) / 1_000_000;
    if (elapsedMs >= SLOW_GROUP_COMMIT_FLUSH_MS)
      LogManager.instance().log(this, Level.WARNING, "Group commit: a WAL flush of database '%s' took %dms, every commit waiting for it"
          + " waited as long", null, database.getName(), elapsedMs);
  }

  private void writeTransactionToWAL(final List<MutablePage> pages, final WALFile.FlushType sync, final long txId,
      final Binary bufferChanges, final boolean deferSync) {
    final long begin = System.currentTimeMillis();

    while (true) {
      final WALFile[] pool = activeWALFilePool;
      // A record whose flush is shared goes to the first file, not to its thread's: a shared flush has to flush every file
      // holding a pending write, and spreading the writes over the pool made each one flush up to a file per core (on macOS
      // each a full flush of the drive's cache, ~3.5ms). One pass writes them all, so nothing contends for the file
      final int slot = deferSync ? 0 : (int) (Thread.currentThread().threadId() % pool.length);

      // #10234: A SLOT HOLDS NO FILE UNTIL A COMMIT NEEDS ONE, OR AFTER THE HOUSEKEEPING RELEASED AN IDLE ONE. READ WITHOUT
      // walSlotLock: A FILE SEEN HERE IS SAFELY PUBLISHED, ITS PATH BEING FINAL AND ITS CHANNEL, LOCK AND STATE VOLATILE, AND
      // acquire() TAKES THE MONITOR OF THE FILE; A NULL IS READ AGAIN UNDER THE LOCK BY openWALFileForSlot(), AND A FILE THE
      // HOUSEKEEPING RETIRES MEANWHILE REFUSES THE WRITE (INACTIVE), SO THE COMMIT MOVES ON TO ANOTHER SLOT
      WALFile file = pool[slot];
      if (file == null)
        file = openWALFileForSlot(pool, slot);

      if (tryWriteTransactionToWALFile(file, pages, sync, txId, bufferChanges, deferSync))
        break;

      // #7768: this thread's own slot refused the write. Before sleeping on it, offer the transaction to the
      // other files in the pool. Any active WAL file can hold any transaction - recovery reads every
      // txlog_*.wal and merges them by txId (see checkIntegrity) - so the thread-id hash is a contention
      // spreader, not a constraint. Without this fallback a single slot that has gone permanently unusable
      // took down every thread congruent to it for the life of the database, and with the documented
      // arcadedb.txWalFiles=1 it took down the database's whole commit path.
      boolean writtenElsewhere = false;
      for (int i = 0; i < pool.length && !writtenElsewhere; ++i)
        if (i != slot && pool[i] != null)
          writtenElsewhere = tryWriteTransactionToWALFile(pool[i], pages, sync, txId, bufferChanges, deferSync);

      // AN EMPTY SLOT IS OPENED FOR THE FALLBACK TOO (#10234), BUT ONLY WHEN NO FILE ALREADY OPEN TOOK THE WRITE: WITH THE FILES
      // OPENED ON DEMAND, THE OTHER SLOTS ARE OFTEN ALL EMPTY, AND SKIPPING THEM WOULD LEAVE A COMMIT WHOSE OWN SLOT IS UNUSABLE
      // NOTHING TO FALL BACK TO; A TRANSIENT REFUSAL ON A MOSTLY IDLE DATABASE MUST NOT OPEN A FILE IN EVERY SLOT
      for (int i = 0; i < pool.length && !writtenElsewhere; ++i)
        if (i != slot && pool[i] == null)
          writtenElsewhere = tryWriteTransactionToWALFile(openWALFileForSlot(pool, i), pages, sync, txId, bufferChanges, deferSync);

      if (writtenElsewhere)
        break;

      if (System.currentTimeMillis() - begin > WRITE_WAL_TIMEOUT)
        // Name the condition actually observed. "Timeout on writing transaction to WAL" on its own reads as a
        // slow disk, which is what sent issue #7768 looking at storage latency instead of at a WAL pool whose
        // files were all refusing writes (#7768).
        throw new TransactionException(
            "Timeout on writing transaction " + txId + " to the WAL after " + WRITE_WAL_TIMEOUT
                + "ms: no file in the pool of " + pool.length + " accepted the write (" + describeWALFilePool(pool) + ")");

      try {
        Thread.sleep(10);
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        // Fail loud instead of returning as if the WAL write succeeded (#4938). Breaking out here let
        // commit2ndPhase publish the transaction's pages with NO WAL record: unrecoverable on crash, and later
        // transactions on the same pages would raise WALVersionGap during recovery. The interrupt flag is
        // restored above so the cancellation is still observable to the caller.
        throw new TransactionException("Interrupted while writing transaction " + txId + " to the WAL", e);
      }
    }
  }

  /**
   * Offers the transaction to one WAL file. Returns false - without writing - when the file is absent, is
   * being rotated out ({@code !active}) or has been closed; {@link WALFile#acquire} makes that decision under
   * the file's own monitor so the answer cannot race a concurrent close.
   * <p>
   * A REFUSAL is what the fallback in {@link #writeTransactionToWAL} is for; a THROW deliberately is not.
   * If the write itself fails - notably when {@code WALFile.reopenChannel} refuses because the file has
   * vanished from disk, which {@code acquire} rethrows as an unchecked {@code WALException} - that
   * propagates out of {@code writeTransactionToWAL} instead of quietly landing the transaction in a
   * different file. That is the intended scope boundary, not an oversight: a WAL file disappearing under a
   * live instance is the #7479 case, where something outside this process is mutating this database's
   * files, and the next housekeeping tick fences the whole database over it within a second. Writing MORE
   * data in the meantime, to any file, is the opposite of what that fence is for, so this one commit fails
   * loud. Only a cleanly refused slot - closed, absent or mid-rotation - is routed elsewhere.
   */
  private boolean tryWriteTransactionToWALFile(final WALFile file, final List<MutablePage> pages,
      final WALFile.FlushType sync, final long txId, final Binary bufferChanges, final boolean deferSync) {
    return file != null && file.acquire(() -> {
      if (deferSync && sync != WALFile.FlushType.NO) {
        file.writeTransactionToFile(database, pages, WALFile.FlushType.NO, file, txId, bufferChanges);
        // under the file's monitor, like the write: a retirement that closes the file flushes what is marked here
        file.markUnsynced(sync == WALFile.FlushType.YES_FULL);
        unsyncedWALFiles.add(file);
      } else
        file.writeTransactionToFile(database, pages, sync, file, txId, bufferChanges);
      return null;
    });
  }

  /**
   * Per-slot state of the WAL pool, for the timeout diagnostic in {@link #writeTransactionToWAL} (#7768).
   * Package-private so the diagnostic can be asserted on directly instead of by waiting out the 30s
   * {@code WRITE_WAL_TIMEOUT} that produces it.
   */
  static String describeWALFilePool(final WALFile[] pool) {
    final StringBuilder buffer = new StringBuilder();
    for (int i = 0; i < pool.length; ++i) {
      if (i > 0)
        buffer.append(", ");
      final WALFile file = pool[i];
      buffer.append(i).append('=');
      if (file == null)
        buffer.append("<none>");
      else
        buffer.append(file.getFilePath()).append(file.isOpen() ? "[open]" : "[CLOSED]").append(file.isActive() ? "" : "[inactive]");
    }
    return buffer.toString();
  }

  public void notifyPageFlushed(final MutablePage page) {
    // takeWALFile (not get) so the ack is released exactly once even when this races the file-dropped
    // flush branch or the dropped-file batch purge on the same page (#4928).
    final WALFile walFile = page.takeWALFile();
    if (walFile != null)
      walFile.notifyPageFlushed();
  }

  /**
   * #8139: the per-reopen lines are throttled (see {@code ChannelReopenLog}), so a recovery scan on an interrupted
   * thread reports how many channel reopens it went through once, when the scan is over.
   */
  private void reportRecoveryReopens(final WALFile[] recoveryFiles) {
    long reopens = 0;
    for (final WALFile file : recoveryFiles)
      if (file != null)
        reopens += file.getReopenCount();
    if (reopens > 0)
      LogManager.instance().log(this, Level.WARNING,
          "Recovery of database '%s' reopened WAL channels closed by a thread interrupt %d times", null, database, reopens);
  }

  /**
   * Replays the WAL files an unclean shutdown left behind, then gives this instance a fresh pool.
   * <p>
   * The files under replay are held in a private array and are never published as {@link #activeWALFilePool}. That
   * pool is what the housekeeping timer rotates and retires, and a reopened file has no pending flush
   * acknowledgements, which to the timer means "every page reached the disk, drop it". Adopting the replay input
   * into the pool let a tick during a long recovery rotate a file past {@link #MAX_LOG_FILE_SIZE} and delete it: the
   * loop then read the next transaction from the empty replacement, took it for the end of the log and finished
   * "successfully" without replaying the rest, and a tick after a failed replay deleted the input the next open
   * needed. The recovery also runs under {@link #walMaintenanceLock}, so no pass can observe the pool half replaced.
   * <p>
   * Only a replay that has applied every transaction lets its input go. It drops the files once the replayed pages are
   * fsynced and the columnar recovery set names the pages the replay marked (spec 6.5), and when either fails (#8626) it
   * retires them into the inactive pool instead, where the housekeeping pass drops them after a later fsync and persist
   * succeed: by then there is nothing left in them to replay.
   */
  public void checkIntegrity() {
    walMaintenanceLock.lock();
    try {
      recoverWALFiles();
    } finally {
      walMaintenanceLock.unlock();
    }
  }

  private void recoverWALFiles() {
    LogManager.instance().log(this, Level.WARNING, "Started recovery of database '%s'", null, database);
    boolean completed = false;
    // Set once the input is dropped, moved aside as .corrupt or retired into the inactive pool: no longer this replay's.
    boolean inputReleased = false;
    boolean walKeptForFsync = false;
    // the replay's pages were synced, but the columnar recovery set naming them could not be written (final review B-C1)
    boolean walKeptForRecoverySet = false;
    WALFile[] recoveryFiles = null;

    try {
      // OPEN EXISTENT WAL FILES
      final File dir = new File(database.getDatabasePath());
      final File[] walFiles = dir.listFiles((dir1, name) -> name.endsWith(".wal"));

      if (walFiles == null || walFiles.length == 0) {
        LogManager.instance().log(this, Level.WARNING, "Recovery not possible because no WAL files were found");
        completed = true;
        return;
      }

      // The files of the pool this instance opened are in the scan above and are replayed with the rest. Closing them
      // (a slot can be empty when its file could not be created) leaves the pool with nothing any writer or any
      // housekeeping pass can use until createWALFilePool() below replaces it.
      if (activeWALFilePool != null)
        for (final WALFile file : activeWALFilePool) {
          if (file == null)
            continue;
          try {
            file.close();
          } catch (final IOException e) {
            // IGNORE IT
          }
        }

      recoveryFiles = new WALFile[walFiles.length];
      boolean foreignlyLockedFileDetected = false;
      for (int i = 0; i < walFiles.length; ++i) {
        try {
          recoveryFiles[i] = openWALFileForRecovery(database.getDatabasePath() + File.separator + walFiles[i].getName());
        } catch (final FileNotFoundException e) {
          LogManager.instance().log(this, Level.SEVERE, "Error on WAL file management for file '%s'", e,
              database.getDatabasePath() + walFiles[i].getName());
          continue;
        }

        // #7479: these are meant to be this same database's own leftover WAL files from its last,
        // unclean shutdown - nothing else should still have them open. One that is anyway means another
        // process/instance is sharing this directory right now, and replaying WAL it may be concurrently
        // appending to or rotating is exactly the corruption this issue is about.
        if (!recoveryFiles[i].acquiredLock()) {
          LogManager.instance().log(this, Level.SEVERE,
              "Recovery aborted for database '%s': WAL file '%s' is still open by another process or database "
                  + "instance", null, database, recoveryFiles[i]);
          foreignlyLockedFileDetected = true;
        }
      }

      if (foreignlyLockedFileDetected) {
        // Unlike the corrupt-transaction/version-gap aborts below, these files are not this instance's to
        // rename aside as ".corrupt": the one that failed the lock check legitimately belongs to another
        // live instance right now, and the rest are this database's own untouched recovery source that a
        // future, uncontested open must still be able to replay - not evidence of corruption. Close every
        // handle this scan opened (releasing whatever lock this instance did acquire on the others) and
        // refuse the open outright (review on #7502) rather than leaving this array as the live pool and
        // letting the open proceed: createWALFilePool() giving this instance a fresh, safe-looking pool
        // would not stop it from also writing brand-new transactions to the very data files the other,
        // still-unaccounted-for instance is presently mutating - the corruption this whole issue is about.
        for (final WALFile file : recoveryFiles) {
          if (file == null)
            continue;
          try {
            file.close();
          } catch (final IOException e) {
            LogManager.instance().log(this, Level.WARNING, "Error on closing WAL file '%s'", e, file);
          }
        }
        throw new LockException(
            "Database '" + database.getName() + "' cannot complete recovery: another process or database instance "
                + "is writing to its WAL files");
      }

      if (recoveryFiles.length > 0) {
        long lastTxId = -1;
        boolean walGapDetected = false;

        recoveryPageVersions = collectWALPageVersions(recoveryFiles);
        recoveryAppliedPages.clear();
        recoveryGapWarnedPages.clear();
        recoveryChainGaps.clear();
        recoveryPendingRepairs.clear();
        recoveryPendingRepairBytes = 0;
        recoveryDictionaryChanged = false;
        recoveryChainProbes = 0;
        recoveryPageWrites = 0;

        final WALFile.WALTransaction[] walPositions = new WALFile.WALTransaction[recoveryFiles.length];
        for (int i = 0; i < recoveryFiles.length; ++i) {
          final WALFile file = recoveryFiles[i];
          // A slot whose WALFile constructor threw FileNotFoundException above never got one (pre-existing
          // gap, found in review on #7502): nothing left to replay from it, but leaving it null unguarded
          // crashed this loop with an unrelated NullPointerException instead of just skipping it.
          if (file == null)
            continue;
          walPositions[i] = file.getFirstTransaction();
          // A torn first record followed by intact transactions is corruption, not a clean empty/EOF file:
          // stopping silently would drop committed data (issue #4508). Abort recovery and preserve the WAL.
          if (walPositions[i] == null && file.findNextValidTransactionPosition(0) >= 0) {
            LogManager.instance().log(this, Level.SEVERE,
                "Recovery aborted for database '%s': corrupt transaction record at the start of WAL file '%s' followed by valid transactions. WAL files have been preserved for manual inspection. No further transactions will be replayed.",
                null, database, file);
            walGapDetected = true;
          }
        }

        while (!walGapDetected) {
          int lowerTx = -1;
          long lowerTxId = -1;

          for (int i = 0; i < walPositions.length; ++i) {
            final WALFile.WALTransaction walTx = walPositions[i];
            if (walTx != null) {
              if (lowerTxId == -1 || walTx.txId < lowerTxId) {
                lowerTxId = walTx.txId;
                lowerTx = i;
              }
            }
          }

          if (lowerTxId == -1)
            // FINISHED
            break;

          try {
            ownWALReplayThread = Thread.currentThread();
            try {
              applyChanges(walPositions[lowerTx], Collections.emptyMap(), false);
            } finally {
              ownWALReplayThread = null;
            }
            // Only advance lastTxId after a successful apply, otherwise a failed transaction
            // would wrongly increment the next-tx counter past data that was never written.
            // The HIGHEST applied id, not the last one (#9795): a WAL file does NOT hold its transactions in txId
            // order. The id is allocated at the end of commit1stPhase and the record appended in phase 2, and two
            // transactions sharing no file have no lock between those points, so the second id can be appended first
            // into the same file (always with a single-file pool, on a thread-id hash collision otherwise). This
            // merge then emits [6, 5] as 6, 5. It cannot reverse a CONFLICTING pair: the lock on their shared file
            // (TransactionContext.lockFilesInOrder in commit1stPhase, released by unlockFilesInOrder when the commit
            // ends) is held across the WAL append, so the lower id is appended before the higher one is allocated.
            if (lowerTxId > lastTxId)
              lastTxId = lowerTxId;
          } catch (WALVersionGapException e) {
            LogManager.instance().log(this, Level.SEVERE,
                "Recovery aborted for database '%s': version gap in WAL (txId=%d). WAL files have been preserved for manual inspection. No further transactions will be replayed.",
                null, database, lowerTxId);
            walGapDetected = true;
            break;
          } catch (final SerializationException | IllegalArgumentException | IndexOutOfBoundsException e) {
            // The replay threw on what the pages hold: a torn page whose bytes no longer decode, or a change outside the page
            // (issue #11280). Escaping failed the open and left the WAL in place to be replayed against the same pages at every
            // restart: a crash loop. It is the same verdict as a version gap: stop, preserve the WAL aside and report the recovery
            // incomplete, so the open completes and a node with another copy (an HA node) quarantines and resyncs the database.
            // Any other failure (an I/O error, an injected one) says nothing about the pages and still escapes, WAL kept for a retry
            LogManager.instance().log(this, Level.SEVERE,
                "Recovery aborted for database '%s': replaying the WAL (txId=%d) failed on what the pages hold. WAL files have been preserved with the '.corrupt' extension for manual inspection. No further transactions will be replayed: a standalone node can only recover them by hand or from a backup, an HA node re-installs the database from its leader.",
                e, database, lowerTxId);
            walGapDetected = true;
            break;
          }

          final WALFile walFile = recoveryFiles[lowerTx];
          final long nextPos = walPositions[lowerTx].endPositionInLog;
          final WALFile.WALTransaction nextTx = walFile.getTransaction(nextPos);
          if (nextTx == null && walFile.findNextValidTransactionPosition(nextPos) >= 0) {
            // A record is corrupt but intact transactions follow it: stopping here would silently drop
            // committed data. Abort recovery and preserve the WAL files for manual inspection (issue #4508).
            LogManager.instance().log(this, Level.SEVERE,
                "Recovery aborted for database '%s': corrupt transaction record in WAL file '%s' at offset %d followed by valid transactions. WAL files have been preserved for manual inspection. No further transactions will be replayed.",
                null, database, walFile, nextPos);
            walGapDetected = true;
            break;
          }
          walPositions[lowerTx] = nextTx;
        }

        // #12225: A REPLAY THAT STOPPED BEFORE THE ENTRY ENDING A REPAIRED CHAIN STILL WRITES THE REPAIRS, BEFORE THE FSYNC BELOW
        // AND BEFORE ITS WAL IS DROPPED OR MOVED ASIDE, EXACTLY AS WHEN EACH REPAIR WROTE THE PAGE ITSELF
        writePendingRecoveryRepairs();

        if (!reloadRecoveredDictionary())
          walGapDetected = true;

        reportRecoveryReopens(recoveryFiles);

        // Only update the next-tx counter if recovery actually applied a transaction. When
        // lastTxId is still -1 the counter must keep the persistedLastTxId value loaded by the
        // constructor; overwriting it with 0 would lose recency and risk transaction-id reuse.
        // Never move it backwards either (#9795): the marker the constructor loaded, persisted by a clean close or by
        // a runtime WAL rotation, can be past everything left in the WAL. A rotation drops a file holding the newest
        // ids while another file still holds older ones, or a commit that took its id before the rotation appends to
        // the new file after it: replaying only those would hand out again ids that are already durable.
        if (lastTxId != -1) {
          transactionIds.accumulateAndGet(lastTxId + 1, Math::max);
          // Reconstructed from real evidence (replayed WAL transactions), regardless of what the
          // constructor found (or didn't) in the persisted marker.
          recencySignalReliable = true;
        }

        if (!walGapDetected) {
          // #8626: THE REPLAY WROTE ITS PAGES STRAIGHT TO THE FILES, SO THEY ARE IN THE OS PAGE CACHE ONLY: FORCE THEM
          // BEFORE THE WAL THAT IS THEIR ONLY DURABLE COPY GOES AWAY, EXACTLY AS A CLEAN CLOSE AND A WAL ROTATION DO.
          // DROPPING IT FIRST LEFT A WINDOW, UP TO THE NEXT CLEAN CLOSE, WHERE A POWER LOSS LOST THE RECOVERED DATA
          // SPEC 6.5 (FINAL REVIEW B-C1): THE COLUMNAR RECOVERY SET IS PERSISTED BEFORE THE REPLAYED WAL GOES, AS BEFORE ANY RUNTIME DROP:
          // THE PAGES THE REPLAY MARKED ARE OTHERWISE KNOWN TO THE TRACKERS IN MEMORY ONLY, AND A SECOND CRASH BEFORE THEIR FLUSH WOULD
          // LOAD A STALE PROJECTION AS EXACT. A DATABASE WITH NO COLUMNAR INDEX WRITES NOTHING HERE
          final boolean dataSynced = syncReplayedDataFiles();
          if (dataSynced && persistColumnarRecoverySet()) {
            // REMOVE ALL WAL FILES
            for (final WALFile file : recoveryFiles) {
              if (file == null)
                continue;
              try {
                file.drop();
                LogManager.instance().log(this, Level.FINE, "Dropped WAL file '%s'", null, file);
              } catch (final IOException e) {
                LogManager.instance().log(this, Level.SEVERE, "Error on dropping WAL file '%s'", e, file);
              }
            }
          } else {
            // #4934: THE FSYNC FAILED, SO THE REPLAYED PAGES MAY NEVER REACH THE DISK. KEEP THE WAL: RETIRED INTO THE
            // INACTIVE POOL, IT IS DROPPED BY THE WAL ROTATION ONLY AFTER A LATER FSYNC SUCCEEDS, AND A CLOSE WHOSE FSYNC
            // FAILS TOO PRESERVES IT WITH THE LOCK FILE SO THE NEXT OPEN REPLAYS IT AGAIN
            // THE SAME WHEN THE COLUMNAR RECOVERY SET CANNOT BE WRITTEN: THE HOUSEKEEPING PASS PERSISTS IT AGAIN BEFORE ITS DROP
            walKeptForRecoverySet = dataSynced;
            if (dataSynced)
              LogManager.instance().log(this, Level.SEVERE,
                  "Cannot persist the columnar recovery set of database '%s' after recovery: keeping its WAL files until it is written",
                  null, database);
            else
              LogManager.instance().log(this, Level.SEVERE,
                  "Cannot fsync the data files of database '%s' after recovery: keeping its WAL files until an fsync succeeds",
                  null, database);
            // Replayed in full, so from here the files belong to the housekeeping pass, which drops them once an fsync
            // succeeds: they stay open and locked like any other retired WAL file.
            for (final WALFile file : recoveryFiles)
              if (file != null) {
                file.setActive(false);
                addToInactivePool(file);
              }
            walKeptForFsync = true;
          }
        } else {
          // Close WAL files without deleting: preserve for manual inspection after gap detection.
          // #4958: renamed to '<name>.corrupt' so the next open can neither adopt a preserved file as an
          // active WAL (appending new transactions after the corrupt content) nor re-scan and re-abort on
          // it at every recovery. Recovery is aborted for ALL the files (no further transaction will ever
          // be replayed from them), so all of them are moved aside.
          for (final WALFile file : recoveryFiles) {
            if (file == null)
              continue;
            try {
              file.close();
            } catch (final IOException e) {
              LogManager.instance().log(this, Level.WARNING, "Error on closing WAL file '%s'", e, file);
            }
            final File walFile = new File(file.getFilePath());
            if (walFile.exists())
              try {
                // Files.move (vs File.renameTo, which just returns false) fails with a cause and performs an
                // atomic rename where the filesystem supports it. Best-effort semantics preserved: log and continue.
                // REPLACE_EXISTING (#5063): a prior ABORTED recovery can leave a same-named
                // .corrupt file behind; without it the move throws FileAlreadyExistsException and the original
                // .wal stays in place, re-scanned and re-aborted on every restart - the exact loop this breaks.
                // The stale .corrupt it replaces is evidence from the SAME file's earlier failed attempt.
                Files.move(walFile.toPath(), walFile.toPath().resolveSibling(walFile.getName() + ".corrupt"),
                    StandardCopyOption.REPLACE_EXISTING);
              } catch (final IOException e) {
                LogManager.instance().log(this, Level.WARNING,
                    "Error on renaming preserved WAL file '%s' to '%s.corrupt'", e, walFile, walFile.getName());
              }
          }
          LogManager.instance().log(this, Level.SEVERE,
              "WAL files for database '%s' have been preserved in '%s' with the '.corrupt' extension for manual inspection.",
              null, database, database.getDatabasePath());
        }
        inputReleased = true;
        createWALFilePool();
        database.getPageManager().removeAllReadPagesOfDatabase(database);
        completed = !walGapDetected;
      }
    } catch (final RuntimeException | Error e) {
      // A failure after the input was released (creating the new pool, say) leaves nothing unreplayed to protect.
      if (!inputReleased)
        recoveryInputUnreplayed = true;
      throw e;
    } finally {
      recoveryPageVersions = null;
      recoveryAppliedPages.clear();
      recoveryGapWarnedPages.clear();
      recoveryChainGaps.clear();
      // Not written on an escaping failure: the WAL is kept as it was found, and the next open repairs the pages again
      recoveryPendingRepairs.clear();
      recoveryPendingRepairBytes = 0;
      // A replay that did not release its input (an exception escaped first) leaves it exactly as it found it: closed,
      // not deleted, so the next open replays it again.
      if (recoveryFiles != null && !inputReleased)
        for (final WALFile file : recoveryFiles)
          if (file != null && file.isOpen())
            try {
              file.close();
            } catch (final IOException e) {
              LogManager.instance().log(this, Level.WARNING, "Error on closing WAL file '%s'", e, file);
            }

      if (!completed)
        // Sticky: a later pass that finds no WAL left to replay says nothing about what the aborted one skipped
        lastRecoveryIncomplete = true;
      if (!completed)
        LogManager.instance().log(this, Level.WARNING, "Recovery of database '%s' did not complete", null, database);
      else if (walKeptForFsync)
        LogManager.instance().log(this, Level.WARNING,
            walKeptForRecoverySet ?
                "Recovery of database '%s' completed, its WAL files are kept until the columnar recovery set is written" :
                "Recovery of database '%s' completed, its WAL files are kept until an fsync of the data files succeeds", null, database);
      else
        LogManager.instance().log(this, Level.WARNING, "Recovery of database '%s' completed", null, database);
    }
  }

  /**
   * Whether the latest crash recovery of this instance did not replay every transaction (issue #11250): the WAL had a gap,
   * so recovery stopped and the files were preserved, or an exception escaped the replay. {@code false} when no recovery ran
   * or the last one completed.
   */
  public boolean isLastRecoveryIncomplete() {
    return lastRecoveryIncomplete;
  }

  private static long pageKey(final int fileId, final int pageNumber) {
    return ((long) fileId << 32) | (pageNumber & 0xFFFFFFFFL);
  }

  /**
   * Reads every WAL file once, ahead of the replay, and records which versions of which pages they hold (#11151).
   * A transaction that cannot be read ends that file's scan: the replay loop owns the handling of corrupt records.
   */
  private static Map<Long, IntHashSet> collectWALPageVersions(final WALFile[] files) {
    final Map<Long, IntHashSet> versions = new HashMap<>();
    for (final WALFile file : files) {
      if (file == null)
        continue;
      WALFile.WALTransaction tx = file.getFirstTransaction();
      while (tx != null) {
        for (final WALFile.WALPage page : tx.pages)
          versions.computeIfAbsent(pageKey(page.fileId, page.pageNumber), k -> new IntHashSet())
              .add((int) page.currentPageVersion);
        tx = file.getTransaction(tx.endPositionInLog);
      }
    }
    return versions;
  }

  /**
   * Whether a WAL entry of a page, older than the page found on disk during crash recovery, has to be re-applied as a repair
   * (#11151). A page flush spans many disk sectors and the version header sits in the first, so a power loss can persist the
   * version of the LAST flush while the sectors behind it keep older content. Async flush coalesces several committed versions
   * into one write, so the bytes an intermediate version changed can be among the stale ones, and skipping every entry older
   * than the disk version (what the replay did) left them stale for good. For the schema dictionary that is a name that no
   * longer resolves, or resolves to another one.
   * <br>
   * It is safe only when the WAL holds EVERY version after this entry up to the one on disk: the replay then ends on the last
   * writer of each byte, exactly as the commits did. An entry followed by a gap would overwrite bytes that a later version,
   * whose WAL file was dropped after a successful fsync (so it is durable), had changed.
   * <br>
   * Returns a version after {@code entryVersion}, up to {@code diskVersion}, that the WAL being replayed holds no entry of for the
   * page (the first one while the page has not been warned about yet, see {@link #warnOlderEntryWithGap}): 0 when the chain is
   * complete (the entry is a repair candidate), -1 when the question does not apply (not a crash recovery replay, or the replay
   * already applied an entry to the page).
   */
  private long firstMissingChainVersion(final int fileId, final int pageNumber, final long entryVersion, final long diskVersion) {
    final Map<Long, IntHashSet> versions = recoveryPageVersions;
    final long key = pageKey(fileId, pageNumber);
    if (versions == null || recoveryAppliedPages.contains(key))
      return -1;
    final IntHashSet pageVersions = versions.get(key);
    if (pageVersions == null)
      return -1;

    // #12225: THE CHAIN OF A PAGE IS THE SAME FOR EVERY ONE OF ITS OLDER ENTRIES, SO IT IS WALKED ONCE, DOWN FROM THE DISK VERSION
    // TO THE HIGHEST VERSION THE WAL HOLDS NO ENTRY OF (0 WHEN IT HOLDS THEM ALL). WALKING IT AGAIN UP FROM EACH ENTRY COST V^2/2
    // LOOKUPS FOR A PAGE WITH V VERSIONS IN THE WAL: MINUTES FOR A TIMESERIES SHARD PAGE AFTER 160,000 ONE-ROW COMMITS
    long[] chain = recoveryChainGaps.get(key);
    if (chain == null || chain[0] != diskVersion) {
      long highestMissing = diskVersion;
      while (highestMissing > 0 && containsChainVersion(pageVersions, highestMissing))
        --highestMissing;
      chain = new long[] { diskVersion, highestMissing };
      recoveryChainGaps.put(key, chain);
    }

    // EVERY VERSION AFTER THE ENTRY UP TO THE ONE ON DISK IS IN THE WAL
    if (chain[1] <= entryVersion)
      return 0;

    // ONLY THE WARNING READS WHICH VERSION IS MISSING, ONCE PER PAGE: AFTER IT ANY MISSING VERSION ABOVE THE ENTRY ANSWERS. THE WALK
    // UP BELOW THEREFORE RUNS ONCE PER PAGE AND REPLAY, AT MOST AS MANY LOOKUPS AS THE PAGE HAS VERSIONS IN THE WAL: THE CALLER WARNS
    // ON EVERY RESULT ABOVE 0, AND THE WARNING ADDS THE PAGE TO recoveryGapWarnedPages WHETHER IT LOGS OR NOT
    if (recoveryGapWarnedPages.contains(key))
      return chain[1];
    for (long v = entryVersion + 1; v < chain[1]; ++v)
      if (!containsChainVersion(pageVersions, v))
        return v;
    return chain[1];
  }

  private boolean containsChainVersion(final IntHashSet pageVersions, final long version) {
    ++recoveryChainProbes;
    return pageVersions.contains((int) version);
  }

  /**
   * Reports, once per page, a skipped older WAL entry whose chain up to the version on disk has a gap (#11152). It is not told
   * from a benign skip by anything the replay can see: the missing version may have been flushed and its WAL file dropped
   * after the fsync (nothing to repair), or the page may be torn and now beyond repair from this WAL. Either way somebody
   * investigating a page whose content disagrees with its neighbours needs to find the page in the log, so it is a WARNING.
   */
  private void warnOlderEntryWithGap(final PageId pageId, final long entryVersion, final long diskVersion, final long missing) {
    if (recoveryGapWarnedPages.add(pageKey(pageId.getFileId(), pageId.getPageNumber())))
      LogManager.instance().log(this, Level.WARNING,
          "Crash recovery skipped the WAL entry v.%d of page %s, older than the page on disk (v.%d), and cannot repair the page from the WAL: "
              + "v.%d of it is not in the WAL. If it was flushed before its WAL file was dropped this is expected; if the page was torn "
              + "by a power loss, its content can be stale (a per-page checksum, #11157, would tell)", null, entryVersion, pageId,
          diskVersion, missing);
  }

  /**
   * Writes the repaired images held back (#12225): those whose chain the replay did not reach the end of (it stopped first, on a
   * version gap or a corrupt record, every exit of its loop goes through here), or all of them when they exceed
   * {@link #recoveryPendingRepairsMaxBytes}. The file of a held page existed when the page was repaired; the check only keeps a
   * file that is gone by now from failing the write.
   * <br>
   * A failed write throws a {@link WALException}, which neither {@link #applyChanges} nor the replay loop catches: it escapes
   * {@link #recoverWALFiles} before the input is released, so the WAL is kept as it was found and the next open repairs the pages
   * again from it. The images not written yet are dropped then, with the rest of the replay state, in its finally block.
   */
  private void writePendingRecoveryRepairs() {
    if (recoveryPendingRepairs.isEmpty())
      return;
    try {
      for (final MutablePage repaired : recoveryPendingRepairs.values()) {
        final int fileId = repaired.getPageId().getFileId();
        if (database.getFileManager().existsFile(fileId))
          writeRecoveredPage((PaginatedComponentFile) database.getFileManager().getFile(fileId), repaired);
      }
    } catch (final IOException e) {
      throw new WALException("Cannot write the pages repaired by the recovery of database '" + database.getName() + "'", e);
    }
    recoveryPendingRepairs.clear();
    recoveryPendingRepairBytes = 0;
  }

  /**
   * Reads the schema dictionary again from the pages the replay wrote, once for the whole replay, whether it applied every
   * transaction or stopped before the end. After {@link #writePendingRecoveryRepairs}, which writes the last of those pages.
   *
   * @return false when the pages do not decode, the same verdict as an entry the replay could not apply (issue #11280)
   */
  private boolean reloadRecoveredDictionary() {
    if (!recoveryDictionaryChanged)
      return true;
    try {
      reloadDictionary();
      return true;
    } catch (final SerializationException | IllegalArgumentException | IndexOutOfBoundsException e) {
      LogManager.instance().log(this, Level.SEVERE,
          "Recovery aborted for database '%s': the pages of the schema dictionary cannot be read after the replay of the WAL. WAL files have been preserved with the '.corrupt' extension for manual inspection: a standalone node can only recover them by hand or from a backup, an HA node re-installs the database from its leader.",
          e, database);
      return false;
    }
  }

  private void reloadDictionary() {
    try {
      database.getSchema().getDictionary().reload();
    } catch (final IOException e) {
      throw new SchemaException("Unable to update dictionary after transaction commit", e);
    }
  }

  /**
   * Throws what {@link MutablePage#writeByteArray(int, byte[])} would throw for the first segment of an entry that does not fit
   * the page, before any of them is written (#12225).
   */
  private static void checkSegmentsFitThePage(final WALFile.WALTransaction tx, final int firstSegment, final int lastSegment,
      final int physicalPageSize) {
    for (int k = firstSegment; k < lastSegment; ++k) {
      final WALFile.WALPage segment = tx.pages[k];
      if (segment.changesFrom < 0)
        throw new IllegalArgumentException("Invalid position " + segment.changesFrom);
      final long end = (long) segment.changesFrom + segment.currentContent.size();
      if (end > physicalPageSize)
        throw new IllegalArgumentException("Cannot write outside the page space (" + end + ">" + physicalPageSize + ")");
    }
  }

  /** Writes a page the crash recovery repaired and publishes its image to the read cache, as the replay does for an applied one. */
  private void writeRecoveredPage(final PaginatedComponentFile file, final MutablePage page) throws IOException {
    final PageManager pageManager = database.getPageManager();
    final int stripe = pageManager.beginVersionPublication(page.getPageId());
    try {
      pageManager.writePageWithLock(file, page);
      pageManager.putPageInReadCache(new CachedPage(page, true));
    } finally {
      pageManager.endVersionPublication(stripe);
    }
    ++recoveryPageWrites;
  }

  /**
   * Forces the pages the replay wrote straight to the data files before the WAL that is their only durable copy goes
   * away (#8626). Package-visible so a test can fail it without breaking a real data file.
   */
  boolean syncReplayedDataFiles() {
    return database.getFileManager().syncFiles();
  }

  /**
   * Opens one WAL file for replay. Package-visible so a test can fail or instrument the first read of a real replay
   * without replacing the recovery loop.
   */
  WALFile openWALFileForRecovery(final String path) throws FileNotFoundException {
    return new WALFile(path);
  }

  /**
   * Point-in-time view of every commit-lock currently HELD on this database: the file, its owner, when
   * it was acquired, how long it has been held and how many transactions are queued behind it.
   * <p>
   * Exposed because the lock table is otherwise unreachable from outside this class — {@code toString()}
   * renders it, but only as a debug string a caller would have to parse. Locks have no lease: a resource
   * is released by its owner or not at all, and the abandoned-lock sweep reclaims one only after the
   * owning thread has DIED, so a lock leaked by a live-but-stuck thread is held until the process
   * restarts. This is what lets an operator see that happening instead of inferring it from a wave of
   * {@link com.arcadedb.exception.LockTimeoutException}s and restarting blind.
   * <p>
   * Returns a snapshot of rendered values, deliberately NOT the {@link LockManager}: diagnostics must be
   * able to read the lock table without being able to unlock anything.
   *
   * @return one entry per held file, empty when nothing is locked (the normal, healthy state)
   */
  public List<LockManager.LockStats> getLockStats() {
    return fileIdsLockManager.statsSnapshot();
  }

  /**
   * <b>Must stay lock-free, and must stay callable after {@link #close} (#5636.)</b> {@code Profiler} reads this
   * under its own monitor, including from {@code unregisterDatabase} on the close path - which runs AFTER this
   * manager is closed - so it has to tolerate a retired WAL pool (it does, via the null guard below) and must never
   * take a WAL or page lock, which would deadlock against a thread waiting on the Profiler monitor.
   */
  public Map<String, Object> getStats() {
    final Map<String, Object> map = new HashMap<>();
    map.put("logFiles", logFileCounter.get());

    // #4958: compute a SNAPSHOT of the totals. The previous code folded each active file's cumulative
    // counters into the long-lived accumulators on every call, so the numbers inflated with polling
    // frequency and were double-counted again when the file was retired in cleanWALFiles(). The
    // accumulators are only mutated at file retirement; here the active files' current counters are
    // added on the fly without persisting them. Also guards the read-only case (no active pool).
    long pagesWritten = statsPagesWritten.get();
    long bytesWritten = statsBytesWritten.get();
    long forcedWrites = statsForcedWrites.get();

    final WALFile[] pool = activeWALFilePool;
    if (pool != null)
      for (final WALFile file : pool)
        if (file != null) {
          final Map<String, Object> stats = file.getStats();
          pagesWritten += (Long) stats.get("pagesWritten");
          bytesWritten += (Long) stats.get("bytesWritten");
          forcedWrites += (Long) stats.get("forcedWrites");
        }

    map.put("pagesWritten", pagesWritten);
    map.put("bytesWritten", bytesWritten);
    // commits that forced their WAL record in their own write (txWalFlush 1 or 2 without a group commit, issue #11746)
    map.put("forcedWALWrites", forcedWrites);
    // group commit: how many commits deferred their WAL flush, and how many flushes served them
    map.put("groupCommits", statsGroupCommits.get());
    map.put("groupCommitSyncs", statsGroupSyncs.get());
    // page writes that found their WAL not durable yet and had to wait for, or run, a flush first
    map.put("groupCommitPageWaits", statsGroupCommitPageWaits.get());
    // the commit file locks (#10509): releases and the time they were held, hand-offs to a waiting commit and the time from
    // the release to that commit running. Their averages are what a queue of commits on one type grows on
    map.put("commitLockHolds", fileIdsLockManager.getHolds());
    map.put("commitLockHoldNanos", fileIdsLockManager.getHoldNanos());
    map.put("commitLockHandOffs", fileIdsLockManager.getHandOffs());
    map.put("commitLockHandOffNanos", fileIdsLockManager.getHandOffNanos());
    return map;
  }

  /**
   * Applies a replicated or recovered transaction to the data files. Runs under the SHARED side of
   * {@link #getApplyLock()} so a point-in-time snapshot's t0 barrier (#6075) can exclude it wholesale: this writer
   * goes to the files outside the flush pipeline, so a multi-page apply straddling t0 would leave the snapshot
   * holding part of a transaction.
   */
  public boolean applyChanges(final WALFile.WALTransaction tx, final Map<Integer, Integer> bucketRecordDelta,
      final boolean ignoreErrors) {
    return applyChanges(tx, bucketRecordDelta, null, ignoreErrors);
  }

  /**
   * Same as {@link #applyChanges(WALFile.WALTransaction, Map, boolean)}, for a transaction that also carries what it did to
   * the BM25 corpus counters of the full-text indexes it wrote (issue #10018). They are folded exactly like the bucket record
   * counters: only when the entry advanced a page, so a replay of an entry already applied does not count it twice.
   *
   * @param corpusDeltas the net effect per logical full-text index, or null when the entry carries none. The WAL of the node
   *                     itself carries none: after a crash the pages are restored by the recovery replay (which passes null)
   *                     and the counters can lag them until the first search's drift check runs, which is how they already
   *                     behaved. The persisted counters are a close-time estimate, not part of the log
   */
  public boolean applyChanges(final WALFile.WALTransaction tx, final Map<Integer, Integer> bucketRecordDelta,
      final List<FullTextCorpusDeltas.CorpusDelta> corpusDeltas, final boolean ignoreErrors) {
    final int applied;
    try {
      applied = applyChangesUnderLocks(tx, bucketRecordDelta, corpusDeltas, ignoreErrors);
    } catch (final RuntimeException | Error e) {
      // The pages of an entry are written one by one, so one that fails part-way may have published some: the views hear of it as of
      // an entry that advanced a page, which costs one rebuild at most. The failure that propagates is the apply's own
      try {
        GraphAnalyticalViewRegistry.onTransactionApplied(database, tx);
      } catch (final RuntimeException notifyFailure) {
        e.addSuppressed(notifyFailure);
      }
      throw e;
    }
    // An entry applied as pages runs no record listener, so the graph analytical views hear of it here: after every lock is
    // released, and before the caller reports the entry applied (issue #12250). An entry already held changes nothing they serve
    if ((applied & APPLIED_NEW_CONTENT) != 0)
      GraphAnalyticalViewRegistry.onTransactionApplied(database, tx);
    return (applied & APPLIED_PAGES) != 0;
  }

  /** The apply itself, under the shared apply lock and the locks of the buckets with an unknown counter: what it did, as {@code APPLIED_*} bits. */
  private int applyChangesUnderLocks(final WALFile.WALTransaction tx, final Map<Integer, Integer> bucketRecordDelta,
      final List<FullTextCorpusDeltas.CorpusDelta> corpusDeltas, final boolean ignoreErrors) {
    applyLock.readLock().lock();
    final Object requester = Thread.currentThread();
    BucketLocks bucketLocks = null;
    int[] vertexPageStripes = null;
    try {
      // #11592: before the first page is written, so a transaction whose commit overlaps the apply is refused a head merge on them
      vertexPageStripes = replicatedVertexPagesApplying(tx);
      // Null on the steady-state path (every counter known), which then allocates nothing. Inside the try: a throw
      // from the lock phase must still release the shared apply lock, or the snapshot t0 barrier waits forever
      bucketLocks = lockBucketsWithUnknownCount(bucketRecordDelta, requester);
      // A REPLICATED OR RECOVERED COMMIT BECOMES VISIBLE HERE, AS A LOCAL ONE DOES WHEN ITS PAGES ARE PUBLISHED (ISSUE #11713)
      commitPublishing();
      try {
        return applyChangesInternal(tx, bucketRecordDelta, corpusDeltas, ignoreErrors);
      } finally {
        commitPublished();
      }
    } finally {
      // #11592: after the pages are published and before any lock is released, also when the apply threw (part of the entry can be
      // published): a transaction that began before the sequence this takes is refused a head merge on the pages from now on
      if (vertexPageStripes != null)
        replicatedVertexPagesApplied(vertexPageStripes);
      if (bucketLocks != null) {
        // After the fold: a recompute that published while the pages were being written is discarded (#8640)
        for (int i = 0; i < bucketLocks.timedOutCount; i++)
          bucketLocks.timedOut[i].invalidateCachedRecordCountForUnlockedApply();
        for (int i = 0; i < bucketLocks.lockedCount; i++)
          unlockFile(bucketLocks.locked[i], requester);
      }
      applyLock.readLock().unlock();
    }
  }

  private static final class BucketLocks {
    private final int[]         locked;
    private final LocalBucket[] timedOut;
    private       int           lockedCount;
    private       int           timedOutCount;

    private BucketLocks(final int size) {
      locked = new int[size];
      timedOut = new LocalBucket[size];
    }
  }

  /**
   * Issue #8640: a bucket whose record counter is unknown (-1) is recounted by the first {@code count()} with a page
   * scan that {@code LocalBucket.count()} publishes while holding the bucket's file lock (#5152), which excludes a LOCAL
   * commit. After a leader snapshot install every counter is unknown - the archive ships no {@code statistics.json}
   * and the swap moves the old one out with the rest of the previous copy - and the catch-up that follows applies
   * entries through here, which wrote the pages and skipped the fold (counter still -1) without any file lock. A scan
   * running meanwhile missed every such entry on a page it had already passed and counted it on a page it had not,
   * then published the result: the counter was wrong for good, by as many records as the catch-up moved.
   * <p>
   * So the lock of every bucket the entry carries a delta for is taken while that bucket's counter is unknown, in
   * ascending file-id order like a commit. A running recompute then finishes and publishes first, and the fold lands
   * on top of its value; a later one sees the whole entry. A known counter is left alone, so the steady-state replay
   * stays lock-free and never waits.
   * <p>
   * The wait is bounded by {@link GlobalConfiguration#COMMIT_LOCK_TIMEOUT} per bucket, on the apply thread and under
   * the shared side of {@link #getApplyLock()}. On a timeout the apply goes ahead anyway - dropping a committed entry is
   * worse - and the bucket is handed back as timed out: it is invalidated BEFORE the pages are written and again after
   * the fold, so a recompute that overlapped the apply is never cached (see
   * {@link LocalBucket#invalidateCachedRecordCountForUnlockedApply()}). The bucket is then marked contended, and the
   * entries that follow only TRY its lock instead of each waiting the full timeout behind the same long scan: the
   * catch-up pays one timeout per recompute, not one per entry. The first apply that gets the lock clears the mark.
   * Recomputes that keep being refused turn the applies patient instead, so a recompute gets a quiet window (issue
   * #8649, see {@link #lockBuckets}).
   * <p>
   * The unknown-counter check and the lock are not atomic. Known to unknown between the two (a {@code CHECK DATABASE
   * FIX} or a corrupted-slot repair invalidating the counter while this entry is being applied) leaves this one entry
   * applied without the lock and its fold skipped, the pre-#8640 behaviour, for that single overlap; the next entry
   * sees the -1 and locks. Unknown to known costs at most one lock that turns out unneeded.
   *
   * @return the buckets locked or timed out, or null when no bucket in the entry has an unknown counter
   */
  private BucketLocks lockBucketsWithUnknownCount(final Map<Integer, Integer> bucketRecordDelta, final Object requester) {
    if (bucketRecordDelta == null || bucketRecordDelta.isEmpty())
      return null;

    LocalBucket[] buckets = null;
    int count = 0;
    for (final Integer fileId : bucketRecordDelta.keySet())
      if (database.getSchema().getFileByIdIfExists(fileId) instanceof LocalBucket bucket && bucket.getCachedRecordCount() < 0) {
        if (buckets == null)
          buckets = new LocalBucket[bucketRecordDelta.size()];
        // Insertion in ascending file-id order, like a commit (tryLockFiles), so the two can never wait on each other in
        // a cycle. An entry touches a handful of buckets, so this beats a sort with a comparator
        int pos = count++;
        while (pos > 0 && buckets[pos - 1].getFileId() > fileId) {
          buckets[pos] = buckets[pos - 1];
          --pos;
        }
        buckets[pos] = bucket;
      }

    if (count == 0)
      return null;

    final BucketLocks result = new BucketLocks(count);
    final long timeout = database.getConfiguration().getValueAsLong(GlobalConfiguration.COMMIT_LOCK_TIMEOUT);
    try {
      lockBuckets(buckets, count, timeout, requester, result);
    } catch (final RuntimeException | Error e) {
      // The caller never receives the partially filled result, so the locks taken so far are released here
      for (int i = 0; i < result.lockedCount; i++)
        unlockFile(result.locked[i], requester);
      throw e;
    }
    return result;
  }

  /**
   * Takes the lock of each bucket, in order, with a wait that depends on the bucket's apply-lock state:
   * <ul>
   * <li>no recompute holding the lock: 1ms. A busy lock then belongs to a commit, possibly one on this replica waiting for
   * this very apply, and the entry is applied without it;</li>
   * <li>not contended: {@link GlobalConfiguration#COMMIT_LOCK_TIMEOUT};</li>
   * <li>contended (an earlier apply timed out behind a recompute, issue #8640): 1ms, so the catch-up does not pay one
   * timeout per entry behind the same long scan;</li>
   * <li>patient (issue #8649): {@link #PATIENT_AFTER_REFUSED_RECOMPUTES} recomputes in a row were refused because an
   * apply wrote the bucket without its lock under their scan. Left alone, that repeats for every recompute under
   * sustained replication: the counter stays unknown and every {@code count(*)} is a full scan. A patient apply waits
   * for a running recompute again, for up to {@link #patientWaitMs} - twice the last scan on top of the commit
   * timeout - so the next recompute scans with no unlocked apply under it and publishes. The patient state holds until
   * a publish clears it, or a patient wait still times out (the scan grew past the bound): the bucket is then contended
   * again, and the applies do not turn patient for {@link #patientBackoffMs} - at least
   * {@link #PATIENT_BACKOFF_FACTOR} scans - which bounds the share of the apply thread spent behind scans that keep
   * outgrowing it. The next patient phase is sized on the longer scan.</li>
   * </ul>
   * A patient phase stalls the apply thread for about one scan, and only while the counter is unknown: once a recompute
   * publishes, the applies skip the lock altogether. The trigger is the refusal count and not the age of the contended
   * mark, because the first apply that gets the lock between two recomputes clears that mark.
   */
  private void lockBuckets(final LocalBucket[] buckets, final int count, final long timeout, final Object requester,
      final BucketLocks result) {
    for (int i = 0; i < count; i++) {
      final LocalBucket bucket = buckets[i];
      final int fileId = bucket.getFileId();

      // The lock is taken to exclude a recompute, so it is waited for only while one holds it. Any other holder is a
      // commit, which already excludes every recompute for as long as it holds the lock - and on a replica that commit
      // holds it until THIS thread has applied its entry (#5503), so waiting for it stalled the apply thread for the
      // whole commit lock timeout, entry after entry, while the committer's own wait for the apply ran out. With no
      // recompute holding the lock it is only tried; if busy the entry is applied without it, as after a timeout, so a
      // recompute that takes the lock during the apply still refuses its publish.
      final boolean recountHoldingLock = bucket.isRecountHoldingLock();
      final boolean contended = bucket.isApplyLockContended();
      boolean patient = bucket.isApplyLockPatient();
      if (!patient && bucket.getConsecutiveRecountPublishesRefused() >= PATIENT_AFTER_REFUSED_RECOMPUTES
          && !bucket.isApplyLockPatientBackingOff(System.nanoTime())) {
        final long refusedInARow = bucket.turnApplyLockPatientIfRefused(PATIENT_AFTER_REFUSED_RECOMPUTES);
        if (refusedInARow > 0) {
          patient = true;
          LogManager.instance().log(this, Level.INFO,
              "Bucket '%s' refused %d record count recomputes in a row under replication: replicated transactions wait up"
                  + " to %dms for a running recompute again, so it can cache its result", null, bucket.getName(),
              refusedInARow, patientWaitMs(bucket, timeout));
        }
      }

      // 1ms, not 0: LockManager reads a zero timeout as "wait forever"
      final long waitMs = !recountHoldingLock ? 1L : patient ? patientWaitMs(bucket, timeout) : contended ? 1L : timeout;
      final long waitStart = patient ? System.nanoTime() : 0L;
      final LockManager.LOCK_STATUS status = tryLockFile(fileId, waitMs, requester);
      if (status == LockManager.LOCK_STATUS.YES) {
        result.locked[result.lockedCount++] = fileId;
        // A patient bucket stays patient until a recompute publishes: dropping back to the plain timeout here would
        // let the next long scan time an apply out again and refuse itself
        if (patient) {
          final long waitedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - waitStart);
          // The replication stalled behind the scan: say so, so a follower lag can be put down to it
          if (waitedMs >= timeout)
            LogManager.instance().log(this, Level.INFO,
                "Replicated transaction waited %dms for a record count recompute on bucket '%s' to finish", null, waitedMs,
                bucket.getName());
        } else if (contended)
          bucket.setApplyLockContended(false);
      } else if (status == LockManager.LOCK_STATUS.NO) {
        bucket.invalidateCachedRecordCountForUnlockedApply();
        result.timedOut[result.timedOutCount++] = bucket;
        if (!recountHoldingLock)
          // A commit holds the lock, not a recompute: nothing was waited out, so this is no contention episode and the
          // contended/patient state, which tracks applies against recomputes, is left as it is
          LogManager.instance().log(this, Level.FINE,
              "Bucket '%s' is locked by a commit, not by a record count recompute: applying without the lock", null,
              bucket.getName());
        else if (patient) {
          bucket.setApplyLockPatient(false);
          bucket.setApplyLockContended(true);
          final long backoffMs = patientBackoffMs(bucket, timeout);
          bucket.startApplyLockPatientBackoff(backoffMs);
          LogManager.instance().log(this, Level.WARNING,
              "Cannot lock bucket '%s' within %dms (last record count scan took %dms) while applying a replicated"
                  + " transaction: its record counter stays unknown and every count() on it scans the bucket; next"
                  + " attempt in %dms", null, bucket.getName(), waitMs, bucket.getLastRecountScanMs(), backoffMs);
        } else if (!contended) {
          bucket.setApplyLockContended(true);
          LogManager.instance().log(this, Level.WARNING,
              "Cannot lock bucket '%s' within %dms while applying a replicated transaction: its record counter is left"
                  + " unknown and recomputed on a later count(); following entries do not wait for the lock until one gets it",
              null, bucket.getName(), timeout);
        } else
          LogManager.instance().log(this, Level.FINE,
              "Bucket '%s' is still locked by a record count recompute: applying without the lock", null, bucket.getName());
      }
    }
  }

  /** How long the applies stay impatient after a patient wait timed out: {@link #PATIENT_BACKOFF_FACTOR} scans. */
  static long patientBackoffMs(final LocalBucket bucket, final long timeout) {
    return Math.max(timeout, PATIENT_BACKOFF_FACTOR * bucket.getLastRecountScanMs());
  }

  /** How long a patient apply waits for a running recompute: the commit timeout plus twice the last scan. */
  static long patientWaitMs(final LocalBucket bucket, final long timeout) {
    return timeout + 2 * bucket.getLastRecountScanMs();
  }

  /**
   * Serializes {@link #applyChanges} against the snapshot t0 barrier. Never taken on the local commit path.
   */
  public ReentrantReadWriteLock getApplyLock() {
    return applyLock;
  }

  // What applyChangesPages() did with an entry: wrote a page, and wrote one at a version newer than the database held
  private static final int APPLIED_PAGES       = 1;
  private static final int APPLIED_NEW_CONTENT = 2;

  private int applyChangesInternal(final WALFile.WALTransaction tx, final Map<Integer, Integer> bucketRecordDelta,
      final List<FullTextCorpusDeltas.CorpusDelta> corpusDeltas, final boolean ignoreErrors) {
    // The pages written below become visible before the delta reaches the BM25 counters: a scan overlapping that window must not
    // call its result exact (see FullTextIndexMetadata#commitApplyStarted)
    final List<FullTextIndexMetadata> applying = FullTextCorpusDeltas.replicatedApplyStarted(database.getSchema(), corpusDeltas);
    // The marks taken above and below are ended by the outer finally whatever throws in between (the vector pass, the wait of
    // beginPublication): one left open would count an apply in flight for the life of the process
    PageApplyListener[] announced = null;
    try {
      // Spec 6.2: the pages the apply reached are marked for the columnar projections once it is done, whether it returns or throws
      // (a version gap, a failed write): by then they are written, synchronously and outside the flush pipeline, so a pass draining
      // the marks reads them. One volatile read when the database has no COLUMNAR index and no watched file
      final ColumnarIndexManager columnar = columnarMarkTarget();
      final ReachedPages reached = columnar != null ? new ReachedPages(tx.pages.length) : null;
      // The pages of the entry reach the read cache one by one, outside the page-manager lock: the publication sequence is odd
      // meanwhile, as for a local commit, so a reader pairing two pages sees the overlap (#10941)
      final PageManager pageManager = database.getPageManager();
      // The pages of the entry reach the read cache one by one and a vector index learns of its page as that page is applied, so a
      // search can find a vector whose record page the entry has not written yet, or whose record page it wrote before the page that
      // removes the vector: marked from before the first page is written to after the last one is published (issue #13369)
      announced = announceApply(tx);
      pageManager.beginPublication();
      try {
        // Task 15b of #10662: counted from before the first page is written until the mark landed (the decrement is in the finally
        // below, after the mark), so an apply pass that read a page by record does not stamp it with a version whose writes no mark
        // names yet
        if (columnar != null)
          columnar.unmarkedApplyStarted();
        return applyChangesPages(tx, bucketRecordDelta, corpusDeltas, ignoreErrors, reached);
      } finally {
        pageManager.endPublication();
        try {
          if (reached != null)
            reached.mark(columnar);
        } finally {
          if (columnar != null)
            columnar.unmarkedApplyEnded();
        }
      }
    } finally {
      if (announced != null)
        for (final PageApplyListener listener : announced)
          listener.replicatedApplyConcluded();
      FullTextCorpusDeltas.replicatedApplyFinished(applying);
    }
  }

  /**
   * Tells the listeners of the components whose pages {@code tx} carries that an entry is about to be applied
   * ({@link PageApplyListener#replicatedApplyStarted()}), before the entry writes its first page, for the components that
   * {@link Component#announcesPageApply() announce} it. A search of a vector index then reads the record of every row it answers, as it
   * does while a commit replays into the index on the node that originated it, and a vector whose record the entry has not published (or
   * already removed) is no row of the answer instead of a row without properties (issue #13369). The caller ends the announcement with
   * {@link PageApplyListener#replicatedApplyConcluded()}, after the last page of the entry is published.
   *
   * @return the listeners told, or null when there is none (the steady state of most workloads, which allocates nothing)
   */
  private PageApplyListener[] announceApply(final WALFile.WALTransaction tx) {
    if (Thread.currentThread().equals(ownWALReplayThread))
      // the replay of this database's own WAL runs inside the open, before any search can
      return null;
    PageApplyListener[] announced = null;
    int count = 0;
    for (final WALFile.WALPage page : tx.pages) {
      final Component component = database.getSchema().getFileByIdIfExists(page.fileId);
      if (component == null || !component.announcesPageApply())
        continue;
      final PageApplyListener listener = component.getPageApplyListener();
      if (listener == null)
        continue;
      if (announced == null)
        announced = new PageApplyListener[tx.pages.length];
      boolean known = false;
      for (int i = 0; i < count && !known; i++)
        known = announced[i] == listener;
      if (!known)
        announced[count++] = listener;
    }
    if (announced == null)
      return null;
    if (count < announced.length)
      announced = Arrays.copyOf(announced, count);
    // Told only once every listener is collected: a lookup that throws part-way leaves no start the caller cannot see to end
    for (final PageApplyListener listener : announced)
      listener.replicatedApplyStarted();
    return announced;
  }

  /** The columnar manager of the database when a mark can reach a projection or a watched file, null otherwise. */
  private ColumnarIndexManager columnarMarkTarget() {
    final ColumnarIndexManager columnar = database.getColumnarIndexManager();
    return columnar != null && columnar.hasMarkTargets() ? columnar : null;
  }

  /** The pages one {@link #applyChanges} reached, as {@link ColumnarIndexManager#packPage} keys: one array per apply. */
  private static final class ReachedPages {
    private final long[] keys;
    private       int    count;

    private ReachedPages(final int capacity) {
      keys = new long[capacity];
    }

    private void add(final int fileId, final int pageNumber) {
      keys[count++] = ColumnarIndexManager.packPage(fileId, pageNumber);
    }

    private void mark(final ColumnarIndexManager columnar) {
      if (count == 0)
        return;
      Arrays.sort(keys, 0, count);
      columnar.markPackedPages(keys, count, new int[count], false);
    }
  }

  /** Whether the only segment of a page covers its whole content region, so applying it leaves no byte of what the page held. */
  private static boolean isFullPageImage(final WALFile.WALPage txPage, final int segments, final PaginatedComponentFile file) {
    return segments == 1 && txPage.changesFrom == BasePage.PAGE_HEADER_SIZE
        && txPage.changesTo - txPage.changesFrom + 1 == file.getPageSize() - BasePage.PAGE_HEADER_SIZE;
  }

  /**
   * Issue #16394: a leader killed in the middle of an index compaction keeps the pages it wrote past the published ones. Back as a
   * replica it receives the pages the next leader wrote in the same place, and its own can have the higher version: skipped as older,
   * the replicated image was lost and the leftover was published in its place.
   */
  private boolean isNeverRewrittenOncePublished(final WALFile.WALPage txPage) {
    return database.getSchema().getFileByIdIfExists(txPage.fileId) instanceof PaginatedComponent component
        && component.isNeverRewrittenOncePublished(txPage.pageNumber);
  }

  /**
   * @param reached receives every page the loop reaches, null when nothing is marked: applied, re-applied at an equal version, and
   *                skipped as strictly older too (the mark goes before the skip, spec 6.2: a replay of an entry a crash interrupted
   *                after its pages were written still marks them), as well as a page refused for a version gap
   */
  private int applyChangesPages(final WALFile.WALTransaction tx, final Map<Integer, Integer> bucketRecordDelta,
      final List<FullTextCorpusDeltas.CorpusDelta> corpusDeltas, final boolean ignoreErrors, final ReachedPages reached) {
    final boolean recovery = Thread.currentThread().equals(ownWALReplayThread);
    boolean changed = false;
    // Whether at least one page was written at a version STRICTLY GREATER than the one on disk, i.e. this
    // transaction carried content the database did not have yet. `changed` cannot answer that question: since
    // #4926 an EQUAL-version page is deliberately re-applied (torn-write repair), which sets `changed` on a
    // transaction that was already fully applied. The bucket record-count fold at the end of this method is a
    // RELATIVE increment, so folding it on such a replay double-counts it, and on a cleanly-restarted node the
    // counter is live (statistics.json) and never invalidated, so the over-count is permanent (issue #7126).
    // A version advance is the precise idempotency signal: if a previous apply of this entry had reached the
    // fold, every page of the entry would already be at or beyond its target version, so nothing could advance.
    boolean versionAdvanced = false;
    boolean involveDictionary = false;
    // The listeners of the pages the entry wrote, in the order they are told: once the whole entry is applied, so a commit's postings
    // reach the memtables together (issue #11257) and a search does not answer a vector before the page of its record is there (issue
    // #13323)
    List<AppliedListener> appliedListeners = null;

    final int dictionaryId =
        database.getSchema().getDictionary() != null ? database.getSchema().getDictionary().file.getFileId() : -1;

    LogManager.instance().log(this, Level.FINE, "- applying changes from txId=%d", null, tx.txId);

    // One page can carry several segments in the same transaction, one per disjoint modified interval (issue #5470).
    // They are written consecutively, so the run is gathered here and applied to a single page image: the version
    // checks below then run once per page and the page reaches the disk once, exactly as with a single segment.
    Runnable midway = applyChangesHookForTesting;
    final Runnable pageApplied = pageAppliedHookForTesting;
    for (int s = 0; s < tx.pages.length; ) {
      final WALFile.WALPage txPage = tx.pages[s];

      final int firstSegment = s;
      int lastSegment = s + 1;
      while (lastSegment < tx.pages.length && tx.pages[lastSegment].fileId == txPage.fileId
          && tx.pages[lastSegment].pageNumber == txPage.pageNumber
          // Same target version: segments of one page always agree on it, while a hand-built entry that replays the
          // same page at two versions (a partial replay) must keep going through the version checks one by one.
          && tx.pages[lastSegment].currentPageVersion == txPage.currentPageVersion)
        ++lastSegment;
      s = lastSegment;

      final PaginatedComponentFile file;

      final PageId pageId = new PageId(database, txPage.fileId, txPage.pageNumber);

      if (!database.getFileManager().existsFile(txPage.fileId)) {
        // Referencing a missing file is expected in two safe cases:
        // 1. LSM compaction migrated the file to a new ID - data is already in the new file.
        // 2. A schema change (DROP TYPE / DROP INDEX) deleted the file intentionally.
        // In both cases we skip. For case 1 the migration map is populated so we can log at FINE.
        // For case 2 (or any unexpected missing file) we log at WARNING so operators notice.
        final Integer migratedTo = database.getSchema().getEmbedded().getMigratedFileId(txPage.fileId);
        if (migratedTo != null)
          LogManager.instance().log(this, Level.FINE,
              "Skipping page for compaction-migrated file %d (now %d) during transaction apply", null, txPage.fileId, migratedTo);
        else
          LogManager.instance().log(this, Level.INFO,
              "Skipping page for missing file %d during transaction apply, file was deleted or migration map is incomplete", null,
              txPage.fileId);
        continue;
      }

      try {
        file = (PaginatedComponentFile) database.getFileManager().getFile(txPage.fileId);
      } catch (final Exception e) {
        LogManager.instance().log(this, Level.SEVERE, "Error on applying tx changes for page %s", e, txPage);
        throw e;
      }

      try {
        // The asynchronous flush pipeline may still hold an older copy of this page. It must reach the disk BEFORE
        // the replicated write below: while it is pending, every read resolves the page from the flush queue instead
        // of from the file (so the replicated write stays invisible), and its eventual flush overwrites the
        // replicated page and rolls the version backwards - the version-gap cascade this replay exists to close.
        database.getPageManager().materializePendingFlushOfPage(database, pageId);

        final ImmutablePage page = database.getPageManager().getImmutablePage(pageId, file.getPageSize(), false, true);
        if (reached != null)
          reached.add(txPage.fileId, txPage.pageNumber);
        // #12225: THE REPAIRS OF THE OLDER ENTRIES OF THIS PAGE NOT WRITTEN YET. SAME VERSION AND CONTENT SIZE AS THE PAGE ON DISK
        // (A REPAIR MOVES NEITHER), SO THE CHECKS BELOW READ THE PAGE, AND THE BYTES ARE TAKEN FROM HERE
        final MutablePage pendingRepair = recovery && !recoveryPendingRepairs.isEmpty() ?
            recoveryPendingRepairs.get(pageKey(txPage.fileId, txPage.pageNumber)) :
            null;

        LogManager.instance()
            .log(this, Level.FINE, "-- checking page %s versionInLog=%d versionInDB=%d", null, pageId, txPage.currentPageVersion,
                page.getVersion());

        final boolean replacesLeftover = txPage.currentPageVersion < page.getVersion() && tx.forceApply
            && isFullPageImage(txPage, lastSegment - firstSegment, file) && isNeverRewrittenOncePublished(txPage);

        if (txPage.currentPageVersion < page.getVersion() && !replacesLeftover) {
          // Always skip OLDER pages instead of aborting the entire transaction. During Raft state machine
          // replay or crash recovery, a partial apply may have written some pages but not others. Skipping
          // only the superseded pages (instead of throwing ConcurrentModificationException and aborting the
          // loop) ensures the remaining un-applied pages in the same transaction are still processed. This
          // prevents version-gap cascades where skipping a multi-page transaction leaves some pages behind,
          // causing WALVersionGapException on all subsequent transactions that touch those pages.
          //
          // #4926: STRICTLY older only - the equal-version case falls through and RE-APPLIES the delta. A
          // 64KB page flush is many disk sectors and the version header lives in sector 0: a torn write at
          // power loss can persist the new version header while the delta sectors still hold the previous
          // content. The old `<=` skip declared such a page "already applied" and left it silently corrupt
          // (new version, old bytes) despite an intact WAL. Re-applying at equal version is idempotent (the
          // WAL delta carries absolute bytes for exactly this version) and repairs the torn state; skipping
          // a STRICTLY older entry remains required, because its delta would overwrite newer content.
          //
          // MULTI-VERSION ACCUMULATION (#11151): async flush coalesces several committed versions into a single physical page
          // write, so a page can jump v1(on-disk) -> v2 -> v3 -> v4 with only the v4 flush hitting the platter. If THAT flush
          // tears, the regions changed by v2/v3 can stay stale while the header already says v4 (the schema dictionary then
          // loses names that records already reference). During crash recovery the older entries are therefore re-applied as a
          // repair below, when the WAL holds every version up to the one on disk (see firstMissingChainVersion). Where it does
          // not (a gap in the chain, a page the replay already touched, a replicated apply) the entry is still skipped, and
          // a torn page stays torn: detecting that without a WAL needs a per-page checksum (#11157).
          LogManager.instance().log(this, Level.FINE,
              "Skipping superseded page %s (log v.%d < db v.%d)", null,
              pageId, txPage.currentPageVersion, page.getVersion());

          final long missingVersion = recovery ?
              firstMissingChainVersion(txPage.fileId, txPage.pageNumber, txPage.currentPageVersion, page.getVersion()) :
              -1;
          if (missingVersion == 0) {
            // #11151: THE PAGE MAY BE TORN, SO RE-APPLY THE BYTES THIS VERSION CHANGED. NEITHER THE VERSION NOR THE CONTENT SIZE
            // MOVES: THEY BELONG TO THE LAST ENTRY OF THE CHAIN, WHICH THIS REPLAY REACHES RIGHT AFTER AND APPLIES AT EQUAL VERSION
            if (pendingRepair != null)
              // THE HELD IMAGE IS WRITTEN EVEN WHEN THE REPLAY STOPS ON THIS ENTRY, SO NO SEGMENT TOUCHES IT UNLESS EVERY ONE FITS THE
              // PAGE. A FRESH COPY NEEDS NO CHECK: A SEGMENT THAT THROWS DROPS IT, AS BEFORE #12225
              checkSegmentsFitThePage(tx, firstSegment, lastSegment, pendingRepair.getPhysicalSize());
            final MutablePage repaired = pendingRepair != null ? pendingRepair : page.modify();
            for (int k = firstSegment; k < lastSegment; ++k)
              tx.pages[k].writeTo(repaired);
            repaired.setContentSize(page.getContentSize());
            repaired.updateMetadata();

            if (file.getFileId() == dictionaryId)
              involveDictionary = true;

            if (pendingRepair == null) {
              // #12225: KEPT FOR THE NEXT ENTRY OF THE PAGE, WHICH WRITES IT. WRITING IT HERE TOO COST ONE PHYSICAL PAGE WRITE PER
              // OLDER ENTRY: 160,000 FOR A TIMESERIES SHARD PAGE AFTER AS MANY ONE-ROW COMMITS
              if (recoveryPendingRepairBytes + repaired.getPhysicalSize() > recoveryPendingRepairsMaxBytes)
                writePendingRecoveryRepairs();
              recoveryPendingRepairs.put(pageKey(txPage.fileId, txPage.pageNumber), repaired);
              recoveryPendingRepairBytes += repaired.getPhysicalSize();
            }
            changed = true;
          } else if (missingVersion > 0)
            warnOlderEntryWithGap(pageId, txPage.currentPageVersion, page.getVersion(), missingVersion);
          continue;
        }

        if (txPage.currentPageVersion > page.getVersion() + 1) {
          // A single segment covering the WHOLE content region is a full image of the page: what the page held before it,
          // the versions the gap stands for included, is overwritten byte for byte, so it bridges the gap safely (the
          // #4510 reasoning below). It is how a writer that committed a page WITHOUT the WAL, and could not wait for that
          // page to reach the disk, makes it durable: LSMVectorIndex.build() writes such pages again through the WAL as
          // full images (issue #11238). Any other entry over a gap still stops the replay.
          final boolean fullPageImage = isFullPageImage(txPage, lastSegment - firstSegment, file);
          if (!tx.forceApply && !fullPageImage) {
            LogManager.instance().log(this, Level.WARNING,
                "Cannot apply changes to the database because modified page %s version in WAL (%d) does not match with existent version (%d) fileId=%d",
                null, pageId, txPage.currentPageVersion, page.getVersion(), txPage.fileId);
            if (ignoreErrors)
              continue;
            throw new WALVersionGapException(
                "Cannot apply changes to the database because modified page " + pageId + " version in WAL ("
                    + txPage.currentPageVersion + ") does not match with existent version (" + page.getVersion() + ") fileId="
                    + txPage.fileId);
          }
          // forceApply (compaction page replication) bypasses the version gap, but ONLY when the WAL
          // entry rewrites the WHOLE content region. The follower's page is at version N while this
          // entry carries N+K with K>1: it never saw the intermediate transactions, so the bytes
          // outside [changesFrom, changesTo] do not correspond to the leader's baseline. Applying a
          // partial delta would leave those bytes stale yet force the version forward to N+K, so every
          // later MVCC check would pass over a silently corrupted page that then spreads across the
          // cluster (issue #4510). A full-page payload (what serializeFilePagesAsWal ships) covers the
          // entire content region, so it is safe regardless of the gap; a partial one is rejected here
          // so the follower recovers via a full snapshot instead.
          // A multi-segment page is by definition a partial delta (the gaps between its intervals were not shipped),
          // so it never qualifies: forceApply entries are built page-at-a-time by the compaction serializer and
          // always carry exactly one full-page segment.
          if (!fullPageImage) {
            LogManager.instance().log(this, Level.SEVERE,
                "Refusing forceApply of partial delta for page %s over a stale baseline (WAL v.%d, db v.%d) fileId=%d: bytes outside the delta range would stay stale while the version is forced forward. A full-page snapshot is required.",
                null, pageId, txPage.currentPageVersion, page.getVersion(), txPage.fileId);
            if (ignoreErrors)
              continue;
            throw new WALVersionGapException(
                "Refusing forceApply of partial delta for page " + pageId + " over a stale baseline (WAL v."
                    + txPage.currentPageVersion + ", db v." + page.getVersion()
                    + "): a full page is required to safely bypass the version gap, fileId=" + txPage.fileId);
          }
          if (!tx.forceApply)
            // EXPECTED AFTER A WAL-LESS WRITER SEALED ITS PAGES (#11238), BUT LOGGED: A WRITER SHIPPING A FULL IMAGE WITH A WRONG
            // VERSION WOULD OTHERWISE BE ACCEPTED WITHOUT A TRACE
            LogManager.instance().log(this, Level.INFO,
                "Bridging the version gap of page %s with a full page image (WAL v.%d, db v.%d) fileId=%d txId=%d", null,
                pageId, txPage.currentPageVersion, page.getVersion(), txPage.fileId, tx.txId);
        }

        LogManager.instance().log(this, Level.FINE, "Updating page %s versionInLog=%d versionInDB=%d (txId=%d)", null, pageId,
            txPage.currentPageVersion, page.getVersion(), tx.txId);

        // IF VERSION IS THE SAME OR MAJOR, OVERWRITE THE PAGE: THE IMAGE THE REPAIRS OF ITS OLDER ENTRIES BUILT, IF ANY (#12225)
        final MutablePage modifiedPage;
        if (pendingRepair != null) {
          // A COPY, ONE PER PAGE AND REPLAY: AN ENTRY THAT FAILS PART-WAY (A SEGMENT OUTSIDE THE PAGE ABORTS THE REPLAY) LEAVES THE
          // REPAIRS TO BE WRITTEN AS THEY WERE, NOT WITH SOME OF ITS SEGMENTS IN THEM
          modifiedPage = pendingRepair.copy();
        } else
          modifiedPage = page.modify();
        for (int k = firstSegment; k < lastSegment; ++k)
          tx.pages[k].writeTo(modifiedPage);
        modifiedPage.version = txPage.currentPageVersion;
        modifiedPage.setContentSize(txPage.currentPageSize);
        modifiedPage.updateMetadata();

        // Write under the per-page I/O lock so concurrent readers never observe partially-written bytes during
        // replicated/recovery replay (forceApply).
        final PageManager applyPageManager = database.getPageManager();
        final int applyStripe = applyPageManager.beginVersionPublication(modifiedPage.getPageId());
        try {
          applyPageManager.writePageWithLock(file, modifiedPage);
          if (recovery) {
            ++recoveryPageWrites;
            if (pendingRepair != null) {
              // THE REPAIRS REACHED THE FILE WITH THIS ENTRY
              recoveryPendingRepairs.remove(pageKey(txPage.fileId, txPage.pageNumber));
              recoveryPendingRepairBytes -= pendingRepair.getPhysicalSize();
            }
          }

          // Then publish the applied image to the read cache rather than evicting the page. A reader that loaded the
          // page from disk just before the write caches its image only after releasing the I/O lock: with the page
          // evicted, the version-monotonic put (#4925) had nothing newer to keep and that older image won, so the next
          // entry on the page failed with a false WAL version gap. The image is final from here on (the listeners below only read
          // it, and the next entry on the page starts from a copy), so the cache shares its array, as a commit does (#8492).
          modifiedPage.markPublished();
          if (replacesLeftover)
            // the cache keeps the newer of two versions, and the leftover has the newer one
            applyPageManager.removePageFromCache(modifiedPage.getPageId());
          applyPageManager.putPageInReadCache(new CachedPage(modifiedPage, true));
        } finally {
          applyPageManager.endVersionPublication(applyStripe);
        }

        final PaginatedComponent component = (PaginatedComponent) database.getSchema().getFileByIdIfExists(txPage.fileId);
        if (component != null) {
          component.updatePageCount(modifiedPage.pageId.getPageNumber() + 1);

          final PageApplyListener listener = component.getPageApplyListener();
          if (listener != null) {
            listener.pageApplied(modifiedPage, txPage.currentPageVersion == page.getVersion());
            if (appliedListeners == null)
              appliedListeners = new ArrayList<>(2);
            addAppliedPage(appliedListeners, listener, modifiedPage);
          }
        }

        if (midway != null) {
          // the first page of the entry is visible, with what the index it belongs to makes of it: the others are not yet
          midway.run();
          midway = null;
        }

        if (pageApplied != null)
          pageApplied.run();

        if (file.getFileId() == dictionaryId)
          involveDictionary = true;

        if (recovery)
          recoveryAppliedPages.add(pageKey(txPage.fileId, txPage.pageNumber));

        changed = true;
        if (txPage.currentPageVersion > page.getVersion())
          // New content for this page: the database did not have this version yet, so the record-count delta
          // this entry carries has not been folded into the cached counters (issue #7126).
          versionAdvanced = true;
        LogManager.instance().log(this, Level.FINE, "  - updating page %s v%d", null, pageId, modifiedPage.version);

      } catch (final ClosedByInterruptException e) {
        // NORMAL EXCEPTION IN CASE THE CONNECTION/THREAD IS CLOSED (=INTERRUPTED)
        Thread.currentThread().interrupt();
        throw new WALException("Cannot apply changes to page " + pageId, e);
      } catch (final InterruptedException e) {
        // Interrupted while draining the pending flush of this page: the page was NOT applied, so fail loud with the
        // interrupt flag restored instead of leaving a silent version gap behind.
        Thread.currentThread().interrupt();
        throw new WALException("Cannot apply changes to page " + pageId, e);
      } catch (final IOException e) {
        LogManager.instance().log(this, Level.SEVERE, "Error on applying changes to page %s", e, pageId);
        throw new WALException("Cannot apply changes to page " + pageId, e);
      }
    }

    if (versionAdvanced) {
      for (final Map.Entry<Integer, Integer> entry : bucketRecordDelta.entrySet()) {
        // getFileByIdIfExists, not getBucketById: a DROP TYPE replayed after this entry removed the bucket, and
        // the counter of a bucket that no longer exists is nobody's business - mirrors the same fold in
        // TransactionContext.commit2ndPhase.
        if (database.getSchema().getFileByIdIfExists(entry.getKey()) instanceof LocalBucket bucket
            && bucket.getCachedRecordCount() > -1)
          // UPDATE THE CACHE COUNTER ONLY IF ALREADY COMPUTED
          bucket.setCachedRecordCount(bucket.getCachedRecordCount() + entry.getValue());
      }
      // The same idempotency signal guards the BM25 corpus counters: they are relative increments too (issue #10018)
      if (corpusDeltas != null && !corpusDeltas.isEmpty())
        FullTextCorpusDeltas.applyReplicated(database.getSchema(), corpusDeltas);
    }

    if (appliedListeners != null)
      for (final AppliedListener applied : appliedListeners)
        applied.listener.entryApplied(applied.pages, recovery);

    if (involveDictionary) {
      if (recovery)
        // ONCE, WHEN THE REPLAY IS OVER: see reloadRecoveredDictionary()
        recoveryDictionaryChanged = true;
      else
        reloadDictionary();
    }

    // A REPLICATED OR RECOVERED TRANSACTION CHANGES THE FILES WITHOUT GOING THROUGH ANY RECORD PATH (#8400)
    if (changed && database instanceof LocalDatabase localDatabase)
      localDatabase.markModified();
    return (changed ? APPLIED_PAGES : 0) | (versionAdvanced ? APPLIED_NEW_CONTENT : 0);
  }

  /** A listener of the pages one entry wrote, with those pages when it needs them. */
  private record AppliedListener(PageApplyListener listener, List<MutablePage> pages) {
  }

  /** Records a page an entry applied under its listener, adding the listener at its {@link PageApplyListener#applyOrder() rank}. */
  private static void addAppliedPage(final List<AppliedListener> appliedListeners, final PageApplyListener listener,
      final MutablePage page) {
    AppliedListener applied = null;
    // From the last one: the pages of a file mostly follow each other
    for (int i = appliedListeners.size() - 1; i >= 0 && applied == null; i--)
      if (appliedListeners.get(i).listener == listener)
        applied = appliedListeners.get(i);

    if (applied == null) {
      applied = new AppliedListener(listener, listener.needsAppliedPages() ? new ArrayList<>(2) : List.of());
      int position = appliedListeners.size();
      while (position > 0 && appliedListeners.get(position - 1).listener.applyOrder() > listener.applyOrder())
        --position;
      appliedListeners.add(position, applied);
    }

    if (listener.needsAppliedPages())
      applied.pages.add(page);
  }

  public void kill() {
    stopHousekeeping();

    fileIdsLockManager.close();

    retireWALFilePool();

    // WAIT FOR ALL THE PAGE TO BE FLUSHED
    for (int retry = 0; retry < 20 && !cleanWALFiles(false, true); ++retry) {
      try {
        Thread.sleep(100);
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        break;
      }
    }

    if (!cleanWALFiles(false, true))
      LogManager.instance()
          .log(this, Level.WARNING, "Error on removing all transaction files during kill. Remained: %s", null, inactiveWALFilePool);
  }

  /**
   * How many commits have made their pages visible, moved once a commit has published its pages or a replicated or recovered
   * transaction has been applied (issue #11713). Together with {@link #getPublishingCommits()}, moved before the first of those
   * pages becomes visible, it tells a reader whether any commit became visible since it took this count: if as many commits have
   * started publishing now as had finished then, none was in flight then and none has started since. The transaction id cannot
   * tell that: a commit takes it in its first phase, long before its pages are visible.
   */
  public long getPublishedCommits() {
    return publishedCommits.get();
  }

  /** How many commits have started to make their pages visible, see {@link #getPublishedCommits()}. */
  public long getPublishingCommits() {
    return publishingCommits.get();
  }

  /** Called before the first page of a commit becomes visible, see {@link #getPublishedCommits()}. */
  public void commitPublishing() {
    publishingCommits.incrementAndGet();
  }

  /** Called once every page of a commit is visible, or its publication failed, see {@link #getPublishedCommits()}. */
  public void commitPublished() {
    publishedCommits.incrementAndGet();
  }

  public long getNextTransactionId() {
    return transactionIds.getAndIncrement();
  }

  /**
   * Returns the highest transaction id that has been assigned. A logged commit writes its id to the WAL; a commit made with
   * the WAL off takes an id too (issue #14341) but writes it nowhere, so the counter moves across every commit that changed
   * pages and a file kept beside the database with this value as its freshness certificate cannot outlive such a commit.
   * After WAL recovery on database open this reflects the last persisted transaction; while the database is
   * actively writing it tracks the next-to-assign counter minus one. Used by the HA bootstrap path
   * (see {@code arcadedb.ha.bootstrapFromLocalDatabase}, issue #4147) as the recency / freshness signal
   * when peers compare their local database state at first cluster formation.
   */
  public long getLastTransactionId() {
    return transactionIds.get() - 1;
  }

  /**
   * True when {@link #getLastTransactionId()} was reconstructed from real evidence this open (a marker persisted
   * at a previous clean close, or WAL replay), rather than falling through to the "nothing ever committed" default
   * because both were missing or unreadable. False means the counter may be lower than a value it held before a
   * marker was lost, and will climb back through that value as the database keeps operating - so an equality
   * comparison against a number recorded before this open cannot be trusted while this is false, even once the
   * numbers happen to match again. See the field-level Javadoc on {@code recencySignalReliable} for the failure
   * this guards (issue #6583).
   */
  public boolean isRecencySignalReliable() {
    return recencySignalReliable;
  }

  /**
   * Read the last transaction id persisted by a previous {@link #close(boolean)}.
   * Returns -1 if the file is missing (empty database) or unreadable.
   */
  private long readPersistedLastTransactionId() {
    final File f = lastTxIdFile();
    if (f == null || !f.isFile())
      return -1L;
    try (final DataInputStream in = new DataInputStream(new FileInputStream(f))) {
      return in.readLong();
    } catch (final IOException e) {
      LogManager.instance().log(this, Level.WARNING,
          "Could not read %s, treating database as having no recency info: %s", null, LAST_TX_ID_FILE_NAME, e.getMessage());
      return -1L;
    }
  }

  /**
   * Persist the current {@code lastTxId} so it survives a clean shutdown (the WAL is purged on
   * close and would otherwise erase the recency signal we need at startup).
   */
  private void writePersistedLastTransactionId() {
    final File f = lastTxIdFile();
    if (f == null)
      return;
    final long value = getLastTransactionId();
    if (value < 0)
      return;
    final File tmp = new File(f.getParentFile(), f.getName() + ".tmp");
    try (final DataOutputStream out = new DataOutputStream(new FileOutputStream(tmp))) {
      out.writeLong(value);
    } catch (final IOException e) {
      LogManager.instance().log(this, Level.WARNING,
          "Could not write %s; HA bootstrap will fall back to leader-shipped snapshot for this database. Cause: %s",
          null, LAST_TX_ID_FILE_NAME, e.getMessage());
      tmp.delete();
      return;
    }
    // Atomic rename so a crash mid-write never leaves a half-truncated file.
    if (!tmp.renameTo(f)) {
      // On some filesystems renameTo fails when the target exists. Best-effort fallback.
      f.delete();
      tmp.renameTo(f);
    }
  }

  private File lastTxIdFile() {
    final String path = database.getDatabasePath();
    return path == null ? null : new File(path, LAST_TX_ID_FILE_NAME);
  }

  /**
   * Returns the locked files only. In case the current thread already locked a resource, no error is thrown but the lock is not returned. In this way only
   * the new acquired locks are released.
   */
  public List<Integer> tryLockFiles(final Collection<Integer> fileIds, final long timeout, final Object requester) {
    // ORDER THE FILES TO AVOID DEADLOCK
    final List<Integer> orderedFilesIds = new ArrayList<>(fileIds);
    Collections.sort(orderedFilesIds);

    final List<Integer> lockedFiles = new ArrayList<>(orderedFilesIds.size());

    Integer attemptFileId;
    for (final Integer fileId : orderedFilesIds) {
      attemptFileId = fileId;

      final LockManager.LOCK_STATUS lock = tryLockFile(fileId, timeout, requester);

      if (lock == LockManager.LOCK_STATUS.YES)
        lockedFiles.add(fileId);
      else if (lock == LockManager.LOCK_STATUS.NO) {
        // ERROR: UNLOCK LOCKED FILES
        unlockFilesInOrder(lockedFiles, requester);

        if (attemptFileId != null)
          throw new LockTimeoutException(
              "Timeout on locking file " + attemptFileId + " (" + database.getFileManager().getFile(attemptFileId).getFileName()
                  + ") during commit (fileIds=" + orderedFilesIds + ", timeout=" + timeout + "ms" + describeHolder(attemptFileId)
                  + ")");

        throw new LockTimeoutException("Timeout on locking files during commit (fileIds=" + orderedFilesIds + ")");
      }
    }

    // OK: ALL LOCKED
    LogManager.instance()
        .log(this, Level.FINE, "Locked files %s (threadId=%d)", null, orderedFilesIds, Thread.currentThread().threadId());
    // RETURN ONLY THE LOCKED FILES
    return lockedFiles;
  }

  /**
   * Primitive-array overload to avoid Integer boxing on the per-commit hot path. The
   * passed-in {@code fileIds} array is sorted in place to acquire locks in deadlock-safe order.
   */
  public List<Integer> tryLockFiles(final int[] fileIds, final long timeout, final Object requester) {
    // ORDER THE FILES TO AVOID DEADLOCK
    Arrays.sort(fileIds);

    final List<Integer> lockedFiles = new ArrayList<>(fileIds.length);

    int attemptFileId = -1;
    for (final int fileId : fileIds) {
      attemptFileId = fileId;

      final LockManager.LOCK_STATUS lock = tryLockFile(fileId, timeout, requester);

      if (lock == LockManager.LOCK_STATUS.YES)
        lockedFiles.add(fileId);
      else if (lock == LockManager.LOCK_STATUS.NO) {
        // ERROR: UNLOCK LOCKED FILES
        unlockFilesInOrder(lockedFiles, requester);

        throw new LockTimeoutException(
            "Timeout on locking file " + attemptFileId + " (" + database.getFileManager().getFile(attemptFileId).getFileName()
                + ") during commit (fileIds=" + Arrays.toString(fileIds) + ", timeout=" + timeout + "ms"
                + describeHolder(attemptFileId) + ")");
      }
    }

    // OK: ALL LOCKED
    if (LogManager.instance().isLoggable(this, Level.FINE))
      LogManager.instance().log(this, Level.FINE, "Locked files %s (threadId=%d)", null, Arrays.toString(fileIds),
          Thread.currentThread().threadId());
    return lockedFiles;
  }

  /**
   * Renders who holds {@code fileId} right now, as a suffix for a {@link LockTimeoutException} message,
   * or an empty string when the lock was released in the meantime.
   * <p>
   * Without this the exception names only the file that could not be locked, which is the one thing an
   * operator can already guess. The holder is knowable ONLY while the lock is still held: a lock leaked
   * by a live thread is never reclaimed (the abandoned-lock sweep requires the owner to have died), so
   * by the time the log is read the evidence is gone and the usual remedy is a blind restart. Building
   * the string is safe here because the acquisition has already failed.
   */
  private String describeHolder(final int fileId) {
    try {
      final String holder = fileIdsLockManager.describeOwner(fileId);
      return holder != null ? ", " + holder : "";
    } catch (final Exception e) {
      // Diagnostics must never replace the real failure with one of their own.
      return "";
    }
  }

  public void unlockFilesInOrder(final List<Integer> lockedFileIds, final Object requester) {
    if (lockedFileIds != null && !lockedFileIds.isEmpty()) {
      for (final Integer fileId : lockedFileIds)
        unlockFile(fileId, requester);

      LogManager.instance()
          .log(this, Level.FINE, "Unlocked files %s (threadId=%d)", null, lockedFileIds, Thread.currentThread().threadId());
    }
  }

  public LockManager.LOCK_STATUS tryLockFile(final Integer fileId, final long timeout, final Object requester) {
    return fileIdsLockManager.tryLock(fileId, requester, timeout);
  }

  public void unlockFile(final Integer fileId, final Object requester) {
    fileIdsLockManager.unlock(fileId, requester);
  }

  /**
   * Resolves {@link GlobalConfiguration#TX_WAL_FILES} into an actual pool size. The setting documents {@code 0 =
   * available cores}, but nothing translated it, so an operator who set the value the description advertises got a
   * zero-length pool and every commit then died on {@code threadId() % 0} - an {@code ArithmeticException} out of
   * {@link #writeTransactionToWAL}, on the first write, for the life of the database (issue #7121). Translating at
   * the read site is the idiom the other "0 = auto" settings already use (see {@code QueryEngineManager}'s
   * {@code autoSizeThreads} for {@code QUERY_PARALLELISM_POOL_THREADS}). A negative value resolves the same way
   * rather than throwing {@code NegativeArraySizeException} deeper in. A value past {@link #MAX_WAL_FILES} is capped there
   * rather than allocated (issue #15054).
   */
  static int walFilePoolSize(final ContextConfiguration configuration) {
    final int configured = configuration.getValueAsInteger(GlobalConfiguration.TX_WAL_FILES);
    return Math.min(configured > 0 ? configured : Math.max(Runtime.getRuntime().availableProcessors(), 1), MAX_WAL_FILES);
  }

  private void createWALFilePool() {
    // #4958: seed the counter PAST any existing txlog_<n>.wal. WALFile opens its path in "rw" mode
    // without truncation, so restarting the counter from 0 while preserved WAL files are still on disk
    // (corrupt-gap detection or a #4928 crash-equivalent close) silently reused them as active WALs:
    // new transactions were appended after the old content and the old records replayed again.
    final File[] existingWALFiles = new File(database.getDatabasePath()).listFiles((dir, name) -> name.endsWith(".wal"));
    if (existingWALFiles != null)
      for (final File existing : existingWALFiles) {
        final String name = existing.getName();
        if (name.startsWith("txlog_"))
          try {
            final long counter = Long.parseLong(name.substring("txlog_".length(), name.length() - ".wal".length()));
            if (counter >= logFileCounter.get())
              logFileCounter.set(counter + 1);
          } catch (final NumberFormatException e) {
            // NOT A POOL FILE, IGNORE IT
          }
      }

    // #10234: THE SLOTS START EMPTY. Each WAL file is opened by the first commit that writes to its slot
    // (openWALFileForSlot), so a database that is only read - most of them, on a server holding thousands - keeps no WAL
    // file open, where it used to keep one per core from the moment it opened.
    activeWALFilePool = new WALFile[walFilePoolSize(database.getConfiguration())];
  }

  /**
   * Opens the WAL file of an empty pool slot, for the commit about to write to it (issue #10234), and returns the file the
   * slot holds afterwards: the one this call opened, or the one a concurrent commit opened first. Returns null once a
   * close or a kill retired the pool: the caller then tries the other slots, as it does for any slot that refuses a write.
   *
   * @throws TransactionException when the file cannot be created (disk full, permissions), which fails the commit before
   *                              any of its pages is written; or when the new file is held by another process or database
   *                              instance (#7479), in which case the database is fenced, as the rotation in
   *                              {@link #checkWALFiles} does in the same case
   */
  private WALFile openWALFileForSlot(final WALFile[] pool, final int slot) {
    synchronized (walSlotLock) {
      if (walPoolRetired || pool != activeWALFilePool)
        return null;
      if (pool[slot] != null)
        return pool[slot];

      final String walFilePath = database.getDatabasePath() + File.separator + "txlog_" + logFileCounter.getAndIncrement() + ".wal";
      final WALFile file;
      try {
        file = database.getWALFileFactory().newInstance(walFilePath);
      } catch (final FileNotFoundException e) {
        // THE COMMIT FAILS NOW, BEFORE ANY OF ITS PAGES IS WRITTEN OR PUBLISHED: A WAL FILE THAT CANNOT BE CREATED (DISK FULL,
        // PERMISSIONS) IS NOT A SLOT TO TRY AGAIN FOR THE 30 SECONDS OF WRITE_WAL_TIMEOUT, AS A SLOT THAT REFUSES A WRITE IS
        LogManager.instance().log(this, Level.SEVERE, "Error on WAL file management for file '%s'", e, walFilePath);
        throw new TransactionException("Cannot create the WAL file '" + walFilePath + "': " + e.getMessage(), e);
      }

      // #7479: the counter is seeded past every WAL file the open could see, so a brand-new name colliding with one that
      // already exists - and is still locked - means another process/instance is writing to this database's files. Never
      // share the file with whoever holds it: fence the database, the same way the rotation does.
      if (!file.acquiredLock()) {
        try {
          file.close();
        } catch (final IOException ignored) {
          // IGNORE IT: the database is being fenced regardless
        }
        final String reason = "WAL file '" + walFilePath + "' is already open by another process or database instance";
        if (database.getEmbedded() instanceof LocalDatabase localDatabase)
          localDatabase.fenceForRecovery(reason);
        throw new TransactionException(reason);
      }

      pool[slot] = file;
      return file;
    }
  }

  /**
   * Moves every WAL file of the pool to the inactive list and stops commits from opening new ones: what {@link #close}
   * and {@link #kill} start with.
   */
  private void retireWALFilePool() {
    synchronized (walSlotLock) {
      walPoolRetired = true;
      if (activeWALFilePool == null)
        return;

      for (int i = 0; i < activeWALFilePool.length; ++i) {
        final WALFile file = activeWALFilePool[i];
        if (file != null) {
          activeWALFilePool[i] = null;
          addToInactivePool(file);
          file.setActive(false);
        }
      }
    }
  }

  /**
   * Releases the WAL files nobody wrote for {@link GlobalConfiguration#TX_WAL_IDLE_TIMEOUT} and whose pages all reached
   * the data files (issue #10234): the slot is emptied, so the next commit on it opens a fresh file, and the file is
   * retired exactly as a rotated one is - {@link #cleanWALFiles} drops it after an fsync of the data files. A database
   * nobody writes to stops holding WAL files open a minute after its last commit.
   * <p>
   * A commit racing the release either wrote before the file was set inactive - its pages are then pending and the file
   * is dropped only once they are flushed, as for a rotation - or is refused by the inactive file and goes to another
   * slot, or opens a new file for this one.
   */
  private void releaseIdleWALFiles() {
    final WALFile[] pool = activeWALFilePool;
    if (pool == null)
      return;

    // A DATABASE THAT HOLDS NO WAL FILE - MOST OF THEM, ON A SERVER WITH THOUSANDS - COSTS THIS SHARED SCHEDULER NO CONFIGURATION
    // LOOKUP: ITS TICK IS A SCAN OF A FEW NULL SLOTS
    boolean holdsAFile = false;
    for (final WALFile file : pool)
      if (file != null) {
        holdsAFile = true;
        break;
      }
    if (!holdsAFile)
      return;

    final long idleTimeout = database.getConfiguration().getValueAsLong(GlobalConfiguration.TX_WAL_IDLE_TIMEOUT);
    if (idleTimeout <= 0)
      return;

    final long now = System.currentTimeMillis();
    for (int i = 0; i < pool.length; ++i) {
      final WALFile file = pool[i];
      if (file == null || file.getPendingPagesToFlush() > 0 || now - file.getLastWriteTime() < idleTimeout)
        continue;

      synchronized (walSlotLock) {
        if (walPoolRetired || pool[i] != file)
          continue;
        pool[i] = null;
        file.setActive(false);
        addToInactivePool(file);
      }
    }
  }

  /**
   * Test-support hook (issue #10234): the WAL file of pool slot {@code slot}, opened now when the slot holds none, as the
   * first commit writing to it would. For tests that work on the file of a slot before anything was committed.
   */
  WALFile openWALFileForTesting(final int slot) {
    final WALFile[] pool = activeWALFilePool;
    final WALFile file = pool[slot];
    return file != null ? file : openWALFileForSlot(pool, slot);
  }

  /** Test-support hook (issue #10234): the WAL files the pool slots hold right now. */
  int getOpenWALFileCountForTesting() {
    final WALFile[] pool = activeWALFilePool;
    int count = 0;
    if (pool != null)
      for (final WALFile file : pool)
        if (file != null)
          ++count;
    return count;
  }

  private void checkWALFiles() {
    if (activeWALFilePool != null)
      for (int i = 0; i < activeWALFilePool.length; ++i) {
        final WALFile file = activeWALFilePool[i];
        try {
          if (file != null && file.isOpen() && file.getSize() > MAX_LOG_FILE_SIZE) {
            LogManager.instance().log(this, Level.FINE,
                "WAL file '%s' reached maximum size (%d), set it as inactive, waiting for the drop (page2flush=%d)", null, file,
                MAX_LOG_FILE_SIZE, file.getPendingPagesToFlush());
            activeWALFilePool[i] = database.getWALFileFactory()
                .newInstance(database.getDatabasePath() + File.separator + "txlog_" + logFileCounter.getAndIncrement() + ".wal");

            // SET THE OLD FILE AS INACTIVE READY TO BE DISPOSED. Done unconditionally, before the new
            // file's lock is even checked: the old file's own retirement has nothing to do with whether
            // rotating INTO the new one succeeds, and close()'s normal WAL cleanup already handles a
            // database that gets fenced right below (issue #7479 review - this used to only happen on the
            // success path, leaking the old file's handle and self-lock whenever the check below failed).
            file.setActive(false);
            addToInactivePool(file);

            // #7479: same reasoning as createWALFilePool() - a freshly counted name that turns out to
            // already be locked means another process/instance raced this rotation and got there first.
            if (!activeWALFilePool[i].acquiredLock()) {
              final String reason =
                  "WAL file '" + activeWALFilePool[i] + "' is already open by another process or database instance";
              try {
                activeWALFilePool[i].close();
              } catch (final IOException ignored) {
                // IGNORE IT: the database is being fenced regardless
              }
              if (database.getEmbedded() instanceof LocalDatabase localDatabase)
                localDatabase.fenceForRecovery(reason);
              return;
            }
          }
        } catch (final ClosedChannelException e) {
          // #7768: this used to be answered with a bare file.close() - no log line, no fence, no replacement
          // file - and because ClosedChannelException IS an IOException, that narrower catch silently stole
          // the case the branch below was written to fence, leaving the pool slot closed for the life of the
          // database (the rotation branch above requires isOpen(), so it could never fire for that slot
          // again). WALFile now reopens a channel a thread interrupt closed (see WALFile.reopenChannel), so
          // the only ClosedChannelException that still reaches here is one the reopen REFUSED, and there are
          // exactly two of those. A file closed on purpose concurrently with this pass - a shutdown racing
          // the housekeeping timer - is benign: the pool is going away anyway, so just carry on with the rest
          // of it. Anything else is a file this instance still considers open that it can no longer reach,
          // which is the #7479 case and must fence.
          if (file.isOpen() && fenceForInaccessibleWALFile(file, e))
            return;
        } catch (final IOException e) {
          if (fenceForInaccessibleWALFile(file, e))
            return;
        }
      }
  }

  /**
   * #7479: a WAL file this instance still has open just became inaccessible. Under normal single-process
   * operation that never happens - the OS keeps an open file's content reachable through its descriptor even
   * past an unlink - so it means something outside this instance's control removed it (the reported case: a
   * second embedded process/instance sharing the same database directory, its own clean close deleting every
   * *.wal file it could see). Retrying this check every second forever, as before, only produced an unbounded
   * flood of identical stack traces while the database kept silently accepting writes into a WAL pool that
   * can no longer be trusted. Fence it once instead, the same way a post-WAL-append commit failure already
   * does (#5053): fenceForRecovery() logs a single clear SEVERE line and the housekeeping timer cancels
   * itself on its next tick (the isFencedForRecovery() guard in checkWALFiles).
   *
   * @return true when the database was fenced, in which case there is no point checking the rest of the pool
   * - the whole database is about to stop being usable anyway.
   */
  private boolean fenceForInaccessibleWALFile(final WALFile file, final IOException cause) {
    if (database.getEmbedded() instanceof LocalDatabase localDatabase) {
      localDatabase.fenceForRecovery(
          "WAL file '" + file + "' became inaccessible while still open; check whether another process or "
              + "database instance is writing to this database's files", cause);
      return true;
    }
    // No LocalDatabase to fence (a wrapper this issue does not otherwise reach): fall back to the original
    // behaviour of logging and continuing to check the rest of the pool.
    LogManager.instance().log(this, Level.SEVERE, "Error on WAL file management for file '%s'", cause, file);
    return false;
  }

  /**
   * Test-support hook (issue #7479): lets a test simulate an active WAL file becoming inaccessible
   * without depending on filesystem-specific unlink-while-open semantics, which do not reproduce the
   * failure portably (see {@code TransactionManagerWalFileLostFencesTest}).
   */
  WALFile replaceActiveWALFileForTesting(final int index, final WALFile replacement) {
    final WALFile previous = activeWALFilePool[index];
    activeWALFilePool[index] = replacement;
    return previous;
  }

  /**
   * Test-support hook: runs one pass of the periodic WAL housekeeping check on demand instead of
   * waiting for the once-a-second timer.
   */
  void checkWALFilesForTesting() {
    checkWALFiles();
  }

  /**
   * Test-support hook (issue #8356): seeds {@link #inactiveWALFilePool} directly, so a test can populate it
   * without waiting for a real file to cross {@link #MAX_LOG_FILE_SIZE}.
   */
  void addInactiveWALFileForTesting(final WALFile file) {
    addToInactivePool(file);
  }

  /**
   * Test-support hook (issue #8356): runs {@link #cleanWALFiles} directly, the same method both the
   * once-a-second housekeeping timer and {@link #close} call, so a test can drive concurrent callers
   * against it deterministically instead of racing the real timer.
   */
  boolean cleanWALFilesForTesting(final boolean dropFiles, final boolean force, final boolean syncDataOnDrop) {
    return cleanWALFiles(dropFiles, force, syncDataOnDrop);
  }

  /**
   * Test-support hook (issue #7479): the value {@link #checkWALFiles}'s rotation would use for its next
   * WAL file name, so a test can pre-create and lock a colliding file at exactly that name.
   */
  long getLogFileCounterForTesting() {
    return logFileCounter.get();
  }

  private boolean cleanWALFiles(final boolean dropFiles, final boolean force) {
    return cleanWALFiles(dropFiles, force, false);
  }

  /**
   * Removes inactive WAL files, either dropping them ({@code dropFiles}) or just closing them.
   *
   * @param dropFiles       when true the WAL files are physically deleted, otherwise only closed
   * @param force           when true a file is removed even if it still has pages pending to flush
   * @param syncDataOnDrop  when true the data files touched by the WAL are fsync'd before the WAL is dropped.
   *                        {@code WALFile.notifyPageFlushed()} decrements the pending-pages counter right after a
   *                        {@code write()} that only reaches the OS page cache, so {@code pendingPagesToFlush == 0}
   *                        does not mean the data is durable. Dropping the WAL at that point would, on a power loss
   *                        before the OS writes the dirty pages back, lose committed transactions and silently
   *                        corrupt later transactions on the same pages (issue #4509). Used by the runtime WAL
   *                        rotation path; the clean-close path already fsyncs via {@code FileManager.syncFiles()}
   *                        before it gets here.
   */
  private boolean cleanWALFiles(final boolean dropFiles, final boolean force, final boolean syncDataOnDrop) {
    boolean droppedAny = false;
    // #8356: inactiveWALFilePool is a Collections.synchronizedList, which only makes each INDIVIDUAL call
    // (add/remove/size) atomic - its own Javadoc requires the caller to synchronize on the list for manual
    // iteration. This method used a raw iterator, so a concurrent add() from the background rotation timer
    // (checkWALFiles, run every second on its own Timer thread) or from a second, racing close() could land
    // between this iterator's hasNext()/next() and throw ConcurrentModificationException out of it.remove().
    synchronized (inactiveWALFilePool) {
      if (inactiveWALFilePool.isEmpty())
        return true;

      // #8923: decide EVERY removable file before the fsync below, never after it. The flush thread decrements a
      // file's pending counter (WALFile.notifyPageFlushed) right after a write() that only reaches the OS page
      // cache and without taking any lock this pass holds, so a counter read AFTER the fsync can be zero because
      // of a page the fsync did not cover. A file selected here had zero pending pages before the fsync, so every
      // one of its pages is covered by it; a file that reaches zero later waits for the next pass and its fsync.
      // A commit between its two columnar marks keeps its file too (spec 6.2): its first mark may have been applied from the
      // previous page images, so the file stays its only record until the second one ran. Read AFTER the pending pages: the
      // commit raises its marks counter before publishing the pages that counter covers, which only then can reach the disk
      final List<WALFile> removable = new ArrayList<>(inactiveWALFilePool.size());
      for (final WALFile file : inactiveWALFilePool)
        if (force || !dropFiles || file.getPendingPagesToFlush() == 0 && file.getPendingColumnarMarks() == 0 && !heldByQueuedColumnarMarks(file))
          removable.add(file);

      pruneQueuedColumnarMarks();

      if (removable.isEmpty())
        return false;

      // Make the data pages durable before the WALs that protect them are deleted: one fsync per pass, not per file
      // (issues #4509, #8626).
      if (dropFiles && syncDataOnDrop && !database.getFileManager().syncFiles())
        // #4934: the fsync failed - the data these WALs protect may never reach the disk. Dropping them now would
        // make it unrecoverable; abort this pass, the rotation retries later.
        return false;

      // Spec 6.5 (R27): the columnar recovery set is persisted before ANY drop, whatever the caller (the housekeeping and the
      // close pass no fsync): the pages it names are the dirty and unflushed pages of the projections, which a crash after the
      // drop could otherwise only learn from the WAL being deleted here. A failure aborts the pass as a failed fsync does
      if (dropFiles && !persistColumnarRecoverySet())
        return false;

      for (final WALFile file : removable) {
        try {
          final Map<String, Object> fileStats = file.getStats();
          statsPagesWritten.addAndGet((Long) fileStats.get("pagesWritten"));
          statsBytesWritten.addAndGet((Long) fileStats.get("bytesWritten"));
          statsForcedWrites.addAndGet((Long) fileStats.get("forcedWrites"));

          if (dropFiles) {
            file.drop();
            droppedAny = true;
          } else
            file.close();

        } catch (final IOException e) {
          LogManager.instance().log(this, Level.SEVERE, "Error on %s WAL file '%s'", e, dropFiles ? "dropping" : "closing", file);
        }
        // Out of the pool as soon as it is handled, so an unchecked exception from a later file cannot leave an
        // already-dropped file behind for the next pass to drop again.
        inactiveWALFilePool.remove(file);
      }
    }

    // Runtime WAL rotation (uniquely identified by syncDataOnDrop; the clean-close path persists the
    // marker itself): the dropped WAL was the only recovery source for the transaction counter, so a
    // later force-kill (no clean close) would make an intact database report lastTxId=-1 to the HA
    // bootstrap protocol and be needlessly re-installed from a full leader snapshot (issue #5277).
    // Persist the marker the moment that recovery source disappears.
    if (dropFiles && syncDataOnDrop && droppedAny)
      writePersistedLastTransactionId();

    return inactiveWALFilePool.isEmpty();
  }

  /** The columnar recovery set of the database persisted (or nothing to persist): false when it could not be written. */
  private boolean persistColumnarRecoverySet() {
    final ColumnarIndexManager columnar = database.getColumnarIndexManager();
    return columnar == null || columnar.persistRecoverySet();
  }

  /**
   * Package-private test hook: runs one runtime WAL-rotation pass exactly as the background timer
   * does - retires every active WAL file (ignoring the size threshold) and drops the inactive ones
   * whose pages all reached the disk, fsyncing data first. Lets tests exercise the rotation persistence
   * (issue #5277) without writing 64MB of log to cross {@link #MAX_LOG_FILE_SIZE}.
   * <p>
   * Like the timer it never forces the drop: a retired file still protecting a page the flush thread has
   * not written yet stays in the inactive pool for a later pass. This hook used to force it, which deleted
   * the only durable copy of a committed transaction whenever the asynchronous page flush lagged behind the
   * commit, so a crash right after lost it. A caller that needs the drop to happen waits for the pages
   * first ({@link PageManager#waitAllPagesOfDatabaseAreFlushed}).
   *
   * @return true when every inactive WAL file was dropped
   */
  boolean rotateAndDropWALForTesting() throws IOException {
    return rotateAndDropWALForTesting(false);
  }

  /**
   * {@link #rotateAndDropWALForTesting()}, with {@code force} true dropping every inactive WAL file whatever it still protects: a file
   * with pages not yet flushed, or with a commit between its two columnar marks, included. Only for a test that makes those pages
   * durable another way, or that wants exactly that loss.
   *
   * @return true when every inactive WAL file was dropped
   */
  boolean rotateAndDropWALForTesting(final boolean force) throws IOException {
    if (activeWALFilePool != null)
      for (int i = 0; i < activeWALFilePool.length; ++i) {
        final WALFile file = activeWALFilePool[i];
        if (file != null && file.isOpen()) {
          activeWALFilePool[i] = database.getWALFileFactory()
              .newInstance(database.getDatabasePath() + File.separator + "txlog_" + logFileCounter.getAndIncrement() + ".wal");
          file.setActive(false);
          addToInactivePool(file);
        }
      }
    return cleanWALFiles(true, force, true);
  }

  @Override
  public String toString() {
    return "TransactionManager for database '" + database.getName() + "':" + fileIdsLockManager;
  }

  /**
   * A group commit's WAL record, queued until a flush pass writes it (see {@link #queueTransactionToWAL}). The bytes written
   * are {@code buffer}, serialized under the commit's file locks, so a later change to the pages cannot alter the record:
   * {@code pages} is only used to attach each page to the WAL file the record lands in, for the ack of its flush.
   */
  private record DeferredWALWrite(List<MutablePage> pages, WALFile.FlushType sync, long txId, Binary buffer) {
  }

  /** See {@link #walSyncFaultInjector}. */
  interface WALSyncFaultInjector {
    void beforeSync(WALFile file) throws IOException;

    /** Runs before each queued WAL record a group-commit pass writes. */
    default void beforeWrite(final long txId) throws IOException {
      // no fault by default: a test overrides it to fail the write of a given transaction
    }
  }
}
