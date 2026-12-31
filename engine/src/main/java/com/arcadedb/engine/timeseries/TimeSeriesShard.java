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
package com.arcadedb.engine.timeseries;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.engine.Component;
import com.arcadedb.engine.ComponentFile;
import com.arcadedb.engine.OwnTransaction;
import com.arcadedb.engine.codec.DeltaOfDeltaCodec;
import com.arcadedb.engine.codec.DictionaryCodec;
import com.arcadedb.engine.timeseries.TimeSeriesSealedStore.BlockDirectorySnapshot;
import com.arcadedb.engine.timeseries.codec.TimeSeriesCodec;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.log.LogManager;
import com.arcadedb.schema.ContinuousAggregate;
import com.arcadedb.schema.ContinuousAggregateImpl;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.schema.LocalTimeSeriesType;

import java.io.File;
import java.io.IOException;
import java.util.logging.Level;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Consumer;

/**
 * Pairs a mutable TimeSeriesBucket with a sealed TimeSeriesSealedStore.
 * Implements crash-safe compaction.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class TimeSeriesShard implements AutoCloseable {

  /**
   * A projection of NO value columns, for {@link #hasRowsInRange}: every read path builds a row as
   * {@code columnIndices.length + 1} slots with the timestamp in slot 0, so this asks for the timestamp alone and
   * decodes not one value. Shared rather than allocated per shard per call - the probe visits every shard.
   */
  private static final int[]                NO_COLUMNS            = new int[0];
  /**
   * The visitor {@link #hasRowsInRange} is: the first row it is offered is the answer, so it always asks to stop.
   * Stateless, hence one instance rather than a lambda captured per call.
   */
  private static final TimeSeriesRowVisitor STOP_AT_THE_FIRST_ROW = row -> false;
  /** The change of a session that only ships the record {@link #invalidateContinuousAggregatesBehindWatermark} already applied. */
  private static final Runnable             NO_SCHEMA_CHANGE      = () -> { };

  /**
   * The longest a compaction waits, at each of its commits of the header page, for an entry of another node to be applied here
   * (issue #12470). The entry holds a version of the page from its validation by the leader until its apply, one Raft round
   * trip: milliseconds on a healthy cluster, so this is a generous multiple of it, and short enough that a request nothing will
   * ever apply (the ledger sweeps it only after several client timeouts) costs a few seconds of a maintenance pass and not more.
   */
  static final long RESERVATION_WAIT_MS = 1_000L;

  /**
   * How many samples of the mutable pages a compaction reads, sorts and compresses at a time: two sealed blocks' worth
   * ({@link #SEALED_BLOCK_SIZE}). The pages are compacted window by window, so this, and not the size of the mutable bucket,
   * is what a compaction holds in heap.
   */
  static final int COMPACTION_WINDOW_SAMPLES = 2 * 65_536;

  /**
   * Test-only hook (issue #10673): when set, run on the appending thread once the samples have committed and before the late-sample
   * record is looked at again, so a test can observe what the followers hold at the point a leader lost right after the commit would
   * have left them. Public only because the test that sets it is an HA integration test in another module
   * ({@code ContinuousAggregateLateSampleReplicationIT}); nothing outside tests may set it, and a test that does clears it
   * in a {@code finally}. Read once per append that committed: one volatile read.
   */
  public static volatile Runnable TEST_AFTER_APPEND_COMMIT_HOOK = null;

  private final int                    shardIndex;
  // The name the type is published under, which a rename changes once it is published (issue #10749): it names the type in the
  // sealed blobs this shard ships to the followers, which resolve it by that name
  private volatile String              typeName;
  private final DatabaseInternal       database;
  private final List<ColumnDefinition> columns;
  private final long                   compactionBucketIntervalMs;
  private final TimeSeriesBucket       mutableBucket;
  private final TimeSeriesSealedStore  sealedStore;
  // LOCK ORDERING: any code path that takes both {@link #appendLock} and {@link #compactionLock}
  // MUST acquire appendLock FIRST (see appendSamples()). compact() takes only compactionLock
  // (never appendLock), so no inversion exists today; preserve this order to keep it that way.
  // Read lock: held by scan/iterate (concurrent reads allowed).
  // Write lock: held by compact() to prevent queries from seeing data twice
  // during the window where sealed blocks are written but mutable not yet cleared.
  private final ReentrantReadWriteLock compactionLock  = new ReentrantReadWriteLock();
  // The mutual exclusion of EVERY operation that rewrites this shard's sealed file (issue #9771):
  //  - compact()             (Phases 3 and 4b are lock-free, and they own .ts.sealed.tmp)
  //  - mergeSmallBlocks()    (its own .ts.sealed.merge.tmp, but it installs a directory planned against a snapshot)
  //  - runSealedRewrite()    (retention and delete, through TimeSeriesEngine: truncateBefore() uses .ts.sealed.tmp as well)
  //  - downsample()          (its own .ts.sealed.downsample.tmp, written outside the compaction lock like a merge's, issue #12610)
  // All of them either share that one temp path or install a block directory computed from a snapshot of the live store, so
  // two of them overlapping corrupt each other's temp file or silently undo each other's result (a retention pass inside a
  // compaction's window put the retired blocks back). compactionLock is NOT this lock: compaction deliberately does not hold
  // it for the long part of its work. Lock order: compactionMutex first, then compactionLock.
  // The HA replication session (runWithCompactionReplication) comes AFTER the mutex, for every rewrite (issue #13344): compact(),
  // mergeSmallBlocks() and downsample() take the mutex and then open the session, and retention and delete (one session for all
  // shards) take the mutex of every shard, in shard order, with acquireRewriteOwnership() and only then open the session; their
  // runSealedRewrite() finds the mutex already theirs. Opening a session never waits (FileManager.startRecordingChanges() answers
  // false when one is already active and the wrapper then returns false without running the work, a deferred pass), so the mutex is
  // the only lock a rewrite waits for, and it must be waited for with NO session open: on an HA leader every commit of the database
  // waits for a session in progress, so a session parked on a mutex that a compaction or a downsample holds for its lock-free phases
  // stalls every append of the database until that ends (up to arcadedb.ha.quorumTimeout, then the commit gives up waiting).
  // runSealedRewrite() and downsample() must not be called while holding compactionLock (a read lock cannot be upgraded); their
  // callers in TimeSeriesEngine hold none.
  private final ReentrantLock          compactionMutex = new ReentrantLock();
  // Serializes concurrent appendSamples() calls on this shard.
  // Multiple threads routing to the same shard via round-robin would otherwise produce
  // MVCC conflicts (ConcurrentModificationException) on page 0, because each call
  // starts its own nested transaction and two transactions cannot both modify the same
  // page version at commit time.  With this lock, only one append runs the begin→commit
  // cycle at a time per shard, so page versions are always consistent at commit.
  // Writes to *different* shards are still fully concurrent.
  private final Lock                   appendLock      = new ReentrantLock();
  // Throttle (60s window) for the oversized-sealed-store WARNING so a permanently-too-large shard
  // does not spam the log every maintenance cycle.
  private volatile long                lastOversizedWarnMs = 0;
  // Set when a delete rewrote this shard's sealed file, cleared once the replication session that carries it has been published
  // (issue #10342). A delete that failed on a later shard publishes nothing, so the followers still hold the old sealed bytes, and
  // the statement run again finds nothing left to delete here: the flag is what makes that run ship the file all the same
  private volatile boolean             sealedDeleteUnpublished = false;
  // Every append in flight under HA, from before its check for late samples to the end of its commit (issue #10857): a refresh must
  // not move the watermark of a continuous aggregate past samples that may commit after it read the source. Every one, whatever the
  // aggregates over the type when it checks (issue #10940): an aggregate created after the check refreshes before the commit. A plain
  // array under a monitor rather than a concurrent collection: a few appends at most are in flight per shard, each adds and removes
  // one entry, and the monitor is also what orders the registration before the read of the aggregates and of the refresh flag (see
  // ContinuousAggregateImpl.invalidateLateSamples)
  private final Object                 inFlightAppendsLock     = new Object();
  private long[]                       inFlightAppendMinTs     = new long[4];
  private int                          inFlightAppends         = 0;

  /**
   * Test-only hook. When non-null, fires in {@link #compactInternal()} immediately before Phase 4c
   * acquires the write lock. Used to race concurrent appends against Phase 4c deterministically.
   * <p>
   * Tests that set this MUST reset it to {@code null} in an {@code @AfterEach} method, otherwise
   * it leaks into subsequent tests in the same JVM and silently alters their compaction timing.
   */
  public static volatile Runnable TEST_PRE_PHASE4C_HOOK = null;

  /**
   * Test-only hook (issue #9770). When non-null, fires in {@link #compactInternal()} between Phase 4a and Phase 4b, that is
   * once the temp file exists and before anything else is appended to it: throw from it to prove that a compaction failing in
   * the window the Phase 3 cleanup arm does not cover leaves no temp file behind. Same reset rule as
   * {@link #TEST_PRE_PHASE4C_HOOK}.
   */
  static volatile Runnable TEST_PRE_PHASE4B_HOOK = null;

  /**
   * Test-only hook (issue #9716). When non-null, fires in {@link #compactInternal()} inside Phase 4c, under the
   * compaction write lock, after the sealed file has been swapped in and before the mutable bucket is cleared: the one
   * instant at which the compacted rows sit in both layers. Used to prove that a reader taking both layers in one
   * compaction read-lock window cannot observe that instant. Same reset rule as {@link #TEST_PRE_PHASE4C_HOOK}.
   */
  public static volatile Runnable TEST_PHASE4C_AFTER_SWAP_HOOK = null;

  /**
   * Test-only fault-injection hook (issue #6406 item 5). When non-null, fires in
   * {@link #checkMutableIntegrity} immediately before the {@code FIX} transaction's commit -
   * but only on the path that actually reaches a commit, a repair with something to write. Set
   * to a non-null {@link Consumer} (the argument is {@code "<type>_shard_<index>"}) to simulate the
   * compaction-race arm this method's own javadoc documents but cannot exercise deterministically
   * without a live concurrent compaction: throw from the consumer, exactly as a losing
   * {@link ConcurrentModificationException} from the real commit would. Same idiom as
   * {@code RaftReplicatedDatabase.TEST_PHASE2_COMMIT_FAULT} for the equivalent leader-side problem.
   * <p>
   * One static field for every {@code TimeSeriesShard} in the JVM, not one per instance or per type - same
   * shape as {@link #TEST_PRE_PHASE4C_HOOK}, and safe today for the same reason: this module runs with a single
   * Surefire fork and no parallel test execution, so at most one test has it armed at a time. Do not enable
   * parallel test execution for this module without addressing this hook (and {@link #TEST_PRE_PHASE4C_HOOK}) -
   * two tests racing to arm/clear the same field would each risk firing the other's fault, or clearing a fault
   * a still-running test needed.
   * <p>
   * Tests that set this MUST reset it to {@code null} in an {@code @AfterEach} method, for the same
   * reason as {@link #TEST_PRE_PHASE4C_HOOK} above.
   */
  public static volatile Consumer<String> TEST_FIX_COMMIT_FAULT = null;

  /**
   * Test-only fault-injection hook (issue #10970). When non-null, fires in {@link #appendSamples} immediately before each
   * attempt's commit, inside the same {@code try} that handles a losing {@link ConcurrentModificationException}: throw one from
   * it to drive the retry loop deterministically, which a standalone database never reaches on its own. Same reset rule as
   * {@link #TEST_PRE_PHASE4C_HOOK}.
   */
  static volatile Runnable TEST_APPEND_COMMIT_FAULT = null;

  public TimeSeriesShard(final DatabaseInternal database, final String baseName, final int shardIndex,
                         final List<ColumnDefinition> columns) throws IOException {
    this(database, baseName, shardIndex, columns, 0);
  }

  /**
   * Assumes the current mutable row format, so it must not be used to open a type whose stored
   * {@code mutableFormatVersion} says otherwise: that would read inline tag bytes as dictionary ids.
   * Test-only for that reason - the engine threads the type's own version through the constructor below.
   */
  public TimeSeriesShard(final DatabaseInternal database, final String baseName, final int shardIndex,
                         final List<ColumnDefinition> columns, final long compactionBucketIntervalMs) throws IOException {
    this(database, baseName, shardIndex, columns, compactionBucketIntervalMs,
        TimeSeriesTagDictionary.openOrCreate(database, baseName, columns, TimeSeriesBucket.CURRENT_VERSION));
  }

  /**
   * @param tagDictionary the type's shared tag dictionary, or {@code null} to store TAG STRING columns
   *                      inline as mutable format version 0 did
   */
  public TimeSeriesShard(final DatabaseInternal database, final String baseName, final int shardIndex,
                         final List<ColumnDefinition> columns, final long compactionBucketIntervalMs,
                         final TimeSeriesTagDictionary tagDictionary) throws IOException {
    this(database, baseName, shardIndex, columns, compactionBucketIntervalMs, tagDictionary, TimeSeriesBucket.CURRENT_VERSION);
  }

  /**
   * @param tagDictionary        the type's shared tag dictionary, or {@code null} to store TAG STRING columns inline as mutable
   *                             format version 0 did
   * @param mutableFormatVersion the type's mutable row format version, which also decides whether a row carries a null bitmap
   *                             (issue #9721)
   */
  public TimeSeriesShard(final DatabaseInternal database, final String baseName, final int shardIndex,
                         final List<ColumnDefinition> columns, final long compactionBucketIntervalMs,
                         final TimeSeriesTagDictionary tagDictionary, final int mutableFormatVersion) throws IOException {
    this(database, baseName, shardIndex, columns, compactionBucketIntervalMs, tagDictionary, mutableFormatVersion,
        TimeSeriesSealedStore.NO_OWNER);
  }

  /**
   * @param typeOwner the owner id of the type ({@code LocalTimeSeriesType#getSealedOwner()}), from which the shard's sealed store
   *                  derives its own (issue #11274), or {@link TimeSeriesSealedStore#NO_OWNER} for a type that has none
   */
  public TimeSeriesShard(final DatabaseInternal database, final String baseName, final int shardIndex,
                         final List<ColumnDefinition> columns, final long compactionBucketIntervalMs,
                         final TimeSeriesTagDictionary tagDictionary, final int mutableFormatVersion, final long typeOwner)
      throws IOException {
    // the name of every file of the shard starts with the name of the type
    LocalTimeSeriesType.checkValidName(baseName);
    this.shardIndex = shardIndex;
    this.typeName = baseName;
    this.database = database;
    this.columns = columns;
    this.compactionBucketIntervalMs = compactionBucketIntervalMs;

    final String shardName = baseName + "_shard_" + shardIndex;
    final String shardPath = database.getDatabasePath() + File.separator + shardName;
    final LocalSchema schema = (LocalSchema) database.getSchema();

    // Check if the bucket was already loaded by the component factory (cold open)
    final Component existing = schema.getFileByName(shardName);
    if (existing instanceof TimeSeriesBucket tsb) {
      this.mutableBucket = tsb;
      this.mutableBucket.setColumns(columns, tagDictionary, mutableFormatVersion);
    } else {
      // First-time creation: register the file with the schema BEFORE initialising the header
      // page, so that the nested-TX commit in initHeaderPage() can resolve the file by its ID.
      this.mutableBucket = new TimeSeriesBucket(database, shardName, shardPath, columns, tagDictionary, mutableFormatVersion);
      schema.registerFile(mutableBucket);
      // Initialise the header page in a self-contained nested transaction.  Using a nested TX
      // here ensures that page 0 is committed immediately and is NOT placed in any enclosing
      // transaction's dirty set.  This is required so that the nested TX used by appendSamples()
      // can later commit page 0 without conflicting with an enclosing transaction that was open
      // when this shard was created (a common test pattern).
      // Route through the wrapped (HA) database so that, when this shard is created during a
      // replicated DDL (CREATE TIMESERIES TYPE wrapped in recordFileChanges), the header-page write
      // is captured and shipped to followers together with the file-creation SCHEMA_ENTRY. On a
      // standalone database getWrappedDatabaseInstance() returns the same instance, so behaviour is
      // unchanged.
      final DatabaseInternal db = database.getWrappedDatabaseInstance();
      final OwnTransaction tx = OwnTransaction.begin(db);
      try {
        mutableBucket.initHeaderPage();
        tx.commit();
      } catch (final Exception e) {
        // Only this method's own transaction, never the caller's: a shard is commonly created from inside an
        // open transaction, and a failed commit() has already popped ours (issue #7732).
        tx.rollbackIfMine();
        throw e instanceof IOException ? (IOException) e :
            new IOException("Failed to initialise header for shard " + shardIndex, e);
      }
    }

    // The mutable bucket is deliberately NOT closed when the sealed store fails to open. By the time control
    // reaches here it is registered with the schema on BOTH branches above - the component factory registered it
    // on a cold open, and the creation branch calls registerFile() itself - so the schema owns its lifecycle and
    // will close it with the database. Closing it here never prevented a leak; it only made the file unusable,
    // because PaginatedComponentFile.close() sets open=false and its own lazy reopen then refuses ("was closed on
    // purpose"), for the life of the process. That was harmless while a failed initEngine() meant the type
    // vanished from the schema, and became the thing standing in the way of recovery once #6356 made the type stay
    // registered: retrying initEngine() after the sealed file is repaired reuses this very component and produced
    // a type reporting isEngineAvailable() == true whose every read threw FileNotFoundException (issue #6839).
    // The failure at initHeaderPage() a few lines above already propagates without closing, for the same reason.
    final boolean readOnly = database.getMode() == ComponentFile.MODE.READ_ONLY;
    this.sealedStore = new TimeSeriesSealedStore(shardPath, columns,
        GlobalConfiguration.decodedBlockCacheBytes(database.getConfiguration()), TimeSeriesSealedStore.shardOwner(typeOwner, shardIndex),
        readOnly);
    this.sealedStore.setDownsampledGranularityWritable(
        () -> database.getWrappedDatabaseInstance().canWriteDownsampledGranularity());
    mutableBucket.setSealedStore(sealedStore);

    // Crash recovery: if a compaction was interrupted, truncate any partial sealed blocks. A READ_ONLY database only hides
    // them from its reads and leaves the file and the flag to the next READ_WRITE open (issue #15516).
    //
    // On `database` and not on getWrappedDatabaseInstance(), unlike the header-page write above: this is a LOCAL
    // repair of this node's own files. The sealed file is truncated on disk, which no WAL entry can carry, so
    // shipping the page write that goes with it would tell followers about half a repair that only happened here.
    //
    // Its own transaction, tracked, for the reason the two blocks above track theirs: a failed commit() has
    // already popped it, and a shard is commonly constructed from inside a caller's transaction - the comment on
    // initHeaderPage says so - which is the transaction a bare isTransactionActive() would have rolled back
    // (issue #7732, code review on PR #7747).
    final OwnTransaction recovery = OwnTransaction.begin(database);
    try {
      if (mutableBucket.isCompactionInProgress()) {
        final long watermark = mutableBucket.getCompactionWatermark();
        sealedStore.truncateToBlockCount(watermark);
        if (readOnly)
          recovery.rollbackIfMine();
        else {
          mutableBucket.setCompactionInProgress(false);
          recovery.commit();
        }
      } else {
        // Nothing to repair: the transaction opened to ask the question is closed with the question.
        recovery.rollbackIfMine();
      }
    } catch (final Exception e) {
      recovery.rollbackIfMine();
      // The sealed store is this shard's own file handle and nothing else will close it, so it must be. The
      // mutable bucket must NOT be, for the reason spelled out above the sealed-store construction: it is
      // schema-registered, the schema owns closing it, and PaginatedComponentFile.close() is permanent. This
      // branch is the second way into that trap and it is the one a retry is most likely to meet - both
      // truncateToBlockCount's temp-file rewrite and the commit below it can throw - so closing here would poison
      // the bucket on the very attempt meant to bring the type back (issue #6839).
      try { this.sealedStore.close(); } catch (final Exception ignored) {}
      throw e instanceof IOException ? (IOException) e :
          new IOException("Crash recovery failed for shard " + shardIndex, e);
    }
  }

  /**
   * Appends samples held as one boxed value array per non-timestamp column. Values are unboxed as
   * they are written, without an intermediate copy; see {@link #appendSamples(TimeSeriesRowSource)}
   * for the primitive form and for the locking semantics both share.
   */
  public void appendSamples(final long[] timestamps, final Object[]... columnValues) throws IOException {
    appendSamples(mutableBucket.newRowSource(timestamps, columnValues));
  }

  /**
   * Appends samples to the mutable bucket.
   * <p>
   * <b>Transaction scope (#7410): this method commits its own transaction, whatever the caller has open.</b>
   * This is the canonical statement of that contract - it is where the behaviour lives, so the entry points
   * above it ({@link TimeSeriesEngine#appendSamples(long[], Object[][])},
   * {@link TimeSeriesEngine#appendBatch(long[], Object[][])}, {@code SaveElementStep.saveToTimeSeries},
   * {@link TimeSeriesGateway#write}) state only what it means for their own callers and link back here for
   * the mechanism, rather than each carrying its own copy of it to drift out of sync. Drifting out of sync
   * is what #7410 was.
   * <p>
   * The mechanism: the {@code db.begin()}/{@code db.commit()} pair below is <i>nested</i> when a transaction
   * is already active on this thread, and an ArcadeDB nested transaction is an independent transaction rather
   * than a savepoint. {@code LocalDatabase.begin()} pushes a <i>new</i> {@code TransactionContext} onto the
   * thread's stack instead of joining the open one; the matching {@code commit()} takes
   * {@code getLastTransaction()} - that new context - and runs the full
   * {@code commit1stPhase}/{@code commit2ndPhase} on it, then pops it. Nothing merges its changes into the
   * transaction underneath. So the mutable-bucket pages are published here and now, not by the caller's
   * commit; they are visible to every other reader as soon as this method returns; and the caller's
   * {@code rollback()} does not take them back. {@code TimeSeriesEngineTest} pins it, and
   * {@code Issue7370GrpcTimeSeriesInTransactionIT} pins the same contract over the wire.
   * <p>
   * <b>Decision (#7657): it stays this way, and the reason is {@link #appendLock} rather than a preference.</b>
   * #7410 left open whether the append should instead join the caller's transaction, so that
   * {@code INSERT INTO <timeseries type>} became atomic with its own statement. It should not. Every append
   * writes page 0 - the header holds the sample count and the min/max timestamps - so two appends to one shard
   * always want the same page version, and the serialization described in the next paragraph is the only
   * reason they never contend for it. An append that wrote through the caller's transaction could not be
   * serialized that way: the commit would belong to the caller, and a shard cannot hold a lock until an
   * arbitrary user transaction ends without making one client's open transaction block every other writer of
   * that shard. Both would then stage the same page, and one would lose its <i>whole</i> transaction to a
   * {@link ConcurrentModificationException} that is not the shard's to retry - the loop below retries a commit
   * this method owns. {@code TimeSeriesEngineTest} measures it. What it means for users is
   * documented where they meet it: the {@code /api/v1/ts/{database}/write} and
   * {@code /api/v1/command/{database}} entries of the OpenAPI document, and {@code TimeSeriesWriteSummary} in
   * the gRPC proto.
   * <p>
   * Concurrent calls on the <em>same shard</em> are serialized by {@link #appendLock} so that
   * MVCC page-version conflicts can never arise between two concurrent appends.  Writes to
   * different shards still proceed in parallel.
   * <p>
   * On Raft HA leaders, the compaction read lock is released before {@code commit()} to prevent a
   * deadlock. {@code commit()} calls {@code waitForActiveRecordingSession()}, which waits for the
   * compaction recording session to end; but the session ends only after Phase 4c (which needs the
   * write lock); and Phase 4c cannot acquire the write lock while this thread holds the read lock.
   * Releasing the lock early lets Phase 4c proceed.  If Phase 4c clears the mutable bucket before
   * our commit, we get a {@code ConcurrentModificationException} and retry transparently on the
   * freshly-cleared page (see issue #4458). In standalone mode the lock is held through commit as
   * before, since there is no recording-session deadlock.
   * <p>
   * <b>New tag values are interned before the append transaction begins (issue #12807)</b>, in the dictionary's own transaction
   * (see {@link TimeSeriesTagDictionary}), so an append costs the caller one level of nesting whatever its tag values. Interning
   * used to run inside the append transaction and nest one level more, and a script's {@code BEGIN} under the transaction of the
   * HTTP command handler then went past the limit of 3 on the first sample carrying a value never seen before. It runs outside
   * {@link #appendLock} and {@link #compactionLock} too: the dictionary serializes itself, and under HA its commit passes the same
   * recording-session gate as any other, which must not be waited on holding the compaction read lock (see above). The trade-off:
   * an append that fails after interning (in the late-sample check, the append itself or its commit) leaves the values it interned
   * as unused dictionary entries, which count toward the type's cardinality cap - the same tolerance the dictionary already has for
   * a data transaction that rolls back after it committed its ids.
   * <p>
   * The source is read once per retry attempt, and its timestamps once more when the type has a continuous aggregate (issue
   * #10502): after the commit off HA, before it under HA (issue #10673), always under HA (issue #10940). It is never retained, and
   * read on the calling thread only, as {@link TimeSeriesRowSource} promises its implementations.
   * <p>
   * Under HA the late-sample record ships before the samples, judged against the watermark seen then. From before that check to the
   * end of the commit the append is registered as in flight with its oldest timestamp (issue #10857), and a refresh that begins in
   * that window does not move the watermark past the bucket of that timestamp, nor clear a record the append may have added to (see
   * {@link #oldestInFlightAppendTs}): the samples cannot become late, or lose their record, only once they commit, which would ship
   * their record after the commit, as before #10673. Registered whatever the aggregates, before reading them (issue #10940): the first
   * refresh of an aggregate created between the check and the commit finds the append too. That costs an append to a type without
   * aggregates one pass over its timestamps, against the replication round trip of its commit.
   */
  public void appendSamples(final TimeSeriesRowSource source) throws IOException {
    // Route the append transaction through the HA wrapper so the mutable-bucket page writes are
    // shipped to followers via the Raft WAL (TX_ENTRY). On a standalone database,
    // getWrappedDatabaseInstance() returns the same instance.
    final DatabaseInternal db = database.getWrappedDatabaseInstance();

    try {
      mutableBucket.internTagValues(source);
    } catch (final RuntimeException e) {
      // A value past the cardinality cap or the length limit: reported as when interning ran inside the append transaction
      throw new IOException("Failed to append timeseries samples", e);
    }

    // Under HA the append is in flight from before its check for late samples to the end of its commit, see oldestInFlightAppendTs
    final LateSampleRange inFlight = db.isReplicated() && source.size() > 0 ? timestampRange(source) : null;
    if (inFlight != null)
      registerInFlightAppend(inFlight.minTs());
    LateSampleRange shippedBeforeCommit = null;
    boolean committed = false;
    try {
      // Under HA the record of the samples behind a watermark ships BEFORE them (issue #10673), see shipLateSampleRecordBeforeCommit
      if (inFlight != null)
        shippedBeforeCommit = shipLateSampleRecordBeforeCommit(inFlight);

      appendLock.lock();
      try {
        for (int attempt = 3; attempt > 0; attempt--) {
          compactionLock.readLock().lock();
          boolean readLockHeld = true;
          try {
            // Tracked rather than inferred from isTransactionActive(): after a FAILED commit the transaction begun
            // here is already off the thread's stack, so "is a transaction active" answers for the CALLER's and
            // rolling that back discards work this append knows nothing about (issue #7732).
            final OwnTransaction tx = OwnTransaction.begin(db);
            try {
              mutableBucket.appendInternedSamples(source);
            } catch (final Exception e) {
              tx.rollbackIfMine();
              throw e instanceof IOException ? (IOException) e : new IOException("Failed to append timeseries samples", e);
            }
            // On Raft HA leaders, release the read lock BEFORE commit. See appendSamples() javadoc for
            // why. In standalone (non-replicated) mode there is no waitForActiveRecordingSession()
            // call in commit(), so no deadlock is possible and the read lock must be held through
            // commit to protect Phase 4c from MVCC conflicts.
            if (db.isReplicated()) {
              compactionLock.readLock().unlock();
              readLockHeld = false;
            }
            try {
              final Runnable commitFault = TEST_APPEND_COMMIT_FAULT;
              if (commitFault != null)
                commitFault.run();
              tx.commit();
              committed = true;
              break; // success
            } catch (final ConcurrentModificationException e) {
              // Phase 4c committed a page-0 clear between the read-lock release and our commit (HA only).
              // Roll back and retry on the freshly-cleared page. Usually a no-op - commit1stPhase has already
              // rolled this transaction back on every arm and commit() has popped it - and never the caller's.
              tx.rollbackIfMine();
              // Rethrown as itself, not wrapped in an IOException (issue #10970): the conflict is retryable (a compaction race, or
              // a Raft refusal of a transaction prepared before a schema change) and the caller, the HTTP layer first, tells a
              // retryable failure from a fault by its type.
              if (attempt == 1)
                throw e;
              final int attemptNumber = 4 - attempt; // ascending 1..3 for human-readable logging
              LogManager.instance().log(this, Level.FINE,
                  "CME on TimeSeries append for shard %d (attempt %d/3) - retrying after compaction Phase 4c race",
                  shardIndex, attemptNumber);
              // else loop again
            } catch (final Exception e) {
              tx.rollbackIfMine();
              throw e instanceof IOException ? (IOException) e : new IOException("Failed to append timeseries samples", e);
            }
          } finally {
            if (readLockHeld)
              compactionLock.readLock().unlock();
          }
        }
      } finally {
        appendLock.unlock();
      }
    } finally {
      // committed (a refresh that begins from now on reads the samples) or failed (there is nothing to read)
      if (inFlight != null)
        unregisterInFlightAppend(inFlight.minTs());
    }

    // After the commit and outside the append lock: the schema save it may do must not hold up the other appends of this shard
    if (committed) {
      final Runnable testHook = TEST_AFTER_APPEND_COMMIT_HOOK;
      if (testHook != null)
        testHook.run();
      invalidateContinuousAggregatesBehindWatermark(source, shippedBeforeCommit);
    }
  }

  /**
   * The timestamps of the samples an append carries, as {@link #shipLateSampleRecordBeforeCommit} found them, and whether the record it
   * made of them reached the followers. Passed to {@link #invalidateContinuousAggregatesBehindWatermark} so the source is scanned once.
   */
  private record LateSampleRange(long minTs, long maxTs, boolean shipped) {
  }

  /**
   * Under HA, records the samples about to be appended that are behind the watermark of a continuous aggregate, and ships the record
   * to the followers in a schema session BEFORE the samples are committed (issue #10673). The session used to follow the commit, so
   * a leader lost between the two left the followers with the samples and without the record, and a follower promoted then never
   * aggregated them. Raft applies its entries in order: a follower holding the samples now holds their record too.
   * <p>
   * A record shipped for samples that then fail to commit costs a recompute of buckets that did not change, nothing else.
   * <p>
   * The append is registered as in flight by the caller BEFORE this reads the aggregates and the watermark (issues #10857, #10940),
   * and stays so until its commit ends. A refresh flags itself in progress, then reads the record of late
   * samples, then the registrations, so of the two one sees the other: either this check finds a refresh in progress and records
   * every sample (#10633), or the refresh finds the append. A refresh that finds it keeps its watermark at or before the bucket of
   * the oldest sample and does not clear a record the append may have added to; one that does not find it read the record before
   * the append added to it, and does not clear what it did not read. Without the registration a refresh that began after this check
   * and ended before the commit could move the watermark past samples that were not late here, or clear their record, and the
   * samples late once committed had their record shipped after the commit.
   * <p>
   * An aggregate created after this found none over the type is the same race (issue #10940): the append was registered before the
   * aggregate was published, so its first refresh, which reads the registrations after the publication, finds it.
   *
   * @param range the timestamps of the samples, under which the caller registered the append
   *
   * @return {@code null} when no continuous aggregate reads this shard
   */
  private LateSampleRange shipLateSampleRecordBeforeCommit(final LateSampleRange range) {
    final LocalSchema schema = (LocalSchema) database.getSchema();
    final ContinuousAggregate[] aggregates = schema.getContinuousAggregates();
    if (!hasAggregateOverThisShard(schema, aggregates))
      return null;

    if (!invalidateLateSamples(schema, aggregates, range.minTs(), range.maxTs()))
      return range;
    try {
      schema.recordContinuousAggregateChange(NO_SCHEMA_CHANGE);
      return range;
    } catch (final RuntimeException e) {
      // not shipped: the check made once the samples have committed ships it, whatever it finds
      LogManager.instance().log(this, Level.FINE,
          "Could not ship to the replicas the record of the samples about to be appended to the TIMESERIES type '%s' behind the "
              + "watermark of a continuous aggregate, it is shipped once they commit", e, typeName);
      return new LateSampleRange(range.minTs(), range.maxTs(), false);
    }
  }

  private void registerInFlightAppend(final long minTs) {
    synchronized (inFlightAppendsLock) {
      if (inFlightAppends == inFlightAppendMinTs.length)
        inFlightAppendMinTs = Arrays.copyOf(inFlightAppendMinTs, inFlightAppends * 2);
      inFlightAppendMinTs[inFlightAppends++] = minTs;
    }
  }

  // A multiset of timestamps: removing any entry equal to minTs leaves the same oldest value for every reader
  private void unregisterInFlightAppend(final long minTs) {
    synchronized (inFlightAppendsLock) {
      for (int i = 0; i < inFlightAppends; i++)
        if (inFlightAppendMinTs[i] == minTs) {
          inFlightAppendMinTs[i] = inFlightAppendMinTs[--inFlightAppends];
          return;
        }
    }
  }

  /**
   * The oldest timestamp an append in flight on this shard may still commit, {@link Long#MAX_VALUE} when none is (issue #10857). An
   * append is in flight from before its check for late samples to the end of its commit, under HA only: off HA the late samples are
   * recorded after the commit and nothing is shipped. A refresh reads it after flagging itself in progress and before reading the
   * source, and does not move the watermark past the bucket of the timestamp returned: an append registered later sees the refresh
   * in progress and records every sample (#10633), one that commits before the refresh reads the source is read by it. Every append
   * is registered, whatever the aggregates over the type (issue #10940).
   */
  public long oldestInFlightAppendTs() {
    synchronized (inFlightAppendsLock) {
      long oldest = Long.MAX_VALUE;
      for (int i = 0; i < inFlightAppends; i++)
        if (inFlightAppendMinTs[i] < oldest)
          oldest = inFlightAppendMinTs[i];
      return oldest;
    }
  }

  /** The oldest and newest timestamps of a source that is not empty, as a range reported shipped. */
  private static LateSampleRange timestampRange(final TimeSeriesRowSource source) {
    long minTs = Long.MAX_VALUE;
    long maxTs = Long.MIN_VALUE;
    for (int row = 0, size = source.size(); row < size; row++) {
      final long ts = source.getTimestamp(row);
      if (ts < minTs)
        minTs = ts;
      if (ts > maxTs)
        maxTs = ts;
    }
    return new LateSampleRange(minTs, maxTs, true);
  }

  /** Whether one of {@code aggregates} reads the type this shard belongs to. */
  private boolean hasAggregateOverThisShard(final LocalSchema schema, final ContinuousAggregate[] aggregates) {
    for (final ContinuousAggregate aggregate : aggregates)
      if (readsThisShard(schema, aggregate))
        return true;
    return false;
  }

  private boolean readsThisShard(final LocalSchema schema, final ContinuousAggregate aggregate) {
    // by the engine and not by name: the name the engine reports changes only once a rename is published (#10749), an aggregate
    // follows the rename as it happens (#10096)
    return aggregate instanceof ContinuousAggregateImpl impl
        && schema.getTypeOrNull(impl.getSourceTypeName()) instanceof LocalTimeSeriesType sourceType
        && sourceType.getEngine() != null && sourceType.getEngine().getShard(shardIndex) == this;
  }

  /** Records {@code [minTs, maxTs]} on every aggregate over this shard it is late for, and tells whether a record changed. */
  private boolean invalidateLateSamples(final LocalSchema schema, final ContinuousAggregate[] aggregates, final long minTs,
      final long maxTs) {
    boolean changed = false;
    for (final ContinuousAggregate aggregate : aggregates)
      if (readsThisShard(schema, aggregate) && ((ContinuousAggregateImpl) aggregate).invalidateLateSamples(minTs, maxTs))
        changed = true;
    return changed;
  }

  /**
   * Tells the continuous aggregates over this type that the samples just appended are behind their watermark, when some are (issue
   * #10502): the incremental refresh reads only the samples at or after the watermark, so those would never reach their buckets. The
   * next refresh recomputes the buckets they are in, and the record is saved with the schema so a restart does not forget it.
   * <p>
   * Every way samples are appended goes through {@link #appendSamples(TimeSeriesRowSource)} (SQL {@code INSERT}, the engine API, the
   * async API, the line protocol and the other ingest gateways), which is why it is checked here. The timestamps are read only when
   * the type has an aggregate, and the schema is saved only when a record changed: a stream of late samples saves it once per bucket
   * reached, see {@link ContinuousAggregateImpl#invalidateLateSamples}. Retention and compaction remove or move samples without an
   * append and record nothing: an aggregate outlives the raw samples it summarized.
   * <p>
   * Under HA a follower receives the samples as the replicated pages of this commit, not through this method, so it runs on the
   * leader only. The leader ships the record in a schema recording session (issue #10634), so a follower promoted to leader then
   * recomputes the buckets of those samples instead of never aggregating them. That session runs BEFORE the commit of the samples
   * ({@link #shipLateSampleRecordBeforeCommit}, issue #10673), so a leader lost right after the commit has already shipped it. This
   * check, made again after the commit, ships a second session only when the record changed since: a refresh cleared it in between,
   * or a refresh in progress at the check made after the commit recorded every sample (#10633), or the first session failed. A
   * refresh that begins after the check made before the commit does not move the watermark past the samples (issue #10857). The session is a
   * replication round trip under the database write lock, paid once per bucket a stream of late samples reaches. Off HA the plain
   * schema save is kept, after the commit only: there is nobody to ship it to.
   *
   * @param shippedBeforeCommit what {@link #shipLateSampleRecordBeforeCommit} found, {@code null} when it did not run or found no
   *                            aggregate over this shard
   */
  private void invalidateContinuousAggregatesBehindWatermark(final TimeSeriesRowSource source, final LateSampleRange shippedBeforeCommit) {
    final int size = source.size();
    if (size == 0)
      return;
    final LocalSchema schema = (LocalSchema) database.getSchema();
    final ContinuousAggregate[] aggregates = schema.getContinuousAggregates();
    if (aggregates.length == 0)
      return;

    final LateSampleRange range;
    if (shippedBeforeCommit != null)
      range = shippedBeforeCommit;
    else if (hasAggregateOverThisShard(schema, aggregates))
      range = timestampRange(source);
    else
      return;
    // evaluated first: the record is made again on the leader whatever the session before the commit did
    final boolean changed = invalidateLateSamples(schema, aggregates, range.minTs(), range.maxTs());
    if (!changed && range.shipped())
      return;

    // the samples are committed: a failure to save the record must not report the append as failed. The record stays in memory,
    // so the next refresh of this process applies it; a later schema save writes it, and under HA a later schema session ships it
    if (!database.getWrappedDatabaseInstance().isReplicated()) {
      saveLateSampleRecordLocally(schema);
      return;
    }
    try {
      schema.recordContinuousAggregateChange(NO_SCHEMA_CHANGE);
    } catch (final RuntimeException e) {
      LogManager.instance().log(this, Level.WARNING,
          "Could not ship to the replicas the schema recording the samples appended to the TIMESERIES type '%s' behind the "
              + "watermark of a continuous aggregate: this server still recomputes their buckets at its next refresh, a replica "
              + "promoted to leader before a later schema change reaches it does not", e, typeName);
      saveLateSampleRecordLocally(schema);
    }
  }

  /** Saves the late-sample record in this server's schema file only, logging rather than throwing: the samples are committed. */
  private void saveLateSampleRecordLocally(final LocalSchema schema) {
    try {
      schema.saveConfiguration();
    } catch (final RuntimeException e) {
      LogManager.instance().log(this, Level.WARNING,
          "Could not save the schema recording the samples appended to the TIMESERIES type '%s' behind the watermark of a continuous "
              + "aggregate: the next refresh of this process still recomputes their buckets, a restart before a schema save forgets them",
          e, typeName);
    }
  }

  /**
   * Scans both sealed and mutable layers, merging results by timestamp.
   * Holds the read lock to prevent concurrent {@link #compact()} from clearing the
   * mutable bucket after sealing, which would cause double-counting.
   */
  public List<Object[]> scanRange(final long fromTs, final long toTs, final int[] columnIndices,
                                  final TagFilter tagFilter) throws IOException {
    compactionLock.readLock().lock();
    try {
      final List<Object[]> results = new ArrayList<>();

      // Sealed layer first (already filtered by tagFilter inside sealedStore)
      final List<Object[]> sealedResults = sealedStore.scanRange(fromTs, toTs, columnIndices, tagFilter);
      results.addAll(sealedResults);

      // Then mutable layer, filtered by the bucket itself: the filter is evaluated on the page, where a tag
      // column the projection leaves out is still readable, instead of on the projected row that cannot carry
      // it (issue #7733).
      results.addAll(mutableBucket.scanRange(fromTs, toTs, columnIndices, tagFilter, null));

      return results;
    } finally {
      compactionLock.readLock().unlock();
    }
  }

  /**
   * Returns an iterator over both sealed and mutable layers.
   * Sealed data is iterated first, then mutable. Tag filter is applied inline.
   * <p>
   * The same read {@link #forEachRow} is, handed out as an iterator (issue #9420): the sealed store's directory
   * snapshot and the mutable bucket are taken in ONE {@code compactionLock} window, so a compaction cannot seal the
   * bucket's rows into blocks the walk then returns as well, and the lock is released before the first row. The
   * mutable bucket is materialised in that window - a lazy read of it could see pages a concurrent
   * {@link #compact()} has cleared - and it is bounded by the bucket, not by the series. The sealed layer is read
   * lazily, one block at a time, so the residency is one block instead of the range.
   * <p>
   * What that trades is the frozen directory this method used to have while it materialised every sealed row
   * under the lock (issue #8052): a retention pass, a downsample or an HA install can now land between two blocks
   * of the read, exactly as for {@code forEachRow}, and is handled the same way - see the paragraph there.
   */
  public Iterator<Object[]> iterateRange(final long fromTs, final long toTs, final int[] columnIndices,
                                         final TagFilter tagFilter) throws IOException {
    return iterateRange(fromTs, toTs, columnIndices, tagFilter, null);
  }

  /**
   * {@link #iterateRange(long, long, int[], TagFilter)}, counting what the walk did into {@code metrics}
   * (issue #7717). {@code null} means "do not count".
   * <p>
   * BOTH layers: the sealed blocks and the mutable pages. That distinction is worth stating because it was
   * briefly otherwise - the mutable half goes through {@code TimeSeriesBucket.scanRange}, which kept no
   * counters until it was given some - and a read answered entirely from the mutable bucket is not an edge
   * case. It is every read of a type whose compaction interval has not elapsed yet, and reporting zero work
   * for it would make the counters worse than absent (CodeRabbit on PR #7728).
   */
  public Iterator<Object[]> iterateRange(final long fromTs, final long toTs, final int[] columnIndices,
                                         final TagFilter tagFilter, final AggregationMetrics metrics)
      throws IOException {
    return iterateRange(fromTs, toTs, columnIndices, tagFilter, null, metrics);
  }

  /**
   * Same as above, handing over only the rows that also pass {@code fieldFilter} (issue #9612): the sealed layer judges it
   * on the block statistics and on the primitive columns, the mutable bucket on its rows.
   *
   * @param columnIndices must be {@code null} (every column) when a field filter is given: the mutable rows are filtered
   *                      after they are read, so they must carry the filtered columns
   */
  public Iterator<Object[]> iterateRange(final long fromTs, final long toTs, final int[] columnIndices,
                                         final TagFilter tagFilter, final FieldFilter fieldFilter, final AggregationMetrics metrics)
      throws IOException {
    return iterateRange(fromTs, toTs, columnIndices, tagFilter, fieldFilter, metrics, null);
  }

  /**
   * Same as above, held to {@code bounds}: the rows of the mutable bucket until the iterator is exhausted, and the rows of one sealed
   * block at a time. What an iterator left half way still holds is given back when the bounds are closed.
   *
   * @param bounds may be {@code null}, see {@link TimeSeriesReadBounds}
   */
  Iterator<Object[]> iterateRange(final long fromTs, final long toTs, final int[] columnIndices, final TagFilter tagFilter,
                                  final FieldFilter fieldFilter, final AggregationMetrics metrics, final TimeSeriesReadBounds bounds)
      throws IOException {
    if (fieldFilter != null && columnIndices != null)
      throw new IllegalArgumentException("A field filter needs the rows of every column, not a projection");
    final TimeSeriesReadBounds.Account sealedAccount = bounds != null ? bounds.open() : null;
    final TimeSeriesReadBounds.Account mutableAccount = bounds != null ? bounds.open() : null;
    final BlockDirectorySnapshot sealedBlocks;
    final Iterator<Object[]> mutableIter;
    compactionLock.readLock().lock();
    try {
      sealedBlocks = sealedStore.snapshotBlockDirectory(fromTs, toTs);
      // Eagerly materialize the mutable iterator under the lock.
      // A lazy iterator would risk reading stale (cleared) pages if compaction
      // acquires the write lock and clears the bucket before next() is called.
      final List<Object[]> mutableRows = mutableBucket.scanRange(fromTs, toTs, columnIndices, tagFilter, metrics, mutableAccount);
      if (fieldFilter != null) {
        final int read = mutableRows.size();
        mutableRows.removeIf(row -> !fieldFilter.matches(row));
        if (mutableAccount != null)
          mutableAccount.drop(read - mutableRows.size());
      }
      mutableIter = mutableRows.iterator();
    } finally {
      compactionLock.readLock().unlock();
    }
    final Iterator<Object[]> sealedIter = sealedStore.iterateRange(sealedBlocks, fromTs, toTs, columnIndices, tagFilter,
        fieldFilter, metrics, sealedAccount);

    // Chain sealed then mutable, with inline tag filtering.
    // The sealed iterator reads one block at a time from the snapshot taken above; the mutable rows were
    // materialised in the same window, so neither half depends on a lock held while the caller iterates.
    return new Iterator<>() {
      private Iterator<Object[]> current           = sealedIter;
      private boolean            switchedToMutable = false;
      private Object[]           nextRow           = null;

      {
        advance();
      }

      /**
       * No filtering here: both layers have already applied the filter, each where it can see every column -
       * the sealed store on the block metadata and on the widened row, the mutable bucket on the page.
       * Re-testing the PROJECTED row is what made a filter on a non-projected tag answer nothing (issue #7733).
       */
      private void advance() {
        while (true) {
          if (current.hasNext()) {
            nextRow = current.next();
            return;
          }
          if (switchedToMutable) {
            nextRow = null;
            if (mutableAccount != null)
              mutableAccount.release();
            return;
          }
          current = mutableIter;
          switchedToMutable = true;
        }
      }

      @Override
      public boolean hasNext() {
        return nextRow != null;
      }

      @Override
      public Object[] next() {
        if (nextRow == null)
          throw new NoSuchElementException();
        final Object[] result = nextRow;
        advance();
        return result;
      }
    };
  }

  /**
   * Hands every row of both layers to {@code visitor} without collecting them, and returns {@code false} when the
   * visitor asked to stop (issue #7354).
   * <p>
   * The counterpart of {@link #iterateRange} for a reader that folds the rows into an answer rather than returning
   * them: the sealed layer streams block by block through {@link TimeSeriesSealedStore#forEachRow}, so the
   * residency is one block instead of the whole range. The mutable bucket is still materialised, for the reason
   * {@code iterateRange} materialises it - a lazy read of it could see pages a concurrent {@code compact()} has
   * cleared - and it is bounded by the bucket, not by the series.
   * <p>
   * <b>The visitor never runs under {@code compactionLock}</b> (issue #7897). The lock is held to take the sealed
   * store's directory snapshot and to read the mutable bucket, both of which cost what the shard holds rather than
   * what the caller does with it, and is released before a single row is handed over. It used to be held across
   * the whole visit, which made the time a compaction waited - and therefore the time {@link #appendSamples}
   * queued behind that waiting writer - the caller's total work: an {@code EXPORT DATABASE} writing a gzip chunk
   * from inside the visitor stalled ingest for the whole export. The two are taken in ONE window because they have
   * to be consistent with each other: a compaction landing between them would seal the bucket's rows into blocks
   * the sealed walk then visits as well, and the same sample would be handed over twice.
   * <p>
   * What that costs is the mutable bucket read a visitor stopping inside the SEALED layer used to skip - it is now
   * read before the walk starts rather than after it ends. It is bounded by the bucket, which is what every
   * {@code iterateRange} caller already pays on every call, and every caller here reads every row anyway: the one
   * that stopped early was {@link TimeSeriesEngine#hasRowsInRange}, and it has {@link #hasRowsInRange} of its own
   * now (issue #7965). A future early-stopping caller wanting the same laziness back wants that shape too - a walk
   * whose visitor is the shard's own and therefore bounded - and not a lock released between the two layers.
   * <p>
   * The rows arrive sealed-then-mutable, NOT merged by timestamp. Merging is what forces every shard's rows to be
   * resident at once; a folding answer does not need the order, and one that does wants {@code iterateQuery}.
   * <p>
   * <b>What the window does NOT freeze is the sealed store's block directory</b> (issue #8052; since issue #9420 the
   * same holds for {@link #iterateRange}, which reads the sealed layer through the same walk). The sealed walk takes {@code directoryLock} one block at
   * a time and holds nothing of this shard's in between, so a pass that rewrites the sealed file - a retention
   * {@code truncateBefore} or a downsample, both of which install their file holding this shard's compaction WRITE lock, or an HA
   * follower installing the leader's sealed file - can land between two of this walk's blocks instead of waiting
   * behind the whole of it. Taking the compaction write lock does not serialize it against this method, because
   * this method no longer holds the read lock once the snapshot is taken; that is the trade issue #7897 made, and
   * what it buys is that a caller's own work can no longer park a compaction, and with it every append.
   * <p>
   * A block is therefore re-resolved against the live directory before it is read, by the identity it carries in
   * the file (issue #8043). A block that still exists is read wherever the rewrite put it, which is what makes a
   * replicated install lossless: the leader's file holds the same blocks and normally more. A block a retention
   * pass really did delete resolves to nothing and is skipped - its rows are gone - and counted in
   * {@code AggregationMetrics.vanishedBlocks}, so a caller that cannot tolerate a short answer can see that it got
   * one.
   *
   * @param metrics optional counters, may be {@code null}. Every visited row is counted in
   *                {@code materializedRows}, but only the SEALED layer contributes block counts - the mutable
   *                bucket is not organised into blocks - so {@code fastPathBlocks + slowPathBlocks} does not
   *                account for every materialized row here, exactly as it does not in {@code scanRangeDescending}
   */
  public boolean forEachRow(final long fromTs, final long toTs, final int[] columnIndices, final TagFilter tagFilter,
      final AggregationMetrics metrics, final TimeSeriesRowVisitor visitor) throws IOException {
    return forEachRow(fromTs, toTs, columnIndices, tagFilter, metrics, visitor, (TimeSeriesReadBounds) null);
  }

  /**
   * Same as above, held to {@code bounds}: the rows of the mutable bucket are charged until the visit ends. The rows the visitor
   * keeps are its own to charge.
   *
   * @param bounds may be {@code null}, see {@link TimeSeriesReadBounds}
   */
  boolean forEachRow(final long fromTs, final long toTs, final int[] columnIndices, final TagFilter tagFilter,
      final AggregationMetrics metrics, final TimeSeriesRowVisitor visitor, final TimeSeriesReadBounds bounds) throws IOException {
    if (bounds == null)
      return forEachRow(fromTs, toTs, columnIndices, tagFilter, metrics, visitor, (TimeSeriesReadBounds.Account) null);
    final TimeSeriesReadBounds.Account account = bounds.openScoped();
    try {
      return forEachRow(fromTs, toTs, columnIndices, tagFilter, metrics, visitor, account);
    } finally {
      account.release();
    }
  }

  private boolean forEachRow(final long fromTs, final long toTs, final int[] columnIndices, final TagFilter tagFilter,
      final AggregationMetrics metrics, final TimeSeriesRowVisitor visitor, final TimeSeriesReadBounds.Account account)
      throws IOException {
    final BlockDirectorySnapshot sealedBlocks;
    final List<Object[]> mutableRows;
    compactionLock.readLock().lock();
    try {
      sealedBlocks = sealedStore.snapshotBlockDirectory(fromTs, toTs);
      // Filtered by the bucket, on the page: see scanRange (issue #7733).
      mutableRows = mutableBucket.scanRange(fromTs, toTs, columnIndices, tagFilter, null, account);
    } finally {
      compactionLock.readLock().unlock();
    }

    if (!sealedStore.forEachRow(sealedBlocks, fromTs, toTs, columnIndices, tagFilter, metrics, visitor, account))
      return false;

    for (final Object[] row : mutableRows) {
      if (account != null)
        account.tick(1);
      if (metrics != null)
        metrics.addMaterializedRows(1);
      if (!visitor.visit(row))
        return false;
    }
    return true;
  }

  /**
   * Whether either layer holds a row in {@code [fromTs, toTs]} (issue #7965).
   * <p>
   * A walk of its own rather than a fold of {@link #forEachRow} with a visitor that stops on the first row,
   * because the two differ in what the shard is allowed to hold a lock across. {@code forEachRow} hands rows to
   * the CALLER's code, whose cost is unbounded from here - an {@code EXPORT DATABASE} writing a gzip chunk from
   * inside the visitor - so issue #7897 had to release {@code compactionLock} before the first row, which in turn
   * forced both layers to be read in one window up front: a compaction landing between them would seal the
   * bucket's rows into blocks the sealed walk then hands over as well. The cost of that window is a full
   * {@code mutableBucket.scanRange} of every shard, paid whether the answer needed it or not.
   * <p>
   * Here there is no caller code to run: the answer is a boolean, the probe stops at the first row either layer
   * produces, and the whole thing is bounded by one block decode plus the pages up to that row. So it holds the
   * read lock across both layers - the shape #7897 replaced, which was never the problem - and the consistency
   * question does not arise. The sealed layer is asked FIRST because it is the half that can answer without
   * reading anything at all: a block whose directory entry puts it outside the range is dropped on the entry.
   * <p>
   * The mutable bucket is iterated rather than scanned, so a bucket holding thousands of rows costs the pages up
   * to the first match and not a materialised list of all of them. That laziness is safe only under the lock -
   * {@code iterateRange} would otherwise walk into pages a concurrent {@code compact()} has cleared, which is why
   * {@link #forEachRow} materialises instead - and it never escapes this method.
   * <p>
   * No tag filter: the one caller asks whether a metric NAME has a sample in a window, and the bucket's lazy
   * iterator takes no filter. A filtered existence check would want one, and should add it here rather than fold
   * {@code forEachRow} again.
   *
   * @param metrics optional counters, may be {@code null}. Both layers are charged for what they actually read -
   *                the blocks decoded and the bucket pages opened - so a probe answered by the sealed layer
   *                reports no page at all
   */
  public boolean hasRowsInRange(final long fromTs, final long toTs, final AggregationMetrics metrics)
      throws IOException {
    return hasRowsInRange(fromTs, toTs, metrics, null);
  }

  /** Same as above, held to {@code bounds}, which may be {@code null}. */
  boolean hasRowsInRange(final long fromTs, final long toTs, final AggregationMetrics metrics, final TimeSeriesReadBounds bounds)
      throws IOException {
    compactionLock.readLock().lock();
    try {
      // forEachRow answers false when the visitor stopped it, which here means the layer had a row to offer.
      if (!sealedStore.forEachRow(sealedStore.snapshotBlockDirectory(fromTs, toTs), fromTs, toTs, NO_COLUMNS, null,
          metrics, STOP_AT_THE_FIRST_ROW, bounds != null ? bounds.openScoped() : null))
        return true;

      return mutableBucket.iterateRange(fromTs, toTs, NO_COLUMNS, metrics).hasNext();
    } finally {
      compactionLock.readLock().unlock();
    }
  }

  /**
   * Visits the distinct TAG COMBINATIONS both layers carry in the range, rather than the samples that carry them
   * (issue #7710).
   * <p>
   * The rows are the ones {@link #forEachRow} produces for the same projection, except that a sealed block which
   * declares ONE combination is answered with a single synthetic row off its directory entry - see
   * {@link TimeSeriesSealedStore#forEachTagCombination} for exactly when, and for why a block declaring more than
   * one is read instead. The mutable bucket carries no such declaration and is always scanned, which is why the
   * saving lives in the sealed layer.
   * <p>
   * A caller folding these rows into a set of combinations, each with the earliest timestamp it was observed at,
   * reaches the same answer {@link #forEachRow} would give it - without reading the samples.
   * <p>
   * Same exposure as {@link #forEachRow} to a sealed file rewritten mid-walk, and the same answer to it: see the
   * paragraph there. Both arms of the sealed walk re-resolve a block before they use it, including the one that
   * answers from the directory entry alone - it used to answer off the snapshot entry instead, which made this
   * method report a series for a block {@code forEachRow} would have refused to read a row from (issue #8043).
   */
  public boolean forEachTagCombination(final long fromTs, final long toTs, final int[] columnIndices,
      final AggregationMetrics metrics, final TimeSeriesRowVisitor visitor) throws IOException {
    return forEachTagCombination(fromTs, toTs, columnIndices, metrics, visitor, (TimeSeriesReadBounds) null);
  }

  /** Same as above, held to {@code bounds}, which may be {@code null}: the rows of the mutable bucket are charged until the visit ends. */
  boolean forEachTagCombination(final long fromTs, final long toTs, final int[] columnIndices, final AggregationMetrics metrics,
      final TimeSeriesRowVisitor visitor, final TimeSeriesReadBounds bounds) throws IOException {
    if (bounds == null)
      return forEachTagCombination(fromTs, toTs, columnIndices, metrics, visitor, (TimeSeriesReadBounds.Account) null);
    final TimeSeriesReadBounds.Account account = bounds.openScoped();
    try {
      return forEachTagCombination(fromTs, toTs, columnIndices, metrics, visitor, account);
    } finally {
      account.release();
    }
  }

  private boolean forEachTagCombination(final long fromTs, final long toTs, final int[] columnIndices,
      final AggregationMetrics metrics, final TimeSeriesRowVisitor visitor, final TimeSeriesReadBounds.Account account)
      throws IOException {
    // One window for both layers, then the visit with nothing held - see forEachRow for why each half is the way
    // it is (issue #7897).
    final BlockDirectorySnapshot sealedBlocks;
    final List<Object[]> mutableRows;
    compactionLock.readLock().lock();
    try {
      sealedBlocks = sealedStore.snapshotBlockDirectory(fromTs, toTs);
      mutableRows = mutableBucket.scanRange(fromTs, toTs, columnIndices, null, null, account);
    } finally {
      compactionLock.readLock().unlock();
    }

    if (!sealedStore.forEachTagCombination(sealedBlocks, fromTs, toTs, columnIndices, metrics, visitor, account))
      return false;

    for (final Object[] row : mutableRows) {
      if (account != null)
        account.tick(1);
      if (metrics != null)
        metrics.addMaterializedRows(1);
      if (!visitor.visit(row))
        return false;
    }
    return true;
  }

  /**
   * Adds the distinct values of one TAG column, over both layers, to {@code out} (issue #7660).
   * <p>
   * The sealed layer answers a block from its directory entry wherever it can, so the cost there is the number of
   * BLOCKS rather than the number of samples - see {@link TimeSeriesSealedStore#collectDistinctTagValues} for why
   * that entry is exact. The mutable bucket carries no such declaration and is scanned, on a projection of the one
   * column so that nothing else is decoded or boxed; it is bounded by the compaction interval rather than by the
   * series, which is why the sealed layer is where the saving lives.
   * <p>
   * A {@code null} tag value contributes nothing. That is not a policy invented here: it is what the PromQL label
   * endpoint has always done with the {@code null} a mutable row hands it, and the sealed layer never hands one out
   * for a {@code STRING} TAG because {@code compressColumn} writes a null tag as the empty string.
   * <p>
   * {@code fromTs}/{@code toTs} bound both layers (issue #7709): the sealed layer drops a block on its directory
   * entry and filters only the at most two that straddle a bound, and the mutable bucket already took a range, so
   * it only needed the bounds passing through instead of {@code Long.MIN_VALUE}/{@code Long.MAX_VALUE}.
   *
   * @param metrics optional counters, may be {@code null}. Mutable rows are counted in {@code materializedRows},
   *                exactly as {@link #forEachRow} counts them
   * @param bounds  what the read is held to, may be {@code null}; the rows of the mutable bucket are charged while they are read
   * @param kept    where the values added to {@code out} are charged, {@code null} when there are no bounds
   */
  void collectDistinctTagValues(final int schemaColumnIndex, final int nonTsColumnIndex, final long fromTs,
      final long toTs, final Set<String> out, final AggregationMetrics metrics, final TimeSeriesReadBounds bounds,
      final TimeSeriesReadBounds.Account kept) throws IOException {
    final TimeSeriesReadBounds.Account account = bounds != null ? bounds.openScoped() : null;
    compactionLock.readLock().lock();
    try {
      sealedStore.collectDistinctTagValues(schemaColumnIndex, nonTsColumnIndex, fromTs, toTs, out, metrics, account, kept);

      final int[] projection = { nonTsColumnIndex };
      for (final Object[] row : mutableBucket.scanRange(fromTs, toTs, projection, null, null, account)) {
        // row is { timestamp, the one projected column }: the layout TimeSeriesBucket.readRow() builds for any
        // projection, and the reason the value is read from slot 1 rather than from the column's schema index.
        if (row.length > 1 && row[1] != null)
          addDistinct(row[1].toString(), out, kept);
        if (metrics != null)
          metrics.addMaterializedRows(1);
      }
    } finally {
      compactionLock.readLock().unlock();
      if (account != null)
        account.release();
    }
  }

  /** Adds {@code value} to {@code out} and, when it was not there yet, charges it to {@code kept}, which may be {@code null}. */
  static void addDistinct(final String value, final Set<String> out, final TimeSeriesReadBounds.Account kept) {
    if (out.add(value) && kept != null)
      kept.hold(value);
  }

  /**
   * Scans both layers newest-first and returns at most {@code limit} rows in descending timestamp
   * order (issue #5414).
   * <p>
   * Both layers are walked backwards and stop as soon as the limit is satisfied: the mutable layer
   * page by page (issue #5416), the sealed layer block by block. When the mutable layer alone
   * already supplies {@code limit} rows that are all newer than the sealed store's newest
   * timestamp, the sealed store is not touched at all.
   *
   * @param limit   maximum number of rows to return; {@code <= 0} means unlimited
   * @param metrics optional block-level counters, may be {@code null}
   */
  public List<Object[]> scanRangeDescending(final long fromTs, final long toTs, final int[] columnIndices,
                                            final TagFilter tagFilter, final int limit,
                                            final AggregationMetrics metrics) throws IOException {
    return scanRangeDescending(fromTs, toTs, columnIndices, tagFilter, limit, metrics, null);
  }

  /** Same as above, with every row it holds added to {@code account}, which may be {@code null}. */
  List<Object[]> scanRangeDescending(final long fromTs, final long toTs, final int[] columnIndices, final TagFilter tagFilter,
      final int limit, final AggregationMetrics metrics, final TimeSeriesReadBounds.Account account) throws IOException {
    final int need = limit > 0 ? limit : Integer.MAX_VALUE;

    compactionLock.readLock().lock();
    try {
      final List<Object[]> mutableRows = mutableBucket.scanRangeDescending(fromTs, toTs, columnIndices, tagFilter,
          limit, metrics, account);

      // The mutable tail alone can answer the query when it is complete and strictly newer than
      // anything already sealed: no block has to be decompressed.
      if (mutableRows.size() >= need && (long) mutableRows.getLast()[0] > sealedStore.getGlobalMaxTimestamp())
        return mutableRows;

      // The mutable rows already found bound the sealed walk from below: no sealed block older than
      // the oldest row held can contribute (issue #5416). Inclusive, so ties stay eligible.
      final long sealedFromTs = mutableRows.size() >= need ?
          Math.max(fromTs, (long) mutableRows.getLast()[0]) :
          fromTs;

      final List<Object[]> results = sealedStore.scanRangeDescending(sealedFromTs, toTs, columnIndices, tagFilter,
          limit, metrics, account);
      if (mutableRows.isEmpty())
        return results;

      results.addAll(mutableRows);
      TimeSeriesSealedStore.trimToDescendingLimit(results, need, account);
      return results;
    } finally {
      compactionLock.readLock().unlock();
    }
  }

  /**
   * Scans both layers oldest-first and returns at most {@code limit} rows in ascending timestamp
   * order (issue #7336).
   * <p>
   * The ascending mirror of {@link #scanRangeDescending}: both layers stop as soon as the limit is
   * satisfied, the sealed layer block by block and the mutable layer page by page. The sealed layer
   * is walked FIRST here - it is the one holding the oldest rows - and, once it alone has supplied
   * {@code limit} rows, its newest retained timestamp bounds the mutable walk from above. When that
   * bound is older than everything the mutable bucket holds, no mutable page is read at all.
   *
   * @param limit   maximum number of rows to return; {@code <= 0} means unlimited
   * @param metrics optional block-level counters, may be {@code null}
   */
  public List<Object[]> scanRangeAscending(final long fromTs, final long toTs, final int[] columnIndices,
                                           final TagFilter tagFilter, final int limit,
                                           final AggregationMetrics metrics) throws IOException {
    return scanRangeAscending(fromTs, toTs, columnIndices, tagFilter, limit, metrics, null);
  }

  /** Same as above, with every row it holds added to {@code account}, which may be {@code null}. */
  List<Object[]> scanRangeAscending(final long fromTs, final long toTs, final int[] columnIndices, final TagFilter tagFilter,
      final int limit, final AggregationMetrics metrics, final TimeSeriesReadBounds.Account account) throws IOException {
    final int need = limit > 0 ? limit : Integer.MAX_VALUE;

    compactionLock.readLock().lock();
    try {
      final List<Object[]> sealedRows = sealedStore.scanRangeAscending(fromTs, toTs, columnIndices, tagFilter, limit,
          metrics, account);

      // The sealed head alone can answer the query when it is complete and strictly older than anything still
      // mutable: no page has to be read. An empty bucket answers Long.MAX_VALUE, so it takes this path too.
      if (sealedRows.size() >= need && (long) sealedRows.getLast()[0] < mutableBucket.getMinTimestamp())
        return sealedRows;

      // The sealed rows already found bound the mutable walk from above: no row newer than the newest one held
      // can contribute. Inclusive, so ties stay eligible.
      final long mutableToTs = sealedRows.size() >= need ?
          Math.min(toTs, (long) sealedRows.getLast()[0]) :
          toTs;

      // The WHOLE limit, never `need - sealedRows.size()`. A late arrival carries an OLD timestamp, so every
      // row of the answer can come from the mutable layer however many the sealed layer already produced;
      // asking for the remainder returns too few late arrivals and pads the answer with sealed rows that do
      // not belong in it. And the remainder is 0 exactly when the sealed layer is full, which this API reads
      // as UNLIMITED - so the "optimization" is unbounded in the one case it was meant to help.
      // Pinned by TimeSeriesAscendingDescendingLimitTest.AscendingLimit.ascendingScanAsksTheMutableLayerForTheWholeLimitNotTheRemainder.
      final List<Object[]> mutableRows = mutableBucket.scanRangeAscending(fromTs, mutableToTs, columnIndices,
          tagFilter, limit, metrics, account);
      if (mutableRows.isEmpty())
        return sealedRows;
      if (sealedRows.isEmpty())
        return mutableRows;

      final List<Object[]> results = new ArrayList<>(sealedRows.size() + mutableRows.size());
      results.addAll(sealedRows);
      results.addAll(mutableRows);
      TimeSeriesSealedStore.trimToAscendingLimit(results, need, account);
      return results;
    } finally {
      compactionLock.readLock().unlock();
    }
  }

  /**
   * Maximum number of samples per sealed block. Keeps decompression cost bounded.
   */
  static final int SEALED_BLOCK_SIZE = 65_536;

  /**
   * Compacts mutable data into sealed columnar storage.
   * Data is written in chunks of {@link #SEALED_BLOCK_SIZE} rows to keep
   * individual sealed blocks small for fast decompression during queries.
   * <p>
   * <b>LSMTree-style lock-free pattern</b> — matches how {@code LSMTreeIndexCompactor} works:
   * <ol>
   *   <li><b>Phase 0</b> (brief write lock + brief TX): snapshot the current data page count
   *       N and persist the crash-recovery flag.  The write lock guarantees that no concurrent
   *       {@link #appendSamples} can modify page-0 during this TX, so the commit always
   *       succeeds.</li>
   *   <li><b>Phase 3</b> (lock-free, no TX): copy the existing sealed blocks to {@code .ts.sealed.tmp}, one block at a
   *       time. Concurrent queries still read from the live sealed file; no double-counting.</li>
   *   <li><b>Phase 1</b> (no lock, read-only TX then rollback): read full/immutable pages
   *       1..N-1 via short read-only transactions that are immediately rolled back.  These pages
   *       are permanently full — {@link #appendSamples} always writes to the LAST page — so
   *       their content is stable and no MVCC conflict is possible.</li>
   *   <li><b>Phase 2</b> (lock-free, no TX): sort and compress the snapshot data, and append its blocks to the temp file.
   *       Phases 1 and 2 run one window of {@link #COMPACTION_WINDOW_SAMPLES} samples at a time, so the heap a compaction
   *       needs does not grow with the number of samples in the mutable bucket.</li>
   *   <li><b>Phase 4</b> (brief write lock + brief TX): read any remaining partial pages,
   *       merge with Phase-2 spill if present, compress, atomically swap the temp file,
   *       clear the compacted mutable bucket, and reset the crash-recovery flag.  The write
   *       lock blocks concurrent {@link #appendSamples} so the TX commit cannot conflict.</li>
   * </ol>
   * <p>
   * The result is that {@link #appendSamples} is never blocked during the heavy I/O phases
   * (1–3), and is only briefly blocked (≤ a few milliseconds) during the two write-lock
   * windows (phases 0 and 4).
   * <p>
   * Crash-safe: the {@code compactionInProgress} flag and watermark are committed in Phase 0.
   * If the process crashes before Phase 4 clears the flag, the {@link #TimeSeriesShard}
   * constructor truncates the sealed store back to the watermark and the mutable pages are
   * left intact for re-compaction.
   */
  public void compact() throws IOException {
    // Serialize against every other rewrite of the sealed file (see compactionMutex): a second compact() (maintenance
    // scheduler and an explicit compactAll() in parallel), but also retention and downsampling.
    compactionMutex.lock();
    try {
      // Route through the HA replication wrapper. On a Raft FOLLOWER this returns false WITHOUT running
      // the compaction (compaction is leader-only; followers receive the sealed bytes + mutable-clear
      // WAL produced here via the replicated SCHEMA_ENTRY). On the LEADER the wrapper opens a recording
      // session, captures the Phase-4c page-0 clear as buffered WAL and the rewritten sealed-store bytes
      // (see recordTimeSeriesSealedChange), and ships them atomically. On a standalone database the
      // default implementation simply runs compactInternal().
      database.getWrappedDatabaseInstance().runWithCompactionReplication(() -> {
        compactInternal();
        return true;
      });
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IOException("Compaction interrupted for shard " + shardIndex, e);
    } finally {
      compactionMutex.unlock();
    }
  }

  /**
   * Merges the runs of small sealed blocks this shard has accumulated into full-size ones (issue #8794).
   * <p>
   * A feed slower than one block per maintenance pass seals a small block every pass, and compaction never looks
   * back at what it sealed before. This is the look back: it runs after {@link #compact()} on the same schedule, under
   * the same mutex, and ships its result through the same HA path as retention and downsampling do (leader only, the
   * rewritten sealed bytes in one replication unit). It is separate from {@link #compact()} on purpose: compaction's
   * crash recovery truncates the store back to "the first N blocks in file order", which only means something while
   * compaction appends and never rewrites a block it already wrote.
   * <p>
   * The file is written without any lock appenders wait on; only the swap and the capture of the file image for
   * replication run under the compaction write lock (the same as retention and compaction do).
   *
   * @param minBlocksSaved the least number of blocks the pass must remove to be worth a rewrite of the whole file (and,
   *                       under HA, its replication); {@code 1} merges whenever it can
   * @return whether the store was rewritten
   */
  public boolean mergeSmallBlocks(final int minBlocksSaved) throws IOException {
    compactionMutex.lock();
    try {
      return database.getWrappedDatabaseInstance().runWithCompactionReplication(() -> mergeSmallBlocksInternal(minBlocksSaved));
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IOException("Merge of small blocks interrupted for shard " + shardIndex, e);
    } finally {
      compactionMutex.unlock();
    }
  }

  /**
   * Runs a rewrite of this shard's sealed file that is not a compaction - retention, delete - with the exclusion every
   * such rewrite needs (issue #9771): the {@link #compactionMutex} that keeps it off a compaction or a merge that is between
   * its snapshot and its swap, then the compaction write lock that keeps readers off the files while they are swapped.
   * <p>
   * A caller that runs it inside a replication session has taken the mutex before the session was opened
   * ({@link #acquireRewriteOwnership()}, issue #13344): the mutex is reentrant, so it is taken again here at no cost. A caller that
   * took none waits for it here, which is only right when that caller has no session open.
   * <p>
   * The shard owns the question of what a rewrite must exclude, so a caller (the engine) hands it the work and does not decide
   * which lock to take: before this, retention took the write lock alone, which compaction does not hold for Phases 3 and 4b,
   * and could run from beginning to end inside a compaction's window.
   * <p>
   * A rewrite therefore waits for a compaction that is in flight on this shard, Phases 3 and 4b included. That is the point, and it
   * costs the maintenance scheduler nothing it did not already pay: it runs compaction, merge, retention and downsampling one
   * after the other on one thread, so retention only ever started after the compaction of the same pass had finished. The wait is
   * new only for a rewrite called from a second thread (an explicit {@code COMPACT TIMESERIES TYPE} in a session), and it is
   * bounded by that compaction.
   */
  void runSealedRewrite(final SealedRewrite rewrite) throws IOException {
    refuseRewriteUnderCompactionReadLock();
    compactionMutex.lock();
    try {
      compactionLock.writeLock().lock();
      try {
        rewrite.run();
      } finally {
        compactionLock.writeLock().unlock();
      }
    } finally {
      compactionMutex.unlock();
    }
  }

  /**
   * Takes the ownership of every rewrite of this shard's sealed file ({@link #compactionMutex}) and keeps it until
   * {@link #releaseRewriteOwnership()}, without taking the compaction write lock (issue #13344). For a caller that rewrites
   * several shards inside ONE replication session ({@code TimeSeriesEngine.deleteSamples}, retention): it takes the ownership of
   * every shard, in shard order, BEFORE the session is opened, and then runs each shard's {@link #runSealedRewrite}, which finds the
   * mutex already its own.
   * <p>
   * Opening the session first and waiting for the mutex inside it left an open session that did nothing for as long as a compaction
   * or a downsample of a shard held that mutex. On an HA leader every commit of the database waits for a session in progress, so every
   * append waited behind it, up to {@code arcadedb.ha.quorumTimeout}. The mutex is the lock that can be waited for and the session is
   * the one that never is, so the order that cannot stall anybody is the one {@link #compact()}, {@link #mergeSmallBlocks} and
   * {@link #downsample} already follow: the mutex, then the session. Taken in shard order by every caller, two such callers cannot
   * wait for each other; and a compaction, a merge or a downsample holds the mutex of one shard and waits for no other mutex, so none
   * of them waits for a mutex a caller holds while that caller waits for theirs.
   * <p>
   * Refused, like {@link #runSealedRewrite}, on a thread that holds the compaction read lock of this shard.
   */
  void acquireRewriteOwnership() {
    refuseRewriteUnderCompactionReadLock();
    // noopengrep: lock-not-released-in-finally - held past this method: the caller gives it back through releaseRewriteOwnership()
    compactionMutex.lock();
  }

  /** Gives back one ownership taken by {@link #acquireRewriteOwnership()}. */
  void releaseRewriteOwnership() {
    compactionMutex.unlock();
  }

  /** Whether the calling thread owns the rewrite of this shard's sealed file. For the tests that prove the order of the locks. */
  boolean isRewriteOwnedByCurrentThread() {
    return compactionMutex.isHeldByCurrentThread();
  }

  /**
   * A read lock cannot be upgraded: taking the compaction write lock while this thread holds the read lock would wait for itself
   * forever. Said out loud, before the mutex is taken, instead of as a hung maintenance thread.
   */
  void refuseRewriteUnderCompactionReadLock() {
    if (compactionLock.getReadHoldCount() > 0)
      throw new IllegalStateException("A rewrite of the sealed file of shard " + shardIndex + " of type '" + typeName
          + "' was started while holding the compaction read lock, which would wait for itself to release it");
  }

  /**
   * Downsamples the sealed blocks of this shard older than {@code cutoffTs} to {@code granularityMs} on the grid shifted by
   * {@code gridOffsetMs} ({@link TimeSeriesSealedStore#downsampleBlocks}), and ships the rewritten file in a replication session of
   * its own. Answers whether the sealed file was rewritten. Does nothing on a follower, which receives the leader's file.
   * <p>
   * Shaped like the merge of small blocks, not like {@link #runSealedRewrite} (issue #12610): the selection, the decoding and
   * folding of the history and the writing of the temp file ({@link TimeSeriesSealedStore#prepareDownsample}) hold no lock a query
   * or an append of the shard waits for, and run before the replication session is opened, which on a leader every commit of the
   * database waits for. The session and the compaction write lock are held only to install the file and to capture it for the
   * replication, as long as a compaction's swap. Before, the whole pass ran under both, so on a type with a long history the first
   * pass after a tier was added kept every query and every append of the shard waiting for as long as it took to decode and
   * re-encode that history.
   * <p>
   * The {@link #compactionMutex} is held for the whole pass, which keeps it apart from a compaction, a merge, a retention pass, a
   * delete and a rename (issue #9771), as before: they write the same temp file or install a directory planned against a snapshot.
   * The lock order is the one a compaction and a merge follow: the mutex, then the session. What can still move the directory between
   * the prepare and the commit is an install of a file shipped by another node, which takes only the directory lock of the store (a
   * node that was the leader when the pass started); the commit then finds the directory changed and drops the pass. A pass that is
   * dropped, or whose session is deferred (another one is in progress, or this node is no longer the leader), deletes its temp file,
   * and the next maintenance tick downsamples the store as it is.
   */
  boolean downsample(final long cutoffTs, final long granularityMs, final long gridOffsetMs, final int tsColIdx,
      final List<Integer> tagColIndices, final List<Integer> numericColIndices) throws IOException {
    refuseRewriteUnderCompactionReadLock();
    // the session below would skip the commit on a follower anyway: this spares it the fold of the history
    if (database.isFollower())
      return false;

    final DatabaseInternal db = database.getWrappedDatabaseInstance();
    compactionMutex.lock();
    try {
      final ReentrantLock downsampleLock = sealedStore.getDownsampleLock();
      downsampleLock.lock();
      try {
        final TimeSeriesSealedStore.DownsamplePlan plan = sealedStore.prepareDownsample(cutoffTs, granularityMs, gridOffsetMs,
            tsColIdx, tagColIndices, numericColIndices);
        if (plan == null || plan.directoryMoved())
          return false;

        final boolean[] installed = new boolean[1];
        try {
          // Asked before the session too: a peer never asked before is probed here, and not while the commits of the database wait
          if (!sealedStore.isReadByEveryPeer(plan.newDirectory()))
            return false;

          db.runWithCompactionReplication(() -> {
            // As retention and the merge do: the local swap lands first and the replication record follows it, so a failure between
            // the two is repaired by the next sealed change shipped for this shard. Only a pass that rewrote the file ships it: a
            // downsample only rewrites blocks that hold two samples of one (tag values, bucket), so a steady-state pass, which finds
            // nothing to fold, never opens a session at all (issue #11984)
            if (!sealedStore.isReadByEveryPeer(plan.newDirectory()))
              return false;
            compactionLock.writeLock().lock();
            try {
              if (!sealedStore.commitDownsample(plan))
                return false;
              installed[0] = true;
              db.recordTimeSeriesSealedChange(typeName, shardIndex, sealedStore.getSealedFileName(), sealedStore.readWholeSealedFile());
              return true;
            } finally {
              compactionLock.writeLock().unlock();
            }
          });
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new IOException("Downsampling interrupted for shard " + shardIndex, e);
        } finally {
          // a session that never ran the commit, or a commit that failed before the swap, leaves no temp file behind (issue #9770)
          if (!installed[0])
            sealedStore.deleteDownsampleTempFileIfExists();
        }
        return installed[0];
      } finally {
        downsampleLock.unlock();
      }
    } finally {
      compactionMutex.unlock();
    }
  }

  /**
   * Removes the samples with a timestamp in {@code [fromTs, toTs]} and tags satisfying {@code tagFilter} from the mutable pages and
   * from the sealed blocks of this shard (issue #10342), and answers how many. The sealed layer is rewritten as retention rewrites it
   * and the mutable pages are compacted in place inside one transaction ({@link TimeSeriesBucket#deleteSamples}).
   * <p>
   * Called from {@link #runSealedRewrite}, so under the compaction write lock and the sealed-file mutex: no append, compaction,
   * merge, retention or downsample can interleave, and no reader can see the two layers apart. And inside the replication session
   * the engine opens for all shards ({@code TimeSeriesEngine.deleteSamples}): the mutable transaction commits into that session's
   * buffer and the rewritten sealed bytes are recorded beside it, so under HA followers receive both as one unit, as they receive a
   * compaction.
   * <p>
   * Not atomic across the two layers on this node: the layer done first stays deleted if the second fails, and the statement that
   * reports the failure can simply be run again, because deleting what is already gone deletes nothing, and a shard whose sealed file
   * was rewritten by a delete that was not published ships that file in the next one even if it has nothing left to remove (under
   * HA the followers would otherwise keep the samples this node deleted). The sealed layer goes first
   * because it is the one that can fail for want of a disk (a temp file, an atomic move); the mutable layer is a single transaction
   * whose only failure is a page conflict it retries, so a failing delete leaves the shard as it found it far more often than not.
   */
  long deleteSamplesLocked(final long fromTs, final long toTs, final TagFilter tagFilter) throws IOException {
    final DatabaseInternal db = database.getWrappedDatabaseInstance();

    // The sealed blocks
    long deleted = sealedStore.deleteSamples(fromTs, toTs, tagFilter);
    if (deleted > 0L)
      sealedDeleteUnpublished = true;
    if (sealedDeleteUnpublished)
      recordSealedChange(db, typeName, shardIndex, sealedStore);

    // The mutable pages. An in-flight append of a replicated database may commit page 0 between the begin and the commit below
    // (it releases the compaction read lock before its commit, see appendSamples()), so the conflict is retried on a fresh read. So
    // can an entry of another node that a replicated leader has accepted and not applied yet (issue #12470): it holds a version of
    // page 0, which every commit of this one is refused for until the entry is applied, so each attempt waits for the page to be free
    for (int attempt = 3; attempt > 0; attempt--) {
      awaitHeaderPageApplied();
      final OwnTransaction tx = OwnTransaction.begin(db);
      try {
        final long removed = mutableBucket.deleteSamples(fromTs, toTs, tagFilter);
        if (removed > 0L)
          tx.commit();
        else
          tx.rollbackIfMine();
        deleted += removed;
        break;
      } catch (final ConcurrentModificationException e) {
        tx.rollbackIfMine();
        if (attempt == 1)
          throw new IOException("Deleting samples from the mutable pages of shard " + shardIndex + " of type '" + typeName
              + "' failed after retries", e);
      } catch (final Exception e) {
        tx.rollbackIfMine();
        throw e instanceof IOException ? (IOException) e :
            new IOException("Failed to delete samples from the mutable pages of shard " + shardIndex + " of type '" + typeName + "'", e);
      }
    }

    return deleted;
  }

  /** Whether a delete rewrote the sealed file of this shard and no published replication session has carried it yet. */
  boolean hasUnpublishedSealedDelete() {
    return sealedDeleteUnpublished;
  }

  /** The session that carried the sealed file of this shard has been published: the next delete need not ship it again. */
  void sealedDeletePublished() {
    sealedDeleteUnpublished = false;
  }

  /**
   * Whether a rewrite of the sealed file (compaction, merge, retention, downsampling) is waiting for the one in flight. Lets a
   * test prove that a second rewrite is queued on {@link #compactionMutex} and not merely parked on something else.
   */
  boolean hasRewriteWaiting() {
    return compactionMutex.hasQueuedThreads();
  }

  /** A rewrite of the sealed file, run by {@link #runSealedRewrite}. */
  @FunctionalInterface
  interface SealedRewrite {
    void run() throws IOException;
  }

  /**
   * Waits up to {@link #RESERVATION_WAIT_MS} for the header page of the mutable bucket to be free of the entries of other nodes
   * that a replicated leader has accepted and not applied yet (issue #12470), which is what a commit of the page is refused for
   * meanwhile. Returns at once everywhere else. It only spares a refusal, so it never fails the compaction itself: giving up
   * leaves the commit that follows to meet the refusal, and a header page that cannot be read fails that commit with its own error.
   */
  private void awaitHeaderPageApplied() {
    try {
      if (!mutableBucket.awaitHeaderPageApplied(RESERVATION_WAIT_MS))
        LogManager.instance().log(this, Level.FINE,
            "Compaction of shard %d of type '%s' gave up waiting %d ms for an entry in flight on the header page", shardIndex,
            typeName, RESERVATION_WAIT_MS);
    } catch (final IOException e) {
      LogManager.instance().log(this, Level.FINE, "Cannot read the header page of shard %d of type '%s' to wait for it: %s",
          shardIndex, typeName, e.getMessage());
    }
  }

  private boolean mergeSmallBlocksInternal(final int minBlocksSaved) throws IOException {
    final TimeSeriesSealedStore.MergePlan plan = sealedStore.prepareMerge(SEALED_BLOCK_SIZE, compactionBucketIntervalMs,
        minBlocksSaved);
    if (plan == null)
      return false;
    if (!sealedStore.isReadByEveryPeer(plan.newDirectory())) {
      sealedStore.deleteMergeTempFileIfExists();
      return false;
    }

    final DatabaseInternal db = database.getWrappedDatabaseInstance();
    // As retention and downsampling do: the local swap lands first and the replication record follows it, so a failure
    // between the two is repaired by the next sealed change shipped for this shard
    compactionLock.writeLock().lock();
    try {
      if (!sealedStore.commitMerge(plan))
        return false;
      recordSealedChange(db, typeName, shardIndex, sealedStore);
      return true;
    } catch (final IOException | RuntimeException e) {
      sealedStore.deleteMergeTempFileIfExists();
      throw e;
    } finally {
      compactionLock.writeLock().unlock();
    }
  }

  private void compactInternal() throws IOException {
    final long initialBlockCount = sealedStore.getBlockCount();

    // Route all compaction transactions through the HA wrapper. Under a runWithCompactionReplication
    // session (set up by the wrapper) the mutating commits (Phase 0 crash flag, Phase 4c page-0 clear)
    // are buffered as correctly-versioned WAL and shipped to followers together with the rewritten
    // sealed-store bytes recorded below. On a standalone database this is the same inner instance.
    final DatabaseInternal db = database.getWrappedDatabaseInstance();

    // ── Phase 0 (brief writeLock + brief TX): snapshot page count, set crash flag ─────────
    // Holds the write lock to block new appendSamples() calls. However, an in-flight append
    // (one that released compactionLock.readLock() before its own commit, per the fix for
    // issue #4458) may still be executing its DB-level commit concurrently. If that commit
    // applies page-0 between Phase 0's begin and commit, Phase 0 gets a
    // ConcurrentModificationException. A brief retry with the write lock taken again ensures
    // Phase 0 sees the latest page-0 version and commits without conflict. Since
    // appendLock serializes appends one at a time, at most one in-flight commit can be
    // outstanding, so one retry is sufficient in practice; the loop uses 3 for safety.
    //
    // On a replicated leader the conflict can also be a RESERVATION (issue #12470): an entry of another node that the
    // leader validated and appended but has not applied yet holds a version of page 0, and every check of the page is
    // refused until it is applied, which takes a Raft round trip. Three attempts back to back all meet it, so each
    // attempt is preceded by a wait for the page to be free, and the wait is NOT under the write lock: it is the round trip
    // of someone else's entry, which blocks nothing of this shard but the local appends the lock would hold up for no reason.
    // Each attempt is self-contained (it begins its own transaction and reads the page count inside it), so letting go of
    // the lock between two of them changes nothing.
    final int snapshotDataPageCount;
    int capturedPageCount = -1;
    // Count down to mirror the retry convention used in appendSamples().
    for (int attempt = 3; attempt > 0 && capturedPageCount < 0; attempt--) {
      awaitHeaderPageApplied();
      compactionLock.writeLock().lock();
      try {
        // Tracked, like every other transaction this class begins for itself: compactAll() is public API and
        // nothing stops an embedded caller from running it inside a transaction of their own, which is the
        // caller a bare isTransactionActive() would have rolled back after a failed commit (issue #7732).
        final OwnTransaction tx = OwnTransaction.begin(db);
        try {
          final int pageCount = mutableBucket.getDataPageCount();
          if (pageCount == 0) {
            tx.rollbackIfMine();
            return;
          }

          // HA safety valve (issue #4382): if the rewritten sealed store would be too large to REPLICATE,
          // skip compaction entirely this cycle.
          //
          // What "too large to replicate" means changed with issue #4416. It used to be "too large for one
          // Raft entry", which made HA_TS_MAX_SEALED_INLINE_SIZE the ceiling on the sealed store itself: a
          // shard that once crossed it never sealed again, because the store it would have to ship only ever
          // grows. A sealed store above one entry is now SLICED across an ordered sequence of entries
          // (RaftReplicatedDatabase.planSealedSlices), so the ceiling is what that sequence can carry - see
          // GlobalConfiguration.maxReplicatedSealedStoreSize, which still folds in the #4743 rule that the
          // real per-entry ceiling is min(grpcMessageSizeMax, appendBufferSize) and NOT the configured cap
          // alone: shipping an entry above it makes Ratis reject it and the leader step down, over and over.
          // The ceiling is read from the configuration the replication layer enforces it from, not from this
          // database's own, which falls back to the JVM-global values and misses a cap set only in the server
          // configuration (issue #9430).
          if (db.isReplicated()) {
            final long cap = GlobalConfiguration.maxReplicatedSealedStoreSize(db.getReplicationConfiguration());
            final long projected = sealedStore.getFileSizeBytes() + (long) pageCount * mutableBucket.getPageSize();
            if (projected > cap) {
              tx.rollbackIfMine();
              warnOversizedSealedSkip(projected, cap);
              return;
            }
          }

          mutableBucket.setCompactionInProgress(true);
          mutableBucket.setCompactionWatermark(initialBlockCount);
          tx.commit();
          capturedPageCount = pageCount;
        } catch (final ConcurrentModificationException e) {
          tx.rollbackIfMine();
          if (attempt == 1)
            throw new IOException("Compaction failed in phase 0 after retries", e);
          // An in-flight append committed page-0 between begin and commit, or an entry of another node holds a
          // reserved version of it: the next attempt waits for the entry and retries with the latest version.
        } catch (final Exception e) {
          tx.rollbackIfMine();
          throw e instanceof IOException ? (IOException) e : new IOException("Compaction failed in phase 0", e);
        }
      } finally {
        compactionLock.writeLock().unlock();
      }
    }
    // Every loop iteration that does not capture the count either returns or throws, so a successful exit
    // always sets capturedPageCount. Enforce the invariant with an explicit guard (not an assert,
    // which is disabled by default in production) so a future regression cannot silently propagate
    // a -1 page count into Phase 4.
    if (capturedPageCount < 0)
      throw new IllegalStateException("Phase 0 exited the retry loop without a valid page count");
    snapshotDataPageCount = capturedPageCount;

    // Pages 1..lastFullPage are FULL (immutable): appendSamples() never writes to full pages
    // — it always appends to the LAST page.  These are safe to read without the write lock.
    // Page snapshotDataPageCount is the current partial last page; it will be read in Phase 4, lock-free in 4b once newer pages
    // made it full, otherwise under the write lock in 4c together with any new pages created meanwhile.
    final int lastFullPage = snapshotDataPageCount - 1;

    // The temp file exists from Phase 3 until Phase 4c swaps it in, and Phases 3 to 4b are the part of the compaction that is
    // lock-free and owns it. Whatever fails in that window (an MVCC conflict reading the pages, an IO error, a data-dependent
    // throw such as "Tag value too long" or a dictionary overflow) must not leave it behind, nor the crash-recovery flag set
    // over a sealed store that was never touched (issue #9770): the next rewrite of the sealed file would find a half-written
    // file of unbounded age at its path.
    final List<TimeSeriesSealedStore.BlockEntry> newBlockDirectory;
    final int phase4aPageCount;
    Object[] spill = null;
    boolean readyForPhase4c = false;
    try {
      // ── Phase 3 (lock-free, no TX): copy the existing sealed blocks to the temp file ────────
      // Concurrent queries still read from the CURRENT sealed file — no double-counting. It runs first so that every phase
      // after it appends its blocks to the temp file as soon as it built them, instead of holding them until the end. The
      // retained blocks therefore come first in the file, which is what the crash recovery's "first N blocks in file order"
      // counts (the watermark set in Phase 0).
      try {
        newBlockDirectory = sealedStore.writeTempCompactionFile(new ArrayList<>(), new ArrayList<>(), new ArrayList<>(),
            new ArrayList<>());
      } catch (final Exception e) {
        // the temp file and the crash-recovery flag are cleaned up by the finally below
        throw e instanceof IOException ? (IOException) e : new IOException("Compaction failed writing temp file", e);
      }

      // ── Phases 1 + 2 (no lock, read-only TX per window): read, sort and compress full pages ──
      // Full pages are never written to by concurrent appendSamples(); the read-only snapshot TX is always conflict-free.
      // The pages are taken a window at a time (compactFullPages), so the heap holds one window of samples whatever the size
      // of the mutable bucket. The spill is the raw samples of the last partial chunk, carried into the next window and in
      // the end into Phase 4c, so a sealed block is never split across a window or phase boundary.
      if (lastFullPage > 0)
        spill = compactFullPages(db, 1, lastFullPage, null, newBlockDirectory);

      // ── Phase 4a (brief writeLock + read-only TX): snapshot the page count ───────────────
      // Grab the write lock just long enough to snapshot the current page count.  Release the lock immediately so appends
      // can resume while the pages accumulated since Phase 0 are compressed (Phase 4b).
      //
      // IMPORTANT: do NOT read the last page (phase4aPageCount) before Phase 4c.  Phase 4b runs lock-free, so concurrent
      // appendSamples() calls may add samples to page phase4aPageCount between now and Phase 4c.  Deferring the read of page
      // phase4aPageCount to Phase 4c (under writeLock) guarantees we capture those extra samples and do not lose them when
      // clearDataPages() runs. The pages before it are full, so immutable, as the pages of Phase 1 are.
      compactionLock.writeLock().lock();
      try {
        final OwnTransaction snapshot = OwnTransaction.begin(db);
        try {
          phase4aPageCount = mutableBucket.getDataPageCount();
        } finally {
          snapshot.rollbackIfMine(); // read-only snapshot
        }
      } finally {
        compactionLock.writeLock().unlock();
      }

      // ── Phase 4b (lock-free, read-only TX per window): compress remaining full pages ──────
      // Same as Phases 1 + 2 over the pages accumulated since Phase 0, carrying the spill along. The last partial chunk is
      // held back for Phase 4c, where it can be merged with any tail pages created during Phase 4b.
      final Runnable prePhase4bHook = TEST_PRE_PHASE4B_HOOK;
      if (prePhase4bHook != null)
        prePhase4bHook.run();
      if (phase4aPageCount - 1 > lastFullPage)
        spill = compactFullPages(db, lastFullPage + 1, phase4aPageCount - 1, spill, newBlockDirectory);

      if (!sealedStore.isReadByEveryPeer(newBlockDirectory)) {
        // Not a failure: Phase 0 committed the crash-recovery flag into the replication session, and a session that throws over a
        // buffered commit quarantines the database. The finally below clears the flag, and the session ships the two commits
        LogManager.instance().log(this, Level.WARNING,
            "Compaction of shard %d of type '%s' dropped: a server of the cluster no longer confirms that it can read the file it "
                + "wrote. The next compaction writes the format every server reads", shardIndex, typeName);
        return;
      }

      readyForPhase4c = true;
    } finally {
      if (!readyForPhase4c) {
        sealedStore.deleteTempFileIfExists();
        clearCompactionFlagBestEffort();
      }
    }

    // ── Phase 4c (brief writeLock + brief TX): read tail pages, swap + clear ──────────────
    // Only pages created DURING Phase 4b need to be processed under the lock.  This is
    // typically just 0-2 pages worth of data, keeping the lock hold time minimal.
    final Runnable prePhase4cHook = TEST_PRE_PHASE4C_HOOK;
    if (prePhase4cHook != null)
      prePhase4cHook.run();
    compactionLock.writeLock().lock();
    try {
      // On a replicated leader an entry of another node, validated and appended but not applied yet, holds a version of
      // page 0 (issue #12470), and the commit below would be refused for it: the swap is not repeatable, so the refusal
      // throws the whole compaction away (see the catch below). Waited for here, before the transaction begins, so the tail
      // read below sees the samples of that entry once it is applied, and under the lock, so no append of this node can put
      // another one in flight meanwhile (an entry of another node is not stopped by it, and one validated after this wait
      // still ends the compaction as before). The cost is bounded and paid only while an entry is in flight, against a
      // compaction thrown away.
      awaitHeaderPageApplied();
      final OwnTransaction tx = OwnTransaction.begin(db);
      try {
        final int finalPageCount = mutableBucket.getDataPageCount();

        // Re-read page phase4aPageCount (the last page as of Phase 4a) plus any new pages
        // created during Phase 4b.  Running under the writeLock guarantees no concurrent
        // appendSamples() can be in progress, so we see the fully up-to-date sample count.
        // This closes the race where samples written to page phase4aPageCount during the
        // lock-free Phase 4b would otherwise be lost when clearDataPages() runs.
        // phase4aPageCount is always >= lastFullPage + 1 (Phase 0 returns early when there are
        // no data pages), and finalPageCount is always >= phase4aPageCount (pages only grow),
        // so the range starting at phase4aPageCount is always valid. Read a window at a time, as the phases before.
        final int pagesPerWindow = pagesPerCompactionWindow();
        for (int windowStart = phase4aPageCount; windowStart <= finalPageCount; windowStart += pagesPerWindow) {
          final int windowEnd = Math.min(finalPageCount, windowStart + pagesPerWindow - 1);
          spill = compressToTempFile(concatCompactionData(spill, mutableBucket.readPagesRangeForCompaction(windowStart, windowEnd)),
              windowEnd < finalPageCount, newBlockDirectory);
        }
        // whatever is left becomes blocks now
        compressToTempFile(spill, false, newBlockDirectory);

        // Atomically swap temp file into the sealed store; updates in-memory blockDirectory.
        sealedStore.commitTempCompactionFile(newBlockDirectory);

        // Capture the rewritten sealed-store bytes so the HA layer can ship them to followers in the
        // SAME replication unit as the mutable-bucket clear below. The sealed store is not a paginated
        // component, so it does not replicate via the page WAL; recording it here keeps the sealed
        // blocks and the clear atomic. Skipped on a standalone database.
        recordSealedChange(db, typeName, shardIndex, sealedStore);

        final Runnable afterSwapHook = TEST_PHASE4C_AFTER_SWAP_HOOK;
        if (afterSwapHook != null)
          afterSwapHook.run();

        // Clear the entire mutable bucket and persist the crash-recovery flag reset.
        // No MVCC conflict: writeLock blocks all concurrent appendSamples().
        mutableBucket.clearDataPages();
        mutableBucket.setCompactionInProgress(false);
        tx.commit();
      } catch (final Exception e) {
        tx.rollbackIfMine();
        // A failure before the swap leaves the temp file where it is, and the rollback below returns early when it has nothing to
        // cut: neither may hand the file to the next rewrite of the sealed store (issue #9770).
        sealedStore.deleteTempFileIfExists();
        // Restore sealed store to initial state so the next run re-compacts cleanly.
        // (The crash-recovery flag remains set, so a restart also handles this correctly.)
        try {
          sealedStore.truncateToBlockCount(initialBlockCount);
        } catch (final IOException te) {
          throw new IOException("Compaction failed and sealed store rollback also failed: " + te.getMessage(), e);
        }
        throw e instanceof IOException ? (IOException) e : new IOException("Compaction failed in phase 4c", e);
      }
    } finally {
      compactionLock.writeLock().unlock();
    }
  }

  /**
   * Sorts the given snapshot data by timestamp and builds compressed sealed blocks,
   * appending the results to the supplied output lists.
   * Called from Phase 2 (lock-free) and Phase 4 (under writeLock).
   *
   * @param returnSpill when {@code true}, the last partial chunk is NOT emitted as a block but
   *                    is instead returned as raw compaction data (same format as {@code data}).
   *                    The caller (Phase 4) prepends this spill to the partial-page data so the
   *                    bucket/block boundary is never split across phases.  Pass {@code false}
   *                    in Phase 4 where all remaining data must become blocks.
   * @return the spill raw data array, or {@code null} when {@code returnSpill} is {@code false}
   * or there is no partial last chunk.
   */
  private Object[] buildCompressedBlocks(
      final Object[] data,
      final List<byte[][]> compressedOut, final List<long[]> metaOut,
      final List<TimeSeriesSealedStore.BlockStats> statsOut,
      final List<String[][]> tagDVOut, final boolean returnSpill) {

    final long[] timestamps = (long[]) data[0];
    final int totalSamples = timestamps.length;
    if (totalSamples == 0)
      return null;

    final int[] sortedIndices = sortIndices(timestamps);
    final long[] sortedTs = applyOrder(timestamps, sortedIndices);

    final int colCount = columns.size();
    final Object[][] sortedColArrays = new Object[colCount][];
    int nonTsIdx = 0;
    for (int c = 0; c < colCount; c++) {
      if (columns.get(c).getRole() == ColumnDefinition.ColumnRole.TIMESTAMP)
        sortedColArrays[c] = null;
      else {
        sortedColArrays[c] = applyOrderObjects((Object[]) data[nonTsIdx + 1], sortedIndices);
        nonTsIdx++;
      }
    }

    int chunkStart = 0;
    while (chunkStart < totalSamples) {
      int chunkEnd;
      if (compactionBucketIntervalMs > 0) {
        final long bucketStart = Math.floorDiv(sortedTs[chunkStart], compactionBucketIntervalMs) * compactionBucketIntervalMs;
        final long bucketEnd = bucketStart + compactionBucketIntervalMs;
        chunkEnd = chunkStart;
        final int maxEnd = Math.min(chunkStart + SEALED_BLOCK_SIZE, totalSamples);
        while (chunkEnd < maxEnd && sortedTs[chunkEnd] < bucketEnd)
          chunkEnd++;
        if (chunkEnd == chunkStart)
          chunkEnd = chunkStart + 1;
      } else {
        chunkEnd = Math.min(chunkStart + SEALED_BLOCK_SIZE, totalSamples);
      }

      chunkEnd = adjustChunkForDictionaryLimit(chunkStart, chunkEnd, colCount, sortedColArrays);

      // If this is the last chunk and it may be partial, return it as spill so Phase 4 can
      // merge it with partial-page data and produce a single correctly-bounded block.
      if (returnSpill && chunkEnd == totalSamples) {
        final boolean isPartial;
        if (compactionBucketIntervalMs > 0)
          // Bucket-aligned: always hold back the last chunk since Phase 4 may have more
          // samples in the same bucket.
          isPartial = true;
        else
          // Fixed-size: partial when the chunk is smaller than a full sealed block.
          isPartial = (chunkEnd - chunkStart) < SEALED_BLOCK_SIZE;
        if (isPartial)
          return extractSpillData(sortedTs, sortedColArrays, chunkStart, chunkEnd, colCount);
      }

      final int chunkLen = chunkEnd - chunkStart;
      final long[] chunkTs = Arrays.copyOfRange(sortedTs, chunkStart, chunkEnd);

      // Exact statistics for an integral column, the NaN-policy doubles for a floating-point one (issue #9720)
      final TimeSeriesSealedStore.StatsBuilder stats = new TimeSeriesSealedStore.StatsBuilder(columns);

      final byte[][] compressedCols = new byte[colCount][];
      for (int c = 0; c < colCount; c++) {
        if (columns.get(c).getRole() == ColumnDefinition.ColumnRole.TIMESTAMP) {
          compressedCols[c] = DeltaOfDeltaCodec.encode(chunkTs);
        } else {
          final Object[] chunkValues = Arrays.copyOfRange(sortedColArrays[c], chunkStart, chunkEnd);
          compressedCols[c] = TimeSeriesSealedStore.compressColumn(columns.get(c), chunkValues);

          if (columns.get(c).carriesBlockStatistics())
            stats.add(c, chunkValues);
        }
      }

      final String[][] chunkTagDistinctValues = new String[colCount][];
      for (int c = 0; c < colCount; c++) {
        if (columns.get(c).getRole() == ColumnDefinition.ColumnRole.TAG && sortedColArrays[c] != null) {
          final LinkedHashSet<String> distinctSet = new LinkedHashSet<>();
          for (int i = chunkStart; i < chunkEnd; i++) {
            final Object val = sortedColArrays[c][i];
            distinctSet.add(TimeSeriesNaN.dictionaryText(val));
          }
          chunkTagDistinctValues[c] = distinctSet.toArray(new String[0]);
        }
      }

      compressedOut.add(compressedCols);
      metaOut.add(new long[]{chunkTs[0], chunkTs[chunkLen - 1], chunkLen});
      statsOut.add(stats.build());
      tagDVOut.add(chunkTagDistinctValues);
      chunkStart = chunkEnd;
    }
    return null; // no spill
  }

  /**
   * Extracts the raw samples in {@code [from, to)} from the sorted compaction arrays and
   * returns them in the same format as the {@code data} parameter of
   * {@link #buildCompressedBlocks}: element 0 is {@code long[]} timestamps, subsequent
   * elements are {@code Object[]} non-timestamp column arrays.
   */
  private Object[] extractSpillData(final long[] sortedTs, final Object[][] sortedColArrays,
                                    final int from, final int to, final int colCount) {
    final Object[] spill = new Object[colCount];
    spill[0] = Arrays.copyOfRange(sortedTs, from, to);
    int spillIdx = 1;
    for (int c = 0; c < colCount; c++) {
      if (sortedColArrays[c] == null)
        continue; // TIMESTAMP column — skip; its data lives in element 0
      spill[spillIdx++] = Arrays.copyOfRange(sortedColArrays[c], from, to);
    }
    return spill;
  }

  /**
   * Concatenates two compaction data arrays (same format as the {@code data} parameter of
   * {@link #buildCompressedBlocks}).  Used to merge Phase-2 spill with Phase-4 partial-page
   * data before compressing them together.
   */
  private static Object[] mergeCompactionData(final Object[] a, final Object[] b) {
    final long[] tsA = (long[]) a[0];
    final long[] tsB = (long[]) b[0];
    final long[] mergedTs = new long[tsA.length + tsB.length];
    System.arraycopy(tsA, 0, mergedTs, 0, tsA.length);
    System.arraycopy(tsB, 0, mergedTs, tsA.length, tsB.length);
    final Object[] result = new Object[a.length];
    result[0] = mergedTs;
    for (int i = 1; i < a.length; i++) {
      final Object[] colA = (Object[]) a[i];
      final Object[] colB = (Object[]) b[i];
      final Object[] merged = new Object[colA.length + colB.length];
      System.arraycopy(colA, 0, merged, 0, colA.length);
      System.arraycopy(colB, 0, merged, colA.length, colB.length);
      result[i] = merged;
    }
    return result;
  }

  /** {@link #mergeCompactionData} where either side may be {@code null}, meaning no samples. */
  private static Object[] concatCompactionData(final Object[] a, final Object[] b) {
    if (a == null)
      return b;
    if (b == null)
      return a;
    return mergeCompactionData(a, b);
  }

  /**
   * How many data pages one compaction window reads: as many as hold {@link #COMPACTION_WINDOW_SAMPLES} samples, at least one.
   */
  private int pagesPerCompactionWindow() {
    return Math.max(1, COMPACTION_WINDOW_SAMPLES / Math.max(1, mutableBucket.getMaxSamplesPerPage()));
  }

  /**
   * Compacts the full (immutable) data pages {@code [fromPage, toPage]} into the temp file, one window of pages at a time: each
   * window is read in a read-only transaction of its own, merged with the spill of the window before, sorted, compressed and
   * appended to the temp file before the next one is read. The heap therefore holds one window of samples and the blocks built
   * from it, never the whole range.
   * <p>
   * Each window is sorted on its own, so samples that arrive out of order across windows can end up in blocks that overlap in
   * time, which the sealed store accepts (a later compaction pass produces the same shape).
   *
   * @return the spill of the last window: the raw samples of its last partial chunk, for the caller to carry on, or {@code null}
   */
  private Object[] compactFullPages(final DatabaseInternal db, final int fromPage, final int toPage, Object[] spill,
      final List<TimeSeriesSealedStore.BlockEntry> blockDirectory) throws IOException {
    final int pagesPerWindow = pagesPerCompactionWindow();
    for (int windowStart = fromPage; windowStart <= toPage; windowStart += pagesPerWindow) {
      final int windowEnd = Math.min(toPage, windowStart + pagesPerWindow - 1);
      final Object[] windowData;
      final OwnTransaction snapshot = OwnTransaction.begin(db);
      try {
        windowData = mutableBucket.readPagesRangeForCompaction(windowStart, windowEnd);
      } finally {
        snapshot.rollbackIfMine(); // read-only: rollback is always safe, and only ever of our own
      }
      spill = compressToTempFile(concatCompactionData(spill, windowData), true, blockDirectory);
    }
    return spill;
  }

  /**
   * Sorts and compresses {@code data} with {@link #buildCompressedBlocks} and appends the blocks to the temp file at once.
   *
   * @return the spill when {@code returnSpill} is {@code true}, otherwise {@code null}
   */
  private Object[] compressToTempFile(final Object[] data, final boolean returnSpill,
      final List<TimeSeriesSealedStore.BlockEntry> blockDirectory) throws IOException {
    if (data == null)
      return null;
    final List<byte[][]> compressed = new ArrayList<>();
    final List<long[]> meta = new ArrayList<>();
    final List<TimeSeriesSealedStore.BlockStats> stats = new ArrayList<>();
    final List<String[][]> tagDV = new ArrayList<>();
    final Object[] spill = buildCompressedBlocks(data, compressed, meta, stats, tagDV, returnSpill);
    if (!compressed.isEmpty())
      sealedStore.appendBlocksToTempFile(compressed, meta, stats, tagDV, blockDirectory);
    return spill;
  }

  /**
   * Hands the rewritten sealed file of a shard to the replication of the current maintenance session. Only a replicated database
   * ships it, so only a replicated database reads it: the file is read whole into one array, which a standalone database would
   * allocate for nothing on every compaction, merge, retention pass and delete.
   */
  static void recordSealedChange(final DatabaseInternal db, final String typeName, final int shardIndex,
      final TimeSeriesSealedStore sealedStore) throws IOException {
    if (db.isReplicated())
      db.recordTimeSeriesSealedChange(typeName, shardIndex, sealedStore.getSealedFileName(), sealedStore.readWholeSealedFile());
  }

  /**
   * Warns, at most once a minute per shard, that this shard's sealed store is too large to replicate and that
   * compaction is therefore being skipped (issues #4382, #4416).
   * <p>
   * The message SPELLS OUT THE ARITHMETIC THAT PRODUCED THE CEILING rather than asserting one shape of it,
   * because {@link GlobalConfiguration#maxReplicatedSealedStoreSize} has three regimes and a fixed
   * "N slices of B bytes each" sentence is arithmetically FALSE in two of them: when the budget is zero no slice
   * can be built at all and the ceiling is a single entry, and when the
   * {@code MAX_REPLICATED_SEALED_CHUNKS x budget} product runs past {@link Integer#MAX_VALUE} the clamp is what
   * sets the ceiling, so the product does not equal the number printed next to it. An operator who does the
   * multiplication in the message and gets a different number stops trusting the message.
   */
  private void warnOversizedSealedSkip(final long projectedBytes, final long capBytes) {
    final long now = System.currentTimeMillis();
    if (now - lastOversizedWarnMs < 60_000)
      return;
    lastOversizedWarnMs = now;

    final long budget = GlobalConfiguration.replicatedSealedChunkBudget(
        database.getWrappedDatabaseInstance().getReplicationConfiguration());
    final String ceilingExplanation;
    if (budget <= 0)
      ceilingExplanation = "one entry, because the configured cap leaves no room for a slice's own framing";
    else if (capBytes >= Integer.MAX_VALUE)
      ceilingExplanation = String.format(
          "%d slices of %d bytes each, clamped to %d because the sealed file is materialized as one array",
          GlobalConfiguration.MAX_REPLICATED_SEALED_CHUNKS, budget, Integer.MAX_VALUE);
    else
      ceilingExplanation = String.format("%d slices of %d bytes each",
          GlobalConfiguration.MAX_REPLICATED_SEALED_CHUNKS, budget);

    LogManager.instance().log(this, Level.WARNING,
        """
        Skipping HA compaction of TimeSeries '%s' shard %d: projected sealed-store size %d bytes exceeds the %d bytes \
        a sliced replication sequence can carry, which is %s. One slice is bounded by \
        '%s' and by min(arcadedb.ha.grpcMessageSizeMax, arcadedb.ha.appendBufferSize), whichever is smaller. Data \
        remains in the replicated mutable bucket; raise either of those settings, or reduce retention, to re-enable \
        sealing.""",
        null, typeName, shardIndex, projectedBytes, capBytes, ceilingExplanation,
        GlobalConfiguration.HA_TS_MAX_SEALED_INLINE_SIZE.getKey());
  }

  private void clearCompactionFlagBestEffort() {
    final DatabaseInternal db = database.getWrappedDatabaseInstance();
    OwnTransaction tx = null;
    compactionLock.writeLock().lock();
    try {
      tx = OwnTransaction.begin(db);
      mutableBucket.setCompactionInProgress(false);
      tx.commit();
    } catch (final Exception ignored) {
      // Best-effort, but never at the caller's expense: only the transaction begun here, and only while it is
      // still on the thread (issue #7732). Null when begin() itself failed, in which case there is none.
      if (tx != null)
        try {
          tx.rollbackIfMine();
        } catch (final Exception re) { /* ignored */ }
    } finally {
      compactionLock.writeLock().unlock();
    }
  }

  /**
   * What one shard's integrity check found, what it repaired and what it was looking at: the problems, empty when
   * there are none, the repairs {@code FIX} actually applied, and the size of the thing they are a verdict on. The
   * totals travel with the verdict deliberately (issue #6340) - a caller asking the shard separately for its
   * sample count would be told about a different instant than the one the verdict describes, and would visit the
   * shard three times to learn it.
   */
  public record IntegrityReport(List<String> problems, List<String> repairs, long samples, long sealedBlocks) {
  }

  /**
   * Validates the mutable bucket's pages and returns one line per problem, empty when there is none, together with
   * what BOTH halves of the shard hold at this instant (issue #6340) and, when
   * {@link TimeSeriesIntegrity.Options#fix()} is set, one line per repair applied (issue #6360).
   * <p>
   * This is the SHORT, transaction-bound half of the shard's check; {@link #checkSealedIntegrity} is the other,
   * expensive one. The split (issue #6406 item 1) is what lets {@link TimeSeriesEngine#checkIntegrity} run this
   * half sequentially, one shard at a time as before, while fanning {@link #checkSealedIntegrity} out across
   * {@code shardExecutor} - the same pool {@code aggregateMultiBlocks} already uses for the same shape of
   * read-only per-shard work. Fanning THIS half out too would put concurrent transactions from the same database
   * on different pool threads, which ArcadeDB transactions do not support (they are bound to the calling thread);
   * {@link #checkSealedIntegrity} opens none, so it carries no such restriction.
   * <p>
   * <b>The window, and why it covers both totals even though only one half is checked here.</b>
   * <p>
   * It holds {@link #appendLock} and then the compaction READ lock - the order
   * {@link #appendSamples(TimeSeriesRowSource)} takes them in, and the one that keeps this free of the inversion
   * the class comment warns about. It covers the mutable bucket's check and BOTH totals. It has to: the mutable
   * header's counters are raised by every append and recomputed by every compaction, so reconciling them against
   * the pages without holding anything would report a healthy shard as damaged whenever a write landed in
   * between, and a total taken outside it would describe neither the state the walk checked nor any other single
   * instant, since a compaction moves rows from one half to the other. That window is bounded by the mutable
   * bucket's page count and reads page headers only. The sealed store's contribution to the totals
   * ({@code getTotalSampleCount()}/{@code getBlockCount()}) is a cheap header read, not the CRC walk
   * {@link #checkSealedIntegrity} does - it is read here, under this window, for the same reason the mutable
   * count is: so the combined total describes one instant rather than two.
   * <p>
   * <b>The repair of the mutable header rides in that same window</b>, in a transaction this method owns, and it
   * follows {@link #appendSamples(TimeSeriesRowSource)}'s rule to the letter: on a replicated database the
   * compaction read lock is released BEFORE the commit, because a leader's commit waits for the active recording
   * session and a compaction holding one is waiting for that lock. A compaction slipping into that gap makes the
   * commit fail with a {@link ConcurrentModificationException}, which is reported as a repair that did not land
   * rather than retried. That is where this DEPARTS from {@code appendSamples}, which retries such a conflict three
   * times, and the difference is required rather than incidental: an append retries the SAME rows, while the
   * counters this writes were computed by a page walk the winning compaction has just invalidated, so a retry would
   * write numbers that no longer describe the pages. The next {@code CHECK DATABASE FIX} walks again and finds
   * whatever is true then; the operator is told to run it.
   * <p>
   * Each problem is prefixed with {@code "mutable bucket: "}, mirroring {@link #checkSealedIntegrity}'s
   * {@code "sealed store: "}, because the two are different files with different formats and different repairs:
   * the mutable bucket is replicated page-by-page under HA while the sealed store is derived and rebuilt locally
   * by each node's own compaction.
   */
  public IntegrityReport checkMutableIntegrity(final TimeSeriesIntegrity.Options options) throws IOException {
    final List<String> problems = new ArrayList<>();
    final List<String> repairs = new ArrayList<>();
    // Not final: the CME arm below re-reads them, because the values taken inside a transaction that then rolled
    // back describe a state that never existed.
    long samples = 0;
    long sealedBlocks = 0;

    final DatabaseInternal db = database.getWrappedDatabaseInstance();

    appendLock.lock();
    try {
      // A repair writes a page, so it needs a transaction; a caller that already has one keeps it, since the
      // commit below is only this method's to make when the transaction is.
      final boolean ownTransaction = options.fix() && !db.isTransactionActive();
      // The transaction this check began, if it did, and the only one the failure arms below may roll back (issue #9851): held
      // by identity, so they stay correct whatever a commit that threw left on the thread's stack.
      OwnTransaction ownTx = null;
      boolean transactionOpen = false;
      boolean readLockHeld = true;
      compactionLock.readLock().lock();
      try {
        if (ownTransaction) {
          ownTx = OwnTransaction.begin(db);
          transactionOpen = true;
        }

        final TimeSeriesIntegrity.Outcome mutableOutcome = mutableBucket.checkIntegrity(options);
        for (final String problem : mutableOutcome.problems())
          problems.add("mutable bucket: " + problem);

        samples = mutableBucket.getSampleCount() + sealedStore.getTotalSampleCount();
        sealedBlocks = sealedStore.getBlockCount();

        if (transactionOpen) {
          if (db.isReplicated()) {
            compactionLock.readLock().unlock();
            readLockHeld = false;
          }
          transactionOpen = false;
          if (mutableOutcome.repairs().isEmpty())
            ownTx.rollbackIfMine();
          else {
            // Test-only fault injection (issue #6406 item 5), fired only on the path a real
            // concurrent compaction could actually contend: a repair with something to commit,
            // immediately before the commit. On a REPLICATED database (db.isReplicated() above)
            // this is also after the compaction lock was released, which is where a real
            // compaction race would land per this method's own javadoc. A test that exercises
            // this hook against a plain, non-replicated database (as TimeSeriesCompactionRaceIntegrityTest
            // does) fires it while that lock is STILL held - the hook forces the same
            // ConcurrentModificationException the catch block below has to handle either way, so
            // that difference does not matter to what is being tested, but do not read this
            // comment as claiming the lock is always released by this point; only the replicated
            // branch releases it. Mirrors RaftReplicatedDatabase.TEST_PHASE2_COMMIT_FAULT, the
            // same idiom for the same problem (forcing a race that needs a live compaction or a
            // live Raft cluster to occur on its own). Always null in production.
            final Consumer<String> fixCommitFault = TEST_FIX_COMMIT_FAULT;
            if (fixCommitFault != null)
              fixCommitFault.accept(typeName + "_shard_" + shardIndex);
            ownTx.commit();
          }
        }

        // Merged only once the transaction carrying them has committed. A repair the commit lost is not a repair,
        // and a report that both counted it and told the operator to run the check again would contradict itself.
        // The CME arm below is therefore reached with this list untouched, which is the point.
        for (final String repair : mutableOutcome.repairs())
          repairs.add("mutable bucket: " + repair);
      } catch (final ConcurrentModificationException e) {
        if (ownTx != null)
          ownTx.rollbackIfMine();
        if (!options.fix())
          // A reporting run writes nothing, so a conflict here is not a repair that lost a race and there is
          // nothing to tell an operator to run again.
          throw new IOException("Failed to check TimeSeries shard " + shardIndex, e);
        problems.add("mutable bucket: the header repair could not be applied because a compaction rewrote page 0 "
            + "while the check was running; run the check again");
        // The totals were read INSIDE the transaction just rolled back, so they describe the repaired header that
        // never landed. Re-read them from what survived, under the append lock this still holds.
        samples = mutableBucket.getSampleCount() + sealedStore.getTotalSampleCount();
        sealedBlocks = sealedStore.getBlockCount();
      } catch (final IOException e) {
        if (ownTx != null)
          ownTx.rollbackIfMine();
        throw e;
      } catch (final Exception e) {
        if (ownTx != null)
          ownTx.rollbackIfMine();
        throw new IOException("Failed to check TimeSeries shard " + shardIndex, e);
      } finally {
        if (readLockHeld)
          compactionLock.readLock().unlock();
      }
    } finally {
      appendLock.unlock();
    }

    return new IntegrityReport(problems, repairs, samples, sealedBlocks);
  }

  /**
   * Validates the sealed store's blocks and returns one line per problem, prefixed {@code "sealed store: "}, empty
   * when there is none, together with one line per repair applied when {@link TimeSeriesIntegrity.Options#fix()}
   * is set. The totals in the returned {@link IntegrityReport} are always zero: {@link #checkMutableIntegrity}
   * already reads both halves' totals under its own window, for the reason given there, so this half reports
   * findings only.
   * <p>
   * This is the EXPENSIVE half - under {@code DEEP} it decodes every block, and even at the cheaper tier it CRC32s
   * the whole {@code .ts.sealed} file - and the reason it is a separate method from {@link #checkMutableIntegrity}
   * (issue #6406 item 1): it opens no transaction and takes neither {@link #appendLock} nor the compaction lock, so
   * it is safe to run on a pool thread while other shards' mutable halves - or this same shard's, sequentially -
   * run on the caller's. It takes only the sealed store's own {@code directoryLock}, which
   * {@link TimeSeriesSealedStore#checkIntegrity} acquires itself: a sealed block is immutable once written, and
   * every path that mutates the file ({@code appendBlock}, {@code commitTempCompactionFile}, {@code truncateBefore},
   * {@code downsampleBlocks}, {@code truncateToBlockCount}, {@code installSealedFileBytes}) takes that same
   * directory WRITE lock, so a reporting run's read lock already excludes all of them, and a repairing run takes
   * the write lock itself.
   * <p>
   * <b>The consequence of the two halves no longer sharing one window</b>, stated rather than left to be
   * discovered: a compaction may run between {@link #checkMutableIntegrity} and this call, so the sealed store this
   * checks can hold blocks the other's totals did not count. That gap already existed in the original, unsplit
   * method - the two halves never shared a lock even there - but {@link TimeSeriesEngine#checkIntegrity} widened
   * it (code review of #6406): every shard's mutable half now runs before any shard's sealed half, so for every
   * shard but the last, this method can start well after its own {@link #checkMutableIntegrity} returned rather
   * than immediately after, and the compaction has correspondingly longer to land in the gap. It is still the
   * right trade: the totals are a report of what was there and the findings here are a verdict on what is there,
   * and a compaction moving rows between two halves that are BOTH being reported cannot invent or lose a sample -
   * a wider gap changes how OFTEN that trade is exercised, not whether it holds.
   */
  public IntegrityReport checkSealedIntegrity(final TimeSeriesIntegrity.Options options) throws IOException {
    final List<String> problems = new ArrayList<>();
    final List<String> repairs = new ArrayList<>();

    final TimeSeriesIntegrity.Outcome sealedOutcome = sealedStore.checkIntegrity(options);
    for (final String problem : sealedOutcome.problems())
      problems.add("sealed store: " + problem);
    for (final String repair : sealedOutcome.repairs())
      repairs.add("sealed store: " + repair);

    return new IntegrityReport(problems, repairs, 0, 0);
  }

  /**
   * The number of samples this shard holds, sealed and mutable together (issue #9716).
   * <p>
   * Both totals are read in ONE {@code compactionLock} read window, for the reason {@link #forEachRow} takes its two
   * layers in one: a compaction moves rows from the mutable bucket into the sealed store, publishing the sealed blocks
   * and clearing the bucket under the write lock, so a total read outside it can land between the two and count every
   * row being compacted twice. Both reads are header reads, so the window costs nothing a compaction would notice.
   */
  public long countSamples() throws IOException {
    compactionLock.readLock().lock();
    try {
      return sealedStore.getTotalSampleCount() + mutableBucket.getSampleCount();
    } finally {
      compactionLock.readLock().unlock();
    }
  }

  /**
   * What {@code schema:types} reports for one shard, read in one compaction read-lock window (issue #9716).
   * {@code sealedMin}/{@code sealedMax} are meaningful only when {@code sealedBlocks > 0}, and
   * {@code mutableMin}/{@code mutableMax} only when {@code mutableSamples > 0}.
   */
  public record SampleStats(long sealedSamples, long mutableSamples, int sealedBlocks, long sealedMin, long sealedMax,
                            long mutableMin, long mutableMax) {
  }

  /**
   * Both layers' totals and time ranges as of one instant, for the same reason as {@link #countSamples()}: read one
   * after the other with nothing held, a compaction landing in between reports the rows it moves in both layers.
   */
  public SampleStats sampleStats() throws IOException {
    compactionLock.readLock().lock();
    try {
      final int sealedBlocks = sealedStore.getBlockCount();
      final long mutableSamples = mutableBucket.getSampleCount();
      final long[] mutableRange = mutableSamples > 0 ? mutableBucket.getMinMaxTimestamps() : null;
      return new SampleStats(sealedStore.getTotalSampleCount(), mutableSamples, sealedBlocks,
          sealedBlocks > 0 ? sealedStore.getGlobalMinTimestamp() : Long.MAX_VALUE,
          sealedBlocks > 0 ? sealedStore.getGlobalMaxTimestamp() : Long.MIN_VALUE,
          mutableRange != null ? mutableRange[0] : Long.MAX_VALUE,
          mutableRange != null ? mutableRange[1] : Long.MIN_VALUE);
    } finally {
      compactionLock.readLock().unlock();
    }
  }

  public TimeSeriesBucket getMutableBucket() {
    return mutableBucket;
  }

  public TimeSeriesSealedStore getSealedStore() {
    return sealedStore;
  }

  /**
   * Returns the compaction read/write lock.
   * Callers that aggregate both sealed and mutable data must hold the read lock for the
   * entire duration to prevent compaction from completing between the two reads (which
   * would cause the compacted mutable data to be invisible to the caller).
   */
  ReadWriteLock getCompactionLock() {
    return compactionLock;
  }

  public int getShardIndex() {
    return shardIndex;
  }

  @Override
  public void close() throws IOException {
    mutableBucket.close();
    sealedStore.close();
  }

  /**
   * Releases only what this shard owns outright, leaving the mutable bucket open. Used when a LATER shard of the
   * same type fails to construct and the engine has to unwind the shards it already built (issue #6839), and when a
   * schema reload has replaced this shard's engine with one built on the same mutable bucket file (issue #9886).
   * <p>
   * {@link #close()} is wrong there for the reason spelled out in the constructor: the mutable bucket is
   * registered with the schema, which owns closing it, and {@code PaginatedComponentFile.close()} sets
   * {@code open=false} permanently. So unwinding with the full close made one corrupt {@code .ts.sealed} on shard
   * N poison the buckets of shards 0..N-1 too, and no later {@code initEngine()} could recover the type however
   * good the incoming blob was - the whole recovery path #6839 adds would work for {@code SHARDS 1} and silently
   * not for anything above it. The sealed store is this shard's own file handle and nothing else will close it,
   * so it still must be.
   */
  void closeOwnedResources() throws IOException {
    sealedStore.close();
  }

  /**
   * Moves this shard's files under the name of the type {@code newTypeName} (issue #10749): the mutable bucket, which carries the
   * sealed file named after it (see {@link TimeSeriesBucket#rename}). Under the {@link #compactionMutex}, so no rewrite of the sealed
   * file is between its temp file and its swap while the file moves. The name the shard reports in what it ships stays the published
   * one until {@link #setTypeName} is called with the rename published.
   */
  void renameFiles(final String newTypeName) throws IOException {
    LocalTimeSeriesType.checkValidName(newTypeName);
    compactionMutex.lock();
    try {
      mutableBucket.rename(newTypeName + "_shard_" + shardIndex);
    } finally {
      compactionMutex.unlock();
    }
  }

  void setTypeName(final String typeName) {
    this.typeName = typeName;
  }

  /**
   * Drops this shard: deletes the sealed store file and removes the mutable bucket
   * from the file manager. The mutable bucket file is deleted via the schema's file manager.
   */
  public void drop() throws IOException {
    final LocalSchema schema = (LocalSchema) database.getSchema();

    // Drop the mutable bucket via the page/file manager
    final int fileId = mutableBucket.getFileId();
    database.getPageManager().deleteFile(database, fileId);
    database.getFileManager().dropFile(fileId);
    schema.removeFile(fileId);

    // Drop the sealed store file from disk
    sealedStore.drop(database.getFileManager());
  }

  // --- Private helpers ---

  static int[] sortIndices(final long[] timestamps) {
    final int n = timestamps.length;
    final int[] indices = new int[n];
    for (int i = 0; i < n; i++)
      indices[i] = i;
    // Merge sort on primitive int[] to avoid Integer boxing
    mergeSort(indices, new int[n], 0, n, timestamps);
    return indices;
  }

  private static void mergeSort(final int[] arr, final int[] temp, final int from, final int to, final long[] keys) {
    if (to - from <= 1)
      return;
    final int mid = (from + to) >>> 1;
    mergeSort(arr, temp, from, mid, keys);
    mergeSort(arr, temp, mid, to, keys);
    // Merge
    int i = from, j = mid, k = from;
    while (i < mid && j < to) {
      if (keys[arr[i]] <= keys[arr[j]])
        temp[k++] = arr[i++];
      else
        temp[k++] = arr[j++];
    }
    while (i < mid)
      temp[k++] = arr[i++];
    while (j < to)
      temp[k++] = arr[j++];
    System.arraycopy(temp, from, arr, from, to - from);
  }

  static long[] applyOrder(final long[] data, final int[] indices) {
    final long[] result = new long[data.length];
    for (int i = 0; i < indices.length; i++)
      result[i] = data[indices[i]];
    return result;
  }

  static Object[] applyOrderObjects(final Object[] data, final int[] indices) {
    final Object[] result = new Object[data.length];
    for (int i = 0; i < indices.length; i++)
      result[i] = data[indices[i]];
    return result;
  }

  /**
   * If any DICTIONARY column in [chunkStart, chunkEnd) exceeds {@link DictionaryCodec#MAX_DICTIONARY_SIZE},
   * shrinks chunkEnd until all dictionary columns fit. Guarantees at least one row per chunk.
   */
  private int adjustChunkForDictionaryLimit(final int chunkStart, int chunkEnd,
                                            final int colCount, final Object[][] sortedColArrays) {
    for (int c = 0; c < colCount; c++) {
      if (columns.get(c).getCompressionHint() != TimeSeriesCodec.DICTIONARY || sortedColArrays[c] == null)
        continue;
      final HashSet<Object> distinct = new HashSet<>();
      for (int i = chunkStart; i < chunkEnd; i++) {
        distinct.add(sortedColArrays[c][i] != null ? sortedColArrays[c][i] : "");
        if (distinct.size() > DictionaryCodec.MAX_DICTIONARY_SIZE) {
          // Shrink chunk to i (exclusive) — the last row that still fits
          chunkEnd = Math.max(chunkStart + 1, i);
          break;
        }
      }
    }
    return chunkEnd;
  }
}
