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
package com.arcadedb.database.async;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.CallerUser;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.DocumentCallback;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.database.TransactionRetryPolicy;
import com.arcadedb.database.bucketselectionstrategy.PartitionedBucketSelectionStrategy;
import com.arcadedb.engine.Bucket;
import com.arcadedb.engine.ErrorRecordCallback;
import com.arcadedb.engine.WALFile;
import com.arcadedb.engine.timeseries.TimeSeriesEngine;
import com.arcadedb.engine.timeseries.TimeSeriesRowSource;
import com.arcadedb.engine.timeseries.TimeSeriesStorableRows;
import com.arcadedb.exception.ArcadeDBException;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.DatabaseOperationException;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.GraphEngine;
import com.arcadedb.graph.Vertex;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.QueryEngine;
import com.arcadedb.query.RunningQuery;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.utility.RetryBackoff;
import com.arcadedb.utility.StringUtils;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.schema.LocalTimeSeriesType;
import com.arcadedb.schema.VertexType;
import com.conversantmedia.util.concurrent.DisruptorBlockingQueue;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.IntConsumer;
import java.util.function.LongConsumer;
import java.util.logging.Level;

public class DatabaseAsyncExecutorImpl implements DatabaseAsyncExecutor {
  /** The most worker threads an executor runs, and so the ceiling of {@link GlobalConfiguration#ASYNC_WORKER_THREADS}. */
  public static final int MAX_WORKER_THREADS        = 1_024;
  /** The largest total size of the operation queues, the ceiling of {@link GlobalConfiguration#ASYNC_OPERATIONS_QUEUE_SIZE}. */
  public static final int MAX_OPERATIONS_QUEUE_SIZE = 1_048_576;

  /**
   * Test-only fault-injection hook. Invoked with a call number - 1 on this worker's first-ever call,
   * counting up from there across every {@code commitBatch()} call the worker makes for the rest of its
   * lifetime, not reset per call (code review) - right before each attempt of
   * {@code AsyncThread#commitBatch}'s commit of the shared per-worker batch transaction - both the periodic
   * {@code commitEvery} boundary reached from {@code executeTask()} and the dangling-batch flushes
   * {@code DatabaseAsyncCompletion}, {@code DatabaseAsyncTransaction} and {@code DatabaseAsyncIndexCompaction} run
   * through it - and, with a constant call number of 1 (there is no retry loop to count attempts of), right before
   * the one task that commits this same shared transaction out of band: {@code DatabaseAsyncParkWorker}. A test
   * throwing a {@link ConcurrentModificationException} here reproduces issue #7615's conflict deterministically,
   * without needing genuine concurrent contention (or a real index compaction / quiesce race) to produce it. Always
   * {@code null} in production.
   */
  public static volatile IntConsumer TEST_BEFORE_BATCH_COMMIT_HOOK = null;

  /**
   * How long a worker waits on its empty queue, in milliseconds, before it commits the batch it holds open (issue #14681).
   */
  private static final long IDLE_BATCH_FLUSH_MS = 500;

  /**
   * The worker every {@code newEdgeByKeys()} that may create a vertex runs on (issue #14448). Slot 0 is in the pool at every parallel
   * level: a resize keeps it, with its queue and its open batch.
   */
  private static final int KEY_CREATOR_SLOT = 0;

  /**
   * Test-only observation hook (issue #9529). Receives the backoff in milliseconds {@code commitBatch()} is about to
   * sleep before replaying a batch after a {@link ConcurrentModificationException}, so a test can check the wait
   * without timing it. Not called when the backoff is disabled ({@link GlobalConfiguration#TX_RETRY_DELAY} = 0).
   * Always {@code null} in production.
   */
  public static volatile LongConsumer TEST_BATCH_RETRY_DELAY_HOOK = null;

  // Volatile, not final (issue #8292): the instance every worker commits through is the database's CURRENT wrapper,
  // and the executor is created lazily, so it can predate the HA wrap or outlive a wrapper a plugin restart replaced.
  // LocalDatabase.setWrappedDatabaseInstance() rebinds it (see rebindDatabase()). The workers read this field, never a
  // copy of their own, so a rebind reaches a worker created by a concurrent setParallelLevel() too.
  private volatile DatabaseInternal     database;
  private final    ContextConfiguration configuration;
  // Volatile + lifecycleLock-guarded: createThreads/shutdownThreads/kill mutate this field; readers
  // (scheduleTask, getThreadCount, getStats, ...) snapshot it locally before iterating so they cannot
  // observe a half-built or just-nulled array. See lifecycleLock for the publish discipline.
  private volatile AsyncThread[]     executorThreads;
  private final Object               lifecycleLock                 = new Object();
  // #4961: these settings are written by user threads and read by the worker threads, so they must
  // be volatile or a change may never become visible to the workers. parallelLevel only ever changes
  // via createThreads() (setParallelLevel), which visibility naturally piggybacks on; transactionUseWAL
  // and transactionSync are read directly by AsyncThread.executeTask() on every task instead (#6509).
  private volatile int               parallelLevel                 = 1;
  private volatile int               commitEvery;
  private volatile int               backPressurePercentage        = 0;
  private volatile boolean           transactionUseWAL             = true;
  private volatile WALFile.FlushType transactionSync               = WALFile.FlushType.NO;
  private volatile long              checkForStalledQueuesMaxDelay = 5_000;
  // #5062 review r4 (point 1): grace period each worker gets to exit on its own before shutdown
  // escalates to interrupt() and again before giving up with a WARNING. Package-private (and
  // volatile: written by tests, read by the closing thread) so shutdown regression tests can shrink
  // it instead of waiting the production 10s.
  volatile         long              shutdownJoinTimeoutMs         = 10_000;
  private final AtomicLong           transactionCounter            = new AtomicLong();
  private final AtomicLong           commandRoundRobinIndex        = new AtomicLong();
  private final AtomicLong           tsAppendCounter               = new AtomicLong();
  /**
   * Commands and queries of THIS database submitted to the JVM-wide {@link AsyncCommandPool} and not yet finished
   * (issue #6303, item 3). They no longer sit in a worker's queue, so they are no longer counted by walking the
   * workers - and both {@link #waitCompletion(long)} and {@link #isProcessing()} have to keep answering about them,
   * or moving the dispatch off the workers would quietly change what those two mean.
   */
  private final AtomicInteger        commandsInFlight              = new AtomicInteger();
  /** Monitor {@link #awaitCommands} parks on; notified whenever an in-flight command lands. */
  private final Object               commandsLock                  = new Object();
  /**
   * The submission sequence of every command in {@link #commandsInFlight} (issue #11155). {@link #awaitCommands} waits
   * for the commands submitted up to the moment it started, never for {@code commandsInFlight} to reach zero, which a
   * steady producer of async commands never lets it do. Only commands go through it, and only DDL is dispatched as a
   * command, so the set stays tiny.
   */
  private final AtomicLong                  commandSequence           = new AtomicLong();
  private final ConcurrentSkipListSet<Long> commandsInFlightSequences = new ConcurrentSkipListSet<>();

  /**
   * Workers a SHRINKING {@link #setParallelLevel(int)} has retired and left DRAINING (issue #6526, item 1).
   * <p>
   * A retired worker is unpublished from {@link #executorThreads} first - so nothing new is routed to it - and is
   * then asked to stop the way {@code close()} asks, minus the escalation: the {@code shutdown} flag plus a
   * best-effort {@code FORCE_EXIT} at the TAIL of its queue, never an {@code interrupt()}. Everything already
   * queued on it therefore still runs, inside the batch transaction that worker already owns, and that batch is
   * committed by its own run loop on the way out. That is the whole point of the change: before it,
   * {@code setParallelLevel()} went through {@code createThreads()}, which nulls the array for the WHOLE teardown
   * (so an unrelated concurrent producer got "Async executor has been shut down" - the #6505 failure mode) and
   * interrupts any worker whose full queue refuses the marker within a second (so an unrelated caller's queued
   * tasks were notified as completed WITHOUT having run).
   * <p>
   * They stay in this set until their run loop ends, because {@link #waitCompletion(long)}, {@link #isProcessing()}
   * and {@link #getStats()} have to keep answering about the tasks still queued on them - a resize must not make
   * work disappear from the executor's own accounting - and because {@code close()}/{@code kill()} must reach them
   * too: {@code DatabaseAsyncExecutorKillTest} asserts no worker thread of the database survives a {@code kill()}.
   * A set rather than an array: entries are added by the resizing thread and removed by each worker itself.
   */
  private final Set<AsyncThread>     retiringThreads               = ConcurrentHashMap.newKeySet();

  /**
   * How many times a task found the open batch transaction stamped with durability flags other than the ones now
   * requested, and had to close it out of band (issue #6526, item 3).
   * <p>
   * #6511 made a durability-flag change take effect on the very next task instead of tearing down the pool, at the
   * cost of an extra commit at the boundary: two concurrent flag-flippers sharing a worker slot can therefore drive
   * that slot's effective batching toward {@code commitEvery=1}. That is a deliberate trade (it is strictly better
   * than the teardown it replaced) but it was invisible - the incident that motivated #6509 was diagnosed by
   * grepping {@code InterruptedIOException} counts out of seven hours of logs. Exported through
   * {@link DBAsyncStats#forcedBoundaryCommits} and, from there, as {@code arcadedb.engine.async.boundary.commits}.
   */
  private final AtomicLong           forcedBoundaryCommits         = new AtomicLong();

  /**
   * Serializes {@link #setParallelLevel(int)} against itself, and is held for the WHOLE resize - the publish AND
   * the wait for whatever the publish retired (issue #6526 review, point 2).
   * <p>
   * Since issue #6534 it has a second holder with a different bound: {@link #quiesceWorkers()} takes it for its
   * WHOLE quiescence too - the park-task scheduling AND the wait for every worker to confirm parked - not only the
   * scheduling loop. So contention on this lock can now mean either a resize waiting on
   * {@code shutdownJoinTimeoutMs} (10s default) or a quiescence waiting on {@link #quiesceTimeoutMillis()} (60s
   * default); see the javadoc of both methods for why each holds it that long.
   * <p>
   * The drain wait cannot be taken under {@code lifecycleLock}: that lock is what a concurrent {@code close()} or
   * {@code kill()} needs to force the very workers being waited for, so holding it across the wait would make the
   * wait the thing that prevents its own end. But releasing every lock leaves a second resize free to grow the pool
   * back while the first one's workers are still draining, and a grow fills the array positions the shrink just
   * vacated - so slot 2 would name a brand-new worker AND an old one still running slot 2's pre-shrink tasks, which
   * is the concurrent write to one bucket's pages the wait exists to prevent. A separate lock gives the wait its
   * meaning back without putting a resize in {@code close()}'s way.
   * <p>
   * Reentrant, so a resize triggered from inside a resize rides on the outer one rather than deadlocking, and
   * deliberately NOT taken by {@code createThreads()}: the constructor runs before anything can race it, and
   * {@code recreateThreadsForTests()} is a test hook that means "tear it down and rebuild it".
   * <p>
   * FAIR (#6526 review round 6), which is the one place in this class that choice is affordable. The lock is held
   * across a wait that can last {@code shutdownJoinTimeoutMs}, so under barging a caller could queue behind an
   * unbounded number of other resizes; fairness turns that into first-come-first-served. The throughput fairness
   * normally costs is irrelevant here - this is an administrative call taken once per bulk load, not a hot path -
   * and an unbounded wait on a public API is worth more than the uncontended-acquire nanoseconds it gives up.
   */
  private final ReentrantLock        resizeLock                    = new ReentrantLock(true);

  // #5062 review r2 (point 1): producer-side backstop for a worker wedged inside user code. After
  // this many consecutive stall windows (checkForStalledQueuesMaxDelay each, 60s with the defaults)
  // in which the target worker completed NO task while its queue stayed full, offerWaiting throws
  // instead of letting the caller hang forever. Progress-gated so a single legitimately slow task
  // does not trip it (the #4953 false positive). Only the window DURATION is tunable, via the
  // volatile setCheckForStalledQueuesMaxDelay(); this count and the cross-slot one below are fixed.
  private static final int STALLED_NO_PROGRESS_WINDOWS = 12;

  // #5062 review r3 (point 1): same progress gating for the cross-slot-park branch. A worker parked
  // handing a task to another queue with a flat completed count is much more likely to sit in a
  // genuine scheduling cycle than a wedged one (it only reaches offerWaiting after exhausting its
  // help-deferral budget), so the bound is far smaller than the wedged-worker one - but it must
  // exceed 2, the old head-identity bound that a peer merely busy on one slow task could flatten,
  // or the #4953 false positive recurs on producers targeting a budget-exhausted worker. 15s with
  // the default 5s window: genuine capped cycles still fail loudly in bounded time.
  private static final int STALLED_CROSS_SLOT_NO_PROGRESS_WINDOWS = 3;

  /**
   * Serializes {@link #quiesceWorkers()} and is held for the WHOLE quiescence, which is what makes a nested one
   * safe: a second quiescence taken while the workers are already parked would schedule park tasks behind tasks
   * nothing is going to run, and wait for them for ever. Reentrant, so the nested case is recognized by hold count
   * and simply rides on the outer one; a DIFFERENT thread waits its turn instead, which serializes concurrent index
   * builds on one database rather than deadlocking them.
   */
  private final ReentrantLock quiesceLock = new ReentrantLock();

  /**
   * The verbs every {@code DDLStatement} of the SQL grammar begins with, used by {@link #mayContainDDL} to answer
   * "this script has no DDL in it" without parsing. Kept in step with the grammar by
   * {@code AsyncDDLKeywordCoverageTest}.
   */
  private static final String[] DDL_LEADING_KEYWORDS = { "CREATE", "DROP", "ALTER", "REBUILD", "TRUNCATE", "REFRESH",
      "COMPACT" };

  // #15856: the transaction attachment listing the edges of the open batch whose IN side another worker owns
  private static final String PENDING_INCOMING_EDGES = "async.pendingIncomingEdges";
  // #15856: how many groups of incoming edges a worker runs before its queue gets a turn, and how many tasks that turn is
  private static final int MAX_INCOMING_GROUPS_IN_A_ROW = 16;
  private static final int QUEUE_TURN_TASKS             = 256;
  // #15856: the incoming edges waiting on one worker beyond which those that hand them over slow down, by this much per task
  private static final int MAX_INCOMING_EDGES_BACKLOG   = 65_536;
  private static final int BACKLOG_WAIT_MS              = 50;

  // SPECIAL TASKS
  /** Does nothing: wakes up a worker that waits on its empty queue, for it to look at {@link AsyncThread#incomingEdges}. */
  private static final DatabaseAsyncTask WAKE_UP = new DatabaseAsyncTask() {
    @Override
    public void execute(final AsyncThread async, final DatabaseInternal database) {
      // NOTHING TO DO
    }

    @Override
    public boolean requiresActiveTx() {
      return false;
    }

    @Override
    public boolean writesToSharedBatch() {
      return false;
    }

    @Override
    public String toString() {
      return "WAKE_UP";
    }
  };

  public final static DatabaseAsyncTask FORCE_EXIT = new DatabaseAsyncTask() {
    @Override
    public void execute(final AsyncThread async, final DatabaseInternal database) {
      // NO ACTIONS
    }

    @Override
    public String toString() {
      return "FORCE_EXIT";
    }
  };

  // #4961: read by worker threads, written by user threads: must be volatile.
  private volatile OkCallback    onOkCallback;
  private volatile ErrorCallback onErrorCallback;
  private final    AtomicLong    counterScheduledTasks = new AtomicLong();
  private final    CreateIncomingEdgesAsyncTask.LightweightTwins lightweightTwins = new CreateIncomingEdgesAsyncTask.LightweightTwins();
  // #11201: moved by every waitCompletion() call as it begins, and stamped on every task a thread that is not a worker schedules
  // (DatabaseAsyncTask.getRootEpoch()). A task whose root epoch is below a wait's own was submitted before that wait began, and
  // so were the cascades it starts, which inherit it.
  private final    AtomicLong    waitEpoch             = new AtomicLong();
  // #11201: the waitCompletion() calls in progress, each counting the cascades it owes its caller. Replaced, never mutated, under
  // pendingWaitsLock; read lock-free by the workers on every cascade, so the common case (no wait in progress) is one volatile
  // read of an empty array.
  private volatile PendingWait[] pendingWaits          = NO_PENDING_WAITS;
  private final    Object        pendingWaitsLock      = new Object();

  private static final PendingWait[] NO_PENDING_WAITS = new PendingWait[0];

  // #11201: the root epoch of the dispatched command running on the current thread (on AsyncCommandPool, or on its submitter
  // when the pool runs it there), so the tasks it schedules descend from the command rather than starting a root of their own
  private static final ThreadLocal<RunningCommand> RUNNING_COMMAND = new ThreadLocal<>();

  /** One {@link #waitCompletion(long)} in progress: its epoch, and the cascades scheduled since it began that it owes its caller. */
  private static final class PendingWait {
    final long      epoch;
    final LongAdder cascades = new LongAdder();

    PendingWait(final long epoch) {
      this.epoch = epoch;
    }
  }

  private record RunningCommand(DatabaseAsyncExecutorImpl owner, long rootEpoch) {
  }

  public class AsyncThread extends Thread {
    public final    BlockingQueue<DatabaseAsyncTask> queue;
    public volatile boolean                          shutdown      = false;
    public volatile boolean                          forceShutdown = false;
    public          AtomicBoolean                    executingTask = new AtomicBoolean(false);
    public          long                             count         = 0;
    // #4953: monotonic count of tasks this worker has finished (successfully or not). Producers
    // blocked on this worker's full queue use it as a progress probe: only written by the worker,
    // read by any thread, hence volatile. Package-private (instead of private) so the backstop
    // progress-reset regression test can simulate a slow-but-progressing peer deterministically (a
    // real progressing peer frees queue slots, ending the park before enough windows elapse).
    volatile         long                            completedTaskCount    = 0;
    // #4953: true while this worker is parked in scheduleTask waiting to hand a task to a queue.
    // Combined with a flat completedTaskCount it identifies a genuine cross-scheduling stall.
    private volatile boolean                         waitingCrossSlotOffer = false;
    // #5062 review (point 1): tasks polled from the own queue while help-waiting are NOT executed
    // re-entrantly (a nested execution could commit or roll back the suspended task's partial
    // writes, breaking per-task atomicity); they are parked here, in poll order, and run by the run
    // loop once the current task unwinds. Thread-confined: only this worker touches it.
    // Memory bound (#5062 review r3, point 3): at most queueCapacity task references
    // (ASYNC_OPERATIONS_QUEUE_SIZE / parallelLevel, so one extra queue's worth per worker in the
    // worst case), a transient spike under sustained cross-slot pressure that drains as soon as the
    // current task unwinds.
    private final    ArrayDeque<DatabaseAsyncTask>   helpDeferredTasks     = new ArrayDeque<>();
    // Capacity of the own queue, doubling as the helpDeferredTasks budget (see offerHelping).
    private final    int                             queueCapacity;
    // #7615: non-idempotent commands that ran their own execute() against this worker's shared batch
    // transaction since it was last durably committed. Each one already told its own userCallback the
    // write "completed" - a non-durable signal, since the write only becomes durable when the shared
    // batch commits (see the onOk() comment in executeTask() and DatabaseAsyncCommand's class javadoc).
    // Buffered here so that a periodic commit failing with a ConcurrentModificationException can be
    // retried by replaying every one of them under a fresh transaction (commitBatch()) instead of
    // silently discarding the whole batch, and so that an exhausted retry (or any other commit failure
    // that closes the batch) can still tell every one of them onError instead of only the executor-wide
    // callback. Thread-confined: only this worker touches it. Idempotent queries are never buffered -
    // they wrote nothing, so there is nothing for a rollback to lose.
    private final    List<DatabaseAsyncCommand> pendingBatchCommands     = new ArrayList<>();
    // #7615: tasks of some OTHER mutating type (DatabaseAsyncCreateRecord/UpdateRecord/DeleteRecord, the
    // graph edge-creation tasks, ...) that ran against the shared batch and left it active since it was
    // last committed. commitBatch() cannot replay those - only pendingBatchCommands is buffered - so
    // replaying the batch after a rolled-back commit would silently omit their writes while still
    // reporting success. Non-empty gates commitBatch()'s retry off (a CME abandons immediately instead of
    // attempting a replay that would fabricate a clean commit over data it actually dropped), and on
    // abandonment each one's own notifyBatchAbandoned(Throwable) is called - a no-op for a task with no
    // per-task error callback (the edge tasks), otherwise the same "you were told success, this corrects
    // it" notification pendingBatchCommands' own commands get.
    private final    List<DatabaseAsyncTask>    pendingUnreplayableTasks = new ArrayList<>();
    // The user of the tasks the open batch holds, null when none was bound: see closeBatchOfAnotherUser(). Thread-confined
    private          SecurityDatabaseUser       batchUser                = null;
    // #7615: true only while commitBatch() is replaying pendingBatchCommands after a rolled-back
    // commit. DatabaseAsyncCommand checks this to avoid re-invoking its userCallback.onComplete() (already
    // fired on the first, now-discarded attempt) and to let a failure during replay propagate to
    // commitBatch() instead of being handled - and the whole batch silently rolled back - locally.
    private volatile boolean                    replayingBatch           = false;
    // Monotonic call counter feeding TEST_BEFORE_BATCH_COMMIT_HOOK's argument (code review: "1-based"
    // describes the first value the hook ever sees on this worker, not a per-commitBatch() reset - it
    // keeps counting up across every commitBatch() call this worker ever makes in its lifetime, the same
    // way completedTaskCount above does for tasks). Thread-confined, same as pendingBatchCommands - only
    // this worker ever calls commitBatch() on itself.
    private          int                        batchCommitAttempt       = 0;
    /**
     * #7667: the shared batch transaction the CURRENTLY RUNNING task was handed. Non-null only for the duration of
     * one {@code message.execute()} call (set by {@code executeTask} right before it, cleared in its {@code finally}),
     * so no later caller - {@code commitBatch()}'s own commit, above all - can read a stale snapshot and mistake its
     * own transaction for a mid-statement one. Thread-confined, same as {@link #pendingBatchCommands}.
     */
    private          TransactionContext         taskBatchTx              = null;
    /** #7667: {@link #taskBatchTx}'s commit count at the moment it was handed to the running task. */
    private          long                       taskBatchTxCommitCount   = 0;
    // #12635: the shared batch's count of writes another node committed, sampled with taskBatchTxCommitCount
    private          long                       taskBatchTxForwardedWrites = 0;
    /**
     * #11201: the root epoch of the task this worker is working for, inherited by every task it schedules meanwhile (a cascade):
     * the task it is executing, from its {@code execute()} to its {@code completed()}, or the buffered task it is replaying or
     * telling about an abandoned batch. The executor-wide callbacks are no task's and run under the current wait epoch instead
     * (see {@link #onOk()}). 0 outside all of that, which reads as predating every wait. Thread-confined.
     */
    private          long                       currentRootEpoch         = 0;
    /**
     * #15856: edges this worker created, and has committed, whose IN side belongs to another worker: handed over by
     * {@link #handOffIncomingEdges()}. Filled by an after-commit callback of the batch and not handed over right there, because the
     * commit still holds the database read lock and this worker may have to wire them itself. Thread-confined.
     */
    private          List<CreateIncomingEdgesAsyncTask.IncomingEdge> committedIncomingEdges = new ArrayList<>();
    /**
     * #15856: the edges other workers committed whose IN side is this worker's, run before anything in {@link #queue}. Apart from the
     * queue because that is bounded and, under a load, full: the worker that hands them over waited for room there while the other
     * workers had nothing to do, which halved the throughput. At most one entry per committed batch of each worker.
     */
    private final    Queue<CreateIncomingEdgesAsyncTask> incomingEdges = new ConcurrentLinkedQueue<>();
    /** How many edges the groups in {@link #incomingEdges} hold. */
    private final    AtomicInteger              incomingEdgesBacklog     = new AtomicInteger();
    /** The last worker this one handed edges to that was over {@link #MAX_INCOMING_EDGES_BACKLOG}. Thread-confined, as the next two. */
    private          AsyncThread                overloadedDestination    = null;
    private          int                        incomingInARow           = 0;
    private          int                        queueTurn                = 0;

    /** Has the IN side of {@code edge} wired once the open batch, which created the edge, has committed; never if it rolls back. */
    private void wireIncomingSideAfterCommit(final Edge edge, final NewEdgeCallback callback) {
      final TransactionContext tx = database.getTransaction();
      @SuppressWarnings("unchecked")
      List<CreateIncomingEdgesAsyncTask.IncomingEdge> pending =
          (List<CreateIncomingEdgesAsyncTask.IncomingEdge>) tx.getAttachment(PENDING_INCOMING_EDGES);
      if (pending == null) {
        final List<CreateIncomingEdgesAsyncTask.IncomingEdge> created = new ArrayList<>();
        tx.setAttachment(PENDING_INCOMING_EDGES, created);
        tx.addAfterCommitCallback(() -> committedIncomingEdges.addAll(created));
        pending = created;
      }
      pending.add(new CreateIncomingEdgesAsyncTask.IncomingEdge(edge, callback, currentRootEpoch, captureCurrentUser(),
          edge.getIdentity().getPosition() < 0 ? lightweightTwins.add(edge) : null));
    }

    /**
     * Hands the IN side of the edges committed so far to the workers of their destinations, one task per worker and user. Called with no
     * task in the middle of the batch, and before a task is told it completed: a {@link #waitCompletion(long)} released by it has to find
     * these cascades counted.
     */
    void handOffIncomingEdges() {
      while (!committedIncomingEdges.isEmpty()) {
        final List<CreateIncomingEdgesAsyncTask.IncomingEdge> committed = committedIncomingEdges;
        committedIncomingEdges = new ArrayList<>();

        // NULL WHEN THE DATABASE IS CLOSING: NOBODY MAY BE LEFT TO RUN THE TASKS, SO THIS WORKER DOES
        final AsyncThread[] threads = executorThreads;
        @SuppressWarnings("unchecked")
        final List<CreateIncomingEdgesAsyncTask.IncomingEdge>[] bySlot = new List[threads != null ? threads.length : 1];
        for (final CreateIncomingEdgesAsyncTask.IncomingEdge incoming : committed) {
          final int slot = (incoming.edge().getIn().getBucketId() & 0x7fffffff) % bySlot.length;
          // TWO BATCHES ENDED SINCE THE LAST TIME, OF TWO USERS. NOT isSameUser(): THE TASK RUNS WITH THE PERMISSIONS OF THIS VERY ONE
          if (bySlot[slot] != null && bySlot[slot].getFirst().submitter() != incoming.submitter()) {
            handOffOrRunHere(threads, slot, bySlot[slot]);
            bySlot[slot] = null;
          }
          if (bySlot[slot] == null)
            bySlot[slot] = new ArrayList<>();
          bySlot[slot].add(incoming);
        }

        for (int slot = 0; slot < bySlot.length; ++slot)
          if (bySlot[slot] != null)
            handOffOrRunHere(threads, slot, bySlot[slot]);
      }
    }

    private void handOffOrRunHere(final AsyncThread[] threads, final int slot,
        final List<CreateIncomingEdgesAsyncTask.IncomingEdge> edges) {
      final CreateIncomingEdgesAsyncTask task = new CreateIncomingEdgesAsyncTask(edges);
      if (threads == null || threads[slot] == this || !handOff(threads[slot], task))
        runHere(task);
    }

    /** Answers {@code false} when {@code target} is leaving the pool and did not take the task. */
    private boolean handOff(final AsyncThread target, final CreateIncomingEdgesAsyncTask task) {
      // COUNTED BEFORE THE ADD, FOR THE COUNTER NEVER TO GO BELOW ZERO
      final int backlog = target.incomingEdgesBacklog.addAndGet(task.size());
      target.incomingEdges.add(task);
      // CHECKED AFTER THE ADD: THE FLAG IS SET BEFORE THE WORKER TAKES ITS LAST LOOK AT THE LIST, SO EITHER IT FINDS THE TASK OR THIS DOES
      if ((target.shutdown || target.forceShutdown || !target.isAlive()) && target.incomingEdges.remove(task)) {
        target.incomingEdgesBacklog.addAndGet(-task.size());
        return false;
      }
      if (backlog > MAX_INCOMING_EDGES_BACKLOG)
        overloadedDestination = target;
      if (target.queue.isEmpty())
        target.queue.offer(WAKE_UP);
      counterScheduledTasks.incrementAndGet();
      countCascade(task.getRootEpoch());
      return true;
    }

    /**
     * Runs {@code task} on this worker, between two tasks, as its submitter. What its callbacks wrote stays in the open batch, which is
     * one of that user then.
     */
    private void runHere(final CreateIncomingEdgesAsyncTask task) {
      // THE IDLE FLUSH GETS HERE WITH NO TASK RUNNING
      final boolean wasExecuting = executingTask.getAndSet(true);
      try {
        closeBatchOfAnotherUser(task);
        executeAsSubmitter(task);
        if (database.isTransactionActive())
          pendingUnreplayableTasks.add(task);
      } catch (final Throwable e) {
        onError(e);
        if (database.isTransactionActive())
          database.rollback();
      } finally {
        executingTask.set(wasExecuting);
      }
    }

    void runAsDescendantOf(final long rootEpoch, final Runnable action) {
      final long previousRootEpoch = currentRootEpoch;
      currentRootEpoch = rootEpoch;
      try {
        action.run();
      } finally {
        currentRootEpoch = previousRootEpoch;
      }
    }

    // #7615: single choke point for "the shared batch's non-durable bookkeeping is now moot" - every site
    // that commits, rolls back, or otherwise closes the shared batch transaction goes through here instead
    // of clearing pendingBatchCommands/pendingUnreplayableTasks directly, so the two can never drift out
    // of sync with each other.
    private void clearBatchState() {
      pendingBatchCommands.clear();
      pendingUnreplayableTasks.clear();
    }

    /**
     * Commits the shared batch of a worker that has had nothing to run for {@link #IDLE_BATCH_FLUSH_MS} (issue #14681). Nothing
     * else commits it until the batch fills ({@code arcadedb.asyncTxBatchSize} operations), somebody waits for completion or the
     * database closes, so a caller that submitted a few commands and walked away - an HTTP {@code POST /command} with
     * {@code awaitResponse=false} is one command - saw them uncommitted, invisible to every other reader, and lost with a
     * process that did not close cleanly.
     * <p>
     * A worker that keeps receiving work never gets here, so a bulk load keeps committing once per batch, which is what the
     * batch is for: this only commits what would otherwise sit there until the next load, if any.
     * <p>
     * It is the commit {@link DatabaseAsyncCompletion} makes at {@code waitCompletion()}: with the same retry by replay of the
     * buffered commands (issue #7615) and the same signal to {@code onOk()}, and it leaves no transaction open, the next task
     * that needs one begins it. Runs on this worker, between two tasks, so no task can be in the middle of the transaction.
     */
    private void commitIdleBatch() {
      if ((pendingBatchCommands.isEmpty() && pendingUnreplayableTasks.isEmpty()) || !database.isTransactionActive())
        return;

      try {
        final TransactionContext activeTx = database.getTransaction();
        commitBatch(activeTx.isUseWAL(), activeTx.getWALFlush(), false);
      } catch (final Exception e) {
        // commitBatch() has already told every buffered command; this is the executor-wide channel, as at waitCompletion()
        onError(e);
      }
      handOffIncomingEdges();
    }

    boolean isReplayingBatch() {
      return replayingBatch;
    }

    /**
     * Whether the shared batch transaction the running task was handed has since been COMMITTED out from under it
     * (issue #7667).
     * <p>
     * {@code isTransactionActive()} cannot answer this. A statement that commits MID-EXECUTION and immediately
     * begins another - {@code UPDATE/DELETE/MOVE VERTEX ... BATCH n} through {@code BatchStep}, {@code TRUNCATE
     * TYPE}/{@code BUCKET}, {@code REBUILD INDEX}, all enumerated in {@code SQLQueryEngine}'s own javadoc - leaves a
     * transaction active on return, just not THE one everything buffered in {@link #pendingBatchCommands} wrote to.
     * Those writes went out with the mid-statement commit and are durable on disk; replaying them onto the new
     * transaction (which is what {@link #commitBatch} does after a conflict) would apply them a second time, and
     * telling their submitters {@code onError} (which is what {@link #notifyPendingBatchCommandsAndAbandon} does
     * when the batch is abandoned) would deny a write that actually landed. Both are answered by treating this
     * exactly as the out-of-band commit sites ({@code DatabaseAsyncIndexCompaction}, {@code DatabaseAsyncParkWorker},
     * {@code DatabaseAsyncTransaction}) already treat their own commits: drop the buffered state without notifying.
     * <p>
     * Deliberately asked of the ORIGINAL context object rather than of {@code database.getTransaction()}: a nested
     * transaction pushed and committed under the running task is a different context entirely, does not publish the
     * shared batch, and so must not read as a replacement.
     * <p>
     * And deliberately keyed on {@code TransactionContext.getCommitCount()} rather than on a begin counter
     * (code review on PR #7850). A statement that ROLLED the shared batch back and began another would move a
     * begin counter identically, and the two outcomes are opposites here: after a commit the buffered writes are
     * durable and must be dropped in silence, after a rollback they are gone and their submitters must be told.
     * Counting commits means the rollback case simply does not match and keeps the pre-existing reporting path,
     * so this does not rest on the invariant that no statement rolls the top-level transaction back mid-execution.
     *
     * @return true if the snapshotted shared batch transaction has been committed since the running task was handed it
     */
    private boolean sharedBatchCommittedDuringTask() {
      // Local commits only: a write the task forwarded to the leader (issue #12635) left the batch's own writes uncommitted
      return taskBatchTx != null && taskBatchTx.getLocalCommitCount() != taskBatchTxCommitCount;
    }

    /**
     * Whether the running task had a write committed by another node: a statement this replica forwarded to the leader, which
     * answered it (issue #12635). The write is durable there, so the task must not be replayed by {@link #commitBatch}, while the
     * writes the batch buffered before it are still this node's, uncommitted, and keep their bookkeeping.
     */
    private boolean taskWroteThroughAnotherNode() {
      return taskBatchTx != null && taskBatchTx.getWritesCommittedByAnotherNode() != taskBatchTxForwardedWrites;
    }

    private AsyncThread(final DatabaseInternal database, final int id) {
      super("AsyncExecutor-" + database.getName() + "-" + id);
      // #5418: DAEMON. These workers inherit the daemon flag of whatever application thread happened to
      // touch the async API first, so on a leaked Database they kept the embedder's JVM from ever exiting.
      // The graceful drain still happens in close(), which the JVM shutdown hook installed by
      // DatabaseFactory reaches before daemon threads are stopped.
      setDaemon(true);

      // capped here too: a programmatic ContextConfiguration.setValue() does not check the setting's maximum
      int queueSize = Math.min(database.getConfiguration().getValueAsInteger(GlobalConfiguration.ASYNC_OPERATIONS_QUEUE_SIZE),
          MAX_OPERATIONS_QUEUE_SIZE) / parallelLevel;
      if (queueSize < 1)
        queueSize = 1;
      this.queueCapacity = queueSize;

      final String cfgQueueImpl =
          database.getConfiguration().getValueAsString(GlobalConfiguration.ASYNC_OPERATIONS_QUEUE_IMPL);
      if ("fast".equalsIgnoreCase(cfgQueueImpl))
        // #5066: DisruptorBlockingQueue (MPMC, lock-free CAS-claimed sequences) instead of
        // PushPullBlockingQueue: the latter is an explicit single-producer/single-consumer design
        // with no CAS on the tail, while this queue has many producers (any application thread,
        // cross-scheduling workers, completion markers, the closing thread), so concurrent offers
        // could silently lose tasks; it also lacks remove(Object), which scheduleTask's
        // post-shutdown undo relies on. Same library, same jar, capacity rounded up to a power of 2.
        this.queue = new DisruptorBlockingQueue<>(queueSize);
      else if ("standard".equalsIgnoreCase(cfgQueueImpl))
        this.queue = new ArrayBlockingQueue<>(queueSize);
      else {
        // WARNING AND THEN USE THE DEFAULT
        LogManager.instance()
            .log(this, Level.WARNING, "Error on async operation queue implementation setting: %s is not supported",
                cfgQueueImpl);
        this.queue = new ArrayBlockingQueue<>(queueSize);
      }
    }

    public boolean isShutdown() {
      return shutdown;
    }

    /**
     * Whether a task in flight on this worker must abandon what it is doing: {@link #forceShutdown} is set by
     * {@code kill()} and by the close path when a worker is asked to exit at once, and the interrupt is the close
     * path's escalation on a worker that outlived its drain budget.
     * <p>
     * Distinct from {@link #isShutdown()} on purpose (issue #7004). {@link #shutdown} also means "this worker is
     * being replaced": a shrinking {@code setParallelLevel()} retires a worker by setting it and lets the worker
     * drain its queue, so a scan task already queued on it that bailed on that flag stopped after its first record
     * while {@code scanType()} still reported success. A drain is exactly the moment such a task must run to
     * completion.
     */
    public boolean isAborting() {
      return forceShutdown || isInterrupted();
    }

    @Override
    public void run() {
      try {
        runLoop();
      } finally {
        // #6526: a worker retired by a shrinking setParallelLevel() stops being part of this executor's accounting
        // exactly here - once its queue is drained, its batch committed and every dropped task notified. Done in a
        // finally so an unexpected escape (an Error, an interrupt on the close path) cannot strand it in the set,
        // where waitCompletion() would keep offering markers to a thread that is never going to run them.
        retiringThreads.remove(this);
      }
    }

    /**
     * The incoming edges first (#15856), but not for ever: the other workers can add them as fast as this one wires them, and a
     * {@link #waitCompletion(long)} marker waits in {@link #queue}. The queue gets its turn in runs of tasks, not one at a time, because
     * every group of incoming edges closes the open batch.
     */
    private DatabaseAsyncTask nextWithoutWaiting() throws InterruptedException {
      if (queueTurn == 0) {
        final DatabaseAsyncTask incoming = pollIncomingEdges();
        if (incoming != null) {
          if (++incomingInARow >= MAX_INCOMING_GROUPS_IN_A_ROW) {
            incomingInARow = 0;
            queueTurn = QUEUE_TURN_TASKS;
          }
          return incoming;
        }
        incomingInARow = 0;
        waitForBacklogOfDestination();
      } else
        --queueTurn;

      final DatabaseAsyncTask message = helpDeferredTasks.isEmpty() ? queue.poll() : helpDeferredTasks.pollFirst();
      if (message != null)
        return message;

      queueTurn = 0;
      return pollIncomingEdges();
    }

    /**
     * Runs the groups of incoming edges that are here now, before a task that stands for everything scheduled before it: they are not in
     * {@link #queue}, so their order with it is not kept otherwise. Those that come meanwhile are not waited for, or it might never end.
     */
    private void runIncomingEdgesHandedOver() {
      for (int left = incomingEdges.size(); left > 0 && !forceShutdown; --left) {
        final DatabaseAsyncTask incoming = pollIncomingEdges();
        if (incoming == null)
          break;
        try {
          executeTask(incoming);
        } catch (final Throwable e) {
          // THE CALLER HOLDS A TASK SOMEBODY WAITS FOR
          LogManager.instance().log(this, Level.SEVERE, "Error on executing asynchronous operation (asyncThread=%s)", e, getName());
        }
      }
    }

    /** The same from inside a task, and with what the callbacks wrote committed too. */
    void wireIncomingEdgesHandedOver() {
      for (int left = incomingEdges.size(); left > 0 && !forceShutdown; --left) {
        final CreateIncomingEdgesAsyncTask incoming = pollIncomingEdges();
        if (incoming == null)
          break;
        runHere(incoming);
      }
      flushBatchBeforeTask();
    }

    private CreateIncomingEdgesAsyncTask pollIncomingEdges() {
      final CreateIncomingEdgesAsyncTask incoming = incomingEdges.poll();
      if (incoming != null)
        incomingEdgesBacklog.addAndGet(-incoming.size());
      return incoming;
    }

    /**
     * Slows this worker down while one it handed edges to is far behind, or the backlog, which no queue bounds, would grow with the load.
     * Never for long, and with its own incoming edges served first: the other worker can be waiting for this one.
     */
    private void waitForBacklogOfDestination() throws InterruptedException {
      final AsyncThread target = overloadedDestination;
      if (target == null)
        return;
      for (int i = 0; i < BACKLOG_WAIT_MS && target.incomingEdgesBacklog.get() > MAX_INCOMING_EDGES_BACKLOG && target.isAlive()
          && incomingEdges.isEmpty() && !shutdown && !forceShutdown; ++i)
        Thread.sleep(1);
      if (target.incomingEdgesBacklog.get() <= MAX_INCOMING_EDGES_BACKLOG || !target.isAlive())
        overloadedDestination = null;
    }

    private void runLoop() {
      DatabaseContext.INSTANCE.init(database);

      DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).perThreadBucketSelection = true;
      // Seeds the transaction this thread is about to begin; executeTask() re-applies both on every task
      // afterwards (#6509), so a later change is picked up without needing this thread respawned. Snapshotted
      // into locals first, same as executeTask(), so a concurrent setTransactionUseWAL()/setTransactionSync()
      // flip landing between the two reads can't seed one field from the old policy and the other from the
      // new one - benign here either way (the first task's own boundary check reconciles it), but consistent
      // with the same reasoning applied there.
      final boolean           initialUseWAL = transactionUseWAL;
      final WALFile.FlushType initialSync   = transactionSync;
      database.getTransaction().setUseWAL(initialUseWAL);
      database.getTransaction().setWALFlush(initialSync);
      database.getTransaction().begin(Database.TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED); // FORCE THE LOWEST LEVEL
      // OF ISOLATION

      while (!forceShutdown) {
        try {
          // TASKS PARKED BY THE HELP-WHILE-WAITING PATH RUN FIRST, IN POLL ORDER, NOW THAT THE TASK
          // THAT WAS SUSPENDED WHILE THEY WERE POLLED HAS FULLY UNWOUND (SEE offerHelping)
          DatabaseAsyncTask message = nextWithoutWaiting();
          if (message == null)
            message = queue.poll(IDLE_BATCH_FLUSH_MS, TimeUnit.MILLISECONDS);
          if (message != null) {
            if (message == FORCE_EXIT)
              break;
            if (message instanceof DatabaseAsyncCompletion || message instanceof DatabaseAsyncParkWorker)
              runIncomingEdgesHandedOver();
            executeTask(message);
          } else if (shutdown)
            break;
          else {
            commitIdleBatch();
            ((LocalDatabase) database.getEmbedded()).schedulePostponedCompactions();
          }

        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
          break;
        } catch (final Throwable e) {
          LogManager.instance().log(this, Level.SEVERE, "Error on executing asynchronous operation (asyncThread=%s)",
              e, getName());
        }
      }

      try {
        if (database.isOpen() && database.isTransactionActive())
          database.commit();
        onOk();
        clearBatchState();
      } catch (final Exception e) {
        // #7615: the worker is exiting - no point retrying - but every command buffered since the last
        // commit is discarded by this failed shutdown commit too, so tell each one individually instead
        // of only the executor-wide onError() below.
        notifyPendingBatchCommandsAndAbandon(e);
        onError(e);
      }
      handOffIncomingEdges();
      commitCallbacksAtExit();

      // #4954: whatever ended the loop (FORCE_EXIT, shutdown flag, interrupt), tasks may still sit in
      // the queue and will never execute. Notify completed() on each so threads blocked in scanType()
      // or waitCompletion() are released instead of hanging forever (the previous code queue.clear()-ed
      // on interrupt, silently discarding them).
      drainQueueNotifyingWaiters();
    }

    /**
     * Runs a task on behalf of the submission it descends from (#11201): all it schedules until it has been told it completed
     * inherits its root epoch, {@code completed()} included.
     */
    private void executeTask(final DatabaseAsyncTask message) {
      final long previousRootEpoch = currentRootEpoch;
      currentRootEpoch = message.getRootEpoch();
      try {
        runTask(message);
      } finally {
        currentRootEpoch = previousRootEpoch;
      }
    }

    /**
     * Executes a single task applying the shared transaction-batching contract (begin on demand,
     * commit every {@code commitEvery} tasks, rollback + onError on failure, always notify
     * {@code completed()}). Called from the run loop only: the help-while-waiting path of #4953
     * defers polled tasks back to the run loop instead of nesting executions, so that no
     * transaction boundary can fall inside a suspended task's execution (#5062 review, point 1).
     */
    private void runTask(final DatabaseAsyncTask message) {
      final boolean nested = executingTask.getAndSet(true);
      try {
        LogManager.instance()
            .log(this, Level.FINE, "Received async message %s (threadId=%d)", message,
                Thread.currentThread().threadId());

        // One snapshot, reused everywhere below: transactionUseWAL/transactionSync are independent
        // volatiles that any other thread can flip concurrently (another GraphBatch open/close, a direct
        // caller), so reading them more than once per task would let a flip land in between reads and
        // desynchronize the boundary check from the stamp (#6509 review).
        final boolean           currentUseWAL = transactionUseWAL;
        final WALFile.FlushType currentSync   = transactionSync;

        // A nested execution must never touch the transaction boundary of the outer, suspended task it
        // runs inside (#5062 review, point 1) - the helping path defers polled tasks back to the run loop
        // instead of nesting, so `nested` is always false today; every `!nested` guard in this method is
        // defense-in-depth should a re-entrant call path ever be reintroduced.
        //
        // Deliberately does not touch `count`: a flag-triggered boundary commit here closes a transaction
        // out of band from the commitEvery cadence, so the NEXT periodic boundary below can land anywhere
        // from immediately (if `count % commitEvery` was already due) to up to `commitEvery` tasks later -
        // it is measuring "how many tasks since the last periodic check", not "how many since the
        // transaction last committed". Harmless: it can only make the next real commit arrive sooner or
        // later than the nominal cadence, never mix data across a durability-policy boundary (that is what
        // this whole method exists to prevent) or lose a task.
        // The batch of another user goes first, under its own flags: nothing is left open for the durability check then
        final boolean forceFreshTransactionAfterBoundaryFailure = !nested && (closeBatchOfAnotherUser(message)
            || closeTransactionBoundaryIfDurabilityPolicyChanged(currentUseWAL, currentSync));

        if (message.requiresActiveTx() && (forceFreshTransactionAfterBoundaryFailure || !database.isTransactionActive()))
          // LocalDatabase.begin() checks isActive() on the CURRENT TransactionContext itself - when
          // forceFreshTransactionAfterBoundaryFailure is set that reads true, so this deliberately takes
          // the "already active" branch and pushes a NEW nested context for `message` rather than reusing
          // the poisoned one left behind by closeTransactionBoundaryIfDurabilityPolicyChanged(), exactly as
          // it would for any other caller that begins a transaction while one is already open.
          database.begin();

        // Applied per task, not once at thread start (see run()): setTransactionUseWAL()/
        // setTransactionSync() are plain volatile writes now, so the latest requested durability policy is
        // picked up here - on a transaction that, by the call above, either just began fresh or was
        // already running under this same snapshotted policy - instead of requiring the whole pool to be
        // torn down and respawned for the change to become visible. Skipped when `forceFreshTransactionAfterBoundaryFailure`
        // is set but `message` does not require an active tx (begin() above was skipped too): the stamp
        // then lands on the still-active, poisoned transaction rather than a fresh one, which is accepted
        // since a task that never writes through it does not need it clean - it only means the NEXT task's
        // boundary check sees this poisoned transaction's flags already matching and leaves it for a later
        // commitEvery boundary or begin() call to deal with, exactly as untouched as it already was.
        if (!nested) {
          database.getTransaction().setUseWAL(currentUseWAL);
          database.getTransaction().setWALFlush(currentSync);
        }

        // #7667: snapshot the shared batch transaction and its commit count BEFORE handing it to the task, so the
        // classification below (and, while execute() is still on the stack, notifyPendingBatchCommandsAndAbandon)
        // can tell "the transaction everything buffered wrote to is still the one in front of me" from "a
        // statement committed it mid-execution". Taken after the begin() above, so it is the transaction `message`
        // actually runs in; null when none is active, in which case nothing is buffered against one either (every
        // commit site clears the buffers).
        if (!nested) {
          taskBatchTx = database.isTransactionActive() ? database.getTransaction() : null;
          taskBatchTxCommitCount = taskBatchTx != null ? taskBatchTx.getLocalCommitCount() : 0;
          taskBatchTxForwardedWrites = taskBatchTx != null ? taskBatchTx.getWritesCommittedByAnotherNode() : 0;
        }

        executeAsSubmitter(message);

        if (!nested) {
          // #7615: only a message that is still sitting on the (still active) shared batch transaction
          // when it returns actually succeeded - DatabaseAsyncCommand rolls the whole batch back itself
          // before returning normally from a genuine local failure (see its own class javadoc), so
          // isTransactionActive() here doubles as the "did this really go in" signal without needing
          // execute() to report it separately.
          if (!database.isTransactionActive())
            // That local rollback (unchanged, pre-existing behaviour: see AsyncBatchCommitRetryTest.SuccessCallbackDurabilityTest)
            // discarded every write buffered before it too - drop the stale references so a LATER boundary
            // commit that fails cannot replay writes this rollback already undid. #7667: and the same call covers
            // the case where nothing is open because the task COMMITTED the batch part-way through and then failed
            // before re-opening one - those writes are durable rather than undone, but either way there is nothing
            // left here to replay onto a later transaction.
            clearBatchState();
          else if (sharedBatchCommittedDuringTask()) {
            // #7667: the task committed the shared batch part-way through and left a DIFFERENT transaction open
            // (UPDATE/DELETE/MOVE VERTEX ... BATCH n, TRUNCATE TYPE, REBUILD INDEX). Everything buffered before it
            // is durable on disk already, so it must neither be replayed by a later commitBatch() - ten records
            // where five were submitted - nor be told onError by a later abandon, which would deny a write that
            // landed. This message itself straddles the mid-statement commit (part durable, part in the new
            // transaction), so it cannot be replayed either: routed to pendingUnreplayableTasks, which turns
            // retry-by-replay off for this batch instead of fabricating a duplicate, and still reports through
            // notifyBatchAbandoned if that batch is ultimately given up on.
            clearBatchState();
            // Unconditional, and deliberately so (code review on PR #7850). A statement whose writes ALL went out
            // in mid-statement commits - `DELETE ... BATCH n` where n divides the row count exactly, so the
            // transaction it leaves open is empty - is fully durable, yet it is still buffered here and so still
            // receives onError if a LATER task's boundary commit abandons the batch. That is the conservative half
            // of the same trade notifyPendingBatchCommandsAndAbandon already documents: `cause` is attributed to the
            // batch, not diagnosed per command. Telling a durable statement the batch failed costs a submitter a
            // spurious retry; the alternative - deciding from here how much of the statement landed before the last
            // commit - is not knowable without the statement reporting it, and guessing wrong in the other
            // direction silently loses a write. Read onError as "this batch could not be made durable", per
            // AsyncResultsetCallback's javadoc, not as a verdict on this command's own writes.
            if (message instanceof final DatabaseAsyncCommand command ? !command.idempotent : message.writesToSharedBatch())
              pendingUnreplayableTasks.add(message);
          } else if (taskWroteThroughAnotherNode())
            // #12635: durable on the leader, so never replayed; the writes buffered ahead of it stay tracked as they were
            pendingUnreplayableTasks.add(message);
          else if (message instanceof final DatabaseAsyncCommand command) {
            if (!command.idempotent && !command.isSkipped())
              pendingBatchCommands.add(command);
            // idempotent (a query), or terminated while queued: wrote nothing, batch replayability unaffected either way.
          } else if (message.writesToSharedBatch())
            // Some other mutating task type ran against the shared batch and left it active, i.e. it
            // succeeded - DatabaseAsyncCreateRecord/UpdateRecord/DeleteRecord, the graph edge-creation
            // tasks, ... commitBatch() only knows how to replay pendingBatchCommands, so it must not
            // attempt to on a batch holding a write it cannot reconstruct (see pendingUnreplayableTasks).
            // writesToSharedBatch() (issue #7615 review), not requiresActiveTx(): a pure-read task (a
            // bucket scan, a browse iterator) or one writing to storage entirely separate from this
            // transaction (a time-series shard append) still needs begin() called before it runs but has
            // nothing here a rolled-back commit could actually lose - counting it anyway would needlessly
            // disable the retry-by-replay for every command buffered ahead of it on the same worker.
            pendingUnreplayableTasks.add(message);

          // #7667: the snapshot has been consumed - dropped BEFORE commitBatch() below, whose own commit bumps the
          // very counter it compares against.
          taskBatchTx = null;

          count++;

          // The batches of all the workers are open at once, so each one ends early on its share of what one load may hold
          if (database.isTransactionActive() && (count % commitEvery == 0 || database.getTransaction()
              .isBatchLarge(TransactionContext.LOAD_BUDGET_PARTS / 2 * parallelLevel)))
            // #6470/#7615: the executor-wide onOk() callback is the durability signal for this batch - unlike a
            // record op's own success callback (which reports the write applied to the still-open batch, not yet
            // that it is durable), this fires only once the commit has actually happened. Before #6470 it fired
            // only at shutdown and from the waitCompletion() marker, so a long-running worker that kept hitting
            // this periodic boundary never told an onOk() listener anything until it stopped. commitBatch() keeps
            // that contract and additionally retries a ConcurrentModificationException here instead of silently
            // discarding the batch (see its own javadoc).
            commitBatch(currentUseWAL, currentSync, true);
        }
      } catch (final Throwable e) {
        onError(e);
        // SAME GUARD AS ABOVE: A NESTED ROLLBACK WOULD DESTROY THE SUSPENDED TASK'S WRITES
        if (!nested) {
          // #7615 (code review): `message` itself threw uncaught here - e.g. CreateEdgeAsyncTask and its
          // siblings have no try/catch of their own at all - so this rollback destroys not just its own
          // (never-buffered) write but every DatabaseAsyncCommand/unreplayable task already buffered
          // earlier in this same batch, each of which already fired its own onComplete. Told individually
          // here instead of only through the executor-wide onError() above.
          notifyPendingBatchCommandsAndAbandon(e);
          if (database.isTransactionActive())
            database.rollback();
        }
      } finally {
        // #7667: never leave a snapshot behind for the NEXT task - or for closeTransactionBoundaryIfDurabilityPolicyChanged(),
        // which runs before the next one takes its own.
        taskBatchTx = null;
        if (!nested)
          handOffIncomingEdges();
        // #11212: the task stops counting as running BEFORE anybody is told it finished. completed() is what releases a
        // waiter - the waitCompletion() marker's latch, a scanType() or browse latch - and a waiter released first could
        // ask isProcessing() and find this worker still flagged, with nothing left to run.
        completedTaskCount++;
        executingTask.set(nested);
        message.completed();
      }
    }

    /**
     * Runs the task as the user who scheduled it, so the permission checks of what it does, and of what its callbacks do, are the
     * ones of the same work done on the thread of that user. The worker is shared: the user is taken off it when the task ends.
     */
    private void executeAsSubmitter(final DatabaseAsyncTask message) {
      final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
      if (context == null) {
        message.execute(this, database);
        return;
      }

      final SecurityDatabaseUser previousUser = context.getCurrentUser();
      context.setCurrentUser(submitterOf(message));
      try {
        message.execute(this, database);
      } finally {
        context.setCurrentUser(previousUser);
      }
    }

    /**
     * Commits the worker's shared batch transaction, retrying a failure {@link TransactionRetryPolicy} calls
     * retryable (a {@link NeedRetryException} - an MVCC conflict, a commit lock timeout - or a duplicated key, issue
     * #10759) by rolling back, beginning a fresh transaction and replaying every task buffered in
     * {@link #pendingBatchCommands} - the same retry contract {@code db.async().transaction()} gets from
     * {@link DatabaseAsyncTransaction}, bounded by {@link GlobalConfiguration#TX_RETRIES} (issue #7615).
     * <p>
     * Every buffered command already called its own {@code userCallback.onComplete()} when it first ran -
     * a non-durable signal, since the write only becomes durable once THIS commit succeeds (see the
     * {@code onOk()} comment at the call site in {@link #executeTask}). Replaying keeps that promise
     * instead of discarding it: {@link #replayingBatch} tells {@link DatabaseAsyncCommand#execute} to skip
     * firing {@code onComplete} again and to let a failure propagate here rather than rolling the batch
     * back unilaterally, so one retry pass either reproduces every buffered write or none of them.
     * <p>
     * If every attempt fails, every buffered command's {@code onError} is called with the failure - in
     * addition to the {@code onComplete} it already received, which is the point: the caller ({@link #executeTask}
     * at the periodic boundary, or {@link DatabaseAsyncCompletion#execute} flushing a dangling tail batch at
     * {@code waitCompletion()}/shutdown time) still sees the exception propagate and reports it to the
     * executor-wide {@code onError} exactly as before, so nothing about that contract changes - only the
     * commands that used to vanish silently now hear about it too.
     * <p>
     * <b>Cost, on conflict (code review):</b> a replay is not a cheap re-commit - it re-executes every
     * buffered command, so worst-case retry cost scales as {@code commitEvery * TX_RETRIES}. That is
     * inherent to "retry instead of losing the batch" (the alternative is the data loss issue #7615 is
     * about), but this worker's {@code completedTaskCount} - the progress probe the cross-slot stall
     * detector reads - does not advance until this whole call returns, so a large {@code commitEvery} under
     * sustained contention could in principle make a legitimately-progressing-but-slow worker look stalled
     * to a producer parked on its full queue. Not a concern at {@link GlobalConfiguration#TX_RETRIES}'s
     * default of 3; worth remembering before raising it far past that for a specific workload.
     * <p>
     * <b>Cost, on every batch, not just on conflict (code review):</b> {@link #pendingBatchCommands}
     * itself is a new retention cost, independent of whether a conflict ever happens - each buffered
     * {@code DatabaseAsyncCommand} (its command text, parameters, and callback) now stays reachable for the
     * whole {@code commitEvery} window instead of becoming garbage right after its own {@code execute()}
     * returns, one {@code ArrayList} per worker. Bounded by {@code commitEvery} and cleared every commit
     * cycle, so this is a fixed multiple of one batch's worth of parameter payloads, not unbounded - but
     * with the default {@code commitEvery} ({@link GlobalConfiguration#ASYNC_TX_BATCH_SIZE} = 10240) and
     * {@link GlobalConfiguration#ASYNC_WORKER_THREADS} scaling with core count, that multiple is large
     * enough, for a workload with sizeable per-command parameters, to be worth weighing against the
     * correctness this buffering buys (issue #7615: without it, a conflict silently drops the batch).
     *
     * @param beginFreshTransaction whether to leave a fresh, identically-stamped transaction open on
     *                              success, for a caller (the periodic {@code commitEvery} boundary) that
     *                              keeps writing into this worker's batch afterward. {@code false} for a
     *                              caller ({@code DatabaseAsyncCompletion}) that has no more work of its own
     *                              queued right behind it.
     */
    void commitBatch(final boolean currentUseWAL, final WALFile.FlushType currentSync,
        final boolean beginFreshTransaction) {
      final ContextConfiguration configuration = database.getConfiguration();
      // The retries after the first run, so a negative value is no retry: the commit is always attempted once. Bounded by the raw
      // value, the loop ran zero times for a negative one and abandoned every batch without trying to commit it (#15574)
      final int maxRetries = Math.max(0, configuration.getValueAsInteger(GlobalConfiguration.TX_RETRIES));
      final TransactionRetryPolicy retryPolicy = TransactionRetryPolicy.onThisNode();
      Throwable lastFailure = null;

      for (int attempt = 0; attempt <= maxRetries; ++attempt) {
        // The transaction a replay runs in and its commit count, sampled right after its begin() (see the catch below)
        TransactionContext replayTx = null;
        long replayTxCommitCount = 0;
        try {
          if (attempt > 0) {
            // #9529: the same jittered exponential backoff LocalDatabase.transaction() applies between attempts. A
            // replay re-executes the whole batch, so running it back to back raced the workers that had just caused
            // the conflict on the same tail page and could burn every retry in a row.
            delayBeforeReplay(attempt - 1, configuration);
            // #11201: a replayed command's cascades descend from that command, not from the task whose boundary this is
            final long previousRootEpoch = currentRootEpoch;
            replayingBatch = true;
            try {
              database.begin();
              replayTx = database.getTransactionIfExists();
              replayTxCommitCount = replayTx != null ? replayTx.getCommitCount() : 0;
              database.getTransaction().setUseWAL(currentUseWAL);
              database.getTransaction().setWALFlush(currentSync);
              for (final DatabaseAsyncCommand command : pendingBatchCommands) {
                currentRootEpoch = command.getRootEpoch();
                command.execute(this, database);
              }
            } finally {
              replayingBatch = false;
              currentRootEpoch = previousRootEpoch;
            }
          }

          final IntConsumer hook = TEST_BEFORE_BATCH_COMMIT_HOOK;
          if (hook != null)
            hook.accept(++batchCommitAttempt);

          database.commit();
          // Dropped BEFORE the callback: it is user code guarded against an Exception only, and an Error out of it reached the
          // abandon below, which told the tasks of a durable batch it was lost (#14450)
          clearBatchState();
          onOk();

          if (beginFreshTransaction) {
            database.begin();
            // TransactionContext.begin()/reset() never reset useWAL/walFlush, so the stamp above would
            // "happen to" survive this cycle via object reuse even without this - re-applied explicitly
            // anyway so the guarantee does not depend on that staying true in a different class (#6509
            // review round 9).
            database.getTransaction().setUseWAL(currentUseWAL);
            database.getTransaction().setWALFlush(currentSync);
          }
          return;

        } catch (final Throwable e) {
          lastFailure = e;
          if (database.isTransactionActive())
            database.rollback();
          // The guard DatabaseAsyncTransaction's retry loop takes (#7916): a replayed command buffered as replayable can
          // still cross a BATCH n boundary this time (more rows match than when it first ran), which published part of the
          // replay. The rollback took back only the rest, so one more replay would apply the durable part a second time.
          // Checked first, whatever the failure: a retryable conflict is turned into one nobody retries as is, anything else
          // is kept as it is (notReplayable() returns it unchanged)
          if (TransactionContext.isPartiallyCommitted(replayTx, replayTxCommitCount)) {
            if (e instanceof final ArcadeDBException conflict)
              lastFailure = TransactionContext.notReplayable(conflict, "Replay of the async batch", replayTx, replayTxCommitCount);
            // That commit moved the count the running task's snapshot compares against (#7667), which would read it as the
            // task committing the batch and drop the notification below. Part of the batch is not durable: its tasks are told
            taskBatchTx = null;
            break;
          }
          // RETRIED IF ATTEMPTS REMAIN WHEN IT IS IN THE FAMILY EVERY RETRY LOOP RETRIES - AN MVCC CONFLICT, BUT ALSO A
          // LockTimeoutException FROM THE COMMIT'S OWN FILE LOCKS, WHICH N WORKERS COMMITTING INTO THE SAME BUCKETS
          // PRODUCE BY CONSTRUCTION (#10759) - AND ITS RULES ALLOW ONE MORE ATTEMPT. ANYTHING ELSE IS NOT TRANSIENT, AN Error
          // INCLUDED: isRetryable() NEVER ANSWERS TRUE FOR ONE
          if (!TransactionRetryPolicy.isRetryable(e) || !pendingUnreplayableTasks.isEmpty())
            // A replay can only reconstruct pendingBatchCommands - committing one over a batch that also
            // held a write it cannot reconstruct would silently omit that write while still reporting
            // success. No safe retry available: stop here and fall through to the abandon path below,
            // exactly as an un-retried commit failure always has for this batch shape. Checked before
            // mayRetry(), which records the duplicated key it retries
            break;
          if (!retryPolicy.mayRetry(e))
            break;
        }
      }

      notifyPendingBatchCommandsAndAbandon(lastFailure);

      if (lastFailure instanceof final RuntimeException re)
        throw re;
      if (lastFailure instanceof final Error err)
        throw err;
      throw new RuntimeException(lastFailure);
    }

    private void delayBeforeReplay(final int retry, final ContextConfiguration configuration) {
      final long delay = RetryBackoff.delayMs(retry, configuration.getValueAsInteger(GlobalConfiguration.TX_RETRY_DELAY_BASE),
          configuration.getValueAsInteger(GlobalConfiguration.TX_RETRY_DELAY));
      if (delay <= 0)
        return;

      final LongConsumer hook = TEST_BATCH_RETRY_DELAY_HOOK;
      if (hook != null)
        hook.accept(delay);

      try {
        Thread.sleep(delay);
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }

    /**
     * Calls {@code onError} on every command still buffered in {@link #pendingBatchCommands}, and
     * {@link DatabaseAsyncTask#notifyBatchAbandoned} on every task in {@link #pendingUnreplayableTasks} -
     * the batch is being abandoned, so none of them will be replayed - then clears both. Called wherever
     * the worker's shared batch transaction is given up on instead of committed (issue #7615): a
     * {@link #commitBatch} whose retries are exhausted, and the other commit sites that close this same
     * shared transaction ({@link #closeTransactionBoundaryIfDurabilityPolicyChanged}, the shutdown commit
     * in {@link #runLoop}, and the commit of {@link DatabaseAsyncParkWorker}).
     * <p>
     * {@code cause} is attributed to the batch as a whole, not diagnosed per command: when {@code commitBatch}'s
     * replay fails partway through a multi-command pass, every command buffered in this same batch is told
     * about that ONE failure alike, including any that had already replayed successfully earlier in the same
     * pass - a partial replay cannot be safely committed, so there is no finer-grained outcome to report. A
     * submitter should read this {@code onError} as "this batch could not be made durable," not as a
     * diagnosis of its own command.
     */
    void notifyPendingBatchCommandsAndAbandon(final Throwable cause) {
      if (pendingBatchCommands.isEmpty() && pendingUnreplayableTasks.isEmpty())
        return;

      if (sharedBatchCommittedDuringTask()) {
        // #7667, the mirror of the duplicate-replay case: the running task committed the shared batch part-way
        // through and only then failed, so everything buffered ahead of it went out with that commit and is
        // durable. `cause` belongs to whatever happened AFTER it, in the replacement transaction - reporting it
        // to these commands would tell their submitters a write that landed did not. Dropped silently instead,
        // exactly as the three out-of-band commit sites drop what they just made durable.
        clearBatchState();
        return;
      }

      final List<DatabaseAsyncCommand> abandonedCommands = new ArrayList<>(pendingBatchCommands);
      final List<DatabaseAsyncTask>    abandonedTasks    = new ArrayList<>(pendingUnreplayableTasks);
      clearBatchState();
      // #11201: what a submitter's callback schedules here (a resubmission, typically) descends from the task it is told about
      final long previousRootEpoch = currentRootEpoch;
      try {
        for (final DatabaseAsyncCommand command : abandonedCommands) {
          currentRootEpoch = command.getRootEpoch();
          CallerUser.runAs(database, command.requestUser, () -> command.notifyError(cause));
        }
        for (final DatabaseAsyncTask task : abandonedTasks) {
          currentRootEpoch = task.getRootEpoch();
          try {
            CallerUser.runAs(database, submitterOf(task), () -> task.notifyBatchAbandoned(cause));
          } catch (final Throwable notifyError) {
            // #7615 (code review): every current override of notifyBatchAbandoned() already swallows its
            // own callback's failure, same as DatabaseAsyncCommand#notifyError - wrapped here too, at this
            // single choke point, so that guarantee does not depend on every future override remembering it.
            // Left uncaught, this would both abort the loop (skipping notification for the rest of the
            // batch) and replace the real conflict propagating out of commitBatch() with this one instead.
            LogManager.instance().log(this, Level.WARNING, "Error on invoking notifyBatchAbandoned() of %s", notifyError, task);
          }
        }
      } finally {
        currentRootEpoch = previousRootEpoch;
      }
    }

    /**
     * Drops every command buffered in {@link #pendingBatchCommands}, and every task in
     * {@link #pendingUnreplayableTasks} (code review: both, via {@link #clearBatchState}, not just the
     * former), without notifying anybody - for a caller that just durably committed them through a path
     * other than {@link #commitBatch} (issue #7615: {@link DatabaseAsyncParkWorker}'s own flush of a dangling
     * prior batch). Replaying them on a LATER, unrelated retry would silently
     * duplicate writes that are already durable.
     */
    void clearPendingBatchCommands() {
      clearBatchState();
    }

    /**
     * Commits the batch this worker holds open, for a task that runs outside it ({@link DatabaseAsyncTransaction},
     * {@link DatabaseAsyncIndexCompaction}) and needs it closed first: the same commit as the periodic boundary, so through
     * {@link #commitBatch}. A failure belongs to the tasks of the batch, which {@code commitBatch} tells before it throws, never
     * to the caller, which still has its own work to do (issue #14450): it is reported to the executor-wide callback and the
     * caller carries on with no transaction open. An {@link Error} propagates, for the caller to end its task.
     */
    void flushBatchBeforeTask() {
      if (!database.isTransactionActive())
        return;

      final TransactionContext batch = database.getTransaction();
      try {
        commitBatch(batch.isUseWAL(), batch.getWALFlush(), false);
      } catch (final Exception e) {
        // commitBatch() rolls back and tells the batch before it throws, unless the rollback itself threw: then it is done here
        notifyPendingBatchCommandsAndAbandon(e);
        onError(e);
        try {
          if (database.isTransactionActive())
            database.rollback();
        } catch (final Exception rollbackError) {
          LogManager.instance().log(this, Level.WARNING, "Error rolling back the batch after its commit failed (asyncThread=%s)",
              rollbackError, getName());
        }
      }
    }

    /**
     * Ends the open batch before a task of another user joins it, so that a batch only ever holds the work of one user. Whatever ends
     * a batch ends it for every task in it (a command that fails or runs a ROLLBACK, a conflict at the commit), and a task reads the
     * uncommitted records of its batch: both are the contract of the batch among the tasks of one user, and neither may reach the
     * tasks of another. With no user bound, as in embedded use, every task is of the same nobody and nothing changes.
     * <p>
     * Users that take turns on one worker cut its batches short, down to one commit per task. A failure of the commit is told to the
     * tasks of the batch and to the executor-wide callback, never to {@code message}, which has not run yet.
     *
     * @return true if a transaction is still open because the rollback failed too: {@code message} must not run in it
     */
    private boolean closeBatchOfAnotherUser(final DatabaseAsyncTask message) {
      if (message == WAKE_UP || message instanceof final DatabaseAsyncAbstractTask engineTask && !engineTask.runsAsSubmitter())
        // The housekeeping of the engine is nobody's work, and closes the batch by itself where it needs to
        return false;

      final SecurityDatabaseUser previousUser = batchUser;
      batchUser = submitterOf(message);
      if (isSameUser(previousUser, batchUser) || !database.isTransactionActive())
        return false;

      try {
        if (database.getNestedTransactions() > 1)
          commitEveryLevel();
        else {
          final TransactionContext batch = database.getTransaction();
          if (pendingBatchCommands.isEmpty() && pendingUnreplayableTasks.isEmpty() && batch.hasChangedNothing()
              && batch.getAfterCommitCallbackCount() == 0)
            // Nothing to commit and nobody to tell, only what the transaction may have cached to forget
            ((LocalDatabase) database.getEmbedded()).rollbackUncounted();
          else
            commitBatch(batch.isUseWAL(), batch.getWALFlush(), false);
        }
      } catch (final Throwable e) {
        // A no-op after commitBatch(), unless its own rollback is what failed
        notifyPendingBatchCommandsAndAbandon(e);
        onError(e);
        try {
          database.rollbackAllNested();
        } catch (final Throwable rollbackError) {
          LogManager.instance().log(this, Level.WARNING,
              "Error rolling back the batch of another user after its commit failed (asyncThread=%s)", rollbackError, getName());
        }
        return database.isTransactionActive();
      }
      return false;
    }

    /**
     * Commits the batch and the transactions opened on top of it by a BEGIN that no task ended. Not replayed on a conflict: a level
     * already committed would be applied twice.
     */
    private void commitEveryLevel() {
      while (database.isTransactionActive())
        database.commit();
      clearBatchState();
      onOk();
    }

    /** Compared by name: the server builds the user of an API token again when the token or its permissions change. */
    private static boolean isSameUser(final SecurityDatabaseUser one, final SecurityDatabaseUser other) {
      return one == other || one != null && other != null && Objects.equals(one.getName(), other.getName());
    }

    /**
     * If a transaction is already open and was last stamped with different durability flags than
     * {@code currentUseWAL}/{@code currentSync}, commits it under its own (unmodified) flags before the
     * caller applies the new ones to anything - a no-op otherwise.
     * <p>
     * {@code useWAL}/{@code walFlush} are read only at commit time and then govern the WHOLE accumulated
     * transaction (see {@code TransactionContext.commit1stPhase}/{@code commit2ndPhase}), not per write, so
     * re-stamping them onto an already-open transaction without first closing it would silently commit
     * earlier tasks - queued under the OLD policy by a caller unrelated to whoever changed it - under the
     * NEW one instead. Before #6509 this could not happen: a flag flip tore down and respawned the whole
     * pool, and each worker's shutdown path committed its pending transaction under the still-original
     * flags before the new thread began a fresh one. This restores that "a flag change always starts a
     * fresh transaction" guarantee explicitly, without the pool teardown.
     *
     * @return true if the transaction must be treated as active by the caller's own {@code begin()} guard
     * even though {@link Database#isTransactionActive()} may still (wrongly) report true afterward - set
     * only when BOTH the commit above and its rollback fallback fail. {@code TransactionContext.rollback()}
     * can itself throw before reaching its own {@code reset()} (e.g. a schema-dictionary reload
     * IOException), leaving the transaction in a half-cleaned, unknown state; a caller that trusted
     * {@code isTransactionActive()} at that point would skip beginning a fresh transaction and run the next
     * task against that leftover state instead.
     * <p>
     * In that double-failure case the caller's {@code begin()} pushes a new nested {@code TransactionContext}
     * (see {@code executeTask()}'s caller-side comment) and the poisoned one this method leaves behind stays
     * on the per-thread transaction stack underneath it - nothing pops a non-top entry. Not a permanent leak
     * in the common case: {@code DatabaseContext}'s dead-thread sweep (and a normal database close) rolls
     * back and clears every entry on the stack, not just the top, once this worker thread eventually ends.
     * Until then it sits inert (only the stack top is ever read or written by later tasks) at the cost of one
     * small object. That reclaim itself calls {@code rollback()} again, though, so if the original rollback
     * failure was persistent (e.g. a disk genuinely full, a corrupted schema dictionary that keeps throwing)
     * rather than transient, the sweep's own attempt can fail the same way - its own contract is a logged
     * warning and moving on, not a guarantee, and its own comment already documents that failure mode as
     * held file locks. A double failure on top of the double failure that got here is out of scope for this
     * class to solve.
     * <p>
     * <b>Deliberately does not retry through {@code commitBatch()} (issue #7615 review).</b> A conflict here
     * still notifies every buffered command via {@code notifyPendingBatchCommandsAndAbandon}, same as an
     * exhausted {@code commitBatch()} retry, but gets no retry attempts of its own: this boundary exists
     * because the durability policy the caller is about to apply differs from what this transaction was
     * stamped with, so retrying UNDER THE OLD POLICY would be retrying something the caller is already
     * walking away from, and the caller's own {@code begin()} right after this returns starts a fresh
     * transaction under the NEW policy regardless of whether this commit succeeded.
     */
    private boolean closeTransactionBoundaryIfDurabilityPolicyChanged(final boolean currentUseWAL,
        final WALFile.FlushType currentSync) {
      if (!database.isTransactionActive())
        return false;

      final TransactionContext activeTx = database.getTransaction();
      if (activeTx.isUseWAL() == currentUseWAL && activeTx.getWALFlush() == currentSync)
        return false;

      // #6526 item 3: counted BEFORE the attempt, not after it succeeds - what the metric answers is "how often is
      // the batching of this executor being cut short by a durability-flag flip", and a boundary commit that failed
      // cut it short just the same (the caller starts a fresh transaction either way).
      forcedBoundaryCommits.incrementAndGet();

      try {
        database.commit();
        // Dropped before the callback can fail, as in commitBatch(): this catch would tell them a durable batch was lost
        clearBatchState();
        // #6470: another real commit of the shared batch, so the executor-wide durability signal fires here too.
        onOk();
      } catch (final Throwable e) {
        // This commit closes out EARLIER tasks' accumulated work, not the task that triggered this check -
        // which has not run yet - so the failure must not be attributed to it: left uncaught, the caller's
        // task would still reach completed() without ever reaching execute(), silently discarding it
        // instead of running it. Reported here instead, and the caller still gets its own begin()/execute()
        // attempt on a transaction this method leaves inactive (see below) - if the failure left the
        // database unusable, that attempt fails too, for a reason that legitimately belongs to it.
        // #7615: every command buffered since the last commit is discarded by the rollback below too -
        // told individually here instead of only through the executor-wide onError() above.
        notifyPendingBatchCommandsAndAbandon(e);
        onError(e);
        try {
          // TransactionContext.commit()'s own failure paths always leave the transaction inactive
          // (rollback()/reset() run in every catch/finally there), but LocalDatabase.commit() wraps the
          // call in executeInReadLock(...), so a failure originating outside TransactionContext (e.g. the
          // read-lock acquisition) is not provably covered by that guarantee - made unconditional here
          // instead of relying on it.
          if (database.isTransactionActive())
            database.rollback();
        } catch (final Throwable rollbackError) {
          // A failure HERE must not escape either, for the same reason as the commit failure above: it
          // would repeat the exact bug this method exists to close, one level deeper. Logged and swallowed;
          // the true/false returned tells the caller whether it can still trust isTransactionActive() or
          // must force a fresh transaction regardless of what that reads.
          LogManager.instance().log(this, Level.WARNING,
              "Error rolling back the transaction after a failed durability-boundary commit", rollbackError);
          return database.isTransactionActive();
        }
      }
      return false;
    }

    /** Commits what the edge callbacks run by an exiting worker wrote: no later task will. */
    private void commitCallbacksAtExit() {
      try {
        if (database.isOpen() && database.isTransactionActive())
          database.commit();
      } catch (final Exception e) {
        onError(e);
      }
      clearBatchState();
    }

    private void drainQueueNotifyingWaiters() {
      CreateIncomingEdgesAsyncTask incoming;
      while ((incoming = pollIncomingEdges()) != null)
        if (database.isOpen()) {
          // THE EDGES ARE COMMITTED ALREADY (#15856): DROPPED, THEY WOULD STAY WITHOUT THEIR IN SIDE
          runHere(incoming);
          commitCallbacksAtExit();
        }

      DatabaseAsyncTask leftover;
      // TASKS PARKED BY THE HELPING PATH ARE DROPPED TASKS TOO: NOTIFY THEM FIRST, THEN THE QUEUE
      while ((leftover = helpDeferredTasks.isEmpty() ? queue.poll() : helpDeferredTasks.pollFirst()) != null) {
        if (leftover == FORCE_EXIT || leftover == WAKE_UP)
          continue;

        // #7841: a task landing here raced a shrink, not necessarily a terminal close - the same ambiguity
        // scheduleTask()'s post-offer check now accounts for on its side of this same race (search for issue
        // #7841 there). Reschedule it onto whatever pool is live right now instead of just notifying it
        // dropped: getBestSlot() throws the same "shut down" exception a genuine close would, so that case
        // still falls through to completed() below exactly as before.
        //
        // waitIfQueueIsFull=true, not false (CodeRabbit review): a one-shot non-blocking offer would drop the
        // task the instant every live queue is momentarily full, which is not a terminal close and is exactly
        // the loss this method exists to avoid. The wait this thread takes on is the same bounded one every
        // other cross-slot hand-off in this class already uses - offerWaiting()'s stalled-queue detection still
        // throws rather than hanging forever if the target genuinely wedges, and offerHelping() keeps this
        // worker's OWN queue (and this same drain loop, via helpDeferredTasks) moving while it waits.
        //
        // Retried up to 3 times, not trusted on the first exception (CodeRabbit review): scheduleTask() throws
        // for two different reasons here - a genuine terminal close (executorThreads nulled, checked before
        // each attempt) or a live peer that merely stalled long enough to trip that same stall detector. Only
        // the first means there is truly nowhere to hand this task; the second means getBestSlot()'s pick over
        // the (possibly changed) queue sizes on the next attempt might land on a different, unstalled worker,
        // so it is worth retrying rather than completing a task the executor could still run. Bounded rather
        // than unconditional so a pool that is genuinely, permanently wedged does not turn this drain into an
        // unbounded wait of its own.
        //
        // Cannot bounce between two CONCURRENTLY draining pools (code review question): resizeThreads() runs
        // its three publish steps under lifecycleLock, so a second setParallelLevel() call blocks until the first
        // has already unpublished its own retiring workers from executorThreads - there is only ever one
        // "current" live array to reschedule against, never two racing shrinks each offering a different one.
        // Nothing here rules out a task hopping through several SEQUENTIAL shrinks (this worker's reschedule
        // landing on a worker a later, non-overlapping resize then also retires before the task runs) - each hop
        // is bounded the same way this one is, and the stress test's 20 back-to-back resizes per repeat exercise
        // exactly that chaining without a single drop across 120+ runs.
        //
        // Cross-covers scheduleTask()'s OWN post-offer check (code review, tying the two together): that check's
        // removeQuietly() can fail to find the task - not because it is safe, but because THIS drain loop's own
        // poll() already won the race and took it first. When that happens the caller-side check does nothing
        // (removeQuietly() false, no throw, no retry there) and it is this reschedule loop, further down the same
        // task's journey, that is the only thing left standing between it and being lost. Neither side is
        // sufficient alone; whichever one actually dequeues the task is the one responsible for its fate.
        boolean rescheduled = false;
        // #11201: a hand-over, not a new task, so it keeps the root epoch it was submitted with (scheduleTask stamps what
        // this worker reads as running). Counted as a cascade, which makes a wait that owes it go around for it once more:
        // it may have moved behind that wait's marker on the worker it lands on.
        final long previousRootEpoch = currentRootEpoch;
        currentRootEpoch = leftover.getRootEpoch();
        try {
          for (int attempt = 0; !rescheduled && attempt < 3 && executorThreads != null; attempt++) {
            try {
              rescheduled = rescheduleAsSubmitter(leftover);
            } catch (final Throwable e) {
              // Stalled, not necessarily closed - loop around for another attempt, or fall through below.
            }
          }
        } finally {
          currentRootEpoch = previousRootEpoch;
        }
        if (rescheduled)
          continue;

        // A judged trade-off, not an oversight (CodeRabbit review): the 3 attempts above can be exhausted by a
        // live pool whose picks keep stalling rather than by a genuine close (executorThreads still non-null),
        // and completing the task here without running it is technically a loss in that narrow case. The
        // alternative - retry unconditionally until executorThreads actually goes null - would let a single
        // permanently wedged peer turn THIS worker's shutdown/shrink into an unbounded wait too, which is
        // exactly the failure mode {@code offerWaiting}'s own stall detector and every other bound in this class
        // exists to avoid (see the file-level rule on avoiding the common ForkJoinPool and the #5062/#4953
        // review history throughout this class). Three attempts against a pool whose worst-case single-attempt
        // duration is itself bounded by that same stall detector is judged the right place to stop: bounded and
        // loud beats unbounded and silent, consistent with how the rest of this class already trades.
        try {
          leftover.completed();
        } catch (final Throwable e) {
          LogManager.instance()
              .log(this, Level.SEVERE, "Error on notifying completion of dropped asynchronous task %s", e, leftover);
        }
      }
    }

    /** Scheduling a task takes the user bound to the thread, and this worker has none: the task keeps the one it was submitted by. */
    private boolean rescheduleAsSubmitter(final DatabaseAsyncTask task) {
      final boolean[] scheduled = new boolean[1];
      CallerUser.runAs(database, submitterOf(task), () -> scheduled[0] = getOwner().scheduleTask(-1, task, true, 0));
      return scheduled[0];
    }

    DatabaseAsyncExecutorImpl getOwner() {
      return DatabaseAsyncExecutorImpl.this;
    }

    public void onError(final Throwable e) {
      final long previousRootEpoch = currentRootEpoch;
      currentRootEpoch = waitEpoch.get();
      try {
        DatabaseAsyncExecutorImpl.this.onError(e);
      } finally {
        currentRootEpoch = previousRootEpoch;
      }
    }

    /**
     * #11201: the executor-wide callbacks answer for a whole batch, or for nothing at all (every marker fires this one), so what
     * they schedule descends from no submission: it is a root of its own, like a task from a thread that is not a worker. Were
     * it anybody's cascade, a callback that schedules would keep a wait going by itself, every pass firing the callback whose
     * task asks for the next pass.
     */
    public void onOk() {
      final long previousRootEpoch = currentRootEpoch;
      currentRootEpoch = waitEpoch.get();
      try {
        DatabaseAsyncExecutorImpl.this.onOk();
      } finally {
        currentRootEpoch = previousRootEpoch;
      }
    }

    public boolean isExecutingTask() {
      return executingTask.get();
    }
  }

  /**
   * Points every worker at {@code database} from its next read on. Only {@code LocalDatabase.setWrappedDatabaseInstance()}
   * calls it; see there for why. A worker in the middle of a batch begins through one instance and commits through the
   * other, and that is still one transaction: every wrapper delegates to the same embedded database, and the
   * transaction lives in the worker's thread context, keyed by the database path.
   */
  public void rebindDatabase(final DatabaseInternal database) {
    this.database = database;
  }

  public DatabaseAsyncExecutorImpl(final DatabaseInternal database, final ContextConfiguration configuration) {
    this.database = database;
    this.configuration = configuration;
    // #4961: a non-positive batch size would make every task fail on count % commitEvery.
    this.commitEvery = Math.max(1, database.getConfiguration().getValueAsInteger(GlobalConfiguration.ASYNC_TX_BATCH_SIZE));
    // Read once here, NOT in AsyncThread's constructor (issue #7004): the field is executor-wide, and reading it
    // per worker meant every setParallelLevel() silently reverted whatever setBackPressure() had been asked for.
    this.backPressurePercentage = database.getConfiguration().getValueAsInteger(GlobalConfiguration.ASYNC_BACK_PRESSURE);
    createThreads(database.getConfiguration().getValueAsInteger(GlobalConfiguration.ASYNC_WORKER_THREADS));
  }

  /**
   * <b>Must stay lock-free, and must stay callable on a shut-down executor (#5636.)</b> {@code Profiler.toJSON()}
   * reads this while holding its own monitor, which a closing database can be waiting on, so a lock taken here would
   * sit on the other side of that wait. The volatile read of {@code executorThreads} plus the queue sizes below is
   * deliberately all it does - and the null check on that read is what keeps it answering during the window between
   * a database being torn down and it reaching {@code Profiler.unregisterDatabase}, where a scrape still sees it
   * registered. Zeros are the right answer there; throwing would take the whole snapshot down.
   */
  public DBAsyncStats getStats() {
    final DBAsyncStats stats = new DBAsyncStats();

    stats.queueSize = 0;
    final AsyncThread[] threads = executorThreads;
    if (threads != null)
      for (int i = 0; i < threads.length; ++i)
        stats.queueSize += threads[i].queue.size();

    // #6526: a worker retired by a shrinking setParallelLevel() is off the published array but is still draining
    // real tasks, so leaving it out here would report a queue that shrank the instant the pool did - which is the
    // one moment an operator is most likely to be looking at this number.
    //
    // Counted EXACTLY ONCE (#6526 review rounds 2 and 3): the two reads are separate and unsynchronized -
    // deliberately, since this method must stay lock-free - so a shrink landing between them could otherwise be
    // seen twice (the worker still in the array this method read, and already in the set) or not at all. Both
    // halves are closed: resizeThreads() registers a retiring worker BEFORE it unpublishes the array, so it is
    // never in neither, and the identity check here drops it when it is in both. The scan is over arrays the size
    // of the pool, so it costs nothing that matters here.
    for (final AsyncThread retiring : retiringThreads) {
      if (!contains(threads, retiring))
        stats.queueSize += retiring.queue.size();
      // #6526 review round 4: and how many of them there are. A worker retired by a shrink is normally in this set
      // for milliseconds; one that outlived awaitRetiredThreads()'s budget stays, and until now the ONLY trace of
      // that was the single WARNING logged at the moment the wait gave up. This is the same argument item 3 of
      // #6526 makes for the boundary-commit counter: a condition whose only evidence is one log line is a condition
      // somebody reconstructs after an incident instead of seeing during one. Persistently non-zero here is a
      // wedged worker; briefly non-zero is a resize doing its job.
      if (retiring.isAlive())
        ++stats.retiringWorkers;
    }

    stats.scheduledTasks = counterScheduledTasks.get();
    stats.forcedBoundaryCommits = forcedBoundaryCommits.get();

    return stats;
  }

  @Override
  public void setTransactionUseWAL(final boolean transactionUseWAL) {
    // #6509: a plain volatile write. AsyncThread.executeTask() re-applies this to the worker's
    // TransactionContext before every task, so the new value takes effect on the very next task
    // without tearing down and respawning the whole pool (the #5665 mechanism this replaces).
    this.transactionUseWAL = transactionUseWAL;
  }

  @Override
  public boolean isTransactionUseWAL() {
    return transactionUseWAL;
  }

  @Override
  public WALFile.FlushType getTransactionSync() {
    return transactionSync;
  }

  @Override
  public void setTransactionSync(final WALFile.FlushType transactionSync) {
    // #6509: see setTransactionUseWAL() above - same plain-volatile-write treatment.
    this.transactionSync = transactionSync;
  }

  public long getCheckForStalledQueuesMaxDelay() {
    return checkForStalledQueuesMaxDelay;
  }

  /**
   * Sets the duration of one stall-detection window (default 5s). Producers blocked on a full queue
   * throw after {@code STALLED_CROSS_SLOT_NO_PROGRESS_WINDOWS} (3) flat windows when the target
   * worker is parked handing a task cross-slot, or after {@code STALLED_NO_PROGRESS_WINDOWS} (12)
   * flat windows when it is not (wedged in user code). Only the window DURATION is tunable, the
   * window counts are fixed. #5062 review r4 (point 2): scheduling chains deeper than two workers
   * whose tail runs individual tasks longer than 3 windows (15s by default) can still trip the
   * cross-slot detector even though the chain would resolve; raise this delay for such workloads.
   */
  public void setCheckForStalledQueuesMaxDelay(final long checkForStalledQueuesMaxDelay) {
    this.checkForStalledQueuesMaxDelay = checkForStalledQueuesMaxDelay;
  }

  @Override
  public void onOk(final OkCallback callback) {
    if (callback == null) {
      onOkCallback = null;
      return;
    }
    // The callback answers for the batches of everybody: it runs as who registered it, never as the user of the task that ends one
    final SecurityDatabaseUser user = captureCurrentUser();
    onOkCallback = () -> CallerUser.runAs(database, user, callback::call);
  }

  @Override
  public void onError(final ErrorCallback callback) {
    if (callback == null) {
      onErrorCallback = null;
      return;
    }
    final SecurityDatabaseUser user = captureCurrentUser();
    onErrorCallback = e -> CallerUser.runAs(database, user, () -> callback.call(e));
  }

  /**
   * What an index's after-commit hook calls to schedule its compaction (issue #14191): creates the executor of the database like
   * {@code database.async()} does, but SKIPS the compaction instead of creating it - or throwing - when the database is closing
   * or closed. The hook runs inside a commit, after the WAL point of no return, where an exception fences the database (#6505),
   * and an executor created once the close has decided it has none to stop is one the close can only stop by joining workers
   * that wait for the lock it holds. Nothing is lost by the skip: the close flushes the index, and a compaction still due is
   * scheduled by the first commit past the threshold after the reopen.
   *
   * @param database the database the index belongs to, whichever wrapper it is served through
   * @param index    the index that crossed its compaction threshold
   *
   * @return what {@link #compact(IndexInternal)} returns, {@code true} when the database is closing: nothing to ask again then
   */
  public static boolean compactUnlessClosing(final DatabaseInternal database, final IndexInternal index) {
    // The embedded instance, as Profiler does: scheduling background work of the engine is not a client request, so the
    // client gates of the wrappers do not apply to it
    if (database.getEmbedded() instanceof final LocalDatabase local) {
      final DatabaseAsyncExecutorImpl executor = local.getAsyncUnlessClosing();
      if (executor != null)
        return executor.compact(index);
    }
    return true;
  }

  /**
   * As {@link #compactUnlessClosing}, for the commit hook of an index: a compaction that is not going to run is asked again once a worker
   * has nothing to do (issue #15871), since the next commit past the threshold may never come.
   */
  public static void compactOrPostpone(final DatabaseInternal database, final IndexInternal index) {
    if (!compactUnlessClosing(database, index) && database.getEmbedded() instanceof final LocalDatabase local)
      local.postponeCompaction(index);
  }

  /**
   * @return {@code false} when the compaction of the index is not going to run and asking again later can change that: the queue of
   * the worker is full, the executor is shut down, or the index refused (a backup suspends the flush, or a compaction is scheduled but
   * not running yet). {@code true} when it is queued now, or when one is already running, which is the compaction asked for
   */
  public boolean compact(final IndexInternal index) {
    if (!index.scheduleCompaction())
      // Decided from the index, not from the suspension read again: a backup that resumes after the refusal would answer that a
      // compaction runs when none does. A compaction that ends in between answers false, which only costs a repeat
      return index.isCompacting();

    // scheduleCompaction() has reserved the index (AVAILABLE -> COMPACTION_SCHEDULED) and only the compaction
    // itself gives that back. So when nothing is going to run it, hand it back here: a full worker queue answers
    // false without throwing, and a shut-down (or, per the catch below, transiently recreating) executor throws
    // out of getBestSlot()/scheduleTask. Leaving it reserved would be permanent - every later attempt, an
    // explicit COMPACT INDEX included, needs the same AVAILABLE -> SCHEDULED move - so the index would silently
    // stop compacting until the database is reopened.
    boolean scheduled = false;
    try {
      // No back-pressure (0) on purpose, unlike the user-facing async entry points. Both callers of this method are
      // index onAfterCommit hooks, so the thread that would be slowed down is a committer whose work is already
      // durable: sleeping it throttles nothing that is filling the queue, it only adds latency to a commit that is
      // finished. A full queue instead makes the offer below give up, the finally hands the slot back, and the next
      // commit past the threshold, or an idle worker (compactOrPostpone), schedules again - both gates are
      // level-triggered, so no compaction is lost.
      scheduled = scheduleTask(getBestSlot(), new DatabaseAsyncIndexCompaction(index), false, 0);
    } catch (final DatabaseOperationException e) {
      // #6505: getBestSlot()/scheduleTask throw a "shut down" exception, and this onAfterCommit hook runs AFTER
      // writeTransactionToWAL(), so letting it escape crossed the WAL point of no return and fenced the entire
      // database (#5053) over a best-effort scheduling hiccup that had nothing to do with the committing
      // transaction's data. This finally hands the reservation back exactly like the full-queue case above: no
      // compaction is lost, it is picked up by the next commit past the threshold.
      //
      // WHAT CAN STILL THROW IT, as of #6526: a genuine terminal close()/kill() (#4955, the case this was
      // originally written for) and nothing else. It used to be ambiguous - the same exception also came from the
      // momentary window createThreads() left while it tore down and respawned the whole pool for an UNRELATED
      // caller, which #5665's setTransactionUseWAL()/setTransactionSync() triggered on every GraphBatch open/close
      // and which setParallelLevel() kept after #6509 removed that path. #6526 took setParallelLevel() off
      // createThreads() entirely, so there is no transient window left to mistake for a close. The catch stays
      // exactly as valuable: what it now protects against is the terminal case, where the pool is NOT coming back
      // and an escaping exception would fence a database that is closing anyway (#6526 review round 7).
      LogManager.instance().log(this, Level.WARNING, "Could not schedule compaction of index '%s': %s", null,
          index, e.getMessage());
    } finally {
      if (!scheduled)
        index.setStatus(new IndexInternal.INDEX_STATUS[] { IndexInternal.INDEX_STATUS.COMPACTION_SCHEDULED },
            IndexInternal.INDEX_STATUS.AVAILABLE);
    }
    return scheduled;
  }

  /**
   * Looks for an empty queue or the queue with less messages.
   */
  // Package-private (instead of private) so the shutdown-race regression test for #4955 can call it directly.
  int getBestSlot() {
    final AsyncThread[] threads = executorThreads;
    if (threads == null || threads.length == 0)
      // #4955: close()/kill() nulls the array under the lifecycle lock; a caller racing shutdown must get
      // the same intended error as scheduleTask, not an NPE on the snapshot below.
      throw new DatabaseOperationException("Async executor has been shut down");
    int minQueueSize = 0;
    int minQueueIndex = -1;
    for (int i = 0; i < threads.length; ++i) {
      final int qSize = threads[i].queue.size() + (threads[i].isExecutingTask() ? 1 : 0);

      if (qSize == 0)
        // EMPTY QUEUE, USE THIS
        return i;

      if (minQueueIndex == -1 || qSize < minQueueSize) {
        minQueueSize = qSize;
        minQueueIndex = i;
      }
    }

    return minQueueIndex;
  }

  /**
   * Returns a random slot.
   */
  int getRandomSlot() {
    final AsyncThread[] threads = executorThreads;
    if (threads == null || threads.length == 0)
      // #4955: same shutdown race as getBestSlot. The length check also covers a zero-length array
      // (nextInt(0) would throw IllegalArgumentException), unreachable today but cheap to guard.
      throw new DatabaseOperationException("Async executor has been shut down");
    return ThreadLocalRandom.current().nextInt(threads.length);
  }

  @Override
  public void waitCompletion() {
    waitCompletion(0L);
  }

  @Override
  public boolean waitCompletion(long timeout) {
    // REFUSED, not attempted, when the caller is one of this executor's own workers (a task, a record callback, the
    // executor-wide onOk/onError): the marker below is queued on every worker, this one included, and the only consumer of a
    // worker's queue is that worker. Without a bound the call parked this worker for good - a worker lost for the life of the
    // process, and a database whose close had to give up on it - and with one it always waited the whole timeout and answered
    // false. LocalDatabase.waitForAsyncCompletion() and quiesceWorkers() refuse for the same reason.
    if (isCurrentThreadOneOfMyWorkers())
      throw new NeedRetryException(
          "Cannot wait for the asynchronous executor of database '" + database.getName()
              + "' from one of its own worker threads (a task, a callback, onOk or onError): the wait would never end. "
              + "Wait from outside the asynchronous executor");

    if (timeout <= 0)
      timeout = Long.MAX_VALUE;
    final long beginTime = System.currentTimeMillis();

    // LOOPED, not a single pass (issue #6462). One marker per worker answers about a snapshot taken
    // at the moment each marker is OFFERED - not one consistent instant across every worker, because
    // the offers are not simultaneous. A bidirectional cross-slot edge schedules its incoming-edge
    // cascade task onto the DESTINATION worker from INSIDE the source task's own callback
    // (DatabaseAsyncExecutorImpl#newEdge), so the cascade can land on that worker AFTER its marker
    // already fired - the source worker's own marker, still queued behind the still-running source
    // task, is the only thing left for a single pass to wait on, and once IT completes (the moment
    // the source task's execute() returns, having already scheduled the cascade) this method could
    // return with the cascade merely scheduled, not executed. This method promises in its own javadoc
    // to wait for the pending tasks and what they schedule, and LocalDatabase#waitForAsyncCompletion()
    // (issue #6281) relies on this loop for the same promise since #11155.
    //
    // GOING AROUND AGAIN ONLY FOR A CASCADE, NEVER BECAUSE THE EXECUTOR IS BUSY (issue #11155). The loop used to run
    // while isProcessing(), which also answers true for work OTHER threads keep submitting after this call began, and
    // that work is not this call's to wait for. A steady producer that keeps every queue non-empty - a second user of
    // database.async() on a machine with 3 workers - then made every pass end with "still processing", for ever: a
    // GraphBatch parallel flush, which waits here for its own connect tasks, hung for 20+ minutes on a 4-CPU runner,
    // every pass completing behind ~1000 unrelated tasks per worker. A cascade is the one thing a pass can miss, and a
    // cascade is scheduled by a worker: one that a task queued before a marker schedules is counted before that marker
    // fires, so an unchanged count across a pass proves nothing was left behind its markers.
    //
    // ONLY THE CASCADES OF THIS CALL'S OWN WORK (issue #11201). The count used to be one per executor, so the cascades of
    // tasks another thread submitted after this call began moved it too: a second thread whose tasks schedule more tasks kept
    // it moving for ever and this method never returned, with the caller's own work finished after the first pass. Every
    // task now carries the wait epoch of the submission it descends from (DatabaseAsyncTask.getRootEpoch(): a task scheduled
    // by a worker inherits the one of the task that worker is running), and this call counts only the cascades whose root
    // epoch is below its own, i.e. that descend from work submitted before it began. That set is finite whenever what the
    // caller submitted cascades finitely, whatever anybody else submits meanwhile, so the loop ends after a bounded number of
    // passes. A task that does not store its root epoch reads 0 and is counted by every wait, as every cascade was before. A
    // task scheduled by an executor-wide callback is a root of its own (see AsyncThread.onOk()).
    final PendingWait wait = registerWait();
    try {
      long cascades;
      do {
        cascades = wait.cascades.sum();
        if (!waitCompletionOnePass(beginTime, timeout))
          return false;
      } while (wait.cascades.sum() != cascades);

      return true;
    } finally {
      unregisterWait(wait);
    }
  }

  /**
   * Opens a new wait epoch and publishes the wait that owns it, both under the lock, so the epochs of the pending waits grow
   * with their position in {@link #pendingWaits}. A cascade that read the array before the publication had already reached
   * its queue, hence lands in front of every marker this wait offers: missing it in the count costs nothing.
   */
  private PendingWait registerWait() {
    synchronized (pendingWaitsLock) {
      final PendingWait wait = new PendingWait(waitEpoch.incrementAndGet());
      final PendingWait[] current = pendingWaits;
      final PendingWait[] updated = Arrays.copyOf(current, current.length + 1);
      updated[current.length] = wait;
      pendingWaits = updated;
      return wait;
    }
  }

  private void unregisterWait(final PendingWait wait) {
    synchronized (pendingWaitsLock) {
      final PendingWait[] current = pendingWaits;
      if (current.length == 1 && current[0] == wait) {
        pendingWaits = NO_PENDING_WAITS;
        return;
      }
      final PendingWait[] updated = new PendingWait[current.length - 1];
      int j = 0;
      for (final PendingWait w : current)
        if (w != wait)
          updated[j++] = w;
      pendingWaits = updated;
    }
  }

  /**
   * The root epoch a task scheduled by the current thread descends from (issue #11201): the one of the task a worker of this
   * executor is running, the one of the dispatched command the thread is running, or else the current wait epoch, which makes
   * the task a root of its own that every wait already in progress owes its caller.
   */
  private long rootEpochOfCurrentThread() {
    if (Thread.currentThread() instanceof final AsyncThread worker && worker.getOwner() == this)
      return worker.currentRootEpoch;
    final RunningCommand command = RUNNING_COMMAND.get();
    if (command != null && command.owner() == this)
      return command.rootEpoch();
    return waitEpoch.get();
  }

  private boolean isCurrentThreadRunningOneOfMyCommands() {
    final RunningCommand command = RUNNING_COMMAND.get();
    return command != null && command.owner() == this;
  }

  /**
   * Called by a worker of this executor once a task it scheduled reached a queue (a cascade): counted by every pending wait
   * the task's root epoch predates, which is every wait that owes it to its caller.
   */
  private void countCascade(final long rootEpoch) {
    for (final PendingWait wait : pendingWaits)
      if (rootEpoch < wait.epoch)
        wait.cascades.increment();
  }

  /**
   * One marker-per-worker pass of {@link #waitCompletion(long)}: waits for everything queued or
   * executing on every worker <b>at the moment each marker is offered</b> to finish. See that
   * method's javadoc for why a single pass is not, on its own, a sound answer to "has everything
   * finished".
   */
  private boolean waitCompletionOnePass(final long beginTime, final long timeout) {
    // FIRST, because an async command can submit async record tasks of its own and those must end up behind the
    // markers below rather than in front of them (issue #6303, item 3). Costs nothing when nothing was dispatched.
    if (!awaitCommands(beginTime, timeout))
      return false;

    // #6526: allThreads(), not executorThreads - a worker retired by a shrinking setParallelLevel() still holds
    // the tasks it was queued before the resize, and waitCompletion() promising they are done while they are not
    // would be the resize silently changing what this method means.
    final AsyncThread[] threads = allThreads();
    if (threads == null)
      return true;

    final DatabaseAsyncAbstractCallbackTask[] semaphores =
        new DatabaseAsyncAbstractCallbackTask[threads.length];

    for (int i = 0; i < threads.length; ++i)
      try {
        semaphores[i] = new DatabaseAsyncCompletion();
        // #4954: bounded offer with a liveness check instead of an untimed put(): a worker that
        // exited (shutdown) will never drain a full queue, so the old code hung here forever.
        // #5062 review (point 3): the timeout is a single budget spanning enqueue AND await, so a
        // persistently full queue on a live worker cannot block the caller past the timeout.
        while (true) {
          final long remaining = timeout - (System.currentTimeMillis() - beginTime);
          if (remaining <= 0)
            // #5062 review r6 (point 3): NOT A LEAK - markers already enqueued on earlier workers
            // simply execute and count down a latch nobody awaits anymore.
            return false;
          if (threads[i].queue.offer(semaphores[i], Math.min(500, remaining), TimeUnit.MILLISECONDS))
            break;
          if (!threads[i].isAlive()) {
            // NOTHING WILL EVER RUN ON THIS QUEUE ANYMORE: TREAT IT AS FLUSHED
            semaphores[i].completed();
            break;
          }
        }
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        return false;
      }

    long currentTimeout = timeout - (System.currentTimeMillis() - beginTime);
    if (currentTimeout < 1)
      return false;

    for (int i = 0; i < semaphores.length; ++i)
      try {
        if (!semaphores[i].waitCompletion(currentTimeout))
          return false;

        // UPDATE THE TIMEOUT
        currentTimeout = timeout - (System.currentTimeMillis() - beginTime);
        if (currentTimeout < 1)
          return false;

      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        return false;
      }

    return true;
  }

  @Override
  public void query(final String language, final String query, final AsyncResultsetCallback callback,
                    final Object... args) {
    dispatch(new DatabaseAsyncCommand(configuration, true, language, query, args, callback, captureCurrentUser()));
  }

  @Override
  public void query(final String language, final String query, final AsyncResultsetCallback callback,
                    final Map<String, Object> args) {
    dispatch(new DatabaseAsyncCommand(configuration, true, language, query, args, callback, captureCurrentUser()));
  }

  @Override
  public void command(final String language, final String query, final AsyncResultsetCallback callback,
                      final Object... args) {
    dispatch(new DatabaseAsyncCommand(configuration, false, language, query, args, callback, captureCurrentUser()));
  }

  @Override
  public void command(final String language, final String query, final AsyncResultsetCallback callback,
                      final Map<String, Object> args) {
    dispatch(new DatabaseAsyncCommand(configuration, false, language, query, args, callback, captureCurrentUser()));
  }

  /**
   * Sends a dispatched command where it can actually run: {@link AsyncCommandPool} when it is DDL, one of this
   * executor's own workers otherwise (issue #6303, item 3).
   * <p>
   * <b>DDL is the part that could not run on a worker.</b> The DDL that has to SCAN the data - {@code CREATE INDEX},
   * a manual index create, {@code REBUILD INDEX} - must first make this very executor quiesce, and a worker cannot:
   * the quiescence enqueues a task on every worker, its own included, and only that worker drains its queue. Before
   * #6281 such a command parked for ever; #6281 made it a clear refusal with a workaround; this gives the operation
   * back. The pool's threads are deliberately not workers of any executor, so the barrier is satisfiable there.
   * <p>
   * <b>And everything else stays exactly where it was</b>, which is not timidity but the point. A worker is not just
   * a thread: it owns a batch transaction across up to {@link GlobalConfiguration#ASYNC_TX_BATCH_SIZE} tasks and it
   * is the unit {@code ThreadBucketSelectionStrategy} pins a bucket to, so "as many workers as buckets" is a
   * documented way to make concurrent async writers never contend for the same pages ({@code AsyncInsertTest}).
   * Routing ordinary write commands to a JVM-wide pool sized for the machine breaks that arithmetic - measured, as
   * conflicts and duplicated rows in that very test. The move is therefore as narrow as the problem: the statements
   * that could not run on a worker at all, and nothing else.
   * <p>
   * <b>The command is listed among the running statements when its submitter is</b> (an HTTP request, for one), under an entry
   * of its own: the submitter's ends with the request, which does not wait for the command. Opened here, while the submitter's
   * is on the thread, so a queued command is listed and can be terminated too; closed by
   * {@link DatabaseAsyncCommand#completed()}. An embedded caller has no entry, and neither has its command.
   */
  private void dispatch(final DatabaseAsyncCommand task) {
    final RunningQuery submitter = RunningQuery.current();
    if (submitter != null) {
      final RunningQuery entry = submitter.openDetached();
      entry.setStatement(task.language, task.command);
      task.setRunningQuery(entry);
    }

    boolean accepted = false;
    try {
      // A query is idempotent by definition, so it is never the DDL that has to leave the workers: straight to a slot,
      // exactly as before #6303.
      if (!task.idempotent && requiresOffWorkerExecution(task))
        submitCommand(task);
      else
        scheduleOnWorker(task);
      accepted = true;
    } finally {
      if (!accepted)
        // Refused (the executor is shut down, the queue is stalled): no worker will tell the command that it is over
        task.completed();
    }
  }

  private void scheduleOnWorker(final DatabaseAsyncCommand task) {
    scheduleTask(getSlot((int) commandRoundRobinIndex.getAndIncrement()), task, true, backPressurePercentage);
  }

  /**
   * Whether a dispatched command is DDL, and therefore has to run off the workers.
   * <p>
   * The DECISION is always a parse, never a text match - a keyword can appear in a string literal, and routing a
   * write command off the workers costs the bucket pinning that keeps concurrent writers apart. The parse belongs to
   * the LANGUAGE, so it is asked of the language: {@link QueryEngine#classifyDDL(String)} (issue #6324, item 5).
   * Until then this method knew about SQL and nothing else, so {@code CREATE INDEX} sent with
   * {@code awaitResponse=false} worked in SQL and was refused in Cypher - an asymmetry a user met without warning.
   * <p>
   * An engine that cannot classify cheaply answers {@link QueryEngine.DDLClassification#UNKNOWN} and its statements
   * keep the behaviour they have always had, including the #6281 refusal if one turns out to need the barrier, which
   * is an honest refusal rather than a guess made from a keyword.
   * <p>
   * A statement that does not parse is NOT routed anywhere new: it goes to a worker and fails there, reported through
   * the caller's {@code onError} exactly as before. Classification must never be the thing that changes how an error
   * is delivered.
   * <p>
   * <b>What it costs.</b> For {@code sql} and {@code cypher} the parse is a statement-cache lookup that execution is
   * about to repeat with the same key, so classification is free. For {@code sqlscript} there is no such cache -
   * {@code SQLScriptQueryEngine.parseScript} parses every time and execution parses again - so classifying by parsing
   * alone would make every dispatched script, DDL or not, pay two full parses on the submitting thread. Hence
   * {@link #mayContainDDL}: a statement that does not so much as mention a DDL verb cannot be DDL, and is answered
   * without asking any engine anything.
   */
  private boolean requiresOffWorkerExecution(final DatabaseAsyncCommand task) {
    try {
      if (!mayContainDDL(task.command))
        // NO LANGUAGE HERE CAN BE DDL WITHOUT ONE OF THE VERBS, so the common case - an ordinary write or read
        // command - is classified without parsing anything on the submitting thread. It matters for `sql` too, not
        // just for scripts: the statement cache makes the parse free only once it is WARM, and a first dispatch of a
        // fresh statement would otherwise pay a full parse before the task is even queued, which is the one thing a
        // caller passing awaitResponse=false asked not to wait for.
        return false;

      // database.getQueryEngine and not QueryEngineManager.getEngine: the former caches the reusable engines per
      // database, so classifying costs a map lookup rather than a fresh engine object per dispatched command, on the
      // submitting thread of a caller that asked not to wait for anything.
      return database.getQueryEngine(task.language).classifyDDL(task.command) == QueryEngine.DDLClassification.DDL;

    } catch (final Exception e) {
      LogManager.instance()
          .log(this, Level.FINE, "Cannot classify asynchronous command %s: scheduling it on a worker", e, task);
    }
    return false;
  }

  /**
   * The cheap half of the classification: {@code false} means the text cannot be a DDL statement, so the parse that
   * would prove it is skipped and no engine is asked.
   * <p>
   * Sound because it is used ONLY as a negative filter. Every {@code DDLStatement} in the SQL grammar begins with one
   * of these verbs, and so do all four Cypher DDL statements ({@code CREATE}/{@code DROP INDEX},
   * {@code CREATE}/{@code DROP CONSTRAINT}), so a statement containing none of them has no DDL in it and the answer
   * is exact. A false positive - the word inside a string literal or an identifier - costs nothing but the parse that
   * was being paid unconditionally before, and the parse then gives the right answer anyway.
   * <p>
   * <b>The list has to keep up with the grammars</b>, and {@code AsyncDDLKeywordCoverageTest} is what makes that
   * automatic: it walks every {@code DDLStatement} subclass on the classpath, and every Cypher DDL kind, and fails if
   * one begins with a verb that is not here. A miss would not corrupt anything - the statement would go to a worker
   * and be refused there by #6281's guard - but it would quietly take back the operation this routing exists to give.
   */
  static boolean mayContainDDL(final String script) {
    for (final String keyword : DDL_LEADING_KEYWORDS)
      if (StringUtils.containsIgnoreCase(script, keyword))
        return true;
    return false;
  }

  /**
   * Runs an asynchronously dispatched command or query on {@link AsyncCommandPool} rather than on one of this
   * executor's own workers (issue #6303, item 3).
   * <p>
   * A command can be DDL, and the DDL that has to SCAN the data - {@code CREATE INDEX}, a manual index create,
   * {@code REBUILD INDEX} - must first make this very executor quiesce. A worker cannot do that: the quiescence
   * enqueues a task on every worker, its own included, and only that worker drains its queue. Before #6281 such a
   * command parked for ever; #6281 made it a clear refusal with a workaround; this gives the operation back, once,
   * for every operation that needs the barrier rather than by teaching each of them a special case.
   * <p>
   * The round-robin over the workers goes with the dispatch it was choosing between, and little is lost with it:
   * consecutive commands already landed on different workers, so it never ordered anything.
   * <p>
   * <b>The transaction contract is unchanged</b>, deliberately: a command used to run inside the worker's batch
   * transaction (every task declares {@code requiresActiveTx()} and the worker opens one on demand), so it runs
   * inside one here too - its own, begun before and committed after, rather than shared with unrelated record
   * writes. That is strictly closer to what the same command does synchronously.
   * <p>
   * <b>And it stays visible to {@link #waitCompletion(long)} and {@link #isProcessing()}</b>, which is the property
   * a caller would otherwise silently lose: {@code async().command(...)} followed by {@code async().waitCompletion()}
   * has to keep meaning what it meant.
   */
  private void submitCommand(final DatabaseAsyncCommand task) {
    // The same liveness refusal every other async task gets, which only scheduleTask used to give: this branch does
    // not go through it, so without this a DDL statement dispatched while the database is closing would be handed to
    // a JVM-wide pool and run against a half-closed database instead of failing synchronously here.
    if (executorThreads == null)
      throw new DatabaseOperationException(
          "Async executor has been shut down; cannot schedule asynchronous task " + task);

    task.setRootEpoch(rootEpochOfCurrentThread());

    // In the set BEFORE the count, so a barrier that sees the command counted also finds its sequence
    final long sequence = commandSequence.incrementAndGet();
    commandsInFlightSequences.add(sequence);
    commandsInFlight.incrementAndGet();
    // Counted at SUBMISSION, as scheduleTask counts a task the moment it reaches a queue, so the stat keeps meaning
    // "how many were accepted" rather than "how many have finished".
    counterScheduledTasks.incrementAndGet();
    if (isCurrentThreadOneOfMyWorkers() || isCurrentThreadRunningOneOfMyCommands())
      // A CASCADE, as in scheduleTask: the next pass of waitCompletion() awaits it in awaitCommands (#11155), when it
      // descends from that wait's own work (#11201). From a command too, unlike a task it schedules: that one reaches a queue
      // while awaitCommands holds the pass, in front of its markers, but this one is past the sequence awaitCommands snapshotted
      countCascade(task.getRootEpoch());

    boolean handedOver = false;
    try {
      AsyncCommandPool.getInstance().getExecutorService().execute(() -> runCommand(task, sequence));
      handedOver = true;
    } finally {
      // ONLY when the task provably never ran, which is why this is a flag and not a catch around the release.
      // Today's rejection policy runs the command on the submitter rather than throwing, so `execute` returning
      // normally covers the inline case too - and there runCommand has ALREADY released the count in its own
      // finally, so releasing again here would drive it below zero and let every later waitCompletion() return
      // while a command is still running. The flag is set after `execute` returns for exactly that reason: it
      // distinguishes "the policy refused outright" (nothing ran, release) from "the policy ran it here" (it
      // released itself). Unreachable while the policy is caller-runs; kept because the alternative to a correct
      // backstop is a silent leak the day somebody makes it abort.
      if (!handedOver)
        commandCompleted(sequence);
    }
  }

  private void runCommand(final DatabaseAsyncCommand task, final long sequence) {
    // EVERYTHING HERE HAS TO SURVIVE RUNNING ON A THREAD THAT IS NOT ONE OF THE POOL'S. The pool's rejection policy
    // is caller-runs, so a saturated pool executes this on the submitter - which for the transport this dispatch
    // exists for is an HTTP worker in the middle of its own request, with its own DatabaseContext and very possibly
    // its own open transaction. Adopting them and then committing and removing them would end that request's
    // transaction from underneath it. So the rule is: touch nothing this method did not create.
    final DatabaseContext.DatabaseContextTL existing = DatabaseContext.INSTANCE.getContextIfExists(
        database.getDatabasePath());
    final boolean contextCreated = existing == null;
    final DatabaseContext.DatabaseContextTL dbContext = contextCreated ?
        DatabaseContext.INSTANCE.init(database) :
        existing;

    // perThreadBucketSelection is set exactly as a worker sets it, because that flag is NOT "am I on an async
    // worker": it is what makes the default round-robin bucket strategy pick a bucket per THREAD, so writers
    // stop competing for the same pages. It matters here even though only DDL is routed to this pool, because a
    // sqlscript carrying one DDL statement brings whatever else it contains with it. What the flag is NOT is a
    // usable answer to "can this thread drain its own queue" - see note b of #6303 and the comment in
    // RebuildIndexStatement, which is precisely the confusion that used to make it refuse DDL dispatched here.
    //
    // Set and RESTORED, rather than set only on a context we created: on the caller-runs path the context belongs to
    // the submitter's own request, so leaving the flag raised would change the bucket selection of everything that
    // request does afterwards - and leaving it alone instead would run this statement under a different rule from
    // the identical one that was not rejected. Same shape as the principal binding in DatabaseAsyncCommand.
    final boolean previousBucketSelection = dbContext.perThreadBucketSelection;
    dbContext.perThreadBucketSelection = true;
    try {
      // Whether the transaction is OURS. On the caller-runs path it may well not be, and then there is nothing to
      // commit and nothing to roll back: the command is part of the submitter's transaction and its owner decides
      // its fate.
      //
      // Note the rollback below keys on THIS and not on task.idempotent, unlike the one inside the task - which
      // would be wrong for a query sharing a worker's batch, and cannot arise here: only command() reaches this
      // method (query() goes straight to a worker), so a task that gets this far is never idempotent.
      final boolean ownTransaction = task.requiresActiveTx() && !database.isTransactionActive();

      // #6526 item 2. ownTx is non-null exactly when the transaction below is OURS and therefore carries this
      // executor's durability policy; the finally reads the other two back to undo the stamp. Their initial values
      // are never observed - the finally only runs them when ownTx is non-null, and the branch that sets ownTx sets
      // both first - so `true` here is a compiler-mandated placeholder and not a default policy (#6526 review round
      // 5): a primitive cannot carry the "unset" the reference next to it does.
      TransactionContext  ownTx            = null;
      Boolean             previousUseWAL   = null;
      WALFile.FlushType   previousWALFlush = null;
      try {
        try {
          if (ownTransaction) {
            database.begin();

            // THE EXECUTOR'S DURABILITY POLICY APPLIES HERE TOO. Until #6526 this path - the one an HTTP
            // POST /command with awaitResponse=false carrying DDL takes since #6303 - read neither
            // transactionUseWAL nor transactionSync, so the command committed under whatever ambient flags the
            // database (or, on the caller-runs fallback, the submitter's own thread) already had. A caller that
            // set setTransactionUseWAL(false) around a bulk GraphBatch load and dispatched DDL inside that window
            // silently got a different durability from the one it asked the executor for: a latent exception to
            // the per-task contract #6511 established for every other task of this executor.
            //
            // ONLY when the transaction is ours, which is the same "touch nothing this method did not create" rule
            // the DatabaseContext handling above follows and for a sharper reason: useWAL/walFlush are read at
            // COMMIT time and govern the WHOLE accumulated transaction, not the individual writes, so stamping
            // them onto a transaction the submitter opened would re-decide the durability of that caller's own
            // work.
            //
            // One snapshot of each volatile, as AsyncThread.executeTask() takes: a concurrent flip landing between
            // two reads must not stamp one field from the old policy and the other from the new one.
            final boolean           useWAL = transactionUseWAL;
            final WALFile.FlushType sync   = transactionSync;

            ownTx = database.getTransaction();
            // Read AFTER begin() on purpose: TransactionContext.begin()/reset() never touch these two, so this is
            // still the value that was in force before this method ran - which is what has to go back. The thread's
            // own setting rather than the effective one, so neither a per-transaction override (issue #8129) nor the
            // database-wide value of the moment (issue #8352) can be pinned onto the thread by the restore.
            previousUseWAL = ownTx.getThreadUseWAL();
            previousWALFlush = ownTx.getThreadWALFlush();

            ownTx.setUseWAL(useWAL);
            ownTx.setWALFlush(sync);
          }

          // No AsyncThread to hand it: the task never used it, and error reporting is this method's job now.
          // #11201: what the command schedules descends from the command's own submission. Restored, not removed: on the
          // caller-runs path this thread may already be running a command of its own.
          final RunningCommand previousCommand = RUNNING_COMMAND.get();
          RUNNING_COMMAND.set(new RunningCommand(this, task.getRootEpoch()));
          try {
            task.execute(null, database);
          } finally {
            if (previousCommand != null)
              RUNNING_COMMAND.set(previousCommand);
            else
              RUNNING_COMMAND.remove();
          }

          if (ownTransaction && database.isTransactionActive()) {
            task.checkNotTerminated();
            database.commit();
          }

        } catch (final Throwable e) {
          if (ownTransaction)
            rollbackQuietly(task);

          // Delivered exactly once, to the submitter's own callback when it left one - which is where it went
          // before, and the reason there is no retry here: a retry re-runs the statement, so it would notify
          // onComplete twice and, for a statement that writes, apply it twice. The executor-wide onError stays out
          // of it too: it is the record-task channel, and routing a command failure there as well both duplicates
          // the report and lets a callback that throws (a test's assertion, say) escape onto the pool thread ahead
          // of the notification the submitter is actually waiting for. Logged only when it has nowhere else to go.
          final boolean[] notified = new boolean[1];
          CallerUser.runAs(database, task.requestUser, () -> notified[0] = task.notifyError(e));
          if (!notified[0])
            LogManager.instance().log(this, Level.SEVERE, "Error on executing asynchronous command %s", e, task);
        }
      } finally {
        if (ownTx != null) {
          // RESTORED, not merely set. On the caller-runs path begin() reuses the SUBMITTER'S own inactive
          // TransactionContext rather than pushing a new one, and neither begin() nor reset() clears these two, so
          // leaving the stamp behind would hand this executor's durability policy to the submitter's next
          // transaction - an HTTP worker's next request - which never asked for it. On a pool thread that created
          // its own context the restore is a no-op the removeContext() below would have covered anyway; done
          // unconditionally so the guarantee does not depend on which of the two paths ran.
          ownTx.setThreadUseWAL(previousUseWAL);
          ownTx.setWALFlush(previousWALFlush);
        }

        if (contextCreated)
          DatabaseContext.INSTANCE.removeContext(database.getDatabasePath());
        else
          dbContext.perThreadBucketSelection = previousBucketSelection;
      }
    } finally {
      try {
        task.completed();
      } catch (final Throwable e) {
        // A completion notification that fails must not become the executor's problem: letting it out of here would
        // propagate into the pool's rejection policy on the inline path, where submitCommand would then have to tell
        // "the task never ran" from "the task ran and threw on its way out". Contained, so it cannot.
        LogManager.instance()
            .log(this, Level.WARNING, "Error on notifying the completion of asynchronous command %s", e, task);
      } finally {
        commandCompleted(sequence);
      }
    }
  }

  /** Discards the transaction of a failed command attempt so the next attempt - or the next task - starts clean. */
  private void rollbackQuietly(final DatabaseAsyncCommand task) {
    try {
      if (database.isTransactionActive())
        database.rollback();
    } catch (final Exception rollbackError) {
      LogManager.instance()
          .log(this, Level.WARNING, "Error on rolling back the transaction of asynchronous command %s", rollbackError,
              task);
    }
  }

  /**
   * Whether any dispatched command of this database is still running - <b>as seen from the calling thread</b>.
   * <p>
   * Always {@code false} on an {@link AsyncCommandPool} thread, and that exemption is the whole reason this is a
   * method rather than a field read. The caller IS one of the commands it would be asking about, and every
   * scan-based index build reaches {@link #waitCompletion(long)}: a dispatched {@code CREATE INDEX} would wait for a
   * set it is a member of, and the barrier would never return. That is the self-deadlock #6281 fixed on
   * the workers, rebuilt one pool over - measured as exactly that before this exemption existed.
   * <p>
   * Waiting for a PEER command would not be safe either, which is why the exemption is "on a pool thread" and not
   * "all but my own": the pool's queue is bounded, so a peer can be sitting behind this task in it with no thread
   * left to run it. What the barrier is actually for - the workers' open batches - is served by the per-worker
   * markers, which run either way. The pool is JVM-wide, so this also exempts a thread running ANOTHER database's
   * command; that is intended and rests on the same argument - see {@link AsyncCommandPool}'s POOL_THREAD javadoc.
   */
  private boolean hasPendingCommands() {
    return commandsInFlight.get() > 0 && !AsyncCommandPool.isPoolThread();
  }

  /** As {@link #hasPendingCommands()}, for the commands submitted up to {@code sequence} only (issue #11155). */
  private boolean hasPendingCommandsUpTo(final long sequence) {
    return !AsyncCommandPool.isPoolThread() && commandsInFlightSequences.floor(sequence) != null;
  }

  /**
   * Drops one in-flight command and wakes {@link #awaitCommands}: on every command, not only the last, because a barrier
   * waits for the commands submitted before it, which can all land while later ones are still running.
   */
  private void commandCompleted(final long sequence) {
    // The reverse of submitCommand's order (#11212): the count goes down BEFORE the sequence leaves the set, so a barrier
    // released by the set finds isProcessing(), which reads the count, already answering about this command as done
    commandsInFlight.decrementAndGet();
    commandsInFlightSequences.remove(sequence);
    synchronized (commandsLock) {
      commandsLock.notifyAll();
    }
  }

  /**
   * Waits for the commands dispatched to {@link AsyncCommandPool} within whatever is left of the caller's budget.
   * Runs BEFORE the per-worker markers of {@link #waitCompletion(long)}, because a command can itself submit async
   * record tasks and those have to end up behind the markers rather than in front of them.
   * <p>
   * Only the commands submitted up to the moment it starts (issue #11155): waiting for none to be in flight never ended
   * while another thread kept submitting commands. A command a worker schedules during the pass moves
   * the cascade count of every wait it descends from the work of (#11201), so that wait's next pass covers it.
   *
   * @return false when the budget ran out first, matching {@link #waitCompletion(long)}'s own contract.
   */
  private boolean awaitCommands(final long beginTime, final long timeout) {
    final long submittedBefore = commandSequence.get();
    while (hasPendingCommandsUpTo(submittedBefore)) {
      final long remaining = timeout - (System.currentTimeMillis() - beginTime);
      if (remaining <= 0)
        return false;
      synchronized (commandsLock) {
        if (!hasPendingCommandsUpTo(submittedBefore))
          return true;
        try {
          commandsLock.wait(Math.min(remaining, 500));
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
          return false;
        }
      }
    }
    return true;
  }

  /**
   * Captures the principal bound to the calling thread's {@link DatabaseContext} so it can be re-bound on the worker
   * thread before the command/query runs (GHSA-5j4x-3jfw-8xv3). Returns null in embedded/internal use where no user is
   * bound; the engine permission gates are then a no-op, preserving the prior behaviour for non-HTTP callers.
   */
  private SecurityDatabaseUser captureCurrentUser() {
    return CallerUser.current(database);
  }

  private static SecurityDatabaseUser submitterOf(final DatabaseAsyncTask task) {
    return task instanceof final DatabaseAsyncAbstractTask engineTask ? engineTask.getSubmitter() : null;
  }

  /** The task to queue in place of {@code task}, carrying the user bound to the calling thread. */
  private DatabaseAsyncTask withSubmitter(final DatabaseAsyncTask task) {
    final SecurityDatabaseUser user = captureCurrentUser();
    if (task instanceof final DatabaseAsyncAbstractTask engineTask) {
      engineTask.setSubmitter(engineTask.runsAsSubmitter() ? user : null);
      return task;
    }
    if (user == null)
      return task;

    final SubmittedAsyncTask submitted = new SubmittedAsyncTask(database, task);
    submitted.setSubmitter(user);
    return submitted;
  }

  @Override
  public void scanType(final String typeName, final boolean polymorphic, final DocumentCallback callback) {
    scanType(typeName, polymorphic, callback, null);
  }

  @Override
  public void scanType(final String typeName, final boolean polymorphic, final DocumentCallback callback,
                       final ErrorRecordCallback errorRecordCallback) {
    try {
      final DocumentType type = database.getSchema().getType(typeName);

      final List<Bucket> buckets = type.getBuckets(polymorphic);
      final CountDownLatch semaphore = new CountDownLatch(buckets.size());
      // #6467: shared across every bucket's task, so a bucket-level failure (I/O, corruption) is not silently
      // dropped: without it, the failing task's own exception went only to the (typically unset) executor-wide
      // onErrorCallback while completed() still counted the bucket down, so this method returned as if the whole
      // type had been scanned.
      final AtomicReference<Throwable> firstError = new AtomicReference<>();

      // ONE SCAN, ONE STOP (#14456): a callback that returns false ends the scan of the type, not only the scan of the
      // bucket it was reading. Each bucket is scanned by the worker that owns it, all of them at the same time, so without
      // this every other bucket went on delivering records to a callback that had already asked to stop. Shared by every
      // bucket task like firstError, so a task queued after the stop returns before it loads a page.
      final AtomicBoolean stopped = new AtomicBoolean();

      for (final Bucket b : buckets) {
        final int slot = getSlot(b.getFileId());
        scheduleTask(slot, new DatabaseAsyncScanBucket(semaphore, callback, errorRecordCallback, b, firstError, stopped), true,
            backPressurePercentage);
      }

      semaphore.await();

      // Rethrown here (rather than wrapped directly) so a RuntimeException is wrapped by the generic catch below
      // exactly like any other failure of this method, instead of nesting two DatabaseOperationExceptions with the
      // same message. An Error is deliberately NOT caught there (Error does not extend Exception) and so escapes
      // this method raw and unwrapped - the existing convention elsewhere in this class of never dressing up an
      // Error, kept intentionally rather than an oversight.
      final Throwable error = firstError.get();
      if (error instanceof final RuntimeException re)
        throw re;
      if (error instanceof final Error err)
        throw err;

    } catch (final Exception e) {
      throw new DatabaseOperationException(
          "Error on executing parallel scan of type '" + database.getSchema().getType(typeName) + "'", e);
    }
  }

  @Override
  public void transaction(final Database.TransactionScope txBlock) {
    transaction(txBlock, database.getConfiguration().getValueAsInteger(GlobalConfiguration.TX_RETRIES));
  }

  @Override
  public void transaction(final Database.TransactionScope txBlock, final int retries) {
    transaction(txBlock, retries, null, null);
  }

  @Override
  public void transaction(final Database.TransactionScope txBlock, final int retries, final OkCallback ok,
                          final ErrorCallback error) {
    transaction(txBlock, retries, ok, error, getSlot((int) transactionCounter.getAndIncrement()));
  }

  @Override
  public void transaction(final Database.TransactionScope txBlock, final int retries, final OkCallback ok,
                          final ErrorCallback error, final int slot) {
    scheduleTask(slot, new DatabaseAsyncTransaction(txBlock, retries, ok, error, captureCurrentUser()), true, backPressurePercentage);
  }

  @Override
  public void createRecord(final MutableDocument record, final NewRecordCallback newRecordCallback) {
    createRecord(record, newRecordCallback, null);
  }

  @Override
  public void createRecord(final MutableDocument record, final NewRecordCallback newRecordCallback,
                           final ErrorCallback errorCallback) {
    // the buckets, the partitioning and the defaults of now, as the create itself takes them (issue #16329)
    record.useCurrentType();
    final DocumentType type = record.getType();

    if (record.getIdentity() == null) {
      // NEW
      final boolean partitioned = type.getBucketSelectionStrategy() instanceof PartitionedBucketSelectionStrategy;
      if (partitioned)
        // The key a DEFAULT sets is part of the record's partition key (issue #14697). Applied here, as the create would apply it
        // (only on the properties the record does not carry, so the create applies nothing more), it picks the worker of the bucket
        // the record lands in, and an async update or delete of the record chained from the create's callback, routed by the new
        // RID, runs on that same worker after the create
        type.applyDefaultValues(record);

      final Bucket bucket = type.getBucketIdByRecord(record, false);
      final int slot = getSlot(bucket.getFileId());

      // The caller named no bucket: on a partitioned type the record is routed again by its key once the before-create listeners
      // ran, since one can still set the key (issue #14697). Other strategies keep the bucket picked here, so each worker keeps
      // writing its own buckets. Only a key a listener sets moves a record to another bucket than the one picked here, possibly one
      // another worker writes too: bucket ownership by slot is an affinity, not an invariant (async transactions and commands write
      // any bucket already). Concurrent inserts into one bucket take different insert slots, the commit merges them per slot, and a
      // batch that still conflicts is replayed by commitBatch (AsyncBatchCommitRetryTest)
      scheduleTask(slot, new DatabaseAsyncCreateRecord(record, bucket, newRecordCallback, errorCallback, partitioned), true,
          backPressurePercentage);

    } else
      throw new IllegalArgumentException("Cannot create a new record because it is already persistent");
  }

  @Override
  public void createRecord(final Record record, final String bucketName, final NewRecordCallback newRecordCallback) {
    createRecord(record, bucketName, newRecordCallback, null);
  }

  @Override
  public void createRecord(final Record record, final String bucketName, final NewRecordCallback newRecordCallback,
                           final ErrorCallback errorCallback) {
    final Bucket bucket = database.getSchema().getBucketByName(bucketName);
    final int slot = getSlot(bucket.getFileId());

    if (record.getIdentity() == null)
      // NEW
      scheduleTask(slot, new DatabaseAsyncCreateRecord(record, bucket, newRecordCallback, errorCallback), true,
          backPressurePercentage);
    else
      throw new IllegalArgumentException("Cannot create a new record because it is already persistent");
  }

  @Override
  public void updateRecord(final MutableDocument record, final UpdatedRecordCallback updateRecordCallback) {
    updateRecord(record, updateRecordCallback, null);
  }

  @Override
  public void updateRecord(final MutableDocument record, final UpdatedRecordCallback updateRecordCallback,
                           final ErrorCallback errorCallback) {
    if (record.getIdentity() != null) {
      // UPDATE
      final DatabaseAsyncUpdateRecord task = new DatabaseAsyncUpdateRecord(record, updateRecordCallback, errorCallback);
      final int pendingSlot = slotOfCallingWorkerHoldingPending(record.getIdentity(), null);
      if (pendingSlot >= 0)
        scheduleFromAnyThread(pendingSlot, task);
      else
        scheduleTask(getSlot(record.getIdentity().getBucketId()), task, true, backPressurePercentage);

    } else
      throw new IllegalArgumentException("Cannot updated a not persistent record");
  }

  @Override
  public void deleteRecord(final Record record, final DeletedRecordCallback deleteRecordCallback) {
    deleteRecord(record, deleteRecordCallback, null);
  }

  @Override
  public void deleteRecord(final Record record, final DeletedRecordCallback deleteRecordCallback,
                           final ErrorCallback errorCallback) {
    if (record.getIdentity() != null) {
      // DELETE
      final DatabaseAsyncDeleteRecord task = new DatabaseAsyncDeleteRecord(record, deleteRecordCallback, errorCallback);
      final int pendingSlot = slotOfCallingWorkerHoldingPending(record.getIdentity(), null);
      if (pendingSlot >= 0)
        scheduleFromAnyThread(pendingSlot, task);
      else
        scheduleTask(getSlot(record.getIdentity().getBucketId()), task, true, backPressurePercentage);

    } else
      throw new IllegalArgumentException("Cannot delete a not persistent record");
  }

  @Override
  @Deprecated
  public void newEdge(final Vertex sourceVertex, final String edgeType, final RID destinationVertexRID,
                      final boolean bidirectional,
                      final boolean light, final NewEdgeCallback callback, final Object... properties) {
    if (!bidirectional && database.getSchema().getType(edgeType) instanceof EdgeType type && type.isBidirectional())
      throw new IllegalArgumentException(GraphEngine.unidirectionalEdgeOnBidirectionalTypeMessage(edgeType));

    newEdge(sourceVertex, edgeType, destinationVertexRID, light, callback, properties);
  }

  @Override
  public void newEdge(final Vertex sourceVertex, final String edgeType, final RID destinationVertexRID,
                      final boolean light,
                      final NewEdgeCallback callback, final Object... properties) {
    if (sourceVertex == null)
      throw new IllegalArgumentException("Source vertex is null");

    if (destinationVertexRID == null)
      throw new IllegalArgumentException("Destination vertex is null");

    final boolean bidirectional = requireEdgeType(edgeType).isBidirectional();

    final int pendingSlot = slotOfCallingWorkerHoldingPending(sourceVertex.getIdentity(), destinationVertexRID);
    if (pendingSlot >= 0) {
      // AN ENDPOINT THE CALLING WORKER CREATED AND HAS NOT COMMITTED YET EXISTS ONLY IN ITS OPEN BATCH: THE WHOLE EDGE, BOTH SIDES, IS
      // CREATED THERE, AS CreateEdgeByKeysAsyncTask DOES. ROUTED BY THE BUCKETS, IT RAN ON A WORKER THAT CANNOT SEE THE VERTEX (issue
      // #15486), AND EVEN A SPLIT WOULD COMMIT THE OTHER SIDE ELSEWHERE, NAMING A VERTEX THIS BATCH MAY STILL ROLL BACK
      scheduleFromAnyThread(pendingSlot,
          new CreateEdgeAsyncTask(sourceVertex, destinationVertexRID, edgeType, properties, light, callback));
      return;
    }

    final int sourceSlot = getSlot(sourceVertex.getIdentity().getBucketId());
    final int destinationSlot = getSlot(destinationVertexRID.getBucketId());

    if (sourceSlot == destinationSlot || RID.linkOf(destinationVertexRID.getBucketId()) > 0)
      // BOTH VERTICES HAVE THE SAME SLOT, CREATE THE EDGE USING IT. SO HAS A VERTEX OF A LINKED DATABASE (#15819), WHOSE SIDE IS WRITTEN BY
      // THE COMMIT OF THE EDGE
      scheduleTask(sourceSlot,
          new CreateEdgeAsyncTask(sourceVertex, destinationVertexRID, edgeType, properties, light, callback), true,
          backPressurePercentage);
    else {
      // CREATE THE EDGE IN THE SOURCE VERTEX'S SLOT AND A CASCADE TASK TO ADD THE INCOMING EDGE FROM DESTINATION
      // VERTEX (THIS IS THE MOST EXPENSIVE CASE WHERE 2 TASKS ARE EXECUTED). EACH SLOT IS THE SINGLE WRITER OF ITS OWN
      // VERTICES, SO THE FIRST TASK WIRES ONLY THE OUT SIDE OF A BIDIRECTIONAL EDGE: IT USED TO WIRE BOTH, AND THE
      // CASCADE THEN APPENDED THE EDGE A SECOND TIME TO THE IN LIST OF THE DESTINATION (issue #12602)
      scheduleTask(sourceSlot, new CreateEdgeAsyncTask(sourceVertex, destinationVertexRID, edgeType, properties, light,
          bidirectional, (newEdge, createdSourceVertex, createdDestinationVertex) -> {
            if (bidirectional)
              wireIncomingSideOfCrossSlotEdge(newEdge, callback);
            else if (callback != null)
              callback.call(newEdge, createdSourceVertex, createdDestinationVertex);

          }), true, backPressurePercentage);
    }
  }

  /**
   * The second half of a cross-slot bidirectional edge, called from the callback of the task that created it on the worker of the
   * source's slot: the edge goes in the IN list of the vertex it ends at, on the worker that owns that vertex and only once the batch
   * that created the edge has committed. Appended before, the entry outlived a rollback of that batch and named an edge that was never
   * stored (issue #15856).
   * <p>
   * The vertex is the one the edge RECORD names, which an {@code @in} (or {@code @out}) among the properties makes another one than
   * the vertices given to {@code newEdge} (issue #12247): the slot is that vertex's, and the far end of the entry is the vertex the
   * record names as its source. A destination that turns out to belong to the calling worker is wired right here, in the same batch.
   */
  private void wireIncomingSideOfCrossSlotEdge(final Edge edge, final NewEdgeCallback callback) {
    final AsyncThread self = (AsyncThread) Thread.currentThread();
    final RID destination = edge.getIn();
    // NOT getSlot(): THE POOL OF A CLOSING DATABASE IS NOT PUBLISHED ANY MORE, WHILE ITS WORKERS STILL RUN WHAT WAS QUEUED
    final AsyncThread[] threads = executorThreads;
    if (threads != null && threads[(destination.getBucketId() & 0x7fffffff) % threads.length] == self) {
      database.getGraphEngine().connectIncomingEdge(destination, edge.getOut(), edge.getIdentity());
      if (callback != null)
        callback.call(edge, false, false);
    } else
      self.wireIncomingSideAfterCommit(edge, callback);
  }

  @Override
  public void newEdgeByKeys(final String sourceVertexType, final String sourceVertexKeyName,
                            final Object sourceVertexKeyValue,
                            final String destinationVertexType, final String destinationVertexKeyName,
                            final Object destinationVertexKeyValue,
                            final boolean createVertexIfNotExist, final String edgeType, final boolean bidirectional,
                            final boolean lightWeight,
                            final NewEdgeCallback callback, final Object... properties) {
    newEdgeByKeys(sourceVertexType, new String[]{sourceVertexKeyName}, new Object[]{sourceVertexKeyValue},
        destinationVertexType, new String[]{destinationVertexKeyName}, new Object[]{destinationVertexKeyValue},
        createVertexIfNotExist, edgeType, bidirectional, lightWeight, callback, properties);
  }

  @Override
  public void newEdgeByKeys(final String sourceVertexType, final String[] sourceVertexKeyNames,
                            final Object[] sourceVertexKeyValues, final String destinationVertexType,
                            final String[] destinationVertexKeyNames,
                            final Object[] destinationVertexKeyValues, final boolean createVertexIfNotExist,
                            final String edgeType,
                            final boolean bidirectional, final boolean lightWeight, final NewEdgeCallback callback,
                            final Object... properties) {

    if (sourceVertexKeyNames == null)
      throw new IllegalArgumentException("Source vertex key is null");

    if (sourceVertexKeyNames.length != sourceVertexKeyValues.length)
      throw new IllegalArgumentException("Source vertex key and value arrays have different sizes");

    if (destinationVertexKeyNames == null)
      throw new IllegalArgumentException("Destination vertex key is null");

    if (destinationVertexKeyNames.length != destinationVertexKeyValues.length)
      throw new IllegalArgumentException("Destination vertex key and value arrays have different sizes");

    if (createVertexIfNotExist) {
      // WHAT IS WRONG WITH THE SCHEMA IS REFUSED HERE: FOUND BY THE WORKER, IT WOULD ROLL BACK ITS WHOLE OPEN BATCH
      requireVertexKey(sourceVertexType, sourceVertexKeyNames);
      requireVertexKey(destinationVertexType, destinationVertexKeyNames);
      requireEdgeType(edgeType);

      scheduleFromAnyThread(KEY_CREATOR_SLOT,
          new CreateEdgeByKeysAsyncTask(sourceVertexType, sourceVertexKeyNames, sourceVertexKeyValues, destinationVertexType,
              destinationVertexKeyNames, destinationVertexKeyValues, edgeType, properties, lightWeight, callback,
              captureCurrentUser()));
      return;
    }

    final Iterator<Identifiable> sourceResult = database.lookupByKey(sourceVertexType, sourceVertexKeyNames,
        sourceVertexKeyValues);
    final Iterator<Identifiable> destinationResult = database.lookupByKey(destinationVertexType,
        destinationVertexKeyNames,
        destinationVertexKeyValues);

    final RID sourceRID = sourceResult.hasNext() ? sourceResult.next().getIdentity() : null;
    final RID destinationRID = destinationResult.hasNext() ? destinationResult.next().getIdentity() : null;

    if (sourceRID == null && destinationRID == null)
      throw new RecordNotFoundException(
          "Cannot find source and destination vertices with respectively key " + Arrays.toString(sourceVertexKeyNames) + "="
              + Arrays.toString(sourceVertexKeyValues) + " and " + Arrays.toString(destinationVertexKeyNames) + "="
              + Arrays.toString(destinationVertexKeyValues), null);
    if (destinationRID == null)
      throw new RecordNotFoundException(
          "Cannot find destination vertex with key " + Arrays.toString(destinationVertexKeyNames) + "=" + Arrays.toString(
              destinationVertexKeyValues), null);
    if (sourceRID == null)
      throw new RecordNotFoundException(
          "Cannot find source vertex with key " + Arrays.toString(sourceVertexKeyNames) + "=" + Arrays.toString(
              sourceVertexKeyValues), null);

    newEdge(sourceRID.asVertex(true), edgeType, destinationRID, lightWeight, callback, properties);
  }

  private EdgeType requireEdgeType(final String typeName) {
    // A vertex or document type used as edge type must fail with a clean schema error, not an internal ClassCastException
    // (issue #5194)
    if (!(database.getSchema().getType(typeName) instanceof EdgeType edgeType))
      throw new SchemaException("Type '" + typeName + "' is not an edge type");
    return edgeType;
  }

  private void requireVertexKey(final String typeName, final String[] keyNames) {
    final DocumentType type = database.getSchema().getType(typeName);
    if (!(type instanceof VertexType))
      throw new SchemaException("Type '" + typeName + "' is not a vertex type");
    LocalDatabase.requireKeyIndex(type, keyNames);
  }

  /**
   * Schedules a task on the worker of {@code slot}, from any thread, that worker included: the one worker that creates vertices by
   * key, or the worker that holds a record a task needs in its open batch. A callback running on that very worker cannot wait for
   * room in its own queue, only it drains that queue: when it is full, the head moves to the list the run loop executes first, once
   * the current task has unwound, and the task takes the freed slot at the tail. Parking the new task there instead would let it, and
   * every task it goes on to schedule, run ahead of what is already queued, a waitCompletion() marker included.
   */
  private void scheduleFromAnyThread(final int slot, final DatabaseAsyncTask task) {
    final AsyncThread[] threads = executorThreads;
    if (threads != null && slot < threads.length && threads[slot] == Thread.currentThread()) {
      final AsyncThread self = threads[slot];
      while (!scheduleTask(slot, task, false, 0)) {
        final DatabaseAsyncTask head = self.queue.poll();
        if (head != null)
          self.helpDeferredTasks.addLast(head);
      }
    } else
      scheduleTask(slot, task, true, backPressurePercentage);
  }

  /**
   * The slot of the calling thread when it is a worker of this executor whose open batch created {@code first} or {@code second}
   * (either may be {@code null}) and has not committed it yet, otherwise -1 (issue #15486).
   * <p>
   * Such a record exists only in that worker's transaction until the batch commits, so a task that reads or writes it must run there,
   * whatever worker the record's bucket is routed to: elsewhere the record is not found and the task fails, or is lost with the batch
   * it fails. It is the shape of a callback that goes on with the records its task created ({@code newEdgeByKeys} creating the
   * vertices on one worker for every bucket, since issue #14448). The calling worker is the only writer the record has before it
   * commits, so keeping the task there takes the record away from no other worker; a committed record keeps its bucket's worker.
   * <p>
   * Only the calling thread's own batch is visible here: a record a worker has not committed yet, handed to ANOTHER thread, still
   * cannot be used from there until it commits.
   */
  private int slotOfCallingWorkerHoldingPending(final RID first, final RID second) {
    if (!(Thread.currentThread() instanceof final AsyncThread self) || self.getOwner() != this)
      return -1;
    if (!isPendingInCurrentTransaction(first) && !isPendingInCurrentTransaction(second))
      return -1;

    final AsyncThread[] threads = executorThreads;
    if (threads != null)
      for (int i = 0; i < threads.length; ++i)
        if (threads[i] == self)
          return i;
    // A WORKER A SHRINKING setParallelLevel() RETIRED: IT TAKES NO NEW TASK, THE BUCKET'S WORKER IS ALL THERE IS
    return -1;
  }

  /** Whether the calling thread's open transaction created {@code rid} and has not committed it yet. */
  private boolean isPendingInCurrentTransaction(final RID rid) {
    if (rid == null || rid.getPosition() < 0)
      return false;
    final TransactionContext tx = database.getTransactionIfExists();
    return tx != null && tx.isActive() && tx.isCreatedInTransaction(rid);
  }

  @Override
  public void appendSamples(final String typeName, final long[] timestamps, final Object[]... columnValues) {
    final LocalTimeSeriesType tsType = (LocalTimeSeriesType) database.getSchema().getType(typeName);
    final TimeSeriesEngine engine = tsType.requireEngine(SecurityDatabaseUser.ACCESS.CREATE_RECORD);
    // CONVERTED AND HELD TO THE COLUMN CONSTRAINTS HERE, ON THE CALLER'S THREAD, LIKE EVERY OTHER SURFACE: A REFUSAL REACHES THE
    // CALLER INSTEAD OF STORING THE SAMPLE OR LOSING THE BATCH INSIDE THE WORKER (issue #10381)
    final TimeSeriesRowSource source = TimeSeriesStorableRows.requireStorable(database, tsType, engine, timestamps, columnValues);
    final int shardIdx = (int) (tsAppendCounter.getAndIncrement() % engine.getShardCount());
    final int slot = getSlot(shardIdx);
    scheduleTask(slot, new DatabaseAsyncAppendSamples(engine, shardIdx, source), true, backPressurePercentage);
  }

  @Override
  public void appendSamples(final String typeName, final TimeSeriesRowSource source) {
    final LocalTimeSeriesType tsType = (LocalTimeSeriesType) database.getSchema().getType(typeName);
    final TimeSeriesEngine engine = tsType.requireEngine(SecurityDatabaseUser.ACCESS.CREATE_RECORD);
    // A PRIMITIVE SOURCE IS HELD TO WHAT THE COLUMNS CAN STORE AND TO THE CONSTRAINTS THE TYPE DECLARES TOO: A TEXT OVER THE LIMIT
    // FAILED INSIDE THE WORKER WITH THE WHOLE BATCH, UNSEEN (issues #10381, #10487)
    TimeSeriesStorableRows.requireStorable(database, tsType, source);
    final int shardIdx = (int) (tsAppendCounter.getAndIncrement() % engine.getShardCount());
    final int slot = getSlot(shardIdx);
    scheduleTask(slot, new DatabaseAsyncAppendSamples(engine, shardIdx, source), true, backPressurePercentage);
  }

  /**
   * Test only API.
   */
  @Override
  public void kill() {
    final AsyncThread[] threads;
    synchronized (lifecycleLock) {
      // #6526 review: the workers a shrinking setParallelLevel() retired are alive and are NOT in the published
      // array, so reading executorThreads alone let kill() return having never touched them - and that is exactly
      // the case this class designs for, since awaitRetiredThreads() gives up after shutdownJoinTimeoutMs and
      // leaves whatever is still draining to finish in the background. Same treatment as shutdownThreadsLocked()
      // gives them on the close() path, for the same reason: a kill() is terminal, so nothing of this database may
      // still be running when it returns.
      threads = concat(executorThreads, retiringThreads.toArray(new AsyncThread[0]));
      if (threads.length == 0)
        return;
      // Unpublish first so concurrent callers stop targeting the about-to-die threads.
      executorThreads = null;
      for (int i = 0; i < threads.length; ++i)
        threads[i].forceShutdown = true;
    }
    // WAIT FOR SHUTDOWN, MAX 1S EACH - interrupt to wake threads from blocking queue poll
    for (int i = 0; i < threads.length; ++i)
      threads[i].interrupt();
    // Defer re-asserting the caller's interrupt status until every thread has been joined: setting
    // it mid-loop makes the next join() throw immediately, skipping the remaining threads.
    boolean interrupted = false;
    for (int i = 0; i < threads.length; ++i) {
      try {
        threads[i].join(1000);
      } catch (final InterruptedException e) {
        interrupted = true;
      }
      if (threads[i].isAlive())
        LogManager.instance()
            .log(this, Level.WARNING, "AsyncThread %s did not stop within 1s after kill()", threads[i].getName());
    }
    if (interrupted)
      Thread.currentThread().interrupt();
  }

  public void close() {
    // Commands dispatched to AsyncCommandPool hold this database and are not in any worker queue, so the worker
    // shutdown below does not reach them (issue #6303, item 3). Give them a bounded chance to finish first: a
    // command still running against a database that has just closed fails on every operation it attempts, which is
    // noise the caller cannot act on. Bounded by the same budget the worker join uses, and NOT fatal when it
    // expires - close() must never be the thing that hangs.
    if (!awaitCommands(System.currentTimeMillis(), shutdownJoinTimeoutMs))
      LogManager.instance().log(this, Level.WARNING,
          "%d asynchronous command(s) of database '%s' were still running after %d ms: closing anyway",
          null, commandsInFlight.get(), database.getName(), shutdownJoinTimeoutMs);

    shutdownThreads();
  }

  @Override
  public int getParallelLevel() {
    return parallelLevel;
  }

  /**
   * Resizes the worker pool <b>without taking the executor away from anybody else</b> (issue #6526, item 1).
   * <p>
   * This used to go through {@code createThreads()} - the exact full-pool teardown-and-respawn that #6511 removed
   * from the durability setters - and it is runtime-callable public API, so it kept both of that mechanism's
   * failure modes for an UNRELATED concurrent user of {@code database.async()} on the same database:
   * <ul>
   *   <li>{@code executorThreads} was nulled for the whole teardown, so a producer scheduling in that window got
   *   {@code DatabaseOperationException("Async executor has been shut down")} - indistinguishable from a genuine
   *   {@code close()}, and the #6505 production incident (a compaction hook crossing the WAL point of no return
   *   and fencing the database over a scheduling hiccup that had nothing to do with it);</li>
   *   <li>a worker whose queue was full refused the {@code FORCE_EXIT} marker within a second and was
   *   {@code interrupt()}ed, which unwound its in-flight task loudly and notified every task still queued on it as
   *   COMPLETED without ever running it - somebody else's writes, silently dropped.</li>
   * </ul>
   * Neither is inherent to changing the parallel level, and neither survives here. Growing keeps every existing
   * worker untouched and only starts the new ones. Shrinking publishes the truncated array FIRST - so the retired
   * workers stop receiving work while remaining perfectly able to finish what they already hold - and then retires
   * them by DRAINING: the {@code shutdown} flag plus a {@code FORCE_EXIT} at the tail of the queue, so everything
   * ahead of it still executes and the worker's batch transaction is committed by its own run loop on the way out.
   * There is no {@code interrupt()} on this path at all; that escalation belongs to {@code close()}, which is
   * terminal, and not to a resize, which is not.
   * <p>
   * <b>It waits for the retired workers, within a bounded budget</b> - so that when this call RETURNS, the pool it
   * reports is the pool that exists: the caller's own next {@code getSlot()} cannot land on a bucket another worker
   * is still writing, a second resize cannot reuse a position that is still occupied, and {@code getThreadCount()}
   * is not describing a fiction. It is bounded by {@code shutdownJoinTimeoutMs} and taken OUTSIDE
   * {@code lifecycleLock}, so a worker wedged inside user code delays neither a concurrent {@code close()} nor the
   * caller for ever; if the budget runs out the workers are left draining in the background, still visible to
   * {@link #waitCompletion(long)}, {@link #isProcessing()} and {@link #getStats()}, which is the honest outcome
   * rather than dropping their work to return on time.
   * <p>
   * <b>What that wait is NOT</b> (issue #6526 review round 6), because an earlier draft of this javadoc claimed it
   * and the claim was wrong: it does not give back the bucket exclusivity the teardown had. {@code getSlot()} maps a
   * bucket modulo the pool size and reads {@code executorThreads} lock-free, so the moment the truncated array is
   * published, a bucket that used to hash to a retired worker hashes to a survivor - and an UNRELATED producer,
   * which is not holding this lock and is not waiting for anything, routes there immediately while the retired
   * worker is still draining that same bucket's queued tasks. For the length of the drain those two workers can
   * write one bucket's pages, which is the contention {@code ThreadBucketSelectionStrategy} exists to prevent and
   * which {@code AsyncInsertTest} measures as MVCC conflicts. The wait bounds when the caller of THIS method
   * observes the overlap; it cannot bound when everybody else does.
   * <p>
   * That residual is accepted rather than closed, and the alternatives are why. Changing the pool size changes which
   * worker owns a bucket, so every resize has a handover, and there are only three ways to spend it: refuse the
   * producers for its duration (the teardown's answer - the "shut down" exception of #6505), drop what the retired
   * worker still holds (the teardown's other answer - somebody else's writes, silently), or let the two overlap
   * while the old work finishes. Only the third loses nothing, and what it costs is bounded, self-correcting and
   * already handled: an MVCC conflict on a migrating bucket, for the length of one drain, on a path that reports
   * through {@code onError} and retries. Closing it properly would mean blocking a producer inside
   * {@code scheduleTask()} until the previous owner of its bucket finished - a bounded wait on the lock-free hot
   * path that index-compaction hooks reach after {@code writeTransactionToWAL()}, which is exactly the shape of
   * failure #6505 was.
   * <p>
   * <b>Serialized against itself</b> by {@code resizeLock}, a FAIR lock held across the publish AND the wait.
   * Without that, a
   * second caller growing the pool back would fill the array positions the shrink just vacated while the old
   * workers for those positions are still draining, and the wait would guarantee nothing for the multi-caller case
   * it exists for. The residual is what survives the wait's own budget: if a retired worker is still draining when
   * {@code shutdownJoinTimeoutMs} runs out, the lock is released and a later grow can reuse its position while it
   * runs on. Bounded and loud (that timeout is logged at WARNING) rather than silent, and the alternative - waiting
   * without a bound - makes an administrative call hostage to a worker wedged in user code.
   * <p>
   * <b>What it does not do (issue #6534, mostly closed).</b> {@code quiesceWorkers()} now takes {@code resizeLock}
   * for its whole quiescence, not only the scheduling loop, so this method cannot publish a shrink - or a grow -
   * while a quiescence is in progress: either blocks on {@code resizeLock} until the other finishes. The residual
   * that survives is narrower than a plain race: a worker THIS resize retired and left draining past its own
   * {@code shutdownJoinTimeoutMs} budget (the paragraph above) is alive, off the published array, and not covered by
   * a quiescence that starts afterwards - the park task would land behind the exit marker already queued on it,
   * which would never run. That corner needs the wedged worker to finish or be {@code kill()}ed, not a lock.
   */
  @Override
  public void setParallelLevel(final int parallelLevel) {
    resizeLock.lock();
    try {
      final AsyncThread[] retired = resizeThreads(parallelLevel);
      if (retired != null)
        awaitRetiredThreads(retired);
    } finally {
      resizeLock.unlock();
    }
  }

  @Override
  public int getBackPressure() {
    return backPressurePercentage;
  }

  @Override
  public void setBackPressure(final int percentage) {
    this.backPressurePercentage = percentage;
  }

  @Override
  public int getCommitEvery() {
    return commitEvery;
  }

  @Override
  public void setCommitEvery(final int commitEvery) {
    // #4961: 0 would make every task fail with an ArithmeticException on count % commitEvery.
    if (commitEvery < 1)
      throw new IllegalArgumentException("commitEvery must be >= 1 (was " + commitEvery + ")");
    this.commitEvery = commitEvery;
  }

  @Override
  public int getThreadCount() {
    final AsyncThread[] threads = executorThreads;
    return threads != null ? threads.length : 0;
  }

  public static class DBAsyncStats {
    public long queueSize;
    public long scheduledTasks;
    /**
     * Workers a shrinking {@code setParallelLevel()} retired that are still running (issue #6526 review round 4).
     * <p>
     * Instantaneous, not monotonic - it goes back to zero as they finish - so it must be read as a gauge and never
     * as a counter. Zero almost always; briefly positive during a resize; PERSISTENTLY positive means a retired
     * worker is wedged inside user code and is never going to finish, which a resize deliberately never escalates
     * to an {@code interrupt()} the way a close does.
     */
    public long retiringWorkers;
    /**
     * Monotonic count of transaction boundaries forced by a durability-flag change (issue #6526, item 3). Climbing
     * while throughput drops is the signature of two callers flipping {@code setTransactionUseWAL()} /
     * {@code setTransactionSync()} against each other on one database: each flip closes the open batch of whatever
     * worker sees it next, so the batching degrades toward one commit per task.
     */
    public long forcedBoundaryCommits;
  }

  // Package-private test hook (#5072 review, point 4): rebuilds the worker pool so configuration
  // changes (e.g. ASYNC_OPERATIONS_QUEUE_SIZE) are picked up deterministically. Originally an
  // alternative to tests relying on setTransactionUseWAL()'s createThreads() side effect; #6509
  // removed that side effect, making this the only way to force a rebuild from a test.
  void recreateThreadsForTests() {
    createThreads(parallelLevel);
  }

  /**
   * The pool-preserving half of {@link #setParallelLevel(int)}: publishes the resized array and hands the retired
   * workers back to the caller to be waited for outside {@code lifecycleLock}.
   *
   * @return the workers this call retired, or {@code null} when nothing was retired (a grow, a no-op, or an
   *     executor that is already shut down).
   */
  private AsyncThread[] resizeThreads(final int requestedLevel) {
    final int newLevel = boundedParallelLevel(requestedLevel);

    synchronized (lifecycleLock) {
      final AsyncThread[] current = executorThreads;
      if (current == null) {
        // ALREADY CLOSED. Deliberately NOT resurrecting the pool: createThreads() would have, and a set of workers
        // brought back to life on a closed database is a worse answer than none - they would open transactions on
        // it and no close() is coming to drain them. Recording the level keeps getParallelLevel() honest about what
        // was asked for.
        this.parallelLevel = newLevel;
        return null;
      }

      if (newLevel == current.length) {
        this.parallelLevel = newLevel;
        return null;
      }

      // Set BEFORE constructing anything: AsyncThread's constructor sizes its queue as
      // ASYNC_OPERATIONS_QUEUE_SIZE / parallelLevel, so a new worker must see the new level, exactly as in
      // createThreads().
      this.parallelLevel = newLevel;

      if (newLevel > current.length) {
        // GROW: the existing workers are carried over by reference and never touched - no marker, no flag, no join.
        // Their queues stay whatever size they were sized at, which is the price of not disturbing them and is the
        // right one: re-sizing a live worker's queue would mean moving its queued tasks.
        final AsyncThread[] newThreads = Arrays.copyOf(current, newLevel);
        for (int i = current.length; i < newLevel; ++i) {
          newThreads[i] = new AsyncThread(database, i);
          newThreads[i].start();
        }
        this.executorThreads = newThreads;
        return null;
      }

      // SHRINK, in three ordered steps that a LOCK-FREE reader has to be able to walk through at any point.
      final AsyncThread[] retired = Arrays.copyOfRange(current, newLevel, current.length);

      // 1. REGISTER BEFORE UNPUBLISHING (#6526 review round 3, point 1). The reverse order - publish the smaller
      //    array, then add - leaves a window in which a retired worker is in NEITHER collection, and a getStats()
      //    or waitCompletion() reading the two in that window would miss its queue entirely. This way it is always
      //    in at least one, and the identity check both readers apply makes it count for exactly one. Registering
      //    before the stop request below matters for the same kind of reason: a worker that exits immediately must
      //    be removed by its own run loop AFTER it was added, or it would stay in the set for ever.
      for (final AsyncThread worker : retired)
        retiringThreads.add(worker);

      // 2. Publish the survivors, so by the time the tail is asked to stop, nothing can still choose it.
      this.executorThreads = Arrays.copyOf(current, newLevel);

      // 3. Ask the tail to stop.
      for (final AsyncThread worker : retired) {
        // RENAMED FIRST (#6526 review round 8). A worker is named after the slot it occupies, and a grow that lands
        // while this one is still draining past awaitRetiredThreads()'s budget starts a NEW worker on that same
        // index - two live threads of one database with an identical name, in the one situation an operator is
        // most likely to be reading a thread dump. The suffix keeps the prefix every existing test and log filter
        // matches on ("AsyncExecutor-<db>-"), so kill()'s "no thread of this database survives" assertion still
        // covers it, while saying which of the two is on its way out.
        worker.setName(worker.getName() + "-retiring");
        worker.shutdown = true;
        // Best effort and NON-blocking, unlike the close path's bounded offer plus interrupt. The marker only makes
        // an IDLE worker exit at once instead of on its next 500ms poll timeout; a worker whose queue is full does
        // not need it, since the flag is what ends the loop once the queue it is busy draining runs dry. Refusing
        // to interrupt here is the point: an interrupt would unwind the task in flight and drop the queued ones.
        worker.queue.offer(FORCE_EXIT);
      }
      return retired;
    }
  }

  /**
   * Waits, outside {@code lifecycleLock}, for the workers a shrink retired to finish draining. Never interrupts:
   * see {@link #setParallelLevel(int)}.
   */
  private void awaitRetiredThreads(final AsyncThread[] retired) {
    final long deadline = System.currentTimeMillis() + shutdownJoinTimeoutMs;
    boolean interrupted = false;

    for (final AsyncThread worker : retired) {
      if (worker == Thread.currentThread())
        // A worker lowering the parallel level from inside one of its own tasks would be joining ITSELF, which never
        // returns. Nothing in the engine does this - setParallelLevel() is an administrative call - but the method is
        // public API and a self-join is an unrecoverable hang, not a slow path.
        continue;

      final long remaining = deadline - System.currentTimeMillis();
      if (remaining <= 0)
        break;
      try {
        worker.join(remaining);
      } catch (final InterruptedException e) {
        interrupted = true;
        break;
      }
    }

    if (interrupted)
      Thread.currentThread().interrupt();

    // EVERY one that is still running, not just the first (#6526 review round 2, point 1). One line per worker is
    // what an operator needs to tell "one task is slow" from "the whole pool is wedged", and this method's whole
    // contract is that giving up is bounded and LOUD rather than silent - a break here made it loud about one.
    for (final AsyncThread worker : retired)
      // Self excluded here exactly as in the join loop (#6526 review round 8): a worker that retired its own slot
      // from inside one of its tasks is alive BECAUSE it is still executing the call that would print this line,
      // which is not the wedged worker this warning is about.
      if (worker != Thread.currentThread() && worker.isAlive())
        LogManager.instance().log(this, Level.WARNING,
            "Asynchronous worker %s did not finish draining within %dms of the parallel level being lowered: it "
                + "keeps running its queued tasks in the background and stays visible to waitCompletion()",
            worker.getName(), shutdownJoinTimeoutMs);
  }

  private void createThreads(int parallelLevel) {
    parallelLevel = boundedParallelLevel(parallelLevel);
    warnIfAboveMaximum(GlobalConfiguration.ASYNC_OPERATIONS_QUEUE_SIZE,
        database.getConfiguration().getValueAsInteger(GlobalConfiguration.ASYNC_OPERATIONS_QUEUE_SIZE), MAX_OPERATIONS_QUEUE_SIZE);

    // Build the new pool fully before publishing, so readers never observe a half-initialized
    // array. Synchronization on lifecycleLock serializes concurrent createThreads/shutdownThreads
    // calls (the prior version could NPE under concurrent GraphBatch users; see issue: heavy
    // parallel inserts triggered "Cannot store to object array because executorThreads is null").
    synchronized (lifecycleLock) {
      shutdownThreadsLocked();

      final AsyncThread[] newThreads = new AsyncThread[parallelLevel];
      this.parallelLevel = parallelLevel;
      for (int i = 0; i < parallelLevel; ++i) {
        newThreads[i] = new AsyncThread(database, i);
        newThreads[i].start();
      }

      this.executorThreads = newThreads;
    }
  }

  private int boundedParallelLevel(final int requested) {
    warnIfAboveMaximum(GlobalConfiguration.ASYNC_WORKER_THREADS, requested, MAX_WORKER_THREADS);
    return Math.max(1, Math.min(requested, MAX_WORKER_THREADS));
  }

  private void warnIfAboveMaximum(final GlobalConfiguration setting, final int requested, final int maximum) {
    if (requested > maximum)
      LogManager.instance().log(this, Level.WARNING, "Value %d of '%s' is above its maximum: using %d (database '%s')", null,
          requested, setting.getKey(), maximum, database.getName());
  }

  private void shutdownThreads() {
    synchronized (lifecycleLock) {
      shutdownThreadsLocked();
    }
  }

  // Caller must hold lifecycleLock.
  private void shutdownThreadsLocked() {
    final AsyncThread[] live = executorThreads;

    // #6526: the workers a shrinking setParallelLevel() retired are still draining and are NOT in the published
    // array, so closing only that array would leave them running on a database that is being torn down - and
    // DatabaseAsyncExecutorKillTest asserts no worker thread of the database outlives a kill(). Closed together
    // with the live ones, under the same terminal escalation: unlike a resize, a close does not have the option of
    // letting them finish.
    final AsyncThread[] toClose = concat(live, retiringThreads.toArray(new AsyncThread[0]));
    if (toClose.length == 0)
      return;

    // Unpublish first so concurrent readers stop seeing the about-to-die threads.
    executorThreads = null;

    // SET SHUTDOWN STATUS TO ALL THE THREADS
    for (int i = 0; i < toClose.length; ++i)
      toClose[i].shutdown = true;

    // #4954: the old untimed queue.put(FORCE_EXIT) under lifecycleLock hung database.close() (and
    // any later createThreads()/kill()) for as long as a busy worker with a full queue kept running
    // its current task. Bounded offer + interrupt on failure: the woken worker exits its loop and
    // notifies completed() on whatever it could not execute (see drainQueueNotifyingWaiters).
    boolean interrupted = false;
    for (int i = 0; i < toClose.length; ++i) {
      try {
        if (!toClose[i].queue.offer(FORCE_EXIT, 1, TimeUnit.SECONDS))
          toClose[i].interrupt();

        // WAIT FOR SHUTDOWN, MAX shutdownJoinTimeoutMs EACH (10S BY DEFAULT)
        toClose[i].join(shutdownJoinTimeoutMs);

        if (toClose[i].isAlive()) {
          // #5062 review r4 (point 1): a successful FORCE_EXIT offer sends no interrupt, but the
          // marker may have been consumed inside offerHelping, which only sets forceShutdown and
          // keeps looping to hand off the current follow-up: on a wedged peer's full queue the flag
          // is not re-checked until the stall backstop fires (up to ~60s). Escalate after the grace
          // period: the interrupt wakes the offer park, unwinds the task loudly (onError) and the
          // run loop exits on the flag.
          toClose[i].interrupt();
          toClose[i].join(shutdownJoinTimeoutMs);
        }
      } catch (final InterruptedException e) {
        interrupted = true;
      }
      if (toClose[i].isAlive())
        LogManager.instance()
            .log(this, Level.WARNING, "AsyncThread %s did not stop within %dms after shutdown (escalated to interrupt)",
                toClose[i].getName(), shutdownJoinTimeoutMs);
    }
    if (interrupted)
      Thread.currentThread().interrupt();
  }

  /** Identity search over a worker array, tolerating the null a closed executor publishes. */
  private static boolean contains(final AsyncThread[] threads, final AsyncThread worker) {
    if (threads != null)
      for (int i = 0; i < threads.length; ++i)
        if (threads[i] == worker)
          return true;
    return false;
  }

  /**
   * Concatenates the live worker array (possibly null on an already-closed executor) with the retiring ones.
   */
  private static AsyncThread[] concat(final AsyncThread[] live, final AsyncThread[] retiring) {
    if (live == null)
      return retiring;
    if (retiring.length == 0)
      return live;
    final AsyncThread[] all = Arrays.copyOf(live, live.length + retiring.length);
    System.arraycopy(retiring, 0, all, live.length, retiring.length);
    return all;
  }

  /**
   * Every worker that can still be holding tasks of this executor: the published pool plus whatever a shrinking
   * {@link #setParallelLevel(int)} retired and left draining (issue #6526, item 1). Returns {@code null} exactly
   * when the executor is closed AND nothing is draining, which is the "nothing to wait for" answer the callers
   * already knew how to handle.
   */
  private AsyncThread[] allThreads() {
    final AsyncThread[] live = executorThreads;
    if (retiringThreads.isEmpty())
      return live;

    // ONLY THE ONES STILL RUNNING. A worker removes itself from the set in its own finally, after its final queue
    // drain, so there is a brief window in which a finished worker is still registered - and handing it to
    // waitCompletion() would let a marker land in a queue nobody is going to poll again, which the caller pays for
    // as its whole timeout budget. The residual race (alive here, finished by the time the marker is offered) is the
    // same one the published array has always had, and waitCompletion()'s own isAlive() re-check covers the common
    // half of it.
    final List<AsyncThread> stillRunning = new ArrayList<>(retiringThreads.size());
    for (final AsyncThread retiring : retiringThreads)
      // Alive, and not already in the published array: same unsynchronized-pair window getStats() names, closed the
      // same way (see resizeThreads()'s ordered shrink). A duplicate here would only cost waitCompletion() a second
      // marker on one worker, but there is no reason to hand it one.
      if (retiring.isAlive() && !contains(live, retiring))
        stillRunning.add(retiring);

    final AsyncThread[] all = concat(live, stillRunning.toArray(new AsyncThread[0]));
    return all.length == 0 ? null : all;
  }

  @Override
  public void onOk() {
    if (onOkCallback != null) {
      try {
        onOkCallback.call();
      } catch (final Exception e) {
        LogManager.instance().log(this, Level.SEVERE, """
            Error on invoking onOk() callback for asynchronous operation \
            %s""", e, this);
      }
    }
  }

  @Override
  public void onError(final Throwable e) {
    if (onErrorCallback != null) {
      try {
        onErrorCallback.call(e);
      } catch (final Throwable e1) {
        // AN ERROR TOO: THE WORKER THAT REPORTS HERE HAS MORE TO DO (#15856)
        LogManager.instance()
            .log(this, Level.SEVERE, "Error on invoking onError() callback for asynchronous operation %s", e1, this);
      }
    }
  }

  /**
   * Schedule a task to be executed by parallel executors.
   *
   * @param slot              slot id
   * @param task              task to schedule
   * @param waitIfQueueIsFull true to wait in case the queue is full, otherwise false
   * @return true if the task has been scheduled, otherwise false
   */
  public boolean scheduleTask(final int slot, final DatabaseAsyncTask task, final boolean waitIfQueueIsFull,
                              final int applyBackPressureOnPercentage) {
    // #11201: BEFORE the task can reach a queue, where a worker may poll it at once
    final DatabaseAsyncTask submitted = withSubmitter(task);
    submitted.setRootEpoch(rootEpochOfCurrentThread());
    return scheduleTask(slot, submitted, waitIfQueueIsFull, applyBackPressureOnPercentage, 0);
  }

  /**
   * @param attempt how many times the dead-worker retry a few lines down has already recursed. Capped at 3 for the
   * same reason {@link AsyncThread#drainQueueNotifyingWaiters()}'s sibling retry is (code review, symmetry pass):
   * the doc comment there argues only one "current" live {@link #executorThreads} array can ever be racing at a
   * time, which bounds this in practice, but nothing STRUCTURALLY stopped it before this cap - a future change to
   * the resize/lifecycle locking that weakened that invariant would have turned this into silent unbounded stack
   * growth instead of the fast, loud failure a cap gives it.
   */
  private boolean scheduleTask(int slot, final DatabaseAsyncTask task, final boolean waitIfQueueIsFull,
                                final int applyBackPressureOnPercentage, final int attempt) {
    try {
      if (slot == -1)
        slot = getBestSlot();

      final AsyncThread[] threads = executorThreads;
      if (threads == null)
        throw new DatabaseOperationException(
            "Async executor has been shut down; cannot schedule asynchronous task " + task);

      if (slot >= threads.length)
        // #6526: getSlot() maps its value modulo the pool size it read, and the pool can SHRINK between that read
        // and this one - before, the array was nulled for the whole resize, so this race surfaced as the "shut
        // down" exception above; now the array stays live and a stale slot index would be an
        // ArrayIndexOutOfBoundsException instead.
        //
        // A FALLBACK, NOT A RE-DERIVATION (#6526 review, point 3): (value % oldLength) % newLength is not
        // (value % newLength) in general - value 7 over a pool that went from 5 to 3 lands on 2 here and on 1 from
        // a fresh getSlot(). All this owes the caller is a valid live worker instead of an exception, and the task
        // is one whose bucket pinning was decided against a pool that no longer exists; the next task for the same
        // bucket asks getSlot() again and gets the stable answer.
        slot %= threads.length;

      final AsyncThread target = threads[slot];
      final BlockingQueue<DatabaseAsyncTask> queue = target.queue;

      if (applyBackPressureOnPercentage > 0) {
        final int queueFullAt = queueFullPercentage(queue);

        if (queueFullAt >= applyBackPressureOnPercentage)
          // TODO: VARIABLE SLEEP TIME BASED ON HOW MUCH THE QUEUE IS FULL
          Thread.sleep(queueFullAt);
      }

      final boolean scheduled;
      if (queue.offer(task))
        scheduled = true;
      else if (waitIfQueueIsFull) {
        offerWaiting(target, slot, task, applyBackPressureOnPercentage);
        scheduled = true;
      } else
        scheduled = false;

      if (scheduled) {
        // NOTE (#5081 review): remove(Object) on the Disruptor queue is an O(n) whole-queue-locking scan.
        // Acceptable ONLY because this undo runs on the rare dead-worker post-shutdown race - it must never
        // migrate onto the steady-state scheduling path.
        //
        // `target.shutdown`, not only `!target.isAlive()` (issue #7841). `shutdown` is set BEFORE
        // resizeThreads()/shutdownThreadsLocked() offer FORCE_EXIT to this worker's queue (both under
        // lifecycleLock), while the worker stays alive for as long as it takes to drain whatever was ahead of
        // FORCE_EXIT and then run drainQueueNotifyingWaiters() on whatever landed behind it - which is exactly
        // where an offer racing behind FORCE_EXIT is silently dropped (completed() with no execute()) while
        // isAlive() answers true the whole time. #5062 review r3 (point 2) called the isAlive()-only check
        // "best-effort, not total" for precisely this reason; checking shutdown too closes the window a
        // shrink (rather than a terminal close) can open, which is the one a producer pinned to a single
        // bucket can hit on every resize (aProducerPinnedToOneBucketKeepsWorkingAcrossAShrink).
        if ((target.shutdown || !target.isAlive()) && removeQuietly(queue, task)) {
          // The task never got a chance to run on this worker. As documented on scheduleTask()'s only other
          // caller of getBestSlot() (#6526 review round 7), a "shut down" exception here must mean a genuine
          // terminal close, never an ordinary resize - so retry against whatever pool is live right now
          // instead of failing the caller or losing the task. getBestSlot() throws the same exception this
          // call used to throw directly when the retry finds no pool left, so a genuine close is still
          // reported exactly as before. #5062 review r4 (point 4): completed() is deliberately NOT invoked on
          // the removed task here - the scheduling caller is still on the stack, so no waiter can be parked on
          // it yet, and the retry either runs it or reports the same terminal failure directly.
          // attempt >= 2, not 3 (code review): this check runs AFTER an attempt already failed, so it gates
          // the NEXT one - attempt 0 failing recurses to 1, 1 failing recurses to 2, 2 failing throws here,
          // for 3 total tries (the initial call plus two retries). >= 3 would have allowed a fourth, one more
          // than drainQueueNotifyingWaiters()'s sibling loop actually runs, despite both being written to the
          // same "3 attempts" intent.
          if (attempt >= 2)
            throw new DatabaseOperationException(
                "Async executor has been shut down; cannot schedule asynchronous task " + task);
          return scheduleTask(-1, task, waitIfQueueIsFull, applyBackPressureOnPercentage, attempt + 1);
        }
        counterScheduledTasks.incrementAndGet();
        if (isCurrentThreadOneOfMyWorkers())
          // A CASCADE: waitCompletion() has to go around again for it (#11155), when it descends from that wait's own work
          // (#11201)
          countCascade(task.getRootEpoch());
      }
      return scheduled;

    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new DatabaseOperationException("Error on executing asynchronous task " + task);
    }
  }

  private static boolean removeQuietly(final BlockingQueue<DatabaseAsyncTask> queue, final DatabaseAsyncTask task) {
    try {
      return queue.remove(task);
    } catch (final UnsupportedOperationException e) {
      // #5066: DEFENSIVE ONLY - both shipped queue impls ('standard' ArrayBlockingQueue and 'fast'
      // DisruptorBlockingQueue) support remove(Object) now that 'fast' no longer maps to
      // PushPullBlockingQueue. If a future impl lacks remove, the offer cannot be undone: a task
      // that landed right after a dead worker's final drain stays queued with completed() never
      // fired, and the WARNING below gives operators the reason should a waiter hang.
      LogManager.instance()
          .log(DatabaseAsyncExecutorImpl.class, Level.WARNING,
              "Asynchronous task %s was scheduled on a worker that already shut down and cannot be removed from its "
                  + "'fast' queue: its completion will never be notified. Use the 'standard' async queue implementation "
                  + "to close this window", task);
      return false;
    }
  }

  /**
   * Back-pressure gauge: how full the queue is, as a 0-100 percentage.
   * <p>
   * #5081 review: {@code remainingCapacity()} and {@code size()} are read ONCE each into locals so the
   * numerator and denominator are computed from the same pair - the previous inline form called each twice,
   * and on the 'fast' {@link com.conversantmedia.util.concurrent.DisruptorBlockingQueue} the two are
   * weakly-consistent estimates, so a full-then-drained race between the calls could yield a zero
   * denominator ({@code ArithmeticException}). {@code Math.max(1, ...)} guards the divide regardless.
   * <p>
   * On the guarded {@code remaining=0, size=0} snapshot this returns 100 ("full"), not 0: an ambiguous
   * estimate biases toward MORE back-pressure for that one iteration, self-correcting on the next re-read.
   */
  // Package-visible for AsyncFastQueueShutdownUndoTest, which feeds a fake queue reporting the racy 0/0
  // snapshot the real TOCTOU cannot be forced to produce deterministically.
  static int queueFullPercentage(final BlockingQueue<DatabaseAsyncTask> queue) {
    final int remaining = queue.remainingCapacity();
    final int size = queue.size();
    return 100 - (remaining * 100 / Math.max(1, remaining + size));
  }

  /**
   * Blocks until the task is enqueued on the target worker's currently full queue (#4953).
   * <p>
   * Two behaviors depending on the calling thread:
   * <ul>
   *   <li><b>Worker of this executor (e.g. the cross-slot incoming-edge follow-up in newEdge):</b>
   *   the worker drains tasks from its OWN queue into a parked list while it waits (see
   *   {@code offerHelping}). Two workers cross-scheduling into each other's full queues
   *   (bidirectional edge load) formed a wait cycle the old head-identity stall detector could only
   *   break by throwing, which rolled back the worker's whole in-flight commit batch and silently
   *   dropped the follow-up. Draining frees the slot the peer is parked on, so the cycle resolves
   *   without throwing; if the deferral budget runs out the worker falls through to the bounded
   *   wait below.</li>
   *   <li><b>Any other producer:</b> waits in windows of {@code checkForStalledQueuesMaxDelay} and
   *   throws if the target worker completed no task over
   *   {@code STALLED_CROSS_SLOT_NO_PROGRESS_WINDOWS} consecutive windows while itself being
   *   parked handing a task to another queue (a genuine scheduling cycle beyond the helping budget),
   *   after the worker died, or - the backstop for a worker wedged inside user code - after
   *   {@code STALLED_NO_PROGRESS_WINDOWS} consecutive windows with zero completed tasks. A worker
   *   merely busy on a single slow task no longer trips the detector: the old code compared the
   *   identity of the queue head across two windows, so any head task running longer than 2x the
   *   delay made innocent producers throw.</li>
   * </ul>
   */
  private void offerWaiting(final AsyncThread target, final int slot, final DatabaseAsyncTask task,
                            final int applyBackPressureOnPercentage) throws InterruptedException {
    final AsyncThread self =
        Thread.currentThread() instanceof AsyncThread worker && worker.getOwner() == this ? worker : null;

    if (self != null && offerHelping(self, target, task))
      return;

    final BlockingQueue<DatabaseAsyncTask> queue = target.queue;
    final boolean prevWaiting = self != null && self.waitingCrossSlotOffer;
    if (self != null)
      self.waitingCrossSlotOffer = true;
    try {
      long observedCompleted = target.completedTaskCount;
      int windowsWithoutProgress = 0;
      while (!queue.offer(task, checkForStalledQueuesMaxDelay, TimeUnit.MILLISECONDS)) {
        if (!target.isAlive())
          throw new DatabaseOperationException(
              "Async executor has been shut down; cannot schedule asynchronous task " + task);

        final long nowCompleted = target.completedTaskCount;
        if (nowCompleted == observedCompleted) {
          ++windowsWithoutProgress;

          if (target.waitingCrossSlotOffer) {
            // NO TASK COMPLETED OVER N CONSECUTIVE WINDOWS WHILE THE WORKER IS ITSELF PARKED HANDING
            // A TASK TO ANOTHER QUEUE. #5062 review r3 (point 1): a single flat window used to throw
            // here, but a budget-exhausted worker whose peer is merely busy on one slow task shows
            // exactly that signature for a moment: require enough windows to outlive a slow peer.
            if (windowsWithoutProgress >= STALLED_CROSS_SLOT_NO_PROGRESS_WINDOWS)
              throw new DatabaseOperationException("Asynchronous queue " + slot
                  + " is stalled. This could happen when an asynchronous task schedules more asynchronous tasks");

            // #5062 review r2 (point 1): a worker wedged inside user code (infinite loop or blocking
            // call in a task's execute()/callback) never sets waitingCrossSlotOffer, so without this
            // backstop the producer would hang here forever. Much longer than the old 2-window
            // head-identity detector and progress-gated, so a single slow task does not trip it.
          } else if (windowsWithoutProgress >= STALLED_NO_PROGRESS_WINDOWS)
            throw new DatabaseOperationException(
                "Asynchronous queue " + slot + " is stalled: no task completed in the last " + (
                    STALLED_NO_PROGRESS_WINDOWS * checkForStalledQueuesMaxDelay)
                    + " ms while its queue stayed full. The worker may be blocked inside a user task or callback");
        } else {
          windowsWithoutProgress = 0;
          observedCompleted = nowCompleted;
        }

        if (applyBackPressureOnPercentage > 0) {
          final int queueFullAt = queueFullPercentage(queue);
          Thread.sleep(100 + (4L * queueFullAt));
        }
      }
    } finally {
      if (self != null)
        self.waitingCrossSlotOffer = prevWaiting;
    }
  }

  /**
   * Help-while-waiting loop (#4953): the calling worker keeps draining its own queue while it waits
   * for space on the target queue, so two workers cross-scheduling into each other's full queues
   * free the slot the peer is parked on and the cycle resolves on its own. Polled tasks are NOT
   * executed here: this worker is suspended mid-execute() of its current task, and a nested
   * execution could commit or roll back that task's partial writes, breaking per-task atomicity
   * (#5062 review, point 1). They are parked in {@code helpDeferredTasks} and run by the run loop,
   * in poll order, once the current task unwinds; that is also after the hand-off, so a parked
   * waitCompletion() marker cannot fire before the current task's follow-up has been scheduled.
   * <p>
   * The parked backlog is capped at the queue capacity: past it the method gives up (returns false)
   * and the caller falls back to the bounded wait with stall detection, restoring queue-full
   * backpressure on producers. A cheap-trigger liveness detector is deliberately absent: over short
   * horizons a target busy on a legitimately slow task is indistinguishable from a wedged one, and
   * throwing out of a worker mid-task rolls back its commit batch and drops the follow-up, which is
   * the exact #4953 defect. Two bounded escapes exist nevertheless (#5062 review r6): with an EMPTY
   * own queue the deferral budget can never grow, so a wedged-alive peer is covered by the same
   * progress-gated {@code STALLED_NO_PROGRESS_WINDOWS} backstop as the producer path, failing the
   * hand-off loudly (onError + batch rollback; the worker itself survives and keeps serving its
   * queue) instead of spinning forever; and once {@code forceShutdown} is observed the hand-off is
   * abandoned immediately, so close() does not sit out the grace period waiting for the interrupt
   * escalation.
   *
   * @return true if the task was handed to the target queue, false if the deferral budget is
   * exhausted and the caller must fall back to the bounded wait of {@code offerWaiting}.
   */
  private boolean offerHelping(final AsyncThread self, final AsyncThread target, final DatabaseAsyncTask task)
      throws InterruptedException {
    final boolean prevWaiting = self.waitingCrossSlotOffer;
    self.waitingCrossSlotOffer = true;
    try {
      long observedCompleted = target.completedTaskCount;
      long windowStart = System.currentTimeMillis();
      int windowsWithoutProgress = 0;
      long lastProgressAt = System.currentTimeMillis();
      while (true) {
        // #5062 review r6 (point 2): consuming FORCE_EXIT below only sets the flag; keeping the
        // hand-off alive on a possibly wedged peer would make close() pay the whole grace period
        // before the interrupt escalation. Dropping the follow-up loudly at shutdown is fine - the
        // workers are dying - and matches the target-dead branch below.
        if (self.forceShutdown)
          throw new DatabaseOperationException(
              "Async executor has been shut down; cannot schedule asynchronous task " + task);

        // SHORT WINDOW WHEN THERE IS OWN WORK TO DRAIN, LONGER WHEN IDLE TO AVOID SPINNING. THE 1MS
        // WINDOW IS INTENTIONALLY AGGRESSIVE: EVERY ITERATION FREES A SLOT THE PARKED PEER MAY BE
        // WAITING ON, AND THE LOOP IS BOUNDED BY THE DEFERRAL BUDGET BELOW
        final long window = self.queue.isEmpty() ? 100 : 1;
        if (target.queue.offer(task, window, TimeUnit.MILLISECONDS))
          return true;

        if (!target.isAlive())
          throw new DatabaseOperationException(
              "Async executor has been shut down; cannot schedule asynchronous task " + task);

        // #5062 review r6 (point 1): with an empty own queue the deferral budget below never grows,
        // so a wedged-alive peer would spin this loop forever, silently losing both workers in
        // normal operation. Same progress-gated bound as the producer-side wedged backstop; only the
        // long, conservative count is used because aborting the hand-off costs the current task's
        // batch (onError + rollback) - a peer parked on a slow chain is outlived as long as its
        // individual tasks stay under STALLED_NO_PROGRESS_WINDOWS windows.
        final long now = System.currentTimeMillis();
        if (now - windowStart >= checkForStalledQueuesMaxDelay) {
          final long nowCompleted = target.completedTaskCount;
          if (nowCompleted == observedCompleted) {
            if (++windowsWithoutProgress >= STALLED_NO_PROGRESS_WINDOWS)
              // Report the MEASURED span since the last observed progress (#5072 review): at tiny
              // configured delays each iteration is floored by the offer window, so the nominal
              // windows-x-delay product would understate it - and measuring from the last progress (not
              // the first no-progress window) covers the full span, matching the 12-window trip.
              throw new DatabaseOperationException(
                  "Asynchronous queue of " + target.getName() + " is stalled: no task completed in the last " + (
                      now - lastProgressAt)
                      + " ms while handing off a cross-slot task. The worker may be blocked inside a user task or callback");
          } else {
            windowsWithoutProgress = 0;
            observedCompleted = nowCompleted;
            lastProgressAt = now;
          }
          windowStart = now;
        }

        if (self.helpDeferredTasks.size() >= self.queueCapacity)
          // DEFERRAL BUDGET EXHAUSTED: STOP EXTENDING THE OWN QUEUE AND FALL BACK TO THE BOUNDED WAIT
          return false;

        final DatabaseAsyncTask own = self.queue.poll();
        if (own == null)
          continue;

        if (own == FORCE_EXIT)
          // GRACEFUL SHUTDOWN REQUESTED WHILE HELPING: THE MARKER IS CONSUMED HERE AND IT IS THE
          // forceShutdown FLAG (NOT THE MARKER) THAT DRIVES THE EXIT - THE NEXT LOOP ITERATION BAILS
          // OUT AT THE TOP, THE CURRENT TASK UNWINDS LOUDLY AND THE RUN LOOP STOPS ON THE FLAG, SO
          // shutdownThreadsLocked'S BOUNDED join() COMPLETES WITHOUT THE INTERRUPT ESCALATION
          self.forceShutdown = true;
        else
          self.helpDeferredTasks.addLast(own);
      }
    } finally {
      self.waitingCrossSlotOffer = prevWaiting;
    }
  }

  public int getSlot(final int value) {
    final AsyncThread[] threads = executorThreads;
    if (threads == null)
      throw new DatabaseOperationException("Async executor has been shut down");
    return (value & 0x7fffffff) % threads.length;
  }

  /**
   * Whether the calling thread is one of THIS executor's own workers.
   * <p>
   * The question {@link #waitCompletion()} cannot survive being asked from inside the executor: it enqueues a marker
   * on every worker - the caller's own included - and then blocks until each one has run, and the only consumer of a
   * worker's queue is that worker. A worker that calls it parks on a marker nobody can ever dequeue, and is lost for
   * the life of the process (issue #6281 review). Same test as {@code offerWaiting}'s: the owner check matters
   * because a second database's workers are threads of the same class but not of this executor.
   */
  public boolean isCurrentThreadOneOfMyWorkers() {
    return isOneOfMyWorkers(Thread.currentThread());
  }

  /** Whether {@code thread} is a worker of this executor, the same test as {@link #isCurrentThreadOneOfMyWorkers()}. */
  public boolean isOneOfMyWorkers(final Thread thread) {
    return thread instanceof AsyncThread worker && worker.getOwner() == this;
  }

  /**
   * True while the calling thread holds a {@link #quiesceWorkers() quiescence}: every worker is parked with its transaction batch
   * committed, and stays so until the quiescence is released. Not the case for a quiescence of an executor with no workers, which takes
   * no lock because there is nothing to park.
   */
  public boolean isQuiescedByCurrentThread() {
    return quiesceLock.isHeldByCurrentThread();
  }

  /**
   * Parks every worker of this executor with its transaction batch committed, and does not return until each one has
   * CONFIRMED it (issue #6303, item 2).
   * <p>
   * This is what an index build needs and what {@link com.arcadedb.database.DatabaseInternal#waitForAsyncCompletion()}
   * alone cannot give it. The barrier answers about the PAST - everything submitted before it has run and been
   * committed - which is the half that makes the scan see what the async side already wrote. It says nothing about
   * the future: the instant it returns, a worker is free to take the next task and write records the in-progress scan
   * will not see, and which staged no entry for an index that did not exist when they were saved.
   * <p>
   * {@code BucketIndexBuilder} used to reach for the second half with a pause task per worker, scheduled and
   * forgotten - the return value of {@code scheduleTask} discarded, nothing awaited. A task already queued ahead of
   * that pause therefore ran DURING the build, and the pause tasks did not commit, so a worker could also park
   * holding records nobody could see. Both halves are closed here: the park task commits first (see
   * {@link DatabaseAsyncParkWorker}), and this waits for every worker to say it is parked before returning.
   * <p>
   * <b>Reentrant, and serialized between threads.</b> A nested quiescence on the same thread - {@code REBUILD INDEX}
   * quiescing and then calling a builder that quiesces again - rides on the outer one rather than scheduling park
   * tasks behind workers that are already parked and could never run them. A second THREAD waits its turn, which
   * makes concurrent index builds on one database serial instead of deadlocked.
   * <p>
   * <b>Refused from one of this executor's own workers</b>, for the same reason the barrier is: the park task would be
   * enqueued on the caller's own queue, and the only consumer of that queue is the caller. Since #6303 no engine path
   * gets here that way - an async-dispatched command runs on {@link AsyncCommandPool}, not on a worker - so this is
   * the backstop for anything that reaches it anyway.
   *
   * @return a handle that releases the workers when closed. Never null; a database whose executor has no workers gets
   *     a handle that does nothing, which is the correct answer rather than a special case at every call site.
   *
   * @throws NeedRetryException when called from one of this executor's own workers, or when a worker did not park
   *     within {@link #quiesceTimeoutMillis()}. Retryable rather than fatal: what it reports is a worker still busy,
   *     and the alternative - building the index anyway - is the silently incomplete index of #6281.
   */
  public AsyncQuiesce quiesceWorkers() {
    if (isCurrentThreadOneOfMyWorkers())
      throw new NeedRetryException(
          "Cannot quiesce the asynchronous executor of database '" + database.getName()
              + "' from one of its own worker threads: the park it schedules on every worker would include this one, "
              + "and only this thread drains its queue. Run the operation outside the asynchronous executor");

    if (executorThreads == null || executorThreads.length == 0)
      // NOTHING TO PARK, and the lock is deliberately NOT taken for it. Holding it here would make a nested
      // quiescence short-circuit on hold count and hand back another no-op - so if workers came into existence in
      // between, the nested call would leave them running under a scan. Not locking makes that nested call a fresh
      // outer one that parks them properly.
      //
      // The way that USED to happen was a concurrent setParallelLevel() on a shut-down executor, which went through
      // createThreads() and cheerfully respawned a pool on a closed database. #6526 removed it: resizeThreads()
      // records the requested level and returns rather than resurrecting anything, and LocalDatabase assigns its
      // `async` field exactly once per instance, so a null-or-empty executorThreads read here is now terminal
      // (#6526 review round 7). The defence stays because it costs nothing and the property it relies on lives in
      // another class.
      //
      // The residual that is NOT closed, named rather than papered over: workers created after this check - a GROW
      // racing the scan - are not parked by THIS quiescence either. Closing that needs the executor's creation
      // gated on the quiescence, which is a lock on the async lifecycle path for a window an index build has to
      // race a pool resize to reach - out of scope here, and the same window the barrier of #6281 has always had.
      return new HeldQuiesce(null, false);

    // Every failure path below releases it in the finally; success hands it to the HeldQuiesce, whose close() releases it
    // noopengrep: lock-not-released-in-finally - held past this method by the returned HeldQuiesce
    quiesceLock.lock();
    if (quiesceLock.getHoldCount() > 1)
      // ALREADY QUIESCED BY THIS THREAD: the workers are parked, and re-parking them is what would hang.
      return new HeldQuiesce(null, true);

    boolean handedOver = false;
    // Declared out here so the finally can release whatever DID park when the quiescence fails halfway - a worker
    // parked on a latch nobody will ever count down is lost until the database closes, which is a worse outcome than
    // the failure that got us there.
    CountDownLatch release = null;

    // HELD FOR THE WHOLE QUIESCENCE (issue #6534), not just the scheduling loop below. A shrinking
    // setParallelLevel() also holds this lock across its own publish-and-wait, so as long as this method holds it
    // too, no worker this quiescence is about to snapshot can be retired - or created by a concurrent grow - between
    // the read of executorThreads and the moment every one of them has confirmed parked:
    // <ul>
    //   <li>a SHRINK cannot start while this is held, so a worker cannot leave the array unparked mid-quiescence;
    //   the residual this closes is the one named on {@link #setParallelLevel(int)}: an index build that used to be
    //   able to start while a shrink was draining and scan data a retired, unparked worker was still writing;</li>
    //   <li>a GROW cannot start either, so a worker created after the snapshot below - which this quiescence could
    //   never have parked, since it schedules exactly {@code threads.length} park tasks against that snapshot - no
    //   longer exists to write anything unparked under the scan.</li>
    // </ul>
    // The cost is symmetric: an administrative resize now waits behind an index build for as long as the build's
    // own quiescence takes, bounded by {@link #quiesceTimeoutMillis()}. That is the correct precedence - a resize is
    // an administrative convenience, a scan under a torn view is a wrong answer - and it was already true in the
    // other direction (a quiescence already waited behind a resize's own bounded drain). One reachable shape of that
    // wait (code review, PR #6661): a worker task that calls {@code setParallelLevel()} on its OWN executor while a
    // quiescence started by someone else is in progress now blocks on {@code resizeLock} for up to
    // {@code quiesceTimeoutMillis()} (60s by default) rather than only the previous brief scheduling-loop window -
    // and that worker being blocked also means it never reaches the queued park task this quiescence is waiting on,
    // so the two time out together rather than deadlocking. Nothing built into the engine does this (compaction and
    // index builds never call {@code setParallelLevel()}); it is the same category of unusual call as the self-join
    // {@link #awaitRetiredThreads(AsyncThread[])} already guards against, just bounded instead of unrecoverable.
    //
    // What is NOT closed: a worker a PRIOR shrink retired and left draining past its own {@code shutdownJoinTimeoutMs}
    // budget is alive but off the published array and not in this quiescence's snapshot, so it is not parked by it -
    // the corner {@code setParallelLevel()}'s javadoc names as "wedged inside user code", which this quiescence
    // cannot help either since a park task behind that worker's already-queued {@code FORCE_EXIT} would never run.
    //
    // Lock order is quiesceLock (held) -> resizeLock -> lifecycleLock, and nothing takes them the other way round:
    // setParallelLevel() never touches quiesceLock, and close()/kill() take only lifecycleLock.
    resizeLock.lock();
    try {
      final AsyncThread[] threads = executorThreads;
      if (threads == null || threads.length == 0) {
        // Shut down between the check above and here: nothing to park, and the lock this holds is given back by
        // the handle like any other.
        handedOver = true;
        return new HeldQuiesce(null, true);
      }

      // ONE PARK TASK PER WORKER, which needs the pool it is sized against to be the pool the tasks are scheduled
      // onto (#6526 review round 8). scheduleTask() re-reads executorThreads on every call, and since #6526 a slot
      // index the pool has outgrown is re-mapped onto a live worker instead of throwing - so a shrink landing
      // between the read that sizes the latch and the last scheduleTask() would fold several indices onto one
      // survivor. That worker runs the first park task, counts the latch down once and blocks on `release`, so the
      // duplicates queued behind it never run: a latch sized for the old pool that can no longer reach zero, and a
      // caller - an index build - that waits out the whole quiesce timeout before failing. Measured: 60s and a
      // NeedRetryException where the answer should have been immediate.
      final CountDownLatch flushed = new CountDownLatch(threads.length);
      final CountDownLatch parked = new CountDownLatch(threads.length);
      release = new CountDownLatch(1);

      for (int i = 0; i < threads.length; i++)
        // waitIfQueueIsFull, so a busy worker is queued behind rather than skipped: an unparked worker is exactly
        // the hole this method exists to close, and a `false` here would be one - which is why the old call
        // site's discarded boolean mattered. Any refusal (a worker that has shut down) throws, and the finally
        // below releases whatever was already parked.
        if (!scheduleTask(i, new DatabaseAsyncParkWorker(flushed, parked, release), true, 0))
          throw new NeedRetryException(
              "Cannot quiesce the asynchronous executor of database '" + database.getName() + "': worker " + i
                  + " refused the park task");

      final long timeout = quiesceTimeoutMillis();
      try {
        if (!parked.await(timeout, TimeUnit.MILLISECONDS))
          throw new NeedRetryException("The asynchronous executor of database '" + database.getName()
              + "' did not quiesce within " + timeout
              + " ms: a worker is still busy inside a task. The operation would otherwise scan data that the "
              + "asynchronous side is still writing");
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new NeedRetryException(
            "Interrupted while quiescing the asynchronous executor of database '" + database.getName() + "'", e);
      }

      final AsyncQuiesce held = new HeldQuiesce(release, true);
      handedOver = true;
      return held;

    } finally {
      // FAILURE PATH: let go of any worker that reached its park task before the failure - and do it BEFORE
      // releasing resizeLock below - so the invariant the success path relies on holds on this path too: by the
      // time resizeLock is released, every worker this quiescence touched is either still fully live (never
      // reached the park task) or has already been let go, never one caught mid-release, still blocked on a latch
      // that only this method can count down.
      if (!handedOver && release != null)
        release.countDown();

      // Released here regardless of outcome, INCLUDING success: by this point every worker snapshotted above has
      // already confirmed parked, or - on the failure path - just been released above, so a resize that starts the
      // instant this unlocks can only retire or create workers this quiescence never promised to cover - see the
      // class comment above. Holding it any longer, for the life of the handle the caller gets back, would put
      // every later resize behind however long the caller keeps the scan open, which is not what "bounded by the
      // quiesce timeout" means.
      resizeLock.unlock();
      if (!handedOver)
        // The lock goes back so the next caller can try.
        quiesceLock.unlock();
    }
  }

  /**
   * How long {@link #quiesceWorkers()} waits for the workers to confirm. Deliberately the same budget the producer
   * side already allows a worker wedged inside user code ({@code STALLED_NO_PROGRESS_WINDOWS} windows of
   * {@code checkForStalledQueuesMaxDelay}, 60 s with the defaults), so a single number governs "how long may a worker
   * be busy before we stop believing in it" wherever that question is asked.
   */
  long quiesceTimeoutMillis() {
    return STALLED_NO_PROGRESS_WINDOWS * checkForStalledQueuesMaxDelay;
  }

  /** The handle {@link #quiesceWorkers()} hands out: releases the parked workers and gives the lock back, once. */
  private final class HeldQuiesce implements AsyncQuiesce {
    private final CountDownLatch release;
    /** Whether this handle owns a hold of {@link #quiesceLock} - false only for the "there was nothing to park" one. */
    private final boolean        locked;
    private final AtomicBoolean  closed = new AtomicBoolean();

    private HeldQuiesce(final CountDownLatch release, final boolean locked) {
      this.release = release;
      this.locked = locked;
    }

    @Override
    public void close() {
      if (!closed.compareAndSet(false, true))
        return;
      try {
        if (release != null)
          release.countDown();
      } finally {
        if (locked)
          quiesceLock.unlock();
      }
    }
  }

  /**
   * Whether any worker still has a TASK queued or in execution.
   * <p>
   * <b>Not a durability predicate, and never usable as one</b> (issue #6281): a worker opens a transaction when it
   * starts and keeps it open across up to {@link GlobalConfiguration#ASYNC_TX_BATCH_SIZE} tasks, so {@code false} here
   * means only that the tasks have RUN - their records can still be sitting uncommitted in that batch, invisible to
   * every reader. A caller that needs to read what the async side wrote must use
   * {@link com.arcadedb.database.DatabaseInternal#waitForAsyncCompletion()}, which enqueues a marker behind everything
   * already submitted and commits the batch. Deliberately left answering about tasks only: broadening it to "a
   * transaction is open" would make it permanently true for as long as the workers are alive, which is no answer at
   * all.
   */
  @Override
  public boolean isProcessing() {
    if (hasPendingCommands())
      // Dispatched commands run on AsyncCommandPool since #6303 and are not in any worker's queue, so walking the
      // workers alone would report an executor with a command in flight as idle.
      return true;

    // #6526: includes the workers a shrinking setParallelLevel() left draining - they are still executing this
    // executor's tasks, so reporting the executor idle because the pool got smaller would be wrong.
    final AsyncThread[] threads = allThreads();
    if (threads != null)
      for (int i = 0; i < threads.length; ++i) {
        if (threads[i].isExecutingTask())
          return true;

        if (threads[i].queue.size() > 0 || !threads[i].incomingEdges.isEmpty())
          return true;
      }
    return false;
  }
}
