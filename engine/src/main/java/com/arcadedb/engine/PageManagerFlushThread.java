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
import com.arcadedb.database.BasicDatabase;
import com.arcadedb.database.Database;
import com.arcadedb.exception.DatabaseMetadataException;
import com.arcadedb.log.LogManager;
import com.arcadedb.utility.FileUtils;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Level;

/**
 * Flushes pages to disk asynchronously.
 * <p>
 * A {@link ConcurrentHashMap} ({@code pageIndex}) provides O(1) lookup for pages
 * waiting in the flush queue or currently being flushed.  This replaces the previous
 * O(n) {@code queue.toArray()} scan that allocated a new array on every call and was
 * a major bottleneck under high-throughput ingestion.
 */
public class PageManagerFlushThread extends Thread {
  private final        PageManager                                              pageManager;
  /**
   * The single ordering queue of the flush pipeline, and deliberately NOT the thing that bounds it (issue #6281).
   * <p>
   * It used to be an {@code ArrayBlockingQueue} sized to {@code arcadedb.pageFlushQueue}, which made that setting a
   * JVM-WIDE ceiling: one database's write burst filled it and the committers of every other database in the process
   * then queued behind a disk they have nothing to do with. #6259 took that wait out of the page-manager lock, so the
   * stall stopped being global-with-a-lock-held, but the coupling itself survived - an idle database still had to wait
   * for a busy one's backlog to drain before it could publish a page.
   * <p>
   * The bound now lives entirely in {@link #slotsInUse}, per database, so the physical occupancy here is the SUM of
   * the per-database bounds and the queue itself needs no capacity of its own. Keeping one queue rather than one per
   * database is what preserves global FIFO order across databases for free: a per-database queue would need the flush
   * thread to choose between them on every poll, which is a fairness policy - and a starvation risk - that this
   * design simply does not have.
   * <p>
   * <b>The stated cost:</b> the worst-case occupancy is now {@code pageFlushQueue x open databases} batches rather
   * than {@code pageFlushQueue}, and a batch holds deep copies of its pages (see {@link CachedPage}), so they are real
   * heap. That is inherent to bounding per database - a per-database queue multiplies by exactly the same factor - and
   * the number being multiplied was never a byte bound to begin with: one batch is one transaction's dirty pages, so
   * 512 of them was already anywhere between 512 pages and half a million. A process running many databases that
   * writes hard on all of them at once should lower {@code arcadedb.pageFlushQueue} accordingly; the bound that IS
   * expressed in bytes, and the one to reach for when heap is the concern, is
   * {@code arcadedb.flushSuspendMaxDeferredRAM}.
   * <p>
   * <b>Package-private, where it used to be public.</b> While the queue carried the capacity a direct
   * {@code queue.offer} was merely impolite; now that admission is the only bound and {@link #offerBatch} is the one
   * place a slot is charged, a direct offer silently bypasses the accounting - which is exactly what several
   * white-box tests were doing before this issue swept them. Narrowing the field makes that a compile error outside
   * this package instead of a discipline to remember. Nothing outside needed it: {@code PageManager} is in this
   * package too, and the depth reaches operators through {@code PPageManagerStats}.
   */
  final                LinkedBlockingQueue<PagesToFlush>                        queue               = new LinkedBlockingQueue<>();
  private final        String                                                   logContext;
  private volatile     boolean                                                  running             = true;
  // Per-database suspension REFCOUNT (issue #5068): flushing is suspended while the count is > 0. Backup,
  // verify and HA snapshot serving can overlap on the same database, and each caller must own its whole
  // window: the count is bumped per suspender and the resume (deferred-batch flush + flag clear) runs only
  // when the LAST suspender exits. Guarded by suspendLock(database) for every transition.
  private final        ConcurrentHashMap<Database, Integer>                     suspended           = new ConcurrentHashMap<>();
  // Databases whose LAST suspender is currently resuming (synchronously flushing the deferred batches).
  // A new suspender arriving in that window waits on suspendLock(database) until the resume completes, so
  // its suspension window can never overlap the resume's page writes (issue #5068).
  private final        Set<Database>                                            resumingDatabases   = ConcurrentHashMap.newKeySet();
  // Databases whose resume is writing the last of its deferred batches (issue #15886). This thread does not decide about a
  // batch of theirs until the resume is done: every batch it holds or finds in the queue was committed after the deferred
  // ones, and written first it would be overwritten by an older image. Guarded by suspendLock(database).
  private final        Set<Database>                                            writingLastDeferred = ConcurrentHashMap.newKeySet();
  // Test-only (review on PR #8128, round 5): lets a test pause resumeFlushing right after it has snapshotted the
  // deferred backlog it is about to flush, so a commit issued while paused deterministically becomes a FRESH
  // deferred entry the snapshot did not capture (a genuine "newDeferred") instead of racing thread scheduling to
  // land one there by chance. No-op (null) outside tests.
  volatile              Runnable                                                testHookAfterDeferredBacklogSnapshot;
  // Test-only: runs on the flush thread while it defers a batch, after it resolved the backlog the batch joins and
  // before the batch is in it, so a test can hold that moment open and run the resume's detach inside it. No-op (null)
  // outside tests.
  volatile              Runnable                                                testHookWhileABatchIsBeingDeferred;
  // Test-only: runs in registerFailedFlush between the look at the synchronous writes and the registration of the page, so a
  // test can put a synchronous write there, or make the registration fail. No-op (null) outside tests.
  volatile              Runnable                                                testHookBeforeAFailedFlushIsKept;
  private final static PagesToFlush                                             SHUTDOWN_THREAD     = new PagesToFlush(null);
  /** Fallback wake-up interval of {@link #waitAllPagesOfDatabaseAreFlushed(Database)} - see {@link #flushWaitPollMillis}. */
  private final static long                                                     DEFAULT_FLUSH_WAIT_POLL_MILLIS = 10;
  /**
   * Fallback wake-up interval of the RESIDUAL drain, {@link #waitPendingPagesOfDatabaseUntil}. Deliberately shorter
   * than the bulk one: that wait runs with the JVM-wide page-manager lock held, so its worst case - the interval
   * itself, reached only if a drain notification is ever lost - is a stall of every committer in the process.
   */
  private final static long                                                     RESIDUAL_DRAIN_WAIT_POLL_MILLIS = 1;
  /**
   * Fallback wake-up interval of {@link #awaitDeferredBacklogUnderCap}. The release of the cap is signalled, so this
   * only bounds how often a parked committer re-reads the conditions that are NOT signalled: its database ceasing to
   * be suspended, and the shutdown flag.
   */
  private final static long                                                     DEFERRED_BACKLOG_WAIT_POLL_MILLIS = 100;
  /** How long a committer may be held by the deferred-backlog cap before saying so, once, at WARNING. */
  private final static long                                                     DEFERRED_BACKLOG_WARN_MILLIS      = 10_000;
  /** Default of {@link #queueSlotWaitPollMillis}. */
  private final static long                                                     DEFAULT_QUEUE_SLOT_WAIT_POLL_MILLIS = 100;
  /** How long a committer may be held waiting for a flush-queue slot before saying so, once, at WARNING. */
  private final static long                                                     QUEUE_SLOT_WARN_MILLIS              = 10_000;
  /**
   * Fallback wake-up interval of {@link #waitAllPagesOfDatabaseAreFlushed(Database)}, per instance so the
   * regression test of issue #6199 can stretch it far enough to prove the wait is released by the drain
   * notification of {@link FlushPageIndex#awaitDrain} and not by the interval elapsing.
   * <p>
   * Since #6199 this is NOT the latency of the wait: a drained pipeline wakes the waiter immediately. It only
   * bounds how often the no-progress timeout below is re-evaluated, and how long a lost notification would cost.
   */
  long                                                                          flushWaitPollMillis = DEFAULT_FLUSH_WAIT_POLL_MILLIS;
  /**
   * How long {@link #waitBacklogOfDatabaseIsFlushed} goes on waiting for an empty pipeline once the backlog it found is written, while
   * commits keep feeding it. Per instance for the reason {@link #flushWaitPollMillis} is.
   */
  long                                                                          backlogSettleMaxMillis = 5_000L;
  /**
   * Fallback wake-up interval of {@link #reserveQueueSlot}. Every slot the flush thread frees is signalled, so this
   * only bounds how often a parked committer re-reads the one condition that is NOT signalled - the shutdown flag -
   * and how long a lost notification would cost.
   * <p>
   * Per instance, not static, for the same reason {@link #flushWaitPollMillis} is: the regression test of #6259
   * stretches it far enough to prove the wait is released by the poll's signal rather than by the interval elapsing,
   * and a static would leak that value into every other test class sharing the JVM.
   */
  long                                                                          queueSlotWaitPollMillis = DEFAULT_QUEUE_SLOT_WAIT_POLL_MILLIS;
  // Package-private so the white-box regression test for issue #5068 can fabricate an in-flight batch and
  // deterministically exercise an interrupt during waitForCurrentFlushToComplete.
  final                AtomicReference<PagesToFlush>                            nextPagesToFlush    = new AtomicReference<>();
  private final        ConcurrentHashMap<Database, ConcurrentLinkedQueue<PagesToFlush>> deferredByDatabase = new ConcurrentHashMap<>();
  // Per-database lock serializing the suspend-flag check + defer in flushPagesFromQueueToDisk against the
  // flag-clear + deferred-detach in setSuspended(false). Without it a batch could be deferred AFTER the
  // unsuspend already drained the deferred map, leaving it stuck in deferredByDatabase / pageIndex forever.
  // Also the monitor new suspenders wait on while a resume is in flight (see resumingDatabases).
  //
  // KEYED BY PATH ON PURPOSE, and one of the two maps in this class for which that is the RIGHT answer rather than a
  // hazard to defend against (issue #6303, item 1): the same path is the same set of files, so two instances at one
  // path sharing a monitor is exactly what serializing writes to those files needs. It is the COUNTING maps - a count
  // belongs to an instance, not to a path - that had to be made exact; this one and replayDrainLocks are deliberately
  // left alone, so that a future sweep of "path-keyed maps" does not churn them into per-instance monitors that would
  // serialize nothing.
  private final        ConcurrentHashMap<Database, Object>                      suspendLocks        = new ConcurrentHashMap<>();
  // Per-database mutex serializing detachPendingPages against resumeFlushing's Phase 1. Phase 1 detaches the deferred
  // batches and writes them from the resuming thread, outside both the queue and nextPagesToFlush, so without this
  // lock a replay could take the pipeline for empty and have its page written over by a deferred copy landing later.
  // Lock ordering is always this monitor BEFORE any batch.pages monitor; the flush thread takes batch.pages alone.
  // Path-keyed on purpose, for the same reason as suspendLocks above (issue #6303, item 1).
  private final        ConcurrentHashMap<Database, Object>                      replayDrainLocks    = new ConcurrentHashMap<>();

  /**
   * O(1) index: pageId → most recent MutablePage in the flush queue or currently being flushed, plus the O(1)
   * per-database count of those entries the drains poll (issue #6133 - see {@link FlushPageIndex}).
   * <p>
   * Package-private (instead of private) so the white-box regression tests for issues #4544 and #6133 can set up
   * and assert on entries directly. Every mutation must go through its methods: the pending-page count is
   * maintained there and nowhere else.
   */
  final                FlushPageIndex                         pageIndex = new FlushPageIndex();
  /**
   * Committed pages whose write to disk FAILED, newest copy per page. See {@link #registerFailedFlush}.
   */
  private final        ConcurrentHashMap<PageId, MutablePage>     failedFlushPages = new ConcurrentHashMap<>();
  private static final long                                       FAILED_FLUSH_RETRY_INTERVAL_MS = 1_000L;
  private static final long                                       FAILED_FLUSH_WAIT_POLL_MILLIS  = 50L;
  private              long                                       lastFailedFlushRetryMs;
  /**
   * Issue #13441: per page, the version a SYNCHRONOUS write put on its file while older copies of the page could still
   * be in this pipeline. Recorded under the page's I/O lock right after that write (see {@link #recordSyncWrite}) and
   * read under the same lock before every write of a pending copy, which is skipped when it is older. It covers the
   * copies until {@link #detachCopiesSupersededBy} takes them out, and those it cannot reach: the ones of a batch this
   * thread has polled from {@link #queue} but not yet published in {@link #nextPagesToFlush}.
   * <p>
   * Each entry is {version, flush cycle}. It is pinned (no cycle) from the write until the detach that follows it has
   * walked the pipeline, then lives until the end of the flush cycle (one poll of {@link #run}, with the batch it
   * returned) in which that walk ended: the only batches out of the walk's reach are the one being written and the one
   * this thread held between poll and publication meanwhile, which that cycle finishes. Every later batch was in
   * {@link #queue} when the detach walked it, so {@link #endFlushCycle} drops the entries of the cycles before. A copy
   * of that cycle that does not reach the disk in it is dropped in it, rather than written cycles later over the newer
   * image: by the deferral of a suspended database's batch ({@link #dropCopiesOlderThanASyncWrite}), and by
   * {@link #registerFailedFlush} for a write that fails. Empty in the steady state: an
   * entry is only taken by a synchronous write that found the page pending. The purges of a closed database and of a
   * dropped file drop theirs too, so a file id or a database path reused with fresh page versions never inherits one.
   */
  private final        ConcurrentHashMap<PageId, long[]>          syncWrittenVersions = new ConcurrentHashMap<>();
  // Flush cycles completed by run(): see syncWrittenVersions
  private volatile     long                                       flushCycles         = 0;
  // How long run() waits on an empty queue
  private static final long                                       IDLE_POLL_MILLIS    = 1_000L;

  /**
   * Maximum bytes of dirty pages that may sit deferred (in {@link #deferredByDatabase}) while flushing is
   * suspended, before the committing threads OF THE SUSPENDED DATABASES are throttled in
   * {@link #awaitDeferredBacklogUnderCap}. {@code 0} disables the cap (unbounded, pre-#4728 behavior).
   */
  private final        long                                   maxDeferredRAM;

  /**
   * How many batches ONE database may have in the flush pipeline at once - the ceiling
   * {@link #reserveQueueSlot(BasicDatabase)} enforces, per database since #6281 and JVM-wide before it.
   */
  private final        int                                    queueCapacity;

  /**
   * Pipeline slots each database is using: reserved by a committer that has not enqueued yet, or occupied by a batch
   * of that database sitting in {@link #queue}. One number for both halves, and the ONLY bound on the pipeline
   * (issues #6259 and #6281).
   * <p>
   * <b>Reserving is what lets {@code PageManager.publishPages} wait for room BEFORE taking the JVM-wide page-manager
   * lock</b> and still find that room when it enqueues one line later, inside it (#6259). Admission is granted only
   * while a database's count is below {@link #queueCapacity}, so the holder of a reservation is guaranteed a slot and
   * its {@code offer} inside the lock cannot block.
   * <p>
   * <b>And keying it by database is what stops one database's backlog from being another's problem</b> (#6281). The
   * count is bumped at reservation and dropped only when the batch LEAVES the queue, so a reservation and the batch it
   * becomes are one continuous occupancy rather than two counters that have to agree.
   * <p>
   * This replaces {@code queue.size() + reservations} against a physically bounded queue. That form read the truth off
   * the queue by construction, which is a property worth naming since it is the one given up here: an
   * {@code ArrayBlockingQueue} cannot say how many of its elements belong to database D, so per-database admission has
   * to be counted by hand. It is kept honest by routing EVERY enqueue through {@link #offerBatch} and every poll
   * through the single decrement in {@link #flushPagesFromQueueToDisk}, and by asserting the count never goes
   * negative - a drift the other way (a leaked slot) is what {@code noPathLeavesAReservationBehind} exists to catch.
   * <p>
   * Package-private so the regression tests of #6259 and #6281 can assert the one thing inspection cannot: that every
   * path out of a publication gives its slot back. A leaked one is invisible and permanent - it shrinks that
   * database's pipeline for as long as it stays open.
   */
  final ConcurrentHashMap<BasicDatabase, AtomicInteger> slotsInUse = new ConcurrentHashMap<>();

  /**
   * How many callers are parked in {@link #reserveQueueSlot(BasicDatabase)}. Read (not taken) by the flush thread on
   * every poll, so the common case - nobody waiting, no database anywhere near its bound - costs one volatile read per
   * batch instead of a monitor. Same shape as the drain signal of #6199.
   */
  private final        AtomicInteger                          queueSlotWaiters  = new AtomicInteger();

  /**
   * Monitor the callers of {@link #reserveQueueSlot(BasicDatabase)} park on; notified whenever a batch leaves
   * {@link #queue}.
   * <p>
   * ONE monitor for every database, not one per database, even though admission is per-database since #6281: a woken
   * committer re-reads its OWN database's count and parks again if the freed slot was not for it. The alternative - a
   * monitor per database - would spare those spurious wake-ups at the cost of a map lookup on the poll path, which
   * runs per batch, to save work on the wait path, which by construction only runs when a database is already at its
   * bound and therefore already slower than everything else. Same trade, and the same "the herd is bounded by
   * construction" argument, as {@link #deferredRAMLock}.
   */
  private final        Object                                 queueSlotLock     = new Object();

  /**
   * How many times a caller had to WAIT for a flush-queue slot rather than being admitted straight away. Exposed
   * (package-private) because that is the difference between the two shapes of this backpressure the regression test
   * of #6259 has to tell apart: waiting outside the page-manager lock, or blocking inside it.
   */
  final                AtomicLong                             queueSlotWaits    = new AtomicLong();

  /**
   * Per-database count of pages that LEFT the flush pipeline: the progress signal for
   * {@link #waitAllPagesOfDatabaseAreFlushed} (#4928). Deliberately per-database and package-private (for
   * the regression test): a JVM-global signal (e.g. PageManager.totalPagesWritten) would let a busy sibling
   * database sharing this flush thread mask a wedged one forever, defeating the very timeout it feeds.
   * An entry is created on a database's first bounded wait (close, rename, backup-suspend, compaction
   * shipping) or on its first enqueued batch, whichever comes first, and lives until
   * {@link #removeAllPagesOfDatabase} (close/drop) - one bounded entry per open database, not a leak.
   * <p>
   * READ ONLY through the counter a batch carries (issue #6303, item 1), never looked up per page: the key compares
   * by database PATH, and a batch can outlive its database. See {@link PagesToFlush#flushProgress}. For a waiter the same comparison is
   * what makes a wrapper resolve the counter of its embedded database, as in every other map of this class keyed by database.
   */
  final ConcurrentHashMap<BasicDatabase, AtomicLong> flushedPagesPerDatabase = new ConcurrentHashMap<>();

  /**
   * Per database, the batches that entered {@link #queue} and the ones this thread is done with (issue #15871). {@link #pageIndex} counts
   * the pages still to write, but a synchronous write takes its page out of that count while the batch being written still holds a copy
   * of it: only the end of that batch tells that nothing of it is written any more. Read through the entry a batch carries, for the
   * reason {@link #flushedPagesPerDatabase} is, and dropped with it by {@link #removeAllPagesOfDatabase(Database, boolean)}.
   */
  private final ConcurrentHashMap<BasicDatabase, BatchProgress> batchProgressPerDatabase = new ConcurrentHashMap<>();

  /** How a drain ended, see {@link #waitBacklogOfDatabaseIsFlushed}. */
  enum DrainOutcome {
    DRAINED, SUSPENDED, GAVE_UP
  }

  /** How many times {@link #waitBatchesInTheQueue} looks again at once before it parks: the end of a batch follows its last page closely. */
  private final static int BATCH_END_SPINS = 1_000;

  /** The batches of one database that entered the queue, and the ones that left the pipeline. */
  private static final class BatchProgress {
    final AtomicLong    offered = new AtomicLong();
    final AtomicLong    done    = new AtomicLong();
    final AtomicInteger waiters = new AtomicInteger();

    void batchDone() {
      done.incrementAndGet();
      if (waiters.get() > 0)
        synchronized (this) {
          notifyAll();
        }
    }
  }

  /**
   * Running total of bytes currently deferred across all suspended databases. Package-private so the white-box
   * regression test for issue #4728 can assert the backlog stays bounded.
   * <p>
   * Derived, never assigned outside {@link #addDeferredRAM}: it is the sum of {@link #deferredRAMByDatabase}, kept
   * incrementally because the cap is read on the commit path and iterating a map there to re-derive it would put an
   * O(open databases) walk in front of every publication.
   */
  final                AtomicLong                             deferredRAMBytes = new AtomicLong();

  /**
   * The same total, split by database (issue #6200). The backlog is strictly per-database - only the batches of
   * SUSPENDED databases are ever deferred - so this is the number that actually explains a backlog, and the one
   * {@code arcadedb.pagemanager.deferred_ram_bytes} needs to be tagged by database (item 2 of #6087), which the
   * single JVM-wide total could not express. An entry is created with a database's first deferred batch and dropped
   * when its backlog ends - its last suspender resumed, or it was closed or dropped, both through
   * {@link #releaseResidualDeferredRAM} - so it is bounded by the number of open databases and empty whenever
   * nothing is deferred anywhere.
   */
  final ConcurrentHashMap<BasicDatabase, AtomicLong> deferredRAMByDatabase = new ConcurrentHashMap<>();

  /**
   * Monitor of the committer-side backpressure of issue #4728: waiters park here while the deferred backlog is over
   * the cap, and {@link #addDeferredRAM} notifies them when it drops back under. Bounded waits, so a suspension
   * released without freeing any RAM (nothing was deferred) still lets its committers out.
   * <p>
   * ONE monitor for every suspended database, not one per database, because the condition they are all waiting on is
   * one number: the JVM-wide total, which any database's release can move under the cap. Splitting it per database
   * would mean notifying every one of them on every release anyway - the same wake-ups through more monitors. The
   * herd is bounded by construction: the signal fires only on the DOWNWARD crossing of the cap (not per released
   * page), on a resume, on a purge and on shutdown, and every woken committer re-reads the total and either
   * proceeds or parks again.
   */
  private final Object deferredRAMLock = new Object();

  /**
   * How many times {@link #repairNegativeDeferredRAM} had to reset a negative total. Reported once (a drift of this
   * kind repeats), and package-private because the repair would otherwise HIDE the very bugs the regression tests of
   * #6200 exist to catch: a double release lands on zero after the clamp, indistinguishable from correct accounting.
   * The tests assert this stays at zero.
   */
  final AtomicLong deferredRAMDriftRepairs = new AtomicLong();

  public static class PagesToFlush {
    public final BasicDatabase     database;
    public final List<MutablePage> pages;
    /**
     * The very counter of {@link #slotsInUse} this batch's slot was taken from, captured when the batch entered the
     * queue and used to give that slot back when it leaves (issue #6281 review, round 9).
     * <p>
     * A reference and not a second map lookup, because the lookup would not be asking the same question by then.
     * {@code LocalDatabase} defines equality by DATABASE PATH, not by instance, so a batch of a database that has
     * since been closed resolves - through its stale {@code database} field - to whatever entry is keyed at that
     * path NOW. A database dropped and recreated at the same path (a restore, a re-provision, any number of tests)
     * would therefore have the NEW instance's budget decremented for a batch that was never charged against it:
     * assertion failure in the test lanes, and silent admission drift with assertions off. Holding the counter
     * removes the question - the release goes to the number the charge came from, whatever the map says later.
     * <p>
     * Plain field, no volatile: it is written before {@code queue.offer} and read after {@code queue.poll}, and a
     * {@link BlockingQueue} establishes happens-before between the two.
     */
    private AtomicInteger slotCharged;
    /**
     * The {@link #flushedPagesPerDatabase} counter this batch's pages report their progress on, captured with
     * {@link #slotCharged} and for the same reason (issue #6303, item 1).
     * <p>
     * The alternative is a map lookup per PAGE, keyed by the page's own database - and that key compares by PATH, so
     * a batch outliving its database would credit its progress to whatever database is open at that path now,
     * resetting the no-progress window of a close/rename/backup that has nothing to do with it. Holding the counter
     * asks the question once, while the database is provably the one being charged, and the answer cannot go stale.
     * <p>
     * It is also strictly less work than what it replaces: one lookup per batch instead of one per page, on the
     * flush thread's hot loop.
     * <p>
     * Plain field, no volatile, on the same happens-before as {@link #slotCharged}.
     */
    private AtomicLong flushProgress;
    /** The {@link #batchProgressPerDatabase} entry this batch is counted in, captured with {@link #flushProgress}. */
    private BatchProgress batchProgress;

    public PagesToFlush(final List<MutablePage> pages) {
      // removeAllPagesOfDatabase()/removePagesOfFileFromBatch() mutate this list (clear()/it.remove()) when a
      // database or file is dropped, so it must be mutable. The hot commit path already hands us a fresh
      // ArrayList; only rare callers (e.g. compaction passing List.of(page)) supply an immutable list, which we
      // wrap here so a later drop does not throw UnsupportedOperationException - without adding an allocation to
      // the common path.
      this.pages = pages == null || pages instanceof ArrayList ? pages : new ArrayList<>(pages);
      this.database = pages == null || pages.isEmpty() ? null : pages.getFirst().pageId.getDatabase();
      // A BATCH CARRIES THE PAGES OF ONE DATABASE, and from here on the whole pipeline reads that off the FIRST
      // page: the suspension check that decides whether to defer, the deferred map's key, the per-database RAM
      // charge and the committer-side cap all key on `database` above (review of #6223). A mixed batch would not
      // throw anywhere - it would silently charge one database for another's pages and throttle the wrong
      // committers, which is the exact class of quiet accounting drift this class spent #6200 removing. Asserted
      // rather than checked: every caller satisfies it today (one transaction's pages, or one component's), and an
      // unconditional scan would put an O(batch) walk on the publication path to defend against a bug that has to
      // be introduced here first. Assertions are on in the test lanes, which is where such a bug would be written.
      assert isSingleDatabase(this.pages) : "a flush batch must carry the pages of ONE database, got " + this.pages;
    }

    private static boolean isSingleDatabase(final List<MutablePage> pages) {
      if (pages == null || pages.isEmpty())
        return true;
      final BasicDatabase first = pages.getFirst().pageId.getDatabase();
      for (int i = 1; i < pages.size(); i++)
        if (!first.equals(pages.get(i).pageId.getDatabase()))
          return false;
      return true;
    }
  }

  public PageManagerFlushThread(final PageManager pageManager, final ContextConfiguration configuration) {
    super("ArcadeDB AsyncFlush");
    // #5418: DAEMON. A non-daemon flush thread made an embedder that leaks a Database handle unable to exit
    // at all: DestroyJavaVM waits for every non-daemon thread, and this one only stops on Database.close(),
    // so the JVM hung forever (or crashed inside shutdownJVM on Windows) instead of shutting down. Durability
    // does NOT rest on the thread being non-daemon: DatabaseFactory installs a JVM shutdown hook that closes
    // every still-open database, and shutdown hooks run to completion BEFORE the JVM stops daemon threads, so
    // the pending pages are flushed exactly as they were by an explicit close. On a path where no hook runs at
    // all (Runtime.halt, SIGKILL) the pages were never guaranteed to reach the disk anyway, and the WAL replays
    // them on the next open.
    setDaemon(true);
    this.pageManager = pageManager;
    this.logContext = LogManager.instance().getContext();
    // Clamped, where `new ArrayBlockingQueue(queueCapacity)` used to throw IllegalArgumentException on a
    // non-positive setting. Deliberate rather than an oversight: with admission as the only bound, a capacity of 0
    // would refuse EVERY publication for ever - an unrecoverable hang instead of a startup failure - and the queue no
    // longer takes a capacity argument that would reject it on the way in. One is the smallest budget that still
    // makes progress. See the PAGE_FLUSH_QUEUE javadoc.
    this.queueCapacity = Math.max(1, configuration.getValueAsInteger(GlobalConfiguration.PAGE_FLUSH_QUEUE));
    final long maxDeferredMB = configuration.getValueAsLong(GlobalConfiguration.FLUSH_SUSPEND_MAX_DEFERRED_RAM);
    this.maxDeferredRAM = maxDeferredMB > 0 ? maxDeferredMB * 1024 * 1024 : 0;
  }

  /**
   * Enqueues a batch for the flush thread, reserving its queue slot HERE - which is why this overload exists and why
   * the engine's own callers do not use it: they reserve before taking the page-manager lock (issue #6259).
   */
  public void scheduleFlushOfPages(final List<MutablePage> pages) throws InterruptedException {
    scheduleFlushOfPages(pages, null);
  }

  /**
   * @param slotReservedFor the database whose pipeline slot the caller already holds from
   *                        {@link #reserveQueueSlot(BasicDatabase)} - which it must have taken BEFORE the page-manager
   *                        lock (issue #6259). This method disposes of it either way, so a slot is handed over here
   *                        exactly once and never leaks. Naming the database rather than passing a bare {@code true}
   *                        is what lets an empty batch - which has no pages and therefore no database of its own -
   *                        still give the slot back to the right budget (issue #6281). {@code null} means the caller
   *                        holds nothing and the reservation is taken inline instead, in which case the wait is served
   *                        wherever the caller happens to be: <b>never call this form while holding the page-manager
   *                        lock</b>.
   */
  void scheduleFlushOfPages(final List<MutablePage> pages, final BasicDatabase slotReservedFor) throws InterruptedException {
    BasicDatabase slotHeldFor = slotReservedFor;
    boolean enqueued = false;
    try {
      if (pages.isEmpty())
        // AVOID INSERTING AN EMPTY LIST BECAUSE IS USED TO SHUTDOWN THE THREAD
        return;

      final BasicDatabase database = pages.getFirst().pageId.getDatabase();
      assert slotReservedFor == null || slotReservedFor.equals(database) :
          "a slot reserved for database '" + slotReservedFor.getName() + "' cannot pay for a batch of '"
              + database.getName() + "'";

      if (slotHeldFor == null) {
        if (!reserveQueueSlot(database)) {
          // SHUTTING DOWN: same outcome as the enqueue below giving up, and for the same reason.
          logFailedEnqueue(pages);
          return;
        }
        slotHeldFor = database;
      }

      // Index pages BEFORE enqueueing so that getCachedPageFromMutablePageInQueue()
      // can find them even if the queue.offer() hasn't completed yet.
      pageIndex.putAll(pages);

      if (running) {
        // The queue carries no capacity of its own since #6281 - admission is the bound - so this cannot block and
        // cannot fail. The `running` check is all that is left of the old retry loop, and it is the only thing it ever
        // really did: refuse to enqueue into a pipeline that is shutting down.
        offerBatch(new PagesToFlush(pages), true);
        enqueued = true;
        return;
      }

      // Failed to enqueue (shutdown in progress) — remove from index
      pageIndex.removeAll(pages);
      logFailedEnqueue(pages);
    } finally {
      if (slotHeldFor != null && !enqueued)
        // Nothing took the slot, so it goes straight back. When the batch DID take it the slot stays occupied until
        // the flush thread polls it: since #6281 a reservation and the batch it becomes are one occupancy, not two.
        releaseQueueReservation(slotHeldFor);
    }
  }

  /** The per-database bound admission enforces: {@code arcadedb.pageFlushQueue}. Package-private for the tests. */
  int getQueueCapacity() {
    return queueCapacity;
  }

  /**
   * The one door into {@link #queue}, and therefore the one place the per-database occupancy of {@link #slotsInUse}
   * is charged (issue #6281). A batch that reached the queue by any other route would be polled - and its slot
   * released - without ever having been charged for one, which is the one way the count can go negative.
   * <p>
   * Package-private rather than private because the white-box tests of the suspend/interrupt paths fabricate batches
   * and put them in the pipeline directly: they must go through here for the same reason.
   *
   * @param slotHeld {@code true} when the caller already holds the slot this batch is about to occupy - every engine
   *                 path does, having reserved it before the page-manager lock - so ownership simply carries over.
   *                 {@code false} charges one here instead, for a caller that never reserved.
   */
  void offerBatch(final PagesToFlush batch, final boolean slotHeld) {
    if (batch.database != null) {
      // Resolved ONCE, here, and carried by the batch from now on - see PagesToFlush.slotCharged for why the release
      // side must not ask the map again. Safe to resolve here and not at reservation time: the two happen within one
      // publication of a database that is by definition still open, so this is the same counter the reservation
      // incremented; what is not safe is resolving it after the batch has sat in the queue across a close.
      batch.slotCharged = slotsInUse.computeIfAbsent(batch.database, k -> new AtomicInteger());
      // Resolved here for the same reason and on the same argument - see PagesToFlush.flushProgress. Creating the
      // entry eagerly rather than on the database's first bounded wait keeps it exactly as bounded as it was (one
      // per open database, dropped by removeAllPagesOfDatabase) and lets the flush loop stop looking it up per page.
      batch.flushProgress = flushedPagesPerDatabase.computeIfAbsent(batch.database, k -> new AtomicLong());
      batch.batchProgress = batchProgressPerDatabase.computeIfAbsent(batch.database, k -> new BatchProgress());
      batch.batchProgress.offered.incrementAndGet();
      if (!slotHeld)
        batch.slotCharged.incrementAndGet();
    }
    // The queue is unbounded (the bound is admission), so this never blocks and never returns false.
    queue.offer(batch);
  }

  private void logFailedEnqueue(final List<MutablePage> pages) {
    LogManager.instance()
        .log(this, Level.SEVERE, "Error on flushing pages %s during shutdown of the database (running=%s queue=%d)", pages, running,
            queue.size());
  }

  /**
   * Admission control on the flush pipeline: the reason a backlog no longer stalls the whole JVM (issue #6259), and
   * since #6281 the reason it no longer reaches past the database it belongs to.
   * <p>
   * {@code PageManager.publishPages} holds the JVM-wide page-manager lock across BOTH halves of publication - the
   * page write and the flush enqueue - because the snapshot t0 barrier (#6075/#6125) rests on exactly that: it takes
   * the same lock so that from there on no committer can put a page on disk OR into the flush pipeline. The enqueue
   * therefore has to stay inside the lock, which leaves only one place for the WAIT to go: ahead of it. Before #6259,
   * a committer that found the queue full parked in {@code queue.offer} <i>holding a lock every committer of every
   * database in the process needs</i>, so one database's write burst against a slow volume serialized the commits of
   * unrelated databases on idle ones.
   * <p>
   * That fix moved the wait, and this one removes it for everybody it was never meant for. The queue filling is
   * backpressure and is meant to hold the writers it belongs to - but {@code arcadedb.pageFlushQueue} was one JVM-wide
   * number, so the writers it held were every database's. The budget is now per database: a burst on A consumes A's
   * slots and B is admitted straight through, whatever A's disk is doing. Same distinction, and the third instance of
   * the same fix, as #6200 drew for the deferred-RAM cap and #6259 for the position of this wait.
   * <p>
   * <b>This must be called BEFORE the page-manager lock is taken</b>, and it must hold nothing the flush thread
   * needs: it holds only {@link #queueSlotLock}, which the flush thread takes solely to notify (never to write), and
   * the slot it waits for is freed by the poll itself, before any page is written. So a wedged disk delays this wait
   * by at most the batch already being written, never indefinitely.
   *
   * @param database the database the batch belongs to, whose budget the slot comes out of. {@code null} - which only
   *                 the shutdown sentinel is - is admitted unconditionally: it carries no pages and belongs to no
   *                 budget.
   *
   * @return {@code true} when a slot was reserved, and the caller must hand it to
   *     {@link #scheduleFlushOfPages(List, BasicDatabase)} or give it back with
   *     {@link #releaseQueueReservation(BasicDatabase)}; {@code false} when the flush thread is shutting down and
   *     nothing more will be enqueued.
   */
  boolean reserveQueueSlot(final BasicDatabase database) throws InterruptedException {
    if (tryReserveQueueSlot(database))
      // THE COMMON CASE: THE DATABASE IS UNDER ITS BOUND, AND THE PUBLICATION PATH PAYS ONE CAS FOR IT
      return true;

    final long beginTime = System.currentTimeMillis();
    boolean reported = false;
    queueSlotWaits.incrementAndGet();
    queueSlotWaiters.incrementAndGet();
    try {
      while (running) {
        synchronized (queueSlotLock) {
          if (tryReserveQueueSlot(database))
            return true;
          queueSlotLock.wait(queueSlotWaitPollMillis);
        }

        // Reported from OUTSIDE the monitor: a log write is a file write, and holding this monitor across it would
        // make the flush thread's own signal queue behind it. Once per held committer, not once per round.
        if (!reported && System.currentTimeMillis() - beginTime > QUEUE_SLOT_WARN_MILLIS) {
          reported = true;
          LogManager.instance().log(this, Level.WARNING,
              "Commits on database '%s' have been throttled for %d ms waiting for room in its page-flush queue: the disk is not keeping up with the write rate, or flushing is suspended. The database holds %d of the %d batches allowed by '%s' (%d in the shared pipeline across all databases)",
              null, database != null ? database.getName() : "?", System.currentTimeMillis() - beginTime,
              slotsUsedBy(database), queueCapacity, GlobalConfiguration.PAGE_FLUSH_QUEUE.getKey(), queue.size());
        }
      }
      // SHUTTING DOWN. Deliberately no last-minute retry for a slot: the enqueue this reservation is for is itself
      // gated on `running`, so a slot handed out now would be released unused one line later - and the batch is
      // recovered from the WAL either way, its entry never having been acked.
      return false;
    } finally {
      queueSlotWaiters.decrementAndGet();
    }
  }

  /**
   * Non-blocking half of {@link #reserveQueueSlot(BasicDatabase)}: takes a slot only while THIS database is provably
   * under its bound.
   */
  boolean tryReserveQueueSlot(final BasicDatabase database) {
    if (database == null)
      // The shutdown sentinel. It occupies no budget, so there is nothing to take and nothing to give back.
      return true;

    final AtomicInteger slots = slotsInUse.computeIfAbsent(database, k -> new AtomicInteger());
    while (true) {
      final int used = slots.get();
      if (used >= queueCapacity)
        return false;
      if (slots.compareAndSet(used, used + 1))
        return true;
    }
  }

  /**
   * Gives a reserved slot back to a database's budget, for a publication that never reached an enqueue.
   * <p>
   * There is deliberately no "the batch took it" form: when the batch IS enqueued the slot stays occupied - ownership
   * passes to the batch until the flush thread polls it (see {@link #releaseSlotOfPolledBatch}) - so there is nothing
   * to give back and nobody to wake, which is what keeps the normal publication path from touching
   * {@link #queueSlotLock} at all.
   */
  void releaseQueueReservation(final BasicDatabase database) {
    if (database == null)
      return;

    final AtomicInteger slots = slotsInUse.get(database);
    if (slots == null)
      // The database was closed or dropped under us: removeAllPagesOfDatabase forgot its budget, and a budget that
      // no longer exists cannot be over-drawn.
      return;

    final int remaining = slots.decrementAndGet();
    // A count below zero means a slot was released twice, and unlike a leak it fails OPEN: admission would then hand
    // out more slots than the budget has, putting the enqueue it exists to protect back inside the page-manager lock.
    // Asserted rather than clamped - a clamp would hide it, and the test lanes run with -ea, which is where such a bug
    // gets written (same reasoning as the single-database batch assert in PagesToFlush).
    assert remaining >= 0 : "flush-queue slots of database '" + database.getName() + "' went negative (" + remaining + ")";
    signalQueueSlotAvailable();
  }

  /**
   * Releases the slot a batch occupied from the moment it was reserved to the moment it left {@link #queue}, giving
   * it back to the exact counter it was taken from rather than to whatever {@link #slotsInUse} holds for that path
   * now (see {@link PagesToFlush#slotCharged}).
   */
  private void releaseSlotOfPolledBatch(final PagesToFlush batch) {
    final AtomicInteger slots = batch.slotCharged;
    if (slots == null)
      // The shutdown sentinel, or a batch that reached the queue without going through offerBatch: neither was
      // charged, so neither has anything to give back.
      return;
    final int remaining = slots.decrementAndGet();
    assert remaining >= 0 : "flush-queue slots of database '" + (batch.database != null ? batch.database.getName() : "?")
        + "' went negative (" + remaining + ")";
  }

  /**
   * The busiest database's slot count: what {@code arcadedb.pageFlushQueue} bounds, and therefore the number an
   * operator can still compare against that setting now that {@code pageFlushQueueLength} is a sum across databases
   * (issue #6281). O(open databases), read once per stats scrape and never on a write path.
   */
  int maxSlotsUsedByAnyDatabase() {
    int max = 0;
    for (final AtomicInteger slots : slotsInUse.values())
      max = Math.max(max, slots.get());
    return max;
  }

  /** How many pipeline slots a database is currently using (reserved or queued). Package-private for the tests. */
  int slotsUsedBy(final BasicDatabase database) {
    if (database == null)
      return 0;
    final AtomicInteger slots = slotsInUse.get(database);
    return slots != null ? slots.get() : 0;
  }

  /** Wakes the callers parked in {@link #reserveQueueSlot(BasicDatabase)}, if any: on the flush path, usually none. */
  private void signalQueueSlotAvailable() {
    if (queueSlotWaiters.get() == 0)
      return;
    synchronized (queueSlotLock) {
      queueSlotLock.notifyAll();
    }
  }

  @Override
  public void run() {
    if (logContext != null)
      LogManager.instance().setContext(logContext);

    while (running || !queue.isEmpty()) {
      try {
        // FLUSH ALL THE PAGES
        flushPagesFromQueueToDisk(null, IDLE_POLL_MILLIS);

        retryFailedFlushes();

      } catch (final InterruptedException e) { // noopengrep: interrupted-exception-swallowed - see below
        // The flush thread's own interrupt is its stop signal: the loop drains the queue and ends. Restoring the flag would make
        // every poll of that drain throw again at once, and the loop would spin instead of draining
        running = false;
      } catch (final Throwable e) {
        LogManager.instance().log(this, Level.SEVERE, "Error on processing page flush requests", e);
      } finally {
        endFlushCycle();
      }
    }
  }

  /**
   * Ends a flush cycle (issue #13441): the batch this thread held when an entry of {@link #syncWrittenVersions} was
   * recorded has been processed by now, so the entries of the cycles before this one cannot stop anything any more.
   */
  private void endFlushCycle() {
    final long ended = flushCycles;
    flushCycles = ended + 1;
    if (!syncWrittenVersions.isEmpty())
      syncWrittenVersions.values().removeIf(entry -> entry[1] <= ended);
  }

  /**
   * Records that a page of the batch LEFT the flush pipeline: the per-database progress signal (#4928).
   * <p>
   * Reported on the counter the batch CARRIES rather than on one looked up per page (issue #6303, item 1) - see
   * {@link PagesToFlush#flushProgress}.
   */
  private static void bumpFlushProgress(final PagesToFlush batch) {
    if (batch.flushProgress != null)
      batch.flushProgress.incrementAndGet();
  }

  /**
   * Waits until all the pages of a database are flushed to disk, and nothing queued before that writes to its files any more.
   * <p>
   * Uses the {@link #pageIndex} as the authoritative source of truth for pending pages. Entries are added to
   * pageIndex BEFORE enqueueing and removed AFTER flushing each page, so checking pageIndex is race-free unlike
   * checking queue + nextPagesToFlush separately. It does not count a copy a synchronous write took out while this thread was writing its
   * batch (see {@link #detachCopiesSupersededBy}): the newer image is on disk, but the write of the copy could still be to come, and raise
   * the page count of a file rolled back, moved or dropped since. So the batches in the pipeline are waited for next (issue #15871).
   *
   * @return {@code true} when every page of the database reached the disk, {@code false} when the wait gave
   *     up: either interrupted, or no flush PROGRESS was observed for {@code arcadedb.flushAllPagesTimeout}
   *     milliseconds (#4928 - a wedged flush thread or unwritable disk used to hang close()/rename()/backup
   *     forever here). The window resets whenever the pending-page count decreases, so a healthy but slow
   *     backlog never trips it. Callers on the close path treat {@code false} as a crash-equivalent close:
   *     the WAL files and the lock file are preserved so the next open replays the unflushed pages.
   */
  protected boolean waitAllPagesOfDatabaseAreFlushed(final Database database) {
    return waitPagesOfDatabaseAreFlushed(database, false, Long.MAX_VALUE) == DrainOutcome.DRAINED;
  }

  /**
   * The bulk drain of a reader about to hold the files still (a snapshot barrier, a flush suspension), which finishes the job with the
   * commits excluded. It differs from {@link #waitAllPagesOfDatabaseAreFlushed} in what it does not wait for (issue #16014):
   * <ul>
   * <li>commits that keep the pipeline from ever being empty: once the pages pending at the call are written it goes on for at most
   * {@link #backlogSettleMaxMillis}, or a database written without a pause would hold the reader for as long as it is written;</li>
   * <li>with {@code stopWhenSuspended}, a suspension somebody else holds: the pages deferred by it are not written before it ends, and
   * the caller can join it instead.</li>
   * </ul>
   */
  DrainOutcome waitBacklogOfDatabaseIsFlushed(final Database database, final boolean stopWhenSuspended) {
    return waitPagesOfDatabaseAreFlushed(database, stopWhenSuspended, backlogSettleMaxMillis);
  }

  private DrainOutcome waitPagesOfDatabaseAreFlushed(final Database database, final boolean stopWhenSuspended,
      final long settleMaxMillis) {
    final long timeoutMs = database.getConfiguration().getValueAsLong(GlobalConfiguration.FLUSH_ALL_PAGES_TIMEOUT);
    int lastPending = Integer.MAX_VALUE;
    final AtomicLong flushedCounter = flushedPagesPerDatabase.computeIfAbsent(database, k -> new AtomicLong());
    long lastFlushed = flushedCounter.get();
    final long backlogFlushed = lastFlushed + Math.max(0, pageIndex.pendingOf(database));
    long backlogFlushedAt = -1;
    long lastProgressAt = System.currentTimeMillis();
    while (true) {
      final int pending = pageIndex.pendingOf(database);

      if (pending <= 0)
        return waitBatchesInTheQueue(database, timeoutMs) ? DrainOutcome.DRAINED : DrainOutcome.GAVE_UP;

      final boolean deferring = isDeferring(database);
      if (stopWhenSuspended && deferring)
        return DrainOutcome.SUSPENDED;

      final long now = System.currentTimeMillis();
      final long flushed = flushedCounter.get();
      if (deferring)
        // What is left waits for the end of the suspension, not for commits to pause: only the timeout below bounds that
        backlogFlushedAt = -1;
      else if (flushed >= backlogFlushed) {
        if (backlogFlushedAt < 0)
          backlogFlushedAt = now;
        else if (now - backlogFlushedAt > settleMaxMillis)
          return waitBatchesInTheQueue(database, timeoutMs) ? DrainOutcome.DRAINED : DrainOutcome.GAVE_UP;
      }
      if (pending < lastPending || flushed > lastFlushed) {
        // The flush is making progress ON THIS DATABASE. Two signals on purpose: on LIVE callers (rename,
        // backup-suspend, compaction shipping) sustained commits can keep the pending count from ever
        // dipping below its minimum while the flusher works flat out, so this database's pages leaving the
        // pipeline also reset the window. The signal is per-database by design: a busy sibling database
        // sharing the flush thread must not mask a wedged one.
        lastPending = Math.min(lastPending, pending);
        lastFlushed = flushed;
        lastProgressAt = now;
      } else if (timeoutMs > 0 && now - lastProgressAt > timeoutMs) {
        LogManager.instance().log(this, Level.SEVERE,
            "No flush progress for %d ms with %d pages of database '%s' still pending: giving up the wait. The caller preserves the WAL so the next open recovers the unflushed pages",
            null, timeoutMs, pending, database.getName());
        return DrainOutcome.GAVE_UP;
      }

      try {
        // Parks on the database's drain signal rather than sleeping (#6199): the wait ends the moment the last page
        // of this database leaves the pipeline, and the interval only bounds how often the timeout above is
        // re-evaluated. On a process cycling through many databases the old sleep rounded every close, rename,
        // compaction and backup suspension up to the next poll boundary even when the pipeline was already empty.
        pageIndex.awaitDrain(database, flushWaitPollMillis);
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        return DrainOutcome.GAVE_UP;
      }
    }
  }

  /**
   * Waits until this thread is done with the batches of the database that are in the queue, or were taken from it, at the call. The ones
   * queued later are not waited for: the queue is FIFO. A deferred batch is done with, its pages stay in {@link #pageIndex}.
   *
   * @return {@code false} when interrupted, or when no batch ended for {@code timeoutMs} (0 to wait without a bound)
   */
  private boolean waitBatchesInTheQueue(final Database database, final long timeoutMs) {
    final BatchProgress progress = batchProgressPerDatabase.get(database);
    if (progress == null)
      return true;

    final long target = progress.offered.get();
    for (int i = 0; i < BATCH_END_SPINS; i++) {
      if (progress.done.get() >= target)
        return true;
      Thread.onSpinWait();
    }

    long lastDone = progress.done.get();
    long lastProgressAt = System.currentTimeMillis();
    progress.waiters.incrementAndGet();
    try {
      // A thread that is not running writes nothing
      while (isAlive()) {
        final long done;
        synchronized (progress) {
          done = progress.done.get();
          if (done >= target)
            return true;
          if (done == lastDone)
            progress.wait(flushWaitPollMillis);
        }
        final long now = System.currentTimeMillis();
        if (done > lastDone) {
          lastDone = done;
          lastProgressAt = now;
        } else if (timeoutMs > 0 && now - lastProgressAt > timeoutMs && progress.done.get() == lastDone) {
          LogManager.instance().log(this, Level.SEVERE,
              "No flush progress for %d ms with a batch of pages of database '%s' still being written: giving up the wait", null, timeoutMs,
              database.getName());
          return false;
        }
      }
      return true;
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      return false;
    } finally {
      progress.waiters.decrementAndGet();
    }
  }

  /** Whether a thread waits for the end of a batch of the database (see {@link #waitBatchesInTheQueue}), for tests. */
  public boolean isABatchWaitedFor(final Database database) {
    final BatchProgress progress = batchProgressPerDatabase.get(database);
    return progress != null && progress.waiters.get() > 0;
  }

  protected void flushPagesFromQueueToDisk(final Database database, final long timeout) throws InterruptedException, IOException {
    // NO CAP CHECK HERE ANY MORE (issue #6200). The backpressure of #4728 used to live at this exact point: once
    // the deferred backlog crossed the cap the flush thread stopped polling ALTOGETHER, so the bounded queue filled
    // and scheduleFlushOfPages throttled the committing threads - of EVERY open database, not just of the suspended
    // one whose backlog it was, and (because publishPages holds the JVM-wide page-manager lock across the enqueue)
    // by blocking them inside that lock. A leader shipping a multi-GB snapshot of database A therefore stalled the
    // committers of unrelated databases B and C, whose pages could have been written to disk immediately and whose
    // flushing would have RELIEVED the heap rather than added to it. The cap now throttles the committers of the
    // suspended databases directly, before that lock is taken - see awaitDeferredBacklogUnderCap - and this thread
    // always drains.
    final PagesToFlush pagesToFlush = queue.poll(timeout, TimeUnit.MILLISECONDS);

    if (pagesToFlush != null) {
      // A slot of THIS batch's database is free again (issue #6281): give it back and admit a committer waiting for
      // one (issue #6259). Both happen HERE, before the batch is written, because the slot IS free from here - the
      // batch has left the queue - and the point of the whole mechanism is that a slow write delays the writes, not
      // the admission of the next committer. The signal reads one volatile when nobody is waiting, which is the
      // normal state of a pipeline no database has filled.
      releaseSlotOfPolledBatch(pagesToFlush);
      signalQueueSlotAvailable();

      // Publish the entry immediately after polling so that getCachedPageFromMutablePageInQueue()
      // can find pages that are no longer in the queue but not yet flushed to disk.  This
      // minimizes the window where a page is invisible to getMostRecentVersionOfPage().
      nextPagesToFlush.set(pagesToFlush);
      try {
        if (pagesToFlush == SHUTDOWN_THREAD)
          // SPECIAL CONTENT FOR SHUTDOWN
          running = false;
        else if (!pagesToFlush.pages.isEmpty()) {
          if (database == null || pagesToFlush.database.equals(database)) {
            if (database == null) {
              final Database db = (Database) pagesToFlush.database;
              // Check the suspended flag and defer the batch atomically under the per-database lock, so this
              // cannot interleave with the flag-clear + deferred-detach in setSuspended(false). Either we
              // observe "suspended" and the unsuspend's detach picks this batch up, or we observe "not
              // suspended" (flag already cleared) and fall through to flush it normally - never a defer that
              // outlives the detach.
              final Object suspendLock = suspendLock(db);
              synchronized (suspendLock) {
                awaitLastDeferredBatches(db, suspendLock);

                // AND THE LIVENESS CHECK BELONGS HERE, AHEAD OF THE SUSPENSION ONE (issue #6303, item 1). This is
                // the ONLY place in this class that reaches a per-database map through a batch's `database` field
                // rather than through a live instance the caller owns, and that field can be a database that closed
                // after the batch was polled. Databases compare by PATH (LocalDatabase.equals), so asking
                // `isSuspended` about a closed instance answers about whatever database is open at that path NOW: a
                // straggler batch of a database that no longer exists would be deferred into the backlog of one
                // REOPENED at the same path and charged to its deferred RAM - accounting drift in a database that
                // never queued a page, surfacing first as the #6200 drift-repair counter the regression tests
                // assert stays at zero.
                //
                // Dropping the batch instead loses nothing: it was not going to be written either way (the same
                // check further down already refused it), and its pageIndex entries were purged by
                // removeAllPagesOfDatabase. Its ack IS still given here (issue #6440): "recovered from the WAL"
                // only holds for a plain close(), where the files - and the WAL that protects them - survive.
                // A drop() deletes them all regardless, so nothing will ever replay this page; withholding the
                // ack only strands its WALFile.pagesToFlush counter above zero forever, which is exactly what
                // makes TransactionManager.close()'s retry loop burn its whole budget on a count that can never
                // be satisfied.
                //
                // Under the monitor, and therefore exact: LocalDatabase.close() sets open=false BEFORE the purge
                // that forgets this bookkeeping, and that purge takes this same monitor. So `isOpen()` true here
                // means the purge has not run yet and will collect whatever we defer; `isOpen()` false means the
                // batch belongs to nobody and is dropped. There is no third case in which a defer can outlive its
                // database.
                //
                // Returning from HERE, not breaking: this method handles exactly one polled batch per call, so the
                // return drops this batch and nothing else - and it is inside the outer try whose finally clears
                // nextPagesToFlush, which therefore still runs. Worth saying because the nesting is deep enough that
                // a future refactor lifting this block into a helper would silently take that finally with it.
                if (!db.isOpen()) {
                  // Both the index entry and the WAL ack are released together (issue #6440 review): releasing
                  // only the ack would leave pageIndex.pendingOf(db) inflated - "WAL says done, pageIndex says
                  // pending" - until removeAllPagesOfDatabase's later catch-all gets around to it.
                  abandonBatch(pagesToFlush);
                  return;
                }

                if (isSuspended(db)) {
                  // Deferred, this batch reaches the disk only when the backlog is resumed, cycles after the entries that
                  // stop its superseded copies have expired: those copies leave it now (issue #13441)
                  dropCopiesOlderThanASyncWrite(pagesToFlush);
                  // The charge goes in BEFORE the batch becomes visible to the resume: a resume that took the batch out
                  // and released its bytes first would find nothing charged to release, and a charge made after it
                  // would then outlive the backlog.
                  addDeferredRAM(db, batchRAM(pagesToFlush));
                  // ONE ATOMIC STEP ON THE MAP, not computeIfAbsent(...).offer(...): the resume's Phase 1 detaches this
                  // database's backlog with deferredByDatabase.remove() WITHOUT suspendLock (it writes the batches for as
                  // long as the backlog takes, and the flush thread needs that monitor to decide), so a remove landing
                  // between the lookup and the offer left the batch in a queue nothing referenced any more: Phase 1 had
                  // already walked it and Phase 2 finds no entry, so the batch was never written, its pages stayed in
                  // pageIndex and pinned the database's pending count above zero until close() gave up on it. compute()
                  // runs the offer inside the map's own section for the key, so the detach sees the batch or is followed
                  // by an entry of its own, which Phase 2 detaches and writes.
                  deferredByDatabase.compute(db, (key, backlog) -> {
                    final ConcurrentLinkedQueue<PagesToFlush> deferred = backlog != null ? backlog : new ConcurrentLinkedQueue<>();
                    final Runnable hook = testHookWhileABatchIsBeingDeferred;
                    if (hook != null)
                      hook.run();
                    deferred.offer(pagesToFlush);
                    return deferred;
                  });
                  return;
                }
              }
            }

            if (!pagesToFlush.database.isOpen()) {
              // None of this batch will ever be written (issue #6440): release both the index entry and the WAL
              // ack for every page, rather than leaving pageIndex.pendingOf() inflated and their
              // WALFile.pagesToFlush counters stranded above zero forever.
              abandonBatch(pagesToFlush);
              return;
            }

            synchronized (pagesToFlush.pages) {
              for (final MutablePage page : pagesToFlush.pages) {
                if (!pagesToFlush.database.isOpen()) {
                  // Database was closed/dropped concurrently (e.g., during test teardown).
                  // Clean up remaining pageIndex entries and release their WAL acks (issue #6440): none of
                  // these pages will ever be written either, so withholding the ack only strands
                  // TransactionManager.close()'s retry loop on a count that can never be satisfied.
                  LogManager.instance().log(this, Level.FINE, "Skipping page flush for closed database '%s'",
                      pagesToFlush.database.getName());
                  abandonBatch(pagesToFlush);
                  break;
                }
                boolean keepIndexed = false;
                try {
                  if (pageManager.flushPage(page))
                    supersedeFailedFlush(page);
                } catch (final InterruptedIOException e) {
                  if (Thread.currentThread() != this)
                    throw e;
                  // #4924 follow-up: an interrupt of the flush thread is a shutdown request, never permission to
                  // drop a dirty page. Its WAL entry was already acked to the committer, so skipping the write
                  // would silently lose the page for readers once the cache evicts it, and abandoning the batch
                  // would leak its entries in pageIndex (hanging waitAllPagesOfDatabaseAreFlushed on close).
                  // Clear the flag (concurrentPageAccess rejects any I/O while it is set), stop accepting new
                  // work and retry the write: the run() loop then drains the remaining queue before exiting.
                  // The retry is NOT unbreakable: concurrentPageAccess re-checks the interrupt flag on every
                  // iteration of its I/O-slot spin, so a fresh interrupt surfaces as a second
                  // InterruptedIOException, contained below. A slot held forever by hung I/O would still spin,
                  // but that risk is pre-existing and shared by every flush path, interrupted or not.
                  Thread.interrupted();
                  running = false;
                  try {
                    if (pageManager.flushPage(page))
                      supersedeFailedFlush(page);
                  } catch (final DatabaseMetadataException e2) {
                    // FILE DELETED, CONTINUE WITH THE NEXT PAGES (same handling as the primary attempt). Unlike
                    // a genuine I/O failure, there is nothing left to recover this page onto - ack its WAL file
                    // (issue #6440), mirroring removePagesOfFileFromBatch's existing policy for the same cause.
                    LogManager.instance().log(this, Level.WARNING, "Error on flushing page '%s' to disk", e2, page);
                    ackWalFileOfAbandonedPage(page);
                  } catch (final IOException | RuntimeException e2) {
                    // Double fault: the retry failed too (a fresh interrupt broke the I/O-slot spin, the disk genuinely
                    // errored, or an unchecked failure no sibling clause of this block contains, issue #15912). Do NOT let it
                    // escape and abort the batch: the remaining pages must still be flushed and released from pageIndex
                    // or the database close would hang. This page's WAL entry was never acked (notifyPageFlushed not reached), so
                    // it is recovered from the WAL.
                    LogManager.instance().log(this, Level.SEVERE,
                        "Error on flushing page '%s' to disk after interrupt, the page will be recovered from the WAL on restart",
                        e2, page);
                    keepIndexed = !tryRegisterFailedFlush(page);
                    // A re-interrupt set the flag again: clear it so the rest of the batch can reach the disk.
                    Thread.interrupted();
                  } catch (final Error e2) {
                    // Same as an Error of the first attempt, below
                    keepIndexed = !tryRegisterFailedFlush(page);
                    throw e2;
                  }
                } catch (final DatabaseMetadataException e) {
                  // FILE DELETED, CONTINUE WITH THE NEXT PAGES. Unlike a genuine I/O failure, there is nothing
                  // left to recover this page onto - ack its WAL file (issue #6440), mirroring
                  // removePagesOfFileFromBatch's existing policy for the same cause.
                  LogManager.instance().log(this, Level.WARNING, "Error on flushing page '%s' to disk", e, page);
                  ackWalFileOfAbandonedPage(page);
                } catch (final IOException e) {
                  // #4928: contain a plain I/O failure per page, same policy as the interrupt double-fault
                  // above. Letting it escape aborted the whole batch: the remaining pages were never flushed
                  // or retried, yet their pageIndex entries survived, so waitAllPagesOfDatabaseAreFlushed
                  // spun forever and close()/rename()/backup-suspend hung. The failed page's WAL entry was
                  // never acked (notifyPageFlushed not reached), which keeps its WAL file from being dropped:
                  // the page is durable via WAL replay on the next open, NOT repaired in place - until then,
                  // once the read cache evicts it, readers see the stale on-disk version.
                  LogManager.instance().log(this, Level.SEVERE,
                      "Error on flushing page '%s' to disk, the page will be recovered from the WAL on restart", e, page);
                  keepIndexed = !tryRegisterFailedFlush(page);
                } catch (final RuntimeException e) {
                  // Same containment as the IOException above, for an UNCHECKED failure (issue #7363). Without it
                  // an IllegalArgumentException out of PaginatedComponentFile.write() - what a file closed under
                  // this thread by an index compaction used to raise - unwound past the whole batch, so every page
                  // after it kept its pageIndex entry and its WAL ack forever and
                  // waitAllPagesOfDatabaseAreFlushed burned its full budget on close.
                  // RuntimeException and NOT Throwable: an Error is not something to keep flushing through, and
                  // containing one here would swallow it for the life of the thread. Those keep going to the
                  // top-level handler in run(), which is also the last resort for anything raised OUTSIDE this
                  // loop, exactly as before.
                  LogManager.instance().log(this, Level.SEVERE,
                      "Unexpected error on flushing page '%s' to disk, the page will be recovered from the WAL on restart", e,
                      page);
                  keepIndexed = !tryRegisterFailedFlush(page);
                } catch (final Error e) {
                  // An Error (typically OutOfMemoryError, which the JVM can raise at any allocation of a starved heap) still
                  // goes to the top-level handler, but NOT at the price of the page: the finally below used to drop it from
                  // the index unwritten, so once the read cache evicted it the next read - and the next commit's version
                  // probe - got the stale file image, and that commit silently overwrote this one. Kept readable instead:
                  // as a failed flush when that can be recorded, and in the index when even that fails.
                  keepIndexed = !tryRegisterFailedFlush(page);
                  throw e;
                } finally {
                  // Remove from index AFTER flushing: the page is now on disk and will be
                  // found in the read cache (putPageInReadCache was called at commit time).
                  // Reference identity ensures a NEWER MutablePage for the same PageId (queued
                  // by a later TX while this batch was waiting) is NOT removed from the index.
                  if (!keepIndexed)
                    removeFromFlushIndex(page);
                  bumpFlushProgress(pagesToFlush);
                }
              }
            }
          }
        }
      } finally {
        nextPagesToFlush.set(null);
        if (pagesToFlush.batchProgress != null)
          pagesToFlush.batchProgress.batchDone();
      }
    }
  }

  /**
   * Whether any page of the database is still anywhere in the flush pipeline. Used by the snapshot t0 barrier
   * (#6075) to tell "the pipeline drained and stayed drained" from "something is still feeding it", which since
   * #6125 can only be index compaction: the barrier's second drain runs with the publication lock held, so no
   * committer can queue a page.
   */
  boolean hasPendingPagesOfDatabase(final Database database) {
    return pageIndex.hasPendingOf(database);
  }

  /**
   * Waits for the flush pipeline of a database to empty, bounded by a HARD wall-clock deadline rather than by the
   * progress-based {@code arcadedb.flushAllPagesTimeout} (#6125).
   * <p>
   * This exists for exactly one caller: the snapshot t0 barrier's second drain, which runs with the JVM-wide
   * page-manager lock held. There it has to absorb only the handful of pages that were queued between the barrier's
   * first, lock-free drain and its acquisition of that lock, so it normally returns on the FIRST check - but a
   * flush thread wedged on a dead disk must not be able to hold the global lock for the 60 s the progress-based
   * timeout allows, which would stall every committer of every database in the JVM.
   * <p>
   * <b>Parks on the drain signal rather than polling (issue #6199).</b> It used to sleep 1 ms per round, and it does
   * that under the JVM-wide lock, so every one of those milliseconds was a millisecond in which no committer of any
   * database in the process could publish a page - a cost paid even when the pages had landed 999 us earlier. The
   * lock hold is now the time the writes actually take. Neither a spin nor a shorter sleep was the answer: what the
   * wait is waiting for is a synchronous file write, orders of magnitude longer than any sane spin, and a shorter
   * sleep would burn a core under a JVM-wide lock to improve the average without touching the worst case.
   * {@link #RESIDUAL_DRAIN_WAIT_POLL_MILLIS} survives as the bound on a hypothetical lost notification, which is why
   * it stays at the 1 ms this used to sleep: the worst case is unchanged, the common case is immediate.
   * <p>
   * <b>It does not wait while the flush is suspended (issue #16014)</b>: the pages left are deferred until that suspension ends, so the
   * wait would only spend its whole deadline with every committer of the JVM behind the lock.
   *
   * @return {@code true} when the pipeline emptied, {@code false} when the deadline expired first or the flush is suspended (the
   *     caller proceeds with a t0 that may sit slightly behind the last committed transaction, and says so).
   */
  boolean waitPendingPagesOfDatabaseUntil(final Database database, final long deadlineMillis)
      throws InterruptedException {
    while (hasPendingPagesOfDatabase(database)) {
      final long remaining = deadlineMillis - System.currentTimeMillis();
      if (remaining <= 0 || isDeferring(database))
        return false;
      pageIndex.awaitDrain(database, Math.min(remaining, RESIDUAL_DRAIN_WAIT_POLL_MILLIS));
    }
    return true;
  }

  /**
   * Waits for the pages of a database that are in the flush pipeline NOW to reach the disk, bounded by a hard
   * wall-clock deadline (issue #8843). Unlike {@link #waitAllPagesOfDatabaseAreFlushed}, the wait is not extended by
   * commits that land after the call: it ends as soon as the pipeline is empty OR as many pages of this database have
   * been written since the call as were pending at its start - the pipeline is FIFO, so that is the backlog the
   * caller found. A database under sustained writes therefore costs the caller the time its backlog takes to drain,
   * never the duration of the writes, and the deadline caps even that (a wedged disk, a suspended flush).
   * <p>
   * <b>The watermark is approximate.</b> It counts page WRITES: a page modified again by a later commit can be written
   * more than once while the backlog drains, so the count can be reached before every page of the original backlog
   * has landed. That can only happen under concurrent writes, where a reader of the files sees them change anyway. And
   * when this database has no flushed-pages counter (a close racing the call removed it) the watermark exit is
   * disabled: the wait degrades to "pipeline empty or deadline".
   * <p>
   * On a database with no further commits - the case the bootstrap fingerprint cares about - the first condition is
   * the one that ends the wait, so it is exact: every committed page is on disk when this returns {@code true}.
   *
   * @return {@code true} when the backlog found at the call reached the disk, {@code false} when the deadline expired
   *     first.
   */
  boolean waitPagesPendingNowOfDatabaseAreFlushedUntil(final Database database, final long deadlineMillis)
      throws InterruptedException {
    final int pendingAtStart = pageIndex.pendingOf(database);
    if (pendingAtStart <= 0)
      return true;

    // A READ, NOT computeIfAbsent: the counter is created when a batch of this database is enqueued, so with pages
    // pending it exists. A missing one (a close racing this call removed it) must not be re-created by a reader - it
    // would outlive the database - and the pipeline-empty exit below still ends the wait, or the deadline does.
    final AtomicLong existing = flushedPagesPerDatabase.get(database);
    final AtomicLong flushedCounter = existing != null ? existing : new AtomicLong();
    // The two reads are not atomic: pages flushed between them raise the target above the true backlog. Harmless - the
    // wait then ends on the pipeline emptying or on the deadline, only the early watermark exit is lost for that call.
    final long target = flushedCounter.get() + pendingAtStart;
    while (pageIndex.pendingOf(database) > 0 && flushedCounter.get() < target) {
      final long remaining = deadlineMillis - System.currentTimeMillis();
      if (remaining <= 0)
        return false;
      // The drain signal only fires when the pipeline empties, which under sustained writes may never happen: the poll
      // interval is what re-checks the flushed-pages watermark in that case.
      pageIndex.awaitDrain(database, Math.min(remaining, flushWaitPollMillis));
    }
    return true;
  }

  /**
   * Waits for the given pending pages of ONE file to leave the flush pipeline, bounded by {@code maxWaitMillis} (issue
   * #11805). Unlike {@link #waitPagesPendingNowOfDatabaseAreFlushedUntil} the wait ends when those pages are written,
   * whatever else the database still has queued behind them, and each pass looks only at the pages that were still
   * pending at the previous one. A page committed again meanwhile is pending again and keeps the wait going: the caller
   * asks about the newest committed image.
   *
   * @param pageNumbers the pages to wait for in {@code [0, count)}; compacted in place to the ones still pending
   *
   * @return how many of them are still pending, at the head of {@code pageNumbers}; 0 when all were written
   */
  int waitPagesOfFileAreFlushed(final Database database, final int fileId, final int[] pageNumbers, final int count,
      final long maxWaitMillis) {
    final long now = System.currentTimeMillis();
    final long deadlineMillis = maxWaitMillis >= Long.MAX_VALUE - now ? Long.MAX_VALUE : now + maxWaitMillis;
    int pending = count;
    try {
      while (true) {
        int stillPending = 0;
        for (int i = 0; i < pending; ++i)
          if (getCachedPageFromMutablePageInQueue(new PageId(database, fileId, pageNumbers[i])) != null)
            pageNumbers[stillPending++] = pageNumbers[i];
        pending = stillPending;
        if (pending == 0 || isSuspended(database))
          break;
        final long remaining = deadlineMillis - System.currentTimeMillis();
        if (remaining <= 0)
          break;
        // The drain signal fires only when the whole database's pipeline empties: the poll interval is what re-checks
        // the pages of this file while other files keep the pipeline busy
        pageIndex.awaitDrain(database, Math.min(remaining, flushWaitPollMillis));
      }
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
    }
    return pending;
  }

  /**
   * Bounded {@link #setSuspended(Database, boolean)} acquisition for the snapshot t0 barrier (#6125).
   * <p>
   * The unbounded version parks on {@code suspendLock} for as long as another suspender's resume is in flight, and
   * that resume synchronously writes up to {@code arcadedb.flushSuspendMaxDeferredRAM} (512 MB by default) of
   * deferred pages. The barrier calls this with the JVM-wide page-manager lock held, so an unbounded park there
   * would put every committer of every database behind that write. Giving up instead lets the barrier fail cleanly
   * and its consumer fall back to the suspend-and-freeze path, which is slower for the writers of ONE database
   * rather than briefly fatal for all of them.
   *
   * @return {@code true} when a suspender reference was acquired - and the caller must release it exactly once with
   *     {@code setSuspended(database, false)} - or {@code false} when the deadline expired first, in which case
   *     nothing was acquired.
   */
  boolean trySuspendUntil(final Database database, final long deadlineMillis) {
    final Object lock = suspendLock(database);
    synchronized (lock) {
      boolean interrupted = false;
      try {
        while (resumingDatabases.contains(database)) {
          final long remaining = deadlineMillis - System.currentTimeMillis();
          if (remaining <= 0)
            return false;
          try {
            lock.wait(Math.min(remaining, 100));
          } catch (final InterruptedException e) {
            interrupted = true;
          }
        }
        suspended.merge(database, 1, Integer::sum);
        return true;
      } finally {
        if (interrupted)
          Thread.currentThread().interrupt();
      }
    }
  }

  /**
   * Non-blocking join of an ALREADY, ACTIVELY suspended database (review on PR #8128, round 5).
   * <p>
   * {@code isSuspended(database)} is a lock-free peek: a caller that reads it {@code true} and only afterwards
   * calls the WAITING {@link #trySuspendUntil} can straddle a resume that is already in flight. If that resume
   * (another suspender's release) fully completes - {@code suspended.remove(database)}, THEN
   * {@code resumingDatabases.remove(database)} - before {@code trySuspendUntil}'s wait returns, that call's own
   * {@code suspended.merge} is a genuine 0-to-1 transition: this caller has become the fresh first suspender of
   * a brand-new window, not a joiner of the old one. A caller that had already decided "joined, skip the #8111
   * drain" from the stale peek would then run its callback against files that may still be missing whatever was
   * committed during the resume and had not yet been picked up by the ordinary flush thread - #8111 again,
   * reintroduced through this specific interleaving.
   * <p>
   * This method closes the gap by making the check and the join ONE atomic step, under the same
   * {@code suspendLock(database)} every transition of {@link #suspended}/{@link #resumingDatabases} already
   * uses, and by refusing rather than waiting when nothing is safely joinable right now: a database that is not
   * suspended, or whose last suspender is still resuming, is not something this call may join - the caller must
   * fall back to the full drain-then-acquire sequence, which is correct in both of those cases (see
   * {@code PageManager#suspendFlushAndExecute}).
   *
   * @return {@code true} only when the database was suspended AND no resume was in flight for it, in which case a
   *     suspender reference was atomically acquired - the caller must release it exactly once with
   *     {@code setSuspended(database, false)}, same as {@link #trySuspendUntil}. {@code false} otherwise, in which
   *     case nothing was acquired and nothing was waited for.
   */
  boolean tryJoinActiveSuspension(final Database database) {
    final Object lock = suspendLock(database);
    synchronized (lock) {
      if (resumingDatabases.contains(database))
        return false;
      final Integer count = suspended.get(database);
      if (count == null || count == 0)
        return false;
      suspended.merge(database, 1, Integer::sum);
      return true;
    }
  }

  public void waitForCurrentFlushToComplete(final Database database) throws InterruptedException {
    waitForCurrentFlushToCompleteUntil(database, Long.MAX_VALUE);
  }

  /**
   * Bounded {@link #waitForCurrentFlushToComplete(Database)} for the snapshot t0 barrier (#6125).
   * <p>
   * The unbounded version waits for the in-flight batch to reach the disk with no ceiling at all - it polls until
   * {@code PageManager.flushPage}'s synchronous {@code file.write} returns, and a write to a dead disk never does.
   * The barrier calls this with the JVM-wide page-manager lock held, so that wait has to be bounded like every other
   * step it performs there; a timeout is treated as a failure to establish t0, not as permission to proceed, because
   * the batch is half-written by definition and a snapshot taken over it would hold half a transaction.
   *
   * @return {@code true} when the pipeline is no longer writing this database's pages, {@code false} on deadline.
   */
  boolean waitForCurrentFlushToCompleteUntil(final Database database, final long deadlineMillis)
      throws InterruptedException {
    PagesToFlush current;
    while ((current = nextPagesToFlush.get()) != null && database.equals(current.database)) {
      if (System.currentTimeMillis() >= deadlineMillis)
        return false;
      Thread.sleep(1);
    }
    return true;
  }

  /**
   * Refcounted suspension (issue #5068). {@code value == true} adds a suspender: the return value is
   * {@code true} only for the FIRST suspender (count 0 to 1). {@code value == false} releases one
   * suspender: only the LAST release (count 1 to 0) resumes flushing - it synchronously flushes the
   * deferred batches and clears the flag - and returns {@code true}; a non-last release just decrements
   * the count and returns {@code false}, keeping the database suspended for the remaining suspenders.
   * <p>
   * A new suspender arriving while the last release is mid-resume waits until the resume completes:
   * otherwise its freshly acquired window would overlap the resume's synchronous page writes, exactly the
   * torn-read overlap this refcount exists to prevent. The wait is uninterruptible (the interrupt flag is
   * preserved and restored) and timed, so a lost notification degrades to polling instead of a hang.
   * <p>
   * Parking here uninterruptibly is an ACCEPTED TRADEOFF (#5074 review): the wait is bounded by the
   * resume's two phases, each of which writes at most {@code FLUSH_SUSPEND_MAX_DEFERRED_RAM} (the #4728 backpressure
   * cap) of deferred pages, and the only suspenders are admin-path threads - SQL BACKUP DATABASE, database
   * verify, and HA snapshot serving, the latter capped at {@code HA_SNAPSHOT_MAX_CONCURRENT} (default 2)
   * of Undertow's 500 workers and serialized per database by {@code SnapshotHttpHandler}. No pool can be
   * exhausted and shutdown is delayed by at most one bounded resume; a {@code flushPage} wedged on a dead
   * disk stalls the flush thread itself first, so this wait is never the limiting factor.
   */
  public boolean setSuspended(final Database database, final boolean value) {
    final Object lock = suspendLock(database);

    if (value) {
      synchronized (lock) {
        boolean interrupted = false;
        while (resumingDatabases.contains(database)) {
          try {
            lock.wait(100);
          } catch (final InterruptedException e) {
            interrupted = true;
          }
        }
        if (interrupted)
          Thread.currentThread().interrupt();

        final int count = suspended.merge(database, 1, Integer::sum);
        return count == 1;
      }
    }

    synchronized (lock) {
      final Integer count = suspended.get(database);
      if (count == null)
        // NOT SUSPENDED (E.G. UNBALANCED RELEASE OR DATABASE DROPPED MID-SUSPENSION): NOTHING TO RESUME
        return false;
      if (count > 1) {
        // OTHER SUSPENDERS STILL OWN THE WINDOW: JUST RELEASE THIS CALLER'S REFERENCE
        suspended.put(database, count - 1);
        return false;
      }
      // LAST SUSPENDER: RESUME BELOW. The count stays at 1 through Phase 1 so the flush thread keeps
      // deferring, and resumingDatabases blocks new suspenders until the flag is cleared in Phase 2.
      if (!resumingDatabases.add(database))
        // DEFENSIVE: A RESUME IS ALREADY IN FLIGHT (UNBALANCED CONCURRENT RELEASE)
        return false;
    }

    try {
      resumeFlushing(database);
    } finally {
      synchronized (lock) {
        // Idempotent on the success path (Phase 2 already removed the entry and the resume gate kept
        // anyone from re-adding it); on an unexpected exception out of the resume it heals the stuck
        // count so the database does not stay suspended forever.
        suspended.remove(database);
        resumingDatabases.remove(database);
        lock.notifyAll();
      }
      // The database is no longer suspended, so its committers are no longer subject to the deferred-backlog cap
      // even if the backlog of some OTHER suspended database is still over it (issue #6200).
      signalDeferredRAM();
    }
    return true;
  }

  /** What the writes of a resume met on the way, reported to the caller once the whole backlog is drained. */
  private static final class ResumeOutcome {
    /** The interrupt flag of the resuming thread was consumed: it is raised again at the end. */
    boolean   interrupted;
    /** The FIRST unexpected failure of a page write, re-raised at the end. */
    Throwable unexpected;
  }

  /**
   * Executes the resume of the LAST suspender: writes the deferred batches and clears the suspension.
   * <p>
   * EVERY deferred batch is written here, before any batch committed after it (issue #15886). The ones deferred while Phase 1
   * was writing used to go back to the tail of {@link #queue} once the suspension was cleared, behind batches committed
   * later: an older image of a page then landed over a newer one, and once both WAL entries were acknowledged nothing could
   * repair the file.
   */
  private void resumeFlushing(final Database database) {
    // If the unsuspending thread (e.g. backup/HA) is interrupted, the flag is consumed ONCE for the whole flush (a set flag
    // makes concurrentPageAccess reject every subsequent write, one throw+retry cycle per page) and restored at the end of
    // the method, so the caller still observes its own cancellation.
    final ResumeOutcome outcome = new ResumeOutcome();
    try {
      // Phase 1: write the batches accumulated while suspended. The database still counts as suspended, so the flush thread
      // goes on deferring its new batches, and serving the other databases, for as long as this takes.
      //
      // Serialized against detachPendingPages: the detach must either see these batches (and take its page out of
      // them) or run after they have all reached the disk. Otherwise a superseded copy written here could land after
      // a replicated write and roll the page version backwards.
      synchronized (replayDrainLock(database)) {
        final ConcurrentLinkedQueue<PagesToFlush> deferred = deferredByDatabase.remove(database);
        final Runnable testHook = testHookAfterDeferredBacklogSnapshot;
        if (testHook != null)
          testHook.run();
        writeDeferredBatches(database, deferred, outcome);
      }

    } finally {
      // PHASE 2 RUNS EVEN IF PHASE 1 THREW: the batches deferred during Phase 1 would otherwise stay undetached, their pages
      // pinned in pageIndex and their RAM charged to the cap for good. The one case not covered is the per-page finally of
      // writeDeferredBatches itself throwing: the pages after it keep their pageIndex entry, the next close of the database
      // waits out arcadedb.flushAllPagesTimeout and preserves the WAL, and they are recovered on the next open.
      resumeWithTheLastDeferredBatches(database, outcome);
    }

    if (outcome.unexpected != null) {
      // Raised only now, with the backlog drained and the suspension cleared: the caller must still learn that its
      // resume failed, but not at the price of a pipeline left holding pages nothing will ever take out of it.
      if (outcome.unexpected instanceof final RuntimeException runtime)
        throw runtime;
      if (outcome.unexpected instanceof final Error error)
        throw error;
      throw new RuntimeException("Error on flushing the deferred pages of database '" + database.getName() + "'",
          outcome.unexpected);
    }
  }

  /**
   * Phase 2 of the resume: writes the batches deferred during Phase 1 with the flush thread held off this database, then
   * clears the suspension.
   * <p>
   * Under suspendLock the flush thread is told to wait AND the backlog is detached, so every batch it polled before is in
   * the backlog and every other one waits, in its hands or in the queue, until these are on disk. It waits by parking on the
   * monitor, not by contending for it: {@link #trySuspendUntil} takes the same monitor with the JVM-wide page-manager lock
   * held and a deadline to respect, so no page is written while holding it. The other databases wait behind it no longer
   * than for this thread writing the same batches itself, which is what it did when they went back to the queue.
   */
  private void resumeWithTheLastDeferredBatches(final Database database, final ResumeOutcome outcome) {
    // Consumed also when Phase 1 had nothing to write, or it would fail the first write below
    if (Thread.interrupted())
      outcome.interrupted = true;

    // Resolved once: a close racing this resume forgets the monitor, and the flush thread may be parked on this one
    final Object suspendLock = suspendLock(database);
    try {
      synchronized (replayDrainLock(database)) {
        final ConcurrentLinkedQueue<PagesToFlush> lastDeferred;
        synchronized (suspendLock) {
          lastDeferred = deferredByDatabase.remove(database);
          if (lastDeferred != null)
            writingLastDeferred.add(database);
          else
            // NOTHING WAS DEFERRED MEANWHILE, THE COMMON CASE: RESUMED IN THE SAME STEP
            suspended.remove(database);
        }
        writeDeferredBatches(database, lastDeferred, outcome);
      }
    } finally {
      synchronized (suspendLock) {
        // New suspenders are still gated out by resumingDatabases, removed by the caller after this
        suspended.remove(database);
        writingLastDeferred.remove(database);
        suspendLock.notifyAll();
      }

      // This database's backlog has provably ended, so release whatever is still charged to it - and ONLY to it: nothing can
      // defer another of its batches until the caller lets a new suspender in. Every page written or skipped above released
      // its own bytes, so this should always find zero; it is the per-database safety net (review of #6200).
      releaseResidualDeferredRAM(database);

      if (outcome.interrupted)
        // Consumed by one of the two phases: restore it so the caller still observes its own cancellation.
        Thread.currentThread().interrupt();
    }
  }

  /**
   * Parks the flush thread while the resume of the database writes its last deferred batches (issue #15886). Called with the
   * database's {@code suspendLock} held, before anything is decided about the batch just polled.
   */
  private void awaitLastDeferredBatches(final Database database, final Object suspendLock) {
    while (writingLastDeferred.contains(database))
      try {
        // Timed, so a lost notification degrades to polling
        suspendLock.wait(100);
      } catch (final InterruptedException e) { // noopengrep: interrupted-exception-swallowed - see below
        // A shutdown request, never permission to drop the batch already polled (#4924): stop accepting work and go on. The
        // flag stays consumed, since any page write is rejected while it is set.
        running = false;
      }
  }

  /** Writes detached deferred batches in the order they were committed. Called with the database's {@link #replayDrainLock} held. */
  private void writeDeferredBatches(final Database database, final ConcurrentLinkedQueue<PagesToFlush> deferred,
      final ResumeOutcome outcome) {
    if (deferred == null)
      return;

    for (final PagesToFlush batch : deferred) {
      synchronized (batch.pages) {
        for (final MutablePage page : batch.pages) {
          boolean keepIndexed = false;
          try {
            // A page whose database closed mid-unsuspend is NOT written - there is nothing left to write it
            // to - but it still leaves the backlog through the finally below. Skipping it (which is what the
            // `continue`/`break` here used to do) stranded its bytes in the deferred accounting for the life
            // of the process, and every LATER suspension would then be throttled by that much: the drift the
            // blanket "reset the counter when nothing is deferred anywhere" net existed to absorb. Releasing
            // it at the source is exact, and per database, so no reset can ever wipe a sibling's live count.
            // Its WAL ack is released too (issue #6440): nothing will ever replay it once the database is
            // gone, and withholding the ack only strands TransactionManager.close()'s retry loop.
            if (batch.database.isOpen()) {
              if (pageManager.flushPage(page))
                supersedeFailedFlush(page);
            } else
              ackWalFileOfAbandonedPage(page);
          } catch (final DatabaseMetadataException e) {
            // FILE DELETED, CONTINUE WITH THE NEXT PAGES. Nothing left to recover this page onto - ack its
            // WAL file (issue #6440), mirroring removePagesOfFileFromBatch's policy for the same cause.
            LogManager.instance().log(this, Level.WARNING, "Error on flushing deferred page '%s' to disk", e, page);
            ackWalFileOfAbandonedPage(page);
          } catch (final InterruptedIOException e) {
            // Don't drop the deferred dirty page, its WAL entry was already acked: consume the flag and
            // retry the write once.
            outcome.interrupted = true;
            Thread.interrupted();
            try {
              if (pageManager.flushPage(page))
                supersedeFailedFlush(page);
            } catch (final DatabaseMetadataException e2) {
              // File dropped: nothing left to recover this page onto - ack its WAL file (issue #6440).
              LogManager.instance().log(this, Level.WARNING, "Error on flushing deferred page '%s' to disk", e2, page);
              ackWalFileOfAbandonedPage(page);
              Thread.interrupted();
            } catch (final IOException e2) {
              // Contain every retry failure (re-interrupt, real I/O error): letting it escape would skip
              // the unsuspend phases below, leaving the database suspended with batches stranded in the
              // deferred map. An unflushed page is recovered from the WAL (its entry was never acked).
              // A fresh re-interrupt set the flag again: clear it so the remaining pages flush cleanly.
              LogManager.instance().log(this, Level.WARNING, "Error on flushing deferred page '%s' to disk", e2, page);
              keepIndexed = !tryRegisterFailedFlush(page);
              Thread.interrupted();
            } catch (final Throwable e2) {
              // No sibling clause of this block contains it (issue #15912)
              keepIndexed = !containUnexpectedFailure(page, e2, outcome);
              Thread.interrupted();
            }
          } catch (final IOException e) {
            LogManager.instance().log(this, Level.WARNING, "Error on flushing deferred page '%s' to disk", e, page);
            keepIndexed = !tryRegisterFailedFlush(page);
          } catch (final Throwable e) {
            keepIndexed = !containUnexpectedFailure(page, e, outcome);
          } finally {
            // The page leaves the deferred backlog (flushed to disk), so release its reserved RAM (issue #4728).
            addDeferredRAM(database, -page.getPhysicalSize());
            if (!keepIndexed)
              removeFromFlushIndex(page);
            bumpFlushProgress(batch);
          }
        }
      }
    }
  }

  /**
   * ONE PAGE'S UNEXPECTED FAILURE MUST NOT ABANDON THE REST OF THE BACKLOG (review of #6223). Letting it escape the loop of
   * {@link #writeDeferredBatches} left every page after it in {@code pageIndex}, so the database's pending count stayed above
   * zero and the next close waited out the whole flushAllPagesTimeout before giving up. Contained like an I/O failure - the
   * page is recovered from the WAL, its ack was never given - and re-raised once the backlog is drained, so the caller still
   * learns that the resume failed.
   *
   * @return as {@link #tryRegisterFailedFlush}
   */
  private boolean containUnexpectedFailure(final MutablePage page, final Throwable e, final ResumeOutcome outcome) {
    if (outcome.unexpected == null)
      outcome.unexpected = e;
    LogManager.instance().log(this, Level.SEVERE,
        "Unexpected error on flushing deferred page '%s' to disk, the page will be recovered from the WAL on restart", e, page);
    return tryRegisterFailedFlush(page);
  }

  public boolean isSuspended(final Database database) {
    final Integer count = suspended.get(database);
    return count != null && count > 0;
  }

  /**
   * Whether the pending pages of the database stay where they are until somebody else ends a suspension. False while the last suspender
   * resumes, since it is writing them. A look without the lock: {@link #tryJoinActiveSuspension} is what decides to join.
   */
  private boolean isDeferring(final Database database) {
    return isSuspended(database) && !resumingDatabases.contains(database);
  }

  /** Returns the stable per-database monitor used to serialize the suspend check/defer against unsuspend. */
  private Object suspendLock(final Database database) {
    return suspendLocks.computeIfAbsent(database, k -> new Object());
  }

  /** Package-private so a white-box test can hold the monitor the resume's Phase 1 starts with. */
  Object replayDrainLock(final Database database) {
    return replayDrainLocks.computeIfAbsent(database, k -> new Object());
  }

  public void closeAndJoin() throws InterruptedException {
    running = false;
    // Release any committer parked on the deferred-backlog cap: its database may still be suspended, and the
    // backlog is only relieved by a resume that shutdown is not going to wait for (issue #6200).
    signalDeferredRAM();
    // And any committer waiting for a flush-queue slot, for the same reason: what it is waiting for is this thread
    // polling, and this thread is on its way out (issue #6259).
    signalQueueSlotAvailable();
    // The sentinel belongs to no database, so it draws on no database's budget and can never be refused (issue
    // #6281): before that, a queue filled by one database could swallow it, and the exit then had to wait for the
    // run loop to notice `running` on its own. It carries no pages, so admitting it costs nothing it could starve
    // anyone of.
    offerBatch(SHUTDOWN_THREAD, true);
    join();
  }

  /**
   * Removes a just-flushed page from the {@link #pageIndex}, but ONLY if the indexed value is still the
   * exact same instance that was flushed (issue #4544 - see {@link FlushPageIndex#removeIfSame}).
   */
  void removeFromFlushIndex(final MutablePage page) {
    pageIndex.removeIfSame(page);
  }

  /**
   * Gives up on a batch the pipeline will never write because its database or file is gone: every page leaves
   * {@link #pageIndex} and has its WAL ack released (issues #6440, #9832). The invariant every site that drops a batch
   * must hold - a page that will never be written must not keep the database's pending count above zero, nor its
   * {@code WALFile.pagesToFlush} - kept in one place so the next such site holds it by construction.
   */
  private void abandonBatch(final PagesToFlush batch) {
    synchronized (batch.pages) {
      for (final MutablePage page : batch.pages) {
        removeFromFlushIndex(page);
        ackWalFileOfAbandonedPage(page);
      }
    }
  }

  /**
   * Releases a page's WAL ack when it will never be written to disk because its file (or database) is gone,
   * never because a write genuinely failed (issue #6440). {@code takeWALFile()} is exactly-once, so calling
   * this after a normal successful flush (which already acked the page from inside {@link PageManager#flushPage})
   * is a safe no-op - the reference was already consumed.
   * <p>
   * Mirrors {@link PageManagerFlushThread#removePagesOfFileFromBatch} and {@link PageManager#flushPage}'s own
   * "file dropped"/"database closed" branches: without this, a page abandoned here for want of a file to write
   * it to leaves its {@code WALFile.pagesToFlush} counter stranded above zero forever, and
   * {@code TransactionManager.close()}'s retry loop burns its whole budget waiting on a count that can never be
   * satisfied. Do NOT call this for a genuine I/O failure (plain {@link java.io.IOException}) - there the file
   * still exists and the page must stay un-acked so the WAL is preserved for recovery on the next open.
   */
  private static void ackWalFileOfAbandonedPage(final MutablePage page) {
    final WALFile walFile = page.takeWALFile();
    if (walFile != null)
      walFile.notifyPageFlushed();
  }

  /**
   * Moves {@code delta} bytes into (positive) or out of (negative) the deferred backlog of a database, keeping the
   * per-database split and the derived total in step (issue #6200), and releases the committers waiting on the cap
   * when the total drops back under it.
   * <p>
   * The two counters are not updated atomically with respect to each other, and do not need to be: a reader that
   * catches the pair mid-update sees a per-database sum off by one batch from the total for a few instructions.
   * What they DO have to agree on is the amount that moves, which is why a release takes from the per-database
   * counter first and moves only what it actually got - see the release branch.
   */
  private void addDeferredRAM(final BasicDatabase database, final long delta) {
    if (delta == 0)
      return;

    if (delta > 0)
      deferredRAMByDatabase.computeIfAbsent(database, k -> new AtomicLong()).addAndGet(delta);
    else {
      // A release NEVER creates an entry: the only way to reach one here without a matching deferral is a database
      // whose bookkeeping was already purged by its close, and re-creating it with a negative value would both
      // report a nonsensical gauge and re-pin the closed instance as a map key.
      final AtomicLong bytes = deferredRAMByDatabase.get(database);
      if (bytes == null)
        // AND IT RELEASES NOTHING FROM THE TOTAL EITHER, which is why this returns rather than falling through.
        return;

      // THE PER-DATABASE COUNTER IS THE AUTHORITY ON WHAT MAY BE RELEASED: the take is atomic and clamped at zero,
      // and only what the counter actually still held moves off the JVM-wide total.
      //
      // Without that the same bytes are released twice. releaseResidualDeferredRAM takes a database's whole
      // remaining charge in ONE getAndSet(0) plus subtraction, and it is not mutually exclusive with the per-page
      // releases of that same database's resume: Phase 1 walks the deferred batches holding only replayDrainLock,
      // while the purge (close/drop) takes neither that nor anything else Phase 1 holds. So a purge landing
      // mid-resume takes bytes Phase 1 has not released yet, and Phase 1 then releases them again. A null check
      // alone does NOT cover it - this reference can be read BEFORE the purge removes the entry and used after -
      // which is why the guard is on the VALUE rather than on the entry.
      //
      // Getting it wrong drives the JVM-wide total NEGATIVE, and that total is what the cap is read from, so the
      // #4728 backpressure would be silently disabled for every OTHER suspended database in the process until
      // enough new deferrals pushed it back over the cap.
      final long releasing = -delta;
      final long before = bytes.getAndAccumulate(releasing, (current, amount) -> current - Math.min(current, amount));
      final long applied = Math.min(before, releasing);
      if (applied <= 0)
        // ALREADY TAKEN, BY THE RESIDUAL RELEASE OR BY A RACING ONE: NOTHING OF THIS CHARGE IS LEFT TO MOVE
        return;

      addDeferredRAMTotal(-applied);
      return;
    }

    addDeferredRAMTotal(delta);
  }

  /** Moves the JVM-wide total alone, for the residual release that has already zeroed the per-database part. */
  private void addDeferredRAMTotal(final long delta) {
    final long previous = deferredRAMBytes.getAndAdd(delta);
    // Signal only on the DOWNWARD crossing of the cap, so a resume that writes thousands of deferred pages takes the
    // monitor once instead of once per page, and a backlog that is growing never touches it at all.
    if (delta < 0 && maxDeferredRAM > 0 && previous >= maxDeferredRAM && previous + delta < maxDeferredRAM)
      signalDeferredRAM();

    if (previous + delta < 0)
      repairNegativeDeferredRAM();
  }

  /**
   * Last-resort guard on the ONE number the #4728 cap is read from.
   * <p>
   * Every release is of bytes a matching deferral put there, so with correct accounting the total cannot go below
   * zero - not even transiently, since a page has to be deferred before it can be released. A negative value is
   * therefore a bug, and unlike the per-database gauge (which {@link #getDeferredRAMBytesOf} merely clamps for
   * display) it is not cosmetic: the cap test is {@code total >= maxDeferredRAM}, so a total left below zero
   * DISABLES the backpressure for every suspended database in the process until enough new deferrals climb back
   * over the cap - the OOM this whole mechanism exists to prevent, silently re-enabled.
   * <p>
   * So it is both reported - once per process, because a drift of this kind repeats - and repaired. Reporting alone
   * would leave the protection off; repairing alone would hide the bug that turned it off.
   */
  private void repairNegativeDeferredRAM() {
    // getAndAccumulate, so the value REPORTED is the negative one that was found rather than the zero it became,
    // and so a total another thread has already repaired is left alone instead of being re-reported.
    final long negative = deferredRAMBytes.getAndAccumulate(0, (current, ignored) -> current < 0 ? 0 : current);
    if (negative >= 0)
      // ANOTHER THREAD GOT THERE FIRST: NOTHING WAS FOUND NEGATIVE HERE, SO NOTHING IS COUNTED OR SAID
      return;

    if (deferredRAMDriftRepairs.getAndIncrement() == 0)
      LogManager.instance().log(this, Level.WARNING,
          "The deferred page-flush backlog accounting went negative (%d bytes) and was reset to zero: this is a bug in the accounting, please report it. Until the reset the '%s' cap could not throttle the committers of a suspended database",
          null, negative, GlobalConfiguration.FLUSH_SUSPEND_MAX_DEFERRED_RAM.getKey());
  }

  /**
   * Releases whatever a database is STILL charged for once its backlog has provably ended - its last suspender
   * resumed, or it was closed or dropped - and forgets its entry.
   * <p>
   * Strictly per database, which is the point: the blanket reset this replaces zeroed the total and the whole split
   * whenever {@code deferredByDatabase} was observed empty, a check made on the resuming thread while the flush
   * thread could be deferring the FIRST batch of an unrelated database, and that database's fresh charge was then
   * wiped - its cap defeated until its next mutation (review of #6200). Nothing here can touch another database.
   * <p>
   * With the accounting now exact at the source (every path that takes a page out of the backlog releases its bytes,
   * including the pages skipped because their database closed mid-unsuspend) this should always find zero. It stays
   * because the alternative to healing a hypothetical drift is a total stuck above the cap, which would throttle the
   * committers of every later suspension in the process.
   */
  private void releaseResidualDeferredRAM(final BasicDatabase database) {
    final AtomicLong bytes = deferredRAMByDatabase.remove(database);
    if (bytes == null)
      return;
    final long residual = bytes.getAndSet(0);
    if (residual != 0) {
      LogManager.instance().log(this, Level.FINE,
          "Released %d residual deferred bytes of database '%s' whose backlog ended", null, residual, database.getName());
      addDeferredRAMTotal(-residual);
    }
  }

  private void signalDeferredRAM() {
    synchronized (deferredRAMLock) {
      deferredRAMLock.notifyAll();
    }
  }

  /**
   * Whether a deferred-batch queue is still held for this database. Exists so the regression test of issue #6200
   * can prove that purging a SUSPENDED database leaves no queue behind - one nothing would ever resume, pinning the
   * closed instance as a map key and its pages in RAM for the life of the process.
   */
  boolean hasDeferredBatches(final BasicDatabase database) {
    return deferredByDatabase.containsKey(database);
  }

  /** Bytes of dirty pages currently deferred for a single database (issue #6200, gauge of item 2 of #6087). */
  public long getDeferredRAMBytesOf(final BasicDatabase database) {
    final AtomicLong bytes = deferredRAMByDatabase.get(database);
    return bytes != null ? Math.max(0L, bytes.get()) : 0L;
  }

  /**
   * The committer-side half of the #4728 backpressure, and the reason the flush thread no longer has to stop
   * draining for everybody (issue #6200).
   * <p>
   * While a database is suspended (HA snapshot ship, full backup) its dirty pages cannot be written to disk and pile
   * up in {@link #deferredByDatabase}; on a busy leader shipping a multi-GB snapshot that exhausted the heap. The cap
   * that bounds it has to be JVM-wide, because heap is: what does NOT follow is that the RESPONSE should be. Only
   * the batches of suspended databases are ever deferred, so only their committers can grow the backlog, and only
   * they are held here. A database that is not suspended is never delayed by this: its pages go straight to the
   * disk, which strictly RELIEVES the heap pressure the cap exists to bound.
   * <p>
   * <b>This must be called BEFORE the page-manager lock is taken</b>, which is why it is a separate step of
   * {@code PageManager.publishPages} rather than a check inside {@code scheduleFlushOfPages}. Publication holds that
   * JVM-wide lock across both the page write and the flush enqueue, so a committer parked while holding it stalls
   * every committer of every database - the very coupling this method removes.
   * <p>
   * <b>And it must hold nothing the resume needs</b>, since the resume is what releases the backlog it waits for.
   * Checked for both entry points (review of #6223): a committer arrives through {@code publishPages}, before its
   * {@code lock()}; index compaction arrives through {@code writePages}, and cannot hold that lock at all, because
   * {@code LockContext.lock()} is PROTECTED and {@code com.arcadedb.index.lsm} neither shares the package nor
   * subclasses {@link PageManager} - a structural bar, not a property of the path it happens to take today (the
   * {@code updatePageVersion} it calls first does NOT lock; only {@code validateAndBumpVersions} wraps that).
   * Nothing outside this class can hold {@link #suspendLock} or {@link #replayDrainLock} at all, the resume takes no
   * database lock, and a waiter parked below has released {@link #deferredRAMLock} by definition. So the only thing
   * a parked caller holds is its own transaction's file locks, which the resume never asks for.
   * <p>
   * The wait ends when the backlog drops under the cap (the suspension resumed and wrote its deferred batches, or
   * the database was dropped) or when this database stops being suspended. It is bounded per round so a suspension
   * released without freeing any RAM still lets its committers out, and it stops waiting during shutdown so a
   * database left suspended cannot keep a committer parked past {@code closeAndJoin}.
   * <p>
   * <b>Only the ASYNCHRONOUS writers reach this</b>, and nothing is missing by it: what the cap bounds is
   * {@link #deferredByDatabase}, and {@link #flushPagesFromQueueToDisk} is the single place anything is ever put
   * there. A synchronous {@code writePages} goes straight to {@code flushPage} without passing through this thread
   * at all, so it cannot add a byte to the backlog and has nothing to be held for.
   */
  public void awaitDeferredBacklogUnderCap(final BasicDatabase database) throws InterruptedException {
    // The instanceof is a cast, not a filter: every page in the flush pipeline comes from a local Database (that is
    // what owns a PageManager at all), and the suspension bookkeeping this reads is keyed by Database. A
    // BasicDatabase that is not one has never been deferred and so can never be over the cap.
    if (maxDeferredRAM <= 0 || !(database instanceof final Database db) || !isSuspended(db))
      // NOT SUSPENDED: THE COMMON CASE, AND TWO MAP READS AWAY FROM THE PUBLICATION IT MUST NOT SLOW DOWN
      return;

    final long beginTime = System.currentTimeMillis();
    boolean reported = false;
    while (true) {
      synchronized (deferredRAMLock) {
        if (!running || deferredRAMBytes.get() < maxDeferredRAM || !isSuspended(db))
          return;
        deferredRAMLock.wait(DEFERRED_BACKLOG_WAIT_POLL_MILLIS);
      }

      // Reported from OUTSIDE the monitor: a log write is a file write, and holding this monitor across it would
      // make the resume that is releasing the backlog queue behind it. Once per held committer, not once per round:
      // a long suspension throttles many of them, and the point is to name the database whose backlog is doing it.
      if (!reported && System.currentTimeMillis() - beginTime > DEFERRED_BACKLOG_WARN_MILLIS) {
        reported = true;
        // Both backlogs, and the JVM-wide one named as such: the cap is on the total across every suspended
        // database, so the backlog holding this database's committers is very often NOT its own - which is the
        // whole subject of #6200, and precisely what an operator reading a single figure would misread. The
        // elapsed hold is reported rather than the threshold that triggered the report: the threshold is a
        // constant, while how long this committer has actually been held is the number the operator came for.
        LogManager.instance().log(this, Level.WARNING,
            "Commits on database '%s' have been throttled for %d ms: page flushing is suspended (backup or HA snapshot) and the JVM-wide deferred backlog is %s, of which %s is this database's own, at or above the '%s' cap",
            null, db.getName(), System.currentTimeMillis() - beginTime, FileUtils.getSizeAsString(deferredRAMBytes.get()),
            FileUtils.getSizeAsString(getDeferredRAMBytesOf(db)), GlobalConfiguration.FLUSH_SUSPEND_MAX_DEFERRED_RAM.getKey());
      }
    }
  }

  /** Sum of the in-RAM size of every page in a deferred batch, used to bound the deferred backlog (issue #4728). */
  private static long batchRAM(final PagesToFlush batch) {
    long bytes = 0;
    if (batch.pages != null)
      // Synchronize on the same monitor used by removePagesOfFileFromBatch / removeAllPagesOfDatabase, which
      // can concurrently mutate this list (it.remove() / clear()), to avoid a ConcurrentModificationException
      // and miscounting while a dropped file or database is being purged.
      synchronized (batch.pages) {
        for (final MutablePage page : batch.pages)
          bytes += page.getPhysicalSize();
      }
    return bytes;
  }

  long getFailedFlushPageCount() {
    return failedFlushPages.size();
  }

  /**
   * Whether a committed page of the database is missing from its file because its write failed (issue #15918). Such a page is not
   * counted as pending, see {@link #registerFailedFlush}, so whoever needs the files to be complete asks this too. One emptiness
   * check in the steady state.
   */
  boolean hasFailedFlushOf(final Database database) {
    if (failedFlushPages.isEmpty())
      return false;
    for (final MutablePage page : failedFlushPages.values())
      if (isOfOpenInstance(page) && database.equals(page.getPageId().getDatabase()))
        return true;
    return false;
  }

  /**
   * Gives {@link #retryFailedFlushes} the time to write the failed pages of the database. The writes stay on the flush thread: made
   * by the caller, one could land over a newer copy that thread is writing. Not worth waiting for while the database is suspended,
   * since nothing is retried then.
   *
   * @return {@code true} when no failed page is left, {@code false} when one still is at the deadline
   */
  boolean waitFailedFlushesOfDatabaseUntil(final Database database, final long deadlineMillis) throws InterruptedException {
    while (hasFailedFlushOf(database)) {
      final long remaining = deadlineMillis - System.currentTimeMillis();
      if (remaining <= 0 || isSuspended(database))
        return false;
      Thread.sleep(Math.min(remaining, FAILED_FLUSH_WAIT_POLL_MILLIS));
    }
    return true;
  }

  /** The version of the newest copy of the page still waiting to reach its file (queued or failed), -1 when none. Nothing allocated. */
  long pendingVersionOf(final PageId pageId) {
    long version = -1;
    final MutablePage page = pageIndex.get(pageId);
    if (page != null)
      version = page.getVersion();
    if (!failedFlushPages.isEmpty()) {
      final MutablePage failed = failedFlushPages.get(pageId);
      if (failed != null && isOfOpenInstance(failed))
        version = Math.max(version, failed.getVersion());
    }
    return version;
  }

  public CachedPage getCachedPageFromMutablePageInQueue(final PageId pageId) {
    MutablePage page = pageIndex.get(pageId);
    if (!failedFlushPages.isEmpty()) {
      final MutablePage failed = failedFlushPages.get(pageId);
      // A copy of a closed instance of the path is never served to the instance asking (#12857): its own database is gone, so the
      // commit-time version probe of the page would ask it for its file manager and fail with DatabaseIsClosedException
      if (failed != null && (page == null || failed.getVersion() > page.getVersion()) && isOfOpenInstance(failed))
        page = failed;
    }
    if (page != null)
      return new CachedPage(page, true);
    return null;
  }

  /** @return {@code false} when even the registration failed (a starved heap): the page must then stay in {@link #pageIndex} */
  boolean tryRegisterFailedFlush(final MutablePage page) {
    try {
      registerFailedFlush(page);
      return true;
    } catch (final Throwable registration) {
      if (failedFlushPages.get(page.getPageId()) == page)
        // Failed after the copy was recorded: the retry owns it, and nothing would ever take it out of the index
        return true;
      // Also on the copy itself, for the replay, which has taken it out of the index and puts it back
      page.markMissingFromFile();
      pageIndex.markMissingFromFile(page.getPageId());
      return false;
    }
  }

  /**
   * Keeps a committed page whose write to disk failed where every read can still find it.
   * <p>
   * Before this, the failed page left {@link #pageIndex} like a written one and survived only in the read cache: once
   * the cache evicted it, {@link PageManager#loadPage} read the OLDER image from the file, and so did the commit-time
   * version probe, so the next transaction on that page was built on stale content, passed its MVCC check and silently
   * overwrote the committed update - on a bucket page a record rewritten from its previous content, or a chunk slot
   * handed to a second record while the first one still points at it. The WAL ack is still withheld, so the page is
   * recovered from the WAL on the next open exactly as before; this only stops the running database from reading
   * behind its own commits, and lets {@link #retryFailedFlushes} put the page on disk once the disk accepts it again.
   * <p>
   * A page of an instance that is closed, or is closing, is never kept (issue #12857): its purge ({@link #removeAllPagesOfDatabase})
   * runs once, after the instance reports itself closed, so a failure reported after it - the flush thread was inside the write of
   * the page when the instance was dropped - registered a page nothing would ever remove: the retry skips the pages of a closed
   * database. {@link PageId} compares its database by PATH, so the next instance created on the same path found it as the flush
   * image of its own page, and its first commit failed with {@code DatabaseIsClosedException}, asked of the dropped instance by the
   * commit-time version probe. The check is made again AFTER the registration, as {@link PageManager#putPageInReadCache} does: the
   * close marks the instance closed (a volatile write) before it purges, so either the purge sees this page or this call sees the
   * instance closed and takes the page back itself.
   * <p>
   * The page taken back releases its WAL ack, unlike the purge of a plain close, which withholds it so the preserved WAL replays
   * the page. Both are right: a failure is reported BEFORE the page leaves {@link #pageIndex}, and a close's
   * {@link #waitAllPagesOfDatabaseAreFlushed} returns true only once every page has left it, so a failure reported after the
   * instance closed belongs to a drop (whose WAL is deleted, and whose close would otherwise wait on the ack) or to a close whose
   * wait gave up, which preserves the WAL whatever the acks say.
   * <p>
   * Not counted as pending: {@link #waitAllPagesOfDatabaseAreFlushed} keeps the #4928 guarantee of never hanging on a
   * page the disk refuses. Whoever copies the files or declares them durable asks {@link #hasFailedFlushOf} too (#15918).
   */
  void registerFailedFlush(final MutablePage page) {
    final Database database = (Database) page.getPageId().getDatabase();
    if (!database.isOpen()) {
      ackWalFileOfAbandonedPage(page);
      return;
    }

    if (isOlderThanASyncWrite(page)) {
      // A synchronous write put a newer image of the page on disk meanwhile (issue #13441): retried, this copy would
      // land over it. It is superseded, as a copy that write detached is
      page.markSupersededOnDisk();
      ackWalFileOfAbandonedPage(page);
      return;
    }

    final Runnable testHook = testHookBeforeAFailedFlushIsKept;
    if (testHook != null)
      testHook.run();

    failedFlushPages.merge(page.getPageId(), page, PageManagerFlushThread::newerFailedCopy);

    if (!database.isOpen()) {
      if (takeBackFailedFlush(page))
        ackWalFileOfAbandonedPage(page);
    } else if (isOlderThanASyncWrite(page) && takeBackFailedFlush(page)) {
      // Asked again AFTER the registration (issue #15919): a synchronous write that landed since the first look walked the pipeline
      // without finding this copy. It recorded its version before that walk, and the record outlives the flush cycle this copy
      // belongs to, so either the walk sees the copy or this look sees the record
      page.markSupersededOnDisk();
      ackWalFileOfAbandonedPage(page);
    }
  }

  /**
   * Takes back a copy just registered, by identity, as the purge does: another instance of the path can hold the entry of an equal
   * {@link PageId}.
   *
   * @return {@code false} when the copy was not there any more: who took it out answers for its WAL ack
   */
  private boolean takeBackFailedFlush(final MutablePage page) {
    final boolean[] removed = new boolean[1];
    failedFlushPages.computeIfPresent(page.getPageId(), (id, kept) -> {
      if (kept != page)
        return kept;
      removed[0] = true;
      return null;
    });
    return removed[0];
  }

  /**
   * The copy {@link #registerFailedFlush} and {@link FlushPageIndex#putBackFailed} keep when the page already has one. Same instance:
   * the newer version. Two instances of the same path (equal {@link PageId}s): the copy of the instance that is still open, whatever
   * the versions say. Without that, a failure of a closing instance that passed the first open check could replace the copy of the next
   * instance on the path, and the second check would then take it out by identity, leaving the next instance with no copy and the stale
   * file image. Open state rather than database identity: a {@link PageId} can carry the embedded database or a wrapper of the same
   * instance.
   */
  static MutablePage newerFailedCopy(final MutablePage current, final MutablePage failed) {
    if (!isOfOpenInstance(current))
      return failed;
    if (!isOfOpenInstance(failed))
      return current;
    return failed.getVersion() >= current.getVersion() ? failed : current;
  }

  /** Whether the instance the page belongs to is still open: a failed copy of a closed one is never served or kept (#12857). */
  private static boolean isOfOpenInstance(final MutablePage page) {
    return ((Database) page.getPageId().getDatabase()).isOpen();
  }

  /**
   * A copy of {@code flushed}'s page reached the disk: any older failed copy is superseded by it, a full page image
   * covering it, so it is dropped and its WAL ack released - the same policy as the superseded copies
   * {@link PageManager#materializePendingFlushOfPage} writes over.
   */
  private void supersedeFailedFlush(final MutablePage flushed) {
    if (failedFlushPages.isEmpty())
      return;
    final MutablePage[] superseded = new MutablePage[1];
    failedFlushPages.computeIfPresent(flushed.getPageId(), (id, failed) -> {
      if (failed == flushed || failed.getVersion() <= flushed.getVersion()) {
        superseded[0] = failed;
        return null;
      }
      return failed;
    });
    if (superseded[0] != null && superseded[0] != flushed)
      ackWalFileOfAbandonedPage(superseded[0]);
  }

  /**
   * Writes again the pages whose flush failed, at most once per {@link #FAILED_FLUSH_RETRY_INTERVAL_MS}. Runs on this
   * thread only, under the same per-database lock {@link #detachPendingPages} takes, so a replicated write of the page
   * can never be overtaken by the retry of an older copy. A database whose flushing is suspended is left alone: a
   * suspension promises the files do not change.
   */
  private void retryFailedFlushes() {
    if (failedFlushPages.isEmpty())
      return;
    final long now = System.currentTimeMillis();
    if (now - lastFailedFlushRetryMs < FAILED_FLUSH_RETRY_INTERVAL_MS)
      return;
    lastFailedFlushRetryMs = now;

    for (final MutablePage page : failedFlushPages.values()) {
      final Database database = (Database) page.getPageId().getDatabase();
      if (!database.isOpen() || isSuspended(database))
        continue;
      synchronized (replayDrainLock(database)) {
        if (failedFlushPages.get(page.getPageId()) != page)
          // Superseded or detached meanwhile
          continue;
        try {
          // Written, or released because its database or file is gone: either way the copy is settled
          final boolean written = pageManager.flushPage(page);
          failedFlushPages.remove(page.getPageId(), page);
          if (written)
            LogManager.instance().log(this, Level.INFO, "Page '%s' reached the disk on retry after a failed flush", page);
        } catch (final IOException | RuntimeException e) {
          LogManager.instance().log(this, Level.FINE, "Retry of the failed flush of page '%s' failed again", e, page);
        }
      }
    }
  }

  /** Purge on a plain close: the deferred batches keep their WAL acks withheld. See {@link #removeAllPagesOfDatabase(Database, boolean)}. */
  public void removeAllPagesOfDatabase(final Database database) {
    removeAllPagesOfDatabase(database, false);
  }

  /**
   * Forgets every pending page and every piece of per-database bookkeeping of a database that is being closed or
   * dropped.
   *
   * @param dropped {@code true} when the database's files are about to be deleted. It decides what happens to the WAL
   *                acks of the batches deferred while the database was suspended (issue #9881): on a drop nothing will
   *                ever write or replay those pages, so the acks are released; on a close the pages never reached the
   *                disk and the un-acked WAL entry is the only durable copy of them, so the acks stay withheld and the
   *                close preserves the WAL for the next open to replay.
   */
  public void removeAllPagesOfDatabase(final Database database, final boolean dropped) {
    // A database reopened at the same path starts its pages at fresh versions: it must not inherit these (#13441)
    forgetSyncWrites(database, -1);

    // Reference identity ON PURPOSE (issue #6440), not database.equals(pagesToFlush.database): LocalDatabase
    // compares by PATH, so a database dropped and immediately reopened at the same path (a restore, a
    // re-provision, or simply a test's @BeforeEach/@AfterEach hammering one fixed path) would otherwise have
    // THIS scan match the reopened instance's own still-pending batch too - discarding pages that were never
    // written or acked, permanently stranding the reopened instance's WALFile.pagesToFlush counter and hanging
    // its own close()/drop() for TransactionManager's whole retry budget. Only the EXACT instance being closed
    // may have its pages removed here. A wrapper of it is that instance too (issue #16014).
    for (final PagesToFlush pagesToFlush : queue.stream().toList())
      if (FlushPageIndex.isSameInstance(pagesToFlush.database, database)) {
        synchronized (pagesToFlush.pages) {
          // removeIfSame (via abandonBatch's removeFromFlushIndex), NOT pageIndex.remove(page.getPageId()) (issue #6440
          // review, fourth pass): that single-key overload is a plain, equals()-based pages.remove(), which collides
          // across same-path instances exactly like removeAllOfDatabase's bulk purge did before it was switched to
          // filtering by the VALUE's own PageId - a same-path sibling's live page could be sitting at this exact
          // (fileId, pageNumber) map slot (retained as THIS page's PageId key by Map.put()'s "keep the old key on an
          // equals() match" behavior) and get silently evicted, unacked, by this instance's own cleanup. removeIfSame
          // only ever removes the exact instance indexed here.
          //
          // The purged pages will never be flushed and their content is irrelevant (their database is gone): their WAL
          // acks are released so the close-time ack gate (#4928) is not tripped by stale pending counts. Exactly-once
          // against the racing flush loop (which does NOT remove pages from this batch list, so both paths can visit
          // the same page) via takeWALFile() inside ackWalFileOfAbandonedPage.
          abandonBatch(pagesToFlush);
          pagesToFlush.pages.clear();
        }
        // And take the emptied wrapper OUT of the queue rather than leaving it to be polled and skipped. It carries
        // no pages any more, so the poll would do nothing but release its slot - and by then this database's budget
        // is gone and, since databases compare by PATH, a database reopened at the same path in the meantime would
        // be the one that resolved. Removing it here is what makes that window not exist rather than merely
        // survivable (issue #6281 review, round 9; the slot it held goes with the budget dropped below).
        if (queue.remove(pagesToFlush) && pagesToFlush.batchProgress != null)
          pagesToFlush.batchProgress.batchDone();
      }

    // Also clean index entries for pages currently being flushed, and forget the database's pending count with them
    pageIndex.removeAllOfDatabase(database);

    // Failed copies go with the instance, by reference identity for the same reason as above. Their WAL acks stay
    // withheld: on a close they are what the next open replays (#4928). A copy of any other instance that is closed goes too
    // (#12857): nothing retries or serves it.
    failedFlushPages.values()
        .removeIf(page -> FlushPageIndex.isSameInstance(page.getPageId().getDatabase(), database) || !isOfOpenInstance(page));

    // Forget the per-database suspend bookkeeping so the dropped Database instance (and the resources it
    // pins) can be garbage collected instead of being retained for the flush thread's lifetime as a map key.
    //
    // The suspension flag and the deferred batches are dropped UNDER the database's own suspend monitor - the same
    // one flushPagesFromQueueToDisk holds across its isSuspended check AND its deferredByDatabase.compute defer, and the
    // same argument Phase 2 of the resume rests on. Without it the flush thread could observe "suspended" just
    // before this method runs and offer its batch just after, re-creating a deferred queue for a database this
    // method has already forgotten: nothing would ever resume it, so the batch, the map entry pinning the closed
    // instance and its RAM charge would all leak for the life of the process - and that leaked charge would
    // throttle the committers of every later suspension in the JVM. Ordering the flag before the detach matters
    // for the same reason it does in Phase 2: once it is clear, no further batch can be deferred (review of #6200).
    final ConcurrentLinkedQueue<PagesToFlush> droppedDeferred;
    synchronized (suspendLock(database)) {
      suspended.remove(database);
      resumingDatabases.remove(database);
      writingLastDeferred.remove(database);
      droppedDeferred = deferredByDatabase.remove(database);
    }
    // Only now, or a defer racing the block above would resolve a FRESH monitor and be excluded by nothing.
    suspendLocks.remove(database);
    replayDrainLocks.remove(database);
    flushedPagesPerDatabase.remove(database);
    batchProgressPerDatabase.remove(database);
    // Its pipeline budget goes with the rest of its bookkeeping (#6281). Batches of this database may still be in the
    // queue - emptied above, but still there - and will be polled after this: releaseSlotOfPolledBatch finds no entry
    // and does nothing, which is the right answer for a budget that no longer exists. Dropping it here is what keeps
    // the closed Database instance from being pinned as a map key for the flush thread's lifetime.
    //
    // Safe to drop rather than zero because nothing re-enters it for THIS database: every caller reaches here from
    // LocalDatabase.close() (the drop path and the final purge alike) or from the test-only kill simulation, and
    // close() has already set open=false, which is what PageManager.flushPage and the publication path check. A live
    // database never passes through here, so a later computeIfAbsent cannot mint a fresh budget that disagrees with
    // batches still physically in the queue (review of #6281, round 5).
    slotsInUse.remove(database);

    // Deliberately outside that monitor: batchRAM takes each batch's own monitor, and the one nesting this class
    // allows is suspendLock BEFORE batch.pages (what the defer path does). These batches are already detached, so
    // no one else can be looking at them, and keeping the accounting out here avoids widening that nesting.
    //
    // Their WAL acks depend on why the database goes away (issue #9881). On a drop the files are deleted, so the pages
    // will never be written nor replayed: the batch is abandoned like a queued one, or the stranded WALFile.pagesToFlush
    // count keeps TransactionManager.close() retrying to drop WAL files it never can (#6440). On a close the pages never
    // reached the disk - their database was suspended - so the acks stay withheld: the close's flush wait gives up on
    // them, the close becomes crash-equivalent, and the preserved WAL replays them on the next open. A close does not
    // wait on these acks either way: it only closes its WAL files, it deletes nothing.
    if (droppedDeferred != null)
      for (final PagesToFlush batch : droppedDeferred) {
        addDeferredRAM(database, -batchRAM(batch));
        if (dropped)
          abandonBatch(batch);
      }

    // The database is gone: drop its per-database backlog entry with the rest of its bookkeeping, taking whatever
    // it was still charged for out of the JVM-wide total with it - dropping the entry alone would leave the total
    // inflated by that much forever, throttling every later suspension (#6200).
    releaseResidualDeferredRAM(database);

    // Its committers cannot be throttled by a database that no longer exists, and neither can anyone else be by ITS
    // backlog: wake every waiter so they re-read a total that just lost this database's share.
    signalDeferredRAM();
  }

  /** Drops every pending {@link MutablePage} of a single dropped file from the queue, the deferred batches and the index. */
  public void removeAllPagesOfFile(final Database database, final int fileId) {
    // A file id reused after the drop starts its pages at fresh versions: it must not inherit these (#13441)
    forgetSyncWrites(database, fileId);

    for (final PagesToFlush pagesToFlush : queue.stream().toList())
      removePagesOfFileFromBatch(pagesToFlush, database, fileId);

    // Also drain batches deferred while the database is suspended (e.g. during a backup): they are
    // no longer in the main queue, so their MutablePages would otherwise leak until the unsuspend flush.
    final ConcurrentLinkedQueue<PagesToFlush> deferred = deferredByDatabase.get(database);
    if (deferred != null)
      for (final PagesToFlush pagesToFlush : deferred)
        // These pages leave the deferred backlog, so release their reserved RAM accounting (issue #4728).
        addDeferredRAM(database, -removePagesOfFileFromBatch(pagesToFlush, database, fileId));

    // Finally clean any index entry for a page currently being flushed.
    pageIndex.removeAllOfFile(database, fileId);

    for (final MutablePage page : failedFlushPages.values()) {
      final PageId pageId = page.getPageId();
      if (pageId.getFileId() == fileId && FlushPageIndex.isSameInstance(pageId.getDatabase(), database)
          && failedFlushPages.remove(pageId, page))
        ackWalFileOfAbandonedPage(page);
    }
  }

  /**
   * Takes EVERY copy of {@code pageId} pending in the flush pipeline out of it and hands them to the caller, which
   * becomes responsible for writing the most recent one to disk. Used by {@link TransactionManager#applyChanges},
   * which writes replicated / recovery pages straight to the file: while an older copy of the same page stays in the
   * pipeline, reads resolve it from {@link #pageIndex} instead of the file, and the eventual flush of that copy
   * overwrites the replicated page and rolls its version backwards.
   * <p>
   * Copies are matched by {@link PageId}, NOT by reference identity: successive commits can leave more than one
   * {@link MutablePage} for the same page pending at once (the newest in {@link #pageIndex}, an older one still
   * sitting in an earlier batch - the two-instance case {@link #removeFromFlushIndex} exists for, issue #4544).
   * Removing only the indexed instance would leave the older copy free to write the superseded version over the
   * replicated one. Every returned copy is superseded by the most recent one, whose content is a full page image
   * covering all of them, so the caller writes that one and releases the others' WAL acks.
   * <p>
   * The batch currently being written is also visited: the flush thread mutates the very same list, so the removal
   * may lose that race, which is why the caller waits for the in-flight batch to complete before writing.
   * <p>
   * Serialized against {@link #resumeFlushing}'s Phase 1 through {@link #replayDrainLock}: that phase detaches the
   * deferred batches and writes them from the resuming thread, outside both {@link #queue} and
   * {@link #nextPagesToFlush}, so without the mutex this walk could find the pipeline empty while a superseded copy
   * was still on its way to the disk.
   * <p>
   * ASSUMPTION: no other thread is scheduling a flush of this page concurrently. {@link #scheduleFlushOfPages}
   * publishes to {@link #pageIndex} BEFORE enqueueing, so a commit sitting between those two statements would have
   * its batch enqueued after this detach walked the queue, and that batch would still carry a superseded copy. This
   * holds on the only caller's path: replicated and crash-recovery replay is the sole writer of the pages it
   * applies - it goes through {@code writePageWithLock}, which never touches this pipeline - and it runs on a
   * follower or during recovery, where no local transaction is committing pages.
   *
   * @return every detached copy, most recent one included; empty when nothing was pending for this page.
   */
  List<MutablePage> detachPendingPages(final Database database, final PageId pageId) {
    return detachPendingPages(database, pageId, false);
  }

  /**
   * @param skipInFlight leave the batch being written alone instead of waiting for its monitor, which the flush thread
   *                     holds for the whole write: for a synchronous write, whose recorded version already stops the
   *                     copies of that batch (issue #13441), and which must not wait for the I/O of other pages of its
   *                     database.
   */
  private List<MutablePage> detachPendingPages(final Database database, final PageId pageId, final boolean skipInFlight) {
    // O(1) fast path for the common replay case of a page that is not in the pipeline at all. Deliberately
    // conservative: it skips the walk only when the WHOLE pipeline is empty, because a copy can outlive its
    // pageIndex entry (a newer instance flushed out of order removes the entry while an older one is still queued),
    // so "no entry for this pageId" alone would not prove the batches are clean.
    if (pageIndex.isEmpty() && queue.isEmpty() && deferredRAMBytes.get() == 0 && nextPagesToFlush.get() == null
        && failedFlushPages.isEmpty())
      return Collections.emptyList();

    synchronized (replayDrainLock(database)) {
      final MutablePage indexed = pageIndex.remove(pageId);
      final List<MutablePage> detached = new ArrayList<>(1);

      // A copy whose flush failed is pending too: it is the baseline the caller's write goes on top of
      final MutablePage failed = failedFlushPages.get(pageId);
      if (failed != null && FlushPageIndex.isSameInstance(failed.getPageId().getDatabase(), database)
          && failedFlushPages.remove(pageId, failed))
        detached.add(failed);

      // Iterated directly rather than through a snapshot: LinkedBlockingQueue's iterator is weakly consistent and
      // never throws ConcurrentModificationException, and this runs per replayed page, so the copy would be pure
      // overhead. The walk is bounded by the pipeline depth - since #6281 that is arcadedb.pageFlushQueue times the
      // number of OPEN DATABASES, the queue itself no longer carrying a capacity - plus the deferred backlog, which
      // is itself capped by arcadedb.flushSuspendMaxDeferredRAM.
      for (final PagesToFlush batch : queue)
        removePagesOfPageIdFromBatch(batch, pageId, detached);

      if (!skipInFlight)
        removePagesOfPageIdFromBatch(nextPagesToFlush.get(), pageId, detached);

      final ConcurrentLinkedQueue<PagesToFlush> deferred = deferredByDatabase.get(database);
      if (deferred != null)
        for (final PagesToFlush batch : deferred)
          // The copies leave the deferred backlog, so release their reserved RAM accounting (issue #4728).
          addDeferredRAM(database, -removePagesOfPageIdFromBatch(batch, pageId, detached));

      // The indexed copy is missing from every batch only in the mid-enqueue window ruled out above, but adding it
      // here keeps the caller's contract - "the pipeline no longer holds this page" - true without relying on it.
      if (indexed != null && !containsInstance(detached, indexed))
        detached.add(indexed);

      return detached;
    }
  }

  /**
   * Whether a copy of the page can be pending in this pipeline, for a synchronous write that is about to write it
   * (issue #13441). O(1), per page and not per database, so a database that mixes the two modes (an index compaction
   * writes synchronously while the commits of the same database flush asynchronously) pays for the pages it actually
   * has pending. The newest pending copy of a page stays indexed until it reaches the disk (removeFromFlushIndex runs
   * AFTER the write), older copies queued with it are flushed before it in FIFO order, the backlog of a suspension
   * included (issue #15886), and a failed copy is kept in failedFlushPages. The full walk of detachPendingPages is kept
   * for the replay path, which must not trust this.
   */
  boolean hasPendingCopy(final PageId pageId) {
    return pageIndex.get(pageId) != null || (!failedFlushPages.isEmpty() && failedFlushPages.get(pageId) != null);
  }

  /**
   * Takes out of the pipeline every pending copy of a page a commit has just written to its file SYNCHRONOUSLY, and
   * marks each one, so that it is never written (issue #13441). Called once that write is on disk and in the read cache,
   * and after it was recorded with {@link #recordSyncWrite} under the page's I/O lock: from that point the flush thread
   * skips any older copy it reaches, so a copy written or skipped before the detach gets here is harmless, and a write
   * that failed never detaches anything.
   * <p>
   * The synchronous image is newer than every pending copy: the commit passed its version check against
   * {@link #getCachedPageFromMutablePageInQueue}, so it was built on the most recent of them, and it is a full page
   * image. The caller releases the WAL acks of the copies returned.
   * <p>
   * The walk leaves alone the batch being written, and cannot see one the flush thread has polled from {@link #queue}
   * but not yet published in {@link #nextPagesToFlush}. The recorded version covers both: recorded pinned, it cannot
   * expire between the write and this walk, and the walk unpins it to the current flush cycle when it ends, since
   * whatever copy it missed was polled before that, so it belongs to this cycle at the latest. Skipping the batch being
   * written is what keeps a synchronous commit, which can run under the page manager's publication lock, from waiting
   * for the I/O of other pages of its database.
   * <p>
   * The detach's assumption holds here: the committer holds the commit lock of the page's file, so no other commit
   * can schedule a flush of this page meanwhile.
   * <p>
   * The page written can itself be one of the pending copies: a compaction writes a data page asynchronously when it
   * fills, then writes the same {@link MutablePage} instance again synchronously with the rest of its series
   * ({@code LSMTreeIndexCompactedStreamWriter.finishSeries}). That instance leaves the pipeline like the others, since
   * it is on disk, but it is neither marked nor returned: it is not a superseded copy, and its WAL ack is the one its
   * own write released.
   *
   * @return the OTHER copies taken out, possibly none.
   */
  List<MutablePage> detachCopiesSupersededBy(final MutablePage page) {
    final PageId pageId = page.getPageId();
    final List<MutablePage> detached = detachPendingPages((Database) pageId.getDatabase(), pageId, true);
    for (int i = detached.size() - 1; i >= 0; i--) {
      final MutablePage copy = detached.get(i);
      if (copy == page)
        detached.remove(i);
      else
        copy.markSupersededOnDisk();
    }
    // Unpinned now that the walk is over: whatever copy it missed was polled before it ended, so it belongs to the
    // current flush cycle at the latest, and the entry lives until that cycle ends
    final long cycle = flushCycles;
    syncWrittenVersions.computeIfPresent(pageId, (id, entry) -> new long[] { entry[0], cycle });
    return detached;
  }

  /**
   * Records that a synchronous write put this version of the page on its file while older copies of it could still be
   * in the pipeline (issue #13441). Called under the page's I/O lock right after the write. The entry is PINNED: no
   * flush cycle ends it until {@link #detachCopiesSupersededBy} has taken the copies out and unpinned it, since a copy
   * still queued at the write can be polled in a later cycle. See {@link #syncWrittenVersions}.
   */
  void recordSyncWrite(final MutablePage page) {
    syncWrittenVersions.merge(page.getPageId(), new long[] { page.getVersion(), Long.MAX_VALUE },
        (a, b) -> new long[] { Math.max(a[0], b[0]), Long.MAX_VALUE });
  }

  /**
   * Marks and releases every copy of a batch that a synchronous write has superseded on disk, so that no later write of
   * the batch can land it (issue #13441). One emptiness check in the steady state.
   */
  private void dropCopiesOlderThanASyncWrite(final PagesToFlush batch) {
    if (syncWrittenVersions.isEmpty() || batch.pages == null)
      return;
    synchronized (batch.pages) {
      for (final MutablePage page : batch.pages)
        if (!page.isSupersededOnDisk() && isOlderThanASyncWrite(page)) {
          page.markSupersededOnDisk();
          ackWalFileOfAbandonedPage(page);
        }
    }
  }

  /**
   * Whether a synchronous write already put a NEWER version of this page on its file. Read under the page's I/O lock
   * before a pending copy is written, so the copy never lands after that write (issue #13441). One emptiness check in
   * the steady state.
   */
  boolean isOlderThanASyncWrite(final MutablePage page) {
    if (syncWrittenVersions.isEmpty())
      return false;
    final long[] written = syncWrittenVersions.get(page.getPageId());
    return written != null && page.getVersion() < written[0];
  }

  private void forgetSyncWrites(final Database database, final int fileId) {
    if (!syncWrittenVersions.isEmpty())
      syncWrittenVersions.keySet()
          .removeIf(pageId -> (fileId < 0 || pageId.getFileId() == fileId)
              && FlushPageIndex.isSameInstance(pageId.getDatabase(), database));
  }

  private static boolean containsInstance(final List<MutablePage> pages, final MutablePage page) {
    for (int i = 0; i < pages.size(); i++)
      if (pages.get(i) == page)
        return true;
    return false;
  }

  /** Removes every copy of {@code pageId} from a batch into {@code detached} and returns the sum of their in-RAM size. */
  private long removePagesOfPageIdFromBatch(final PagesToFlush batch, final PageId pageId,
      final List<MutablePage> detached) {
    // pages is null for the SHUTDOWN_THREAD marker.
    if (batch == null || batch.pages == null)
      return 0;

    // A batch holds the pages of one database, and PageId compares its database the same way (by path), so a batch of
    // another database cannot hold the page. Skipped BEFORE its monitor (issue #13441): the flush thread holds the
    // monitor of the batch it is writing for the whole write, and a synchronous commit detaching its own page must
    // not wait for another database's batch to reach the disk.
    if (batch.database != null && !batch.database.equals(pageId.getDatabase()))
      return 0;

    long removedBytes = 0;
    synchronized (batch.pages) {
      for (final Iterator<MutablePage> it = batch.pages.iterator(); it.hasNext(); ) {
        final MutablePage page = it.next();
        if (pageId.equals(page.getPageId())) {
          it.remove();
          detached.add(page);
          removedBytes += page.getPhysicalSize();
        }
      }
    }
    return removedBytes;
  }

  /** Removes the dropped file's pages from a batch and returns the sum of their in-RAM size (issue #4728). */
  private long removePagesOfFileFromBatch(final PagesToFlush pagesToFlush, final Database database, final int fileId) {
    // pages is null for the SHUTDOWN_THREAD marker.
    //
    // Reference identity ON PURPOSE (issue #6931), NOT database.equals(pagesToFlush.database): this is the very
    // aliasing removeAllPagesOfDatabase was switched away from in #6440, a few methods up in this same file.
    // LocalDatabase compares by PATH, so dropping a file on THIS instance would otherwise match a same-path
    // sibling's still-pending batch (a restore, a re-provision, or a test reusing one fixed path) and discard
    // pages that were never written - releasing their WAL acks on the way out, so there is not even a WAL entry
    // left to replay them from: a silent write loss. Only the EXACT instance whose file was dropped may have its
    // batches purged here.
    if (pagesToFlush.pages == null || !FlushPageIndex.isSameInstance(pagesToFlush.database, database))
      return 0;

    long removedBytes = 0;
    synchronized (pagesToFlush.pages) {
      for (final Iterator<MutablePage> it = pagesToFlush.pages.iterator(); it.hasNext(); ) {
        final MutablePage page = it.next();
        if (page.getPageId().getFileId() == fileId) {
          // removeIfSame (via removeFromFlushIndex), NOT pageIndex.remove(page.getPageId()) (issue #6931): the
          // single-key overload is a plain, equals()-based pages.remove(), and PageId.equals()/hashCode() go
          // through path-based Database.equals() too - so a same-path sibling's LIVE page could be sitting at
          // this exact (fileId, pageNumber) map slot (retained as THIS page's PageId key by Map.put()'s "keep
          // the old key on an equals() match" behavior) and get silently evicted, unacked, by this instance's
          // own cleanup. Identical reasoning, and identical remedy, to removeAllPagesOfDatabase's own purge.
          // Nothing is missed by the narrower removal: removeAllPagesOfFile closes with a
          // pageIndex.removeAllOfFile that sweeps whatever entry this file still has.
          removeFromFlushIndex(page);
          it.remove();
          removedBytes += page.getPhysicalSize();
          // The purged page will never be flushed and its content is irrelevant (its file was dropped):
          // release its WAL ack so the close-time ack gate (#4928) is not tripped by stale pending counts.
          // takeWALFile makes the release exactly-once against the racing flush loop (which does NOT remove
          // pages from this batch list, so both paths can visit the same page).
          ackWalFileOfAbandonedPage(page);
        }
      }
    }
    return removedBytes;
  }
}
