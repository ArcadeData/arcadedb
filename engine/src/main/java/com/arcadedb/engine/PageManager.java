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
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.ConfigurationException;
import com.arcadedb.exception.DatabaseIsClosedException;
import com.arcadedb.exception.DatabaseMetadataException;
import com.arcadedb.exception.DatabaseOperationException;
import com.arcadedb.exception.PageSnapshotException;
import com.arcadedb.log.LogManager;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.utility.CallableNoReturn;
import com.arcadedb.utility.CoarseClock;
import com.arcadedb.utility.CodeUtils;
import com.arcadedb.utility.ExcludeFromJacocoGeneratedReport;
import com.arcadedb.utility.FileUtils;
import com.arcadedb.utility.LockContext;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.util.*;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.logging.Level;
import java.util.function.BiFunction;
import java.util.function.Consumer;

/**
 * Manages pages from disk to RAM. Each page can have different size.
 * <p>
 * <b>LOCK ORDER</b> for everything the point-in-time snapshot machinery of issue #6075 touches. It is stated here
 * rather than spread across the methods because no single call site shows more than two of these locks, so a change
 * to {@link #openSnapshot}, {@link FileManager#dropFile} or {@link FileManager#getOrCreateFile} could reintroduce a
 * cycle with no local signal that it had:
 * <ol>
 * <li>the per-database snapshot BARRIER monitor ({@code snapshotBarrierLocks}), taken first and only by
 * {@link #openSnapshot};</li>
 * <li>{@link TransactionManager#getApplyLock()};</li>
 * <li>this manager's own {@link com.arcadedb.utility.LockContext} lock;</li>
 * <li>the {@link FileManager} monitor (through {@link FileManager#executeWithFileSetLocked});</li>
 * <li>{@code snapshotRegistryLock}, always last.</li>
 * </ol>
 * {@link #openSnapshot} walks 1 to 5 in that order; {@link FileManager#dropFile} takes 4 then 5, which agrees. No
 * path takes the FileManager monitor and then this manager's lock, and none takes the registry lock and then
 * anything else - {@code PageSnapshot.close()} unregisters (5) and only then drops its retained files, holding
 * nothing. {@link #beginDatabaseClose} waits on (5) holding nothing else (#7458). {@link #suspendFlushAndExecute}
 * takes only (3), alone, for its fast-path join of an already-suspended database and for the equivalent
 * check inside its own residual drain; it takes 2 then 3 - the same order {@link #openSnapshot} uses for
 * that pair - only for the drain-then-acquire sequence that establishes a NEW freeze (issue #8111, then
 * #8128). Every path releases both before touching anything past them, or before running its callback.
 */
public class PageManager extends LockContext {
  public static final PageManager INSTANCE = new PageManager();

  /**
   * The database-level files a snapshot window carries alongside its pages, in the order they are captured. See
   * {@link #captureConfigurationFiles} for why {@code schema.prev.json} is one of them and why it has to be read
   * inside the t0 barrier (issue #7637). Private: the array is mutable, and the published contract is the
   * {@code PageSnapshot.SnapshotConfigFile} list, not this.
   */
  private static final String[] CONFIGURATION_FILE_NAMES = { LocalDatabase.CONFIGURATION_FILE_NAME,
      LocalSchema.SCHEMA_FILE_NAME, LocalSchema.SCHEMA_PREV_FILE_NAME };

  // Package-private (instead of private) so the white-box regression test for #4925/#4933 can assert on
  // the cache content and RAM accounting directly, without reflection.
  volatile ConcurrentMap<PageId, CachedPage> readCache;
  // MANAGE CONCURRENT ACCESS TO THE PAGES. THE VALUE IS TRUE FOR WRITE OPERATION AND FALSE FOR READ
  private final    ConcurrentMap<PageId, Boolean>    pendingFlushPages                     = new ConcurrentHashMap<>();
  private volatile long                               maxRAM;
  final            AtomicLong                        totalReadCacheRAM                     = new AtomicLong();
  // #5636: the counters below, down to totalChunkChainReadRetries, are exported as Prometheus COUNTERS (see
  // EngineMetricsBinder), which requires them never to decrease for the lifetime of the JVM. They are deliberately
  // reset nowhere - note close() resets only totalReadCacheRAM above, which is an instantaneous gauge. Adding a
  // "reset stats" affordance that touched them would make each reset read as a counter reset and fabricate a rate()
  // spike, which is the artifact #5636 exists to remove.
  private final    AtomicLong                        totalPagesRead                        = new AtomicLong();
  private final    AtomicLong                        totalPagesReadSize                    = new AtomicLong();
  private final    AtomicLong                        totalPagesWritten                     = new AtomicLong();
  private final    AtomicLong                        totalPagesWrittenSize                 = new AtomicLong();
  // #8523: LongAdder, NOT AtomicLong: BUMPED ON EVERY PAGE ACCESS OF EVERY THREAD, READ ONLY BY THE STATISTICS
  private final    LongAdder                         cacheHits                             = new LongAdder();
  private final    LongAdder                         cacheMiss                             = new LongAdder();
  private final    AtomicLong                        totalConcurrentModificationExceptions = new AtomicLong();
  private final    AtomicLong                        totalEdgeAppendMerges                 = new AtomicLong();
  private final    AtomicLong                        totalTxPageSlotMerges                 = new AtomicLong();
  private final    AtomicLong                        totalTxPageBuffersRecycled            = new AtomicLong();
  private final    AtomicLong                        totalEdgeListHeadMerges               = new AtomicLong();
  private final    AtomicLong                        totalMergesDeclinedByCoverage         = new AtomicLong();
  private final    AtomicLong                        totalChunkChainReadRevalidations      = new AtomicLong();
  private final    AtomicLong                        totalChunkChainReadRetries            = new AtomicLong();
  private final    AtomicLong                        evictionRuns                          = new AtomicLong();
  private final    AtomicLong                        pagesEvicted                          = new AtomicLong();
  // #6116: the snapshot totals below are exported as Prometheus counters together with the ones above, and
  // carry the same never-decrease requirement. They are JVM-wide like the rest of this class, so a database close
  // does not step them back.
  private final    AtomicLong                        totalSnapshotWindowsOpened            = new AtomicLong();
  private final    AtomicLong                        totalSnapshotWindowsInvalidated       = new AtomicLong();
  private final    AtomicLong                        totalSnapshotPreImagesCaptured        = new AtomicLong();
  // #6125: the two halves of totalSnapshotWindowsInvalidated. A cap breach is a TUNING problem (raise
  // PAGE_SNAPSHOT_MAX_SIZE, or give the spill volume room); a capture failure is a DISK problem. Both force the
  // consumer onto the writer-throttling fallback, so one summed counter cannot tell an operator which lever to pull.
  private final    AtomicLong                        totalSnapshotWindowsOverflowed        = new AtomicLong();
  private final    AtomicLong                        totalSnapshotWindowsFailed            = new AtomicLong();
  // #6125: the t0 barrier is the one stall this design still has, so it is measured like a Micrometer timer - a
  // count and a summed duration, whose ratio is the average, plus the high-water mark a percentile cannot be
  // reconstructed from a scalar snapshot.
  private final    AtomicLong                        totalSnapshotBarriers                 = new AtomicLong();
  private final    AtomicLong                        totalSnapshotBarrierMillis            = new AtomicLong();
  private final    AtomicLong                        maxSnapshotBarrierMillis              = new AtomicLong();
  private final    AtomicLong                        totalSnapshotBarriersInexact          = new AtomicLong();
  // #6132, item 2: a barrier that gives up before publishing a window was counted only as a barrier, indistinguishable
  // from one that succeeded. The two invalidation counters above require a window to EXIST, so they cannot see it.
  // Split by the step that gave up, because the answer differs: SUSPEND_TIMEOUT is a busy process (another suspender
  // resuming), FLUSH_TIMEOUT is a sick disk, and the rest is everything else - and the consumer's fallback to
  // suspend-and-freeze hides all three behind a backup that still completes, just by throttling every writer.
  private final    AtomicLong                        totalSnapshotBarriersFailed           = new AtomicLong();
  private final    AtomicLong                        totalSnapshotBarriersFailedSuspend    = new AtomicLong();
  private final    AtomicLong                        totalSnapshotBarriersFailedFlush      = new AtomicLong();
  private volatile long                              lastCheckForRAM                       = 0;
  // LIFECYCLE INVARIANT (#5070): flushThread and readCache are written only under LIFECYCLE_LOCK
  // during the 0->1 startup / 1->0 shutdown transitions, and read lock-free on the hot paths. That is safe
  // ONLY because a reader implies refcount > 0 (its database holds a reference), so no transition can run
  // concurrently. volatile: the barrier cost is negligible next to the
  // ConcurrentHashMap barriers already on these paths, and it removes the reliance on the external
  // database-publication happens-before for cross-thread visibility of the startup() writes.
  private volatile PageManagerFlushThread             flushThread;
  // Written only through beginPublication()/endPublication(), which serialize the increments on publicationGate: the page-manager
  // lock does not cover the replicated apply (#10941), so the two kinds of publisher can overlap. A reader's two samples bracket
  // its reads: the volatile write of the first increment is ordered before the page-cache writes it guards (ConcurrentHashMap puts), and the volatile read of the second sample after the reads' own
  // volatile cache reads, which is the ordering a seqlock needs without an explicit fence.
  private volatile long                               publicationSequence;
  private final    Object                             publicationGate = new Object();
  /**
   * Test-only seam run inside {@link #publishPages}, with the publication open and under the page-manager lock, once the first half of
   * the pages is in the read cache and before the second half (Task 14 of #10662): a test holds a commit half visible there. Null in
   * production.
   */
  static volatile  Runnable                           publishPagesHookForTesting;
  // awaitPublicationEnd: spins before it parks, and the length of each park
  private static final int                            PUBLICATION_WAIT_SPINS      = 64;
  private static final long                           PUBLICATION_WAIT_PARK_NANOS = 10_000L;
  // Publications in flight, guarded by publicationGate: the sequence is odd exactly while this is above zero
  private          int                                publicationsInFlight;
  // callWithPublicationsHeld, all guarded by publicationGate: the holds granted (never above zero while a publication is in flight),
  // the callers waiting for one, the publications waiting for the holds, and those of them that waited past PUBLICATION_DEFER_NANOS
  private          int                                publicationHolds;
  // One entry for each hold granted, the thread it was granted to
  private final    List<Thread>                       publicationHolders = new ArrayList<>(4);
  private          int                                publicationHoldsWaiting;
  private          int                                publicationsWaiting;
  private          int                                publicationsOverdue;
  // How long a publication that would start a new one defers to a caller waiting for a hold before it refuses new holds
  private static final long                           PUBLICATION_DEFER_NANOS     = 2_000_000L;

  // Publication stripes (seqlock per group of pages). Every path that makes a NEW version of a page visible - the commit's cache put
  // followed by the flush enqueue, the synchronous write, the replay's file write followed by its cache put - counts itself in
  // publicationsStarted BEFORE the first step and in publicationsFinished AFTER the last. A reader that loaded an image from the
  // file (or the flush queue) may cache it only if no publication of its stripe started since it looked, see loadPage. Without it a
  // committed version that was evicted from the cache before it reached the flush queue (or that was flushed and evicted while
  // the reader was between its file read and its cache put) could be replaced in the cache by the older image the reader holds, and
  // that image then answered getMostRecentVersionOfPage, so a transaction built on it passed the version check and overwrote the
  // committed version.
  private static final int PUBLICATION_STRIPES = 4096;
  static final         int LOAD_ATTEMPTS       = 4;
  // loadAfterQuietLook: how long a reader waits for a quiet look at its stripe before it logs it and before it gives up, the yields
  // before it parks, and each park
  private static final long QUIET_STRIPE_WARN_NANOS    = 1_000_000_000L;
  private static final long QUIET_STRIPE_GIVE_UP_NANOS = 10_000_000_000L;
  private static final int  QUIET_STRIPE_SPINS         = 16;
  private static final long QUIET_STRIPE_PARK_NANOS    = 50_000L;

  private final AtomicIntegerArray publicationsStarted  = new AtomicIntegerArray(PUBLICATION_STRIPES);
  private final AtomicIntegerArray publicationsFinished = new AtomicIntegerArray(PUBLICATION_STRIPES);

  /** The image a loading thread offers to the read cache, see {@link #putLoadedPageInReadCache}. One per thread, reused. */
  private static final class LoadedImageOffer {
    CachedPage page;
    int        stripe;
    int        finishedBefore;
    boolean    accepted;
  }

  private static final ThreadLocal<LoadedImageOffer> LOADED_IMAGE_OFFER = ThreadLocal.withInitial(LoadedImageOffer::new);

  // Runs inside readCache.compute, bin-locked on the key: refuses the offer when a publication of its stripe started since the look
  private final BiFunction<PageId, CachedPage, CachedPage> offerLoadedImage = (id, prev) -> {
    final LoadedImageOffer offer = LOADED_IMAGE_OFFER.get();
    if (publicationsStarted.get(offer.stripe) != offer.finishedBefore)
      return prev;
    offer.accepted = true;
    if (prev == null) {
      PUT_RAM_DELTA.get()[0] = offer.page.getPhysicalSize();
      return offer.page;
    }
    return VERSION_MONOTONIC_MERGE.apply(prev, offer.page);
  };

  /**
   * Test-only, null in production: called once per loadPage attempt, after the image was read (or found missing) and before it is offered
   * to the read cache.
   */
  static volatile Consumer<PageId> TEST_LOADED_IMAGE_HOOK = null;

  private volatile int                                freePageRAM;

  /**
   * #6075: the point-in-time snapshot windows currently open, {@code null} when there is none anywhere in the JVM -
   * which is the steady state. The write path therefore pays ONE volatile field read plus a branch the predictor
   * always gets right, inside a critical section that already performs a page-size {@code pwrite}: roughly 1 ns
   * against 10-50 us.
   * <p>
   * It is deliberately ONE nullable field and NOT a listener list: a {@code List<PageWriteListener>} iterated per
   * write costs real cycles and can go megamorphic, while a single nullable field inlines away. It is also a single
   * read yielding both the flag and the state, so there is no double-read race between "is a window open" and
   * "which window". Copy-on-write on registration, which only happens when a window opens or closes.
   */
  private volatile PageSnapshot[] activeSnapshots = null;
  private final    Object         snapshotRegistryLock = new Object();
  /**
   * Databases whose close is in progress (#7458), with the number of closers in flight: no snapshot window may open
   * on them, and {@link #beginDatabaseClose} waits until the ones already open are released. Counted rather than a
   * set, so two concurrent closers of the same database (a shutdown hook racing an explicit drop) keep the mark up
   * until the LAST of them has finished, not the first. Guarded by {@link #snapshotRegistryLock}, keyed like
   * {@code LocalDatabase.equals} - by path - so a wrapper and the embedded instance it wraps mark the same database.
   */
  private final    Map<Database, Integer> closingDatabases = new HashMap<>();
  /**
   * Windows that have left {@link #activeSnapshots} but whose {@code close()} has not finished releasing them: the
   * shadow may still be open and the files whose deletion they deferred may still be on disk. {@link #beginDatabaseClose}
   * counts these with the active ones, so a close never proceeds under a release still in progress - the registry
   * array alone would read zero from the first step of the window's close on. Guarded by {@link #snapshotRegistryLock}.
   */
  private final    Set<PageSnapshot> releasingSnapshots = new HashSet<>();
  /** How long {@link #beginDatabaseClose} waits between re-checks of the open windows; also its logging cadence. */
  private static final long CLOSE_WAIT_POLL_MILLIS = 10_000L;
  /**
   * #10657: how long {@link #beginDatabaseClose} waits before it reports, once, every window it is still waiting for -
   * who opened it, when, in which state, and the opening stack when {@code arcadedb.pageSnapshotTrackOpeners} is on. A
   * backup legitimately keeps a close waiting for as long as it runs, so this is not an error, but a window that is
   * never released keeps the close waiting forever, and without the report nothing says which one it is. Not final so
   * a test can lower it.
   */
  volatile long closeWaitReportMillis = 60_000L;
  /** Serializes the t0 barrier per database (NOT the windows themselves, which may overlap freely). */
  private final ConcurrentHashMap<Database, Object>              snapshotBarrierLocks = new ConcurrentHashMap<>();
  /**
   * Challenge C2: files dropped while a snapshot window is open are not deleted, so index compaction runs freely
   * during a backup instead of being postponed. The count is how many windows still need the file; the last one to
   * close performs the physical delete.
   */
  private final ConcurrentHashMap<ComponentFile, AtomicInteger> deferredFileDrops    = new ConcurrentHashMap<>();
  private final AtomicLong                                      snapshotCounter      = new AtomicLong();
  /**
   * Reused per-thread scratch for the page pre-image. Sized to the largest page seen by this thread, so a capture
   * allocates nothing after the first one; {@link PageShadow#store} copies out of it, so it can be recycled at once.
   */
  private static final ThreadLocal<byte[]> PRE_IMAGE_BUFFER = ThreadLocal.withInitial(() -> new byte[0]);
  // The bulk scan open on the thread (issue #11011), see beginBulkScan()
  private static final ThreadLocal<BulkScan> BULK_SCAN = new ThreadLocal<>();
  // The buffers of the bucket scan reading a batch on the thread (issue #16310), see enterScan()
  private static final ThreadLocal<ScanBuffers> SCAN_BUFFERS = new ThreadLocal<>();

  /**
   * Hard wall-clock budget for EVERYTHING the t0 barrier does with the JVM-wide page-manager lock held (#6125): the
   * residual drain, the suspension acquisition and the wait for the in-flight flush batch. It is a ceiling on how
   * long a wedged flush thread or a concurrent resume can stall every committer of every database in the JVM, which
   * neither the progress-based {@code arcadedb.flushAllPagesTimeout} (60 s) nor the uncapped waits those steps use
   * elsewhere would bound acceptably here.
   * <p>
   * It is not a wait the barrier is expected to use: the first, lock-free drain has already emptied the pipeline, so
   * all three steps normally return on their first check. Sized with a hundredfold margin over the one legitimately
   * slow case - a single large transaction's batch reaching the disk - so that exhausting it means something is
   * genuinely wrong rather than merely busy.
   */
  private static final long SNAPSHOT_BARRIER_MAX_MILLIS = 5_000;
  /**
   * How long a copy of the files waits for the retry of a page whose write failed (issue #15918), before it takes any lock of its
   * own. The flush thread retries about once a second, so this is a few attempts. Only a database with a failed page ever waits.
   */
  private static final long FAILED_FLUSH_MAX_WAIT_MILLIS = 5_000L;

  /** One eviction pass per window while the read cache is over its RAM cap. Read from the coarse clock, see {@link #checkForPageDisposal()}. */
  private static final long EVICTION_THROTTLE_MS = 100;
  /**
   * How far over its cap the read cache goes before the eviction stops waiting for its window (issue #16310): a twentieth. A pass frees
   * at least what is over the cap, so its cost is spread over that many page loads at least, and a thread that finds one running waits for
   * it, which is what keeps the pages of many readers from getting in faster than they go out.
   */
  private static final int  EVICTION_OVERSHOOT_DIVISOR = 20;
  /** A bucket larger than this fraction of the read cache is scanned without evicting anything for it (issue #16310). */
  private static final int  LARGE_SCAN_CACHE_DIVISOR = 4;

  /**
   * Fraction of the space still usable on the spill volume that the automatically sized shadow cap may claim
   * (#6125). Half, so a window can never be the reason a database runs out of disk: what remains still covers the
   * archive the backup is writing and the ordinary growth of the database while the window is open.
   */
  private static final int SNAPSHOT_MAX_SIZE_FREE_SPACE_DIVISOR = 2;

  /**
   * The installed test-only page-read fault injector, {@code null} when there is none - which is the steady state.
   * Declared here with the other fields, ahead of the interface that types it: a field after a nested type is a PMD
   * FieldDeclarationsShouldBeAtStartOfClass violation, and a forward reference to a type declared later in the same
   * file is perfectly ordinary Java. See {@link PageReadFaultInjector} for what it is for.
   */
  private static volatile PageReadFaultInjector pageReadFaultInjector = null;

  /** The installed test-only page-write fault injector, {@code null} when there is none. See {@link PageWriteFaultInjector}. */
  private static volatile PageWriteFaultInjector pageWriteFaultInjector = null;

  /**
   * Test-only hook, {@code null} otherwise: receives the page a flush decided to write, right after it looked at the state of the
   * database, so that a test can fence the database in between (issue #16328). JVM-wide: clear it in a {@code finally}.
   */
  static volatile Consumer<PageId> flushStateCheckedHookForTesting;

  /**
   * TEST-ONLY fault injection on the logical page-read funnel (#6282, item 4).
   * <p>
   * There was no way to make a specific page read fail on demand, and the paths whose WRONG ANSWER is the most
   * expensive in the engine are exactly the I/O-failure paths: {@code LocalBucket.findBrokenChunkChain} answering
   * "the chain is broken" for a page it merely could not read condemns a HEALTHY record permanently and points the
   * operator at {@code CHECK DATABASE FIX}, which deletes it. That defect was found by reading rather than by a
   * test, in the third review round of #6258, and it could not have been found by a test.
   * <p>
   * It hooks {@link #getCachedPage}, the funnel {@link #getImmutablePage} and {@link #getMutablePage} both go
   * through, rather than the physical read in {@link #loadPage}: a test that wants a read to fail has no way to keep
   * the page out of the read cache, so a hook on the physical read would simply never fire for a page the engine has
   * just written.
   * <p>
   * <b>Cost when nothing is installed</b>: one read of a {@code static volatile} reference that is always null and a
   * branch the predictor always gets right - the same shape, and the same reasoning, as {@link #activeSnapshots} on
   * the write path. Nothing is allocated and nothing is looked up.
   * <p>
   * Static because a test installs it before it has a {@link PageManager} reference to hand, and JVM-wide because
   * this class is. Tests MUST clear it in a {@code finally}. That also makes it the one piece of state here that
   * would not survive PARALLEL test execution: the engine module runs its tests sequentially today, and a move to
   * parallel execution needs this scoped per-test (or those tests kept off the parallel lane) before it happens.
   */
  @ExcludeFromJacocoGeneratedReport
  @FunctionalInterface
  public interface PageReadFaultInjector {
    /**
     * @throws IOException to make this logical page read fail, as a disk that could not serve the page would. Return
     *                     normally to let it proceed.
     */
    void onPageRead(PageId pageId) throws IOException;
  }

  /** Installs (or, with {@code null}, removes) the test-only page-read fault injector. See {@link PageReadFaultInjector}. */
  public static void setPageReadFaultInjector(final PageReadFaultInjector injector) {
    pageReadFaultInjector = injector;
  }

  /** The installed test-only page-read fault injector, {@code null} when there is none - which is the steady state. */
  public static PageReadFaultInjector getPageReadFaultInjector() {
    return pageReadFaultInjector;
  }

  /**
   * TEST-ONLY fault injection on the asynchronous page flush, the write-side twin of {@link PageReadFaultInjector}: it
   * makes {@link #flushPage} fail for a chosen page exactly as a disk that refused the write would (a full volume, an
   * I/O error), which is the one path whose consequence - a committed page that never reached the file - no test could
   * otherwise produce on demand. Same cost when nothing is installed (one read of a null {@code static volatile}), same
   * JVM-wide scope, and tests MUST clear it in a {@code finally}.
   */
  @ExcludeFromJacocoGeneratedReport
  @FunctionalInterface
  public interface PageWriteFaultInjector {
    /**
     * @throws IOException to make this page write fail. Return normally to let it proceed.
     */
    void onPageWrite(PageId pageId) throws IOException;
  }

  /** Installs (or, with {@code null}, removes) the test-only page-write fault injector. See {@link PageWriteFaultInjector}. */
  public static void setPageWriteFaultInjector(final PageWriteFaultInjector injector) {
    pageWriteFaultInjector = injector;
  }

  @ExcludeFromJacocoGeneratedReport
  public interface ConcurrentPageAccessCallback {
    void access() throws IOException;
  }

  public static class PPageManagerStats {
    public long maxRAM;
    public long readCacheRAM;
    public long pagesRead;
    public long pagesReadSize;
    public long pagesWritten;
    public long pagesWrittenSize;
    /**
     * Batches waiting in the flush pipeline across EVERY open database. Its scale changed with issue #6281: until
     * then the queue was capacity-bound to {@code arcadedb.pageFlushQueue}, so this reaching that value meant "the
     * pipeline is full". The bound is now per database, so this is a sum and can reach
     * {@code pageFlushQueue x open databases}. An alert comparing it against {@code pageFlushQueue} therefore no
     * longer says what it used to - {@link #pageFlushQueueMaxPerDatabase} is the number that still does.
     */
    public int  pageFlushQueueLength;
    /**
     * The busiest single database's share of that pipeline - reserved by a committer or occupied by its batch - which
     * is what {@code arcadedb.pageFlushQueue} actually bounds since issue #6281. This reaching the configured value
     * is the "a database is at its bound, and its committers are being held" signal that
     * {@link #pageFlushQueueLength} used to carry, and it is the one to alert on.
     */
    public int  pageFlushQueueMaxPerDatabase;
    public long cacheHits;
    public long cacheMiss;
    public long concurrentModificationExceptions;
    public long edgeAppendMerges;
    public long txPageSlotMerges;
    /**
     * See {@link PageManager#getMutablePage(PageId, int, boolean, boolean, byte[])}: page copies written into the array of a dropped
     * page image. Read by name by the tests that pin the recycling; not exported by the {@code Profiler} or the metrics binder, which
     * name the counters they surface.
     */
    public long txPageBuffersRecycled;
    /** See {@link PageManager#incrementEdgeListHeadMerges()}: vertices written as the merge of two edge-list head moves. */
    public long edgeListHeadMerges;
    /** See {@link PageManager#incrementMergesDeclinedByCoverage()}: commit ATTEMPTS failed on a coverage decline, not pages. */
    public long mergesDeclinedByCoverage;
    /** See {@link PageManager#incrementChunkChainReadRevalidations()}: the read-path twin of {@code txPageSlotMerges}. */
    public long chunkChainReadRevalidations;
    /** See {@link PageManager#incrementChunkChainReadRetries()}: chunked reads restarted because the record itself moved. */
    public long chunkChainReadRetries;
    public long evictionRuns;
    public long pagesEvicted;
    public int  readCachePages;
    /**
     * #6116: the point-in-time snapshot windows (#6075) as an operator sees them. The five instantaneous readings go
     * up AND down with the lifetime of a window, so they are gauges; the three totals below them are counters. A
     * window whose shadow approaches {@code arcadedb.pageSnapshotMaxSize} is about to be invalidated and force its
     * backup onto the writer-throttling fallback path, which is precisely the event an operator must be able to see
     * coming rather than read about afterwards in the log.
     */
    public int    snapshotWindowsOpen;
    public long   snapshotShadowedPages;
    public long   snapshotShadowBytes;
    public long   snapshotShadowSpilledBytes;
    /** How full the fullest open window's shadow is, as a percentage of {@code arcadedb.pageSnapshotMaxSize}. */
    public double snapshotShadowUsagePerc;
    /** Age of the OLDEST open window, in milliseconds: a window that never closes is a leak, not a slow backup. */
    public long   snapshotOldestWindowMillis;
    public long   snapshotWindowsOpened;
    public long   snapshotWindowsInvalidated;
    /**
     * #6125: the two halves of {@link #snapshotWindowsInvalidated}. Overflowed means the shadow hit
     * {@code arcadedb.pageSnapshotMaxSize} and is answered by raising it (or by giving the spill volume room, since
     * the automatic sizing measures against the free space there); failed means a pre-image could not be read or
     * written and is answered by looking at the disk. Both end in the same fallback, so the summed counter alone
     * tells an operator that a backup started throttling the writers but not which lever to pull.
     */
    public long   snapshotWindowsOverflowed;
    public long   snapshotWindowsFailed;
    public long   snapshotPreImagesCaptured;
    /**
     * #6125: the t0 barrier, measured the way a Micrometer timer is - a count and a summed duration, so
     * {@code rate(millis)/rate(count)} is the average - plus the high-water mark, which a scalar snapshot cannot
     * otherwise carry. The barrier is the ONLY stall left in the snapshot path, so it is the one reading that says
     * whether opening a window is costing a writer anything.
     */
    public long   snapshotBarriers;
    public long   snapshotBarrierMillis;
    public long   snapshotBarrierMaxMillis;
    /**
     * Barriers that could not prove the flush pipeline was empty at t0, so the snapshot point may sit slightly
     * behind the last committed transaction. Since #6125 no commit can cause this - the drain runs with the
     * publication locks held - so a non-zero value means index compaction was feeding the pipeline throughout.
     */
    public long   snapshotBarriersInexact;
    /**
     * #6132: barriers that gave up before publishing a window at all, and the split of the two steps that can. A
     * failed barrier leaves NO other trace an operator can alert on - {@link #snapshotWindowsInvalidated} and its two
     * halves are incremented from a window that exists, and the consumer falls back to suspend-and-freeze and still
     * completes - so without these a backup that has quietly gone back to throttling every writer on the server looks
     * exactly like one that has not. {@code snapshotBarriersFailedSuspend} is transient and expected under load;
     * {@code snapshotBarriersFailedFlush} is a write that never landed, which points at the disk.
     */
    public long   snapshotBarriersFailed;
    public long   snapshotBarriersFailedSuspend;
    public long   snapshotBarriersFailedFlush;
    /** See {@link PageManager#getDeferredRAMBytes()} (#6087): dirty pages held in RAM by a flush suspension. */
    public long   deferredRAMBytes;
    /** See {@link PageManager#getFlushQueueWaits()} (#6259): commits held waiting for room in the flush queue. */
    public long   flushQueueWaits;
    /**
     * Committed pages whose write to disk failed and that are waiting for a retry. Non-zero means the files are behind
     * what the database serves: the pages are still read from memory and still recovered from the WAL on restart.
     */
    public long   pagesFailedToFlush;
  }

  private PageManager() {
  }

  /**
   * #4927: the JVM-wide PageManager is REFCOUNTED. Every DatabaseFactory open/create acquires one reference
   * (starting the flush machinery on 0 -> 1) and every database close releases it (tearing down on 1 -> 0),
   * all under one global lock. The previous lifecycle keyed on ACTIVE_INSTANCES.isEmpty() was a
   * check-then-act racing across factory instances (open/create synchronize on the factory, the map is
   * static, and registration happens only AFTER database.open() completes): closing the last instance of
   * one database could null the flush thread under a database whose open was mid-flight (NPE on the first
   * cache miss, or scheduled pages never flushed), and two opens could both see the map empty and start two
   * flush threads, leaking one with queued pages.
   */
  private static final Object LIFECYCLE_LOCK = new Object();
  private       int    lifecycleRefCount = 0; // guarded by LIFECYCLE_LOCK

  /** Acquires one lifecycle reference; the flush machinery starts on the 0 -> 1 transition. Pair with {@link #release()}. */
  public void acquire() {
    synchronized (LIFECYCLE_LOCK) {
      if (++lifecycleRefCount == 1)
        try {
          startup();
        } catch (final RuntimeException | Error e) {
          // #5070: startup() can throw (e.g. ConfigurationException on a negative MAX_PAGE_RAM). The
          // increment must not survive it, or the counter is left at 1 with no flush thread and the NEXT
          // acquire sees 1 -> 2 and never starts one - a wedged manager the caller's catch cannot repair
          // (its release() would just decrement back to the same broken state at 1).
          lifecycleRefCount = 0;
          throw e;
        }
    }
  }

  /** Releases one lifecycle reference; the flush machinery is torn down on the 1 -> 0 transition. Over-releases are clamped. */
  public void release() {
    synchronized (LIFECYCLE_LOCK) {
      if (lifecycleRefCount == 0)
        // Over-release (e.g. a test calling close() directly followed by a paired release): clamp instead of
        // going negative and tearing down a manager a later acquire believes it owns.
        return;
      if (--lifecycleRefCount == 0)
        shutdown();
    }
  }

  /** Test only: the number of lifecycle references currently held (one per open database). */
  int getLifecycleRefCount() {
    synchronized (LIFECYCLE_LOCK) {
      return lifecycleRefCount;
    }
  }

  /**
   * Declares that the configuration changed (used by the GlobalConfiguration PROFILE setter). Always a
   * no-op at runtime: with no database open the next {@link #acquire()} reads the fresh settings anyway
   * (and starting a flush thread with zero databases - the old behavior - leaked it until the next
   * lifecycle transition); with databases OPEN a live shutdown+startup swap would race the hot paths, which
   * read {@code flushThread}/{@code readCache} without the lifecycle lock (#5070) - so a live
   * profile change is refused loudly instead. Set the PROFILE before opening databases.
   */
  public void configure() {
    synchronized (LIFECYCLE_LOCK) {
      if (lifecycleRefCount > 0)
        LogManager.instance().log(this, Level.WARNING,
            "Configuration profile PARTIALLY applied: %d database(s) are open, so the page manager keeps its current sizing while the profile's other settings (async/HTTP threads, queue sizes) did change. Set the profile before opening databases for a consistent configuration",
            null, lifecycleRefCount);
    }
  }

  /**
   * Force teardown regardless of refcount (test/emergency API): the counter resets so the next acquire
   * starts fresh. ONLY safe when no database is open: a live database's eventual release() would decrement
   * the NEW manager started by a later acquire and tear it down under that newcomer (#5070).
   */
  public void close() {
    synchronized (LIFECYCLE_LOCK) {
      lifecycleRefCount = 0;
      shutdown();
    }
  }

  private void startup() {
    final ContextConfiguration configuration = new ContextConfiguration();
    this.freePageRAM = configuration.getValueAsInteger(GlobalConfiguration.FREE_PAGE_RAM);
    this.readCache = new ConcurrentHashMap<>(configuration.getValueAsInteger(GlobalConfiguration.INITIAL_PAGE_CACHE_SIZE));

    this.maxRAM = configuration.getValueAsLong(GlobalConfiguration.MAX_PAGE_RAM) * 1024 * 1024;
    if (this.maxRAM < 0)
      throw new ConfigurationException(
          GlobalConfiguration.MAX_PAGE_RAM.getKey() + " configuration is invalid (" + (maxRAM / (1024 * 1024)) + " MB)");

    MemoryPressure.checkMaxHeap();

    flushThread = new PageManagerFlushThread(this, configuration);
    flushThread.start();
  }

  /**
   * INVARIANT (#5070): runs under LIFECYCLE_LOCK and joins the flush thread - the flush thread must
   * therefore NEVER call acquire()/release()/configure()/close(), or this join becomes a deadlock (the
   * flush thread blocking on the lock this thread holds while waiting for it to exit). Verified true today.
   */
  private void shutdown() {
    // #6075: a snapshot window outliving the page manager would keep its shadow file and any file whose deletion it
    // deferred alive forever. Consumers always close in a finally, so this only fires on an abnormal teardown - which
    // is exactly the situation where a window could be mid-registration, so the read takes the registry lock rather
    // than assuming the quiet teardown it is here to survive.
    final PageSnapshot[] leftovers;
    synchronized (snapshotRegistryLock) {
      leftovers = activeSnapshots;
    }
    if (leftovers != null) {
      LogManager.instance().log(this, Level.WARNING, "Closing %d snapshot window(s) still open at page manager shutdown",
          null, leftovers.length);
      for (final PageSnapshot snapshot : leftovers)
        CodeUtils.executeIgnoringExceptions(snapshot::close, "Error on closing a leftover snapshot window", false);
    }

    if (flushThread != null) {
      try {
        flushThread.closeAndJoin();
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      } finally {
        // Null out regardless of interrupt (#5070): a stale dead reference with refcount 0 was
        // harmless (the next startup() overwrites it) but inconsistent.
        flushThread = null;
      }
    }

    if (readCache != null)
      // close() is a reachable test/emergency API and may run before any startup() (#5070).
      readCache.clear();
    totalReadCacheRAM.set(0L);
  }

  public void removeAllReadPagesOfDatabase(final Database database) {
    for (final CachedPage p : readCache.values()) {
      final PageId pageId = p.getPageId();
      if (pageId.getDatabase().equals(database))
        // #4933: drive the accounting from the value ACTUALLY removed. Subtracting before it.remove()
        // double-subtracted a page that a concurrent evictOldestPages/removePageFromCache removed first,
        // driving totalReadCacheRAM negative and permanently disabling eviction (unbounded cache growth).
        removePageFromCache(pageId);
    }
  }

  /**
   * Waits until the pages of the database pending at the call are on disk and no copy of them is still being written, one superseded by a
   * synchronous write included (issue #15871): the caller can move, drop, force or roll back the files.
   *
   * @return true when everything reached the disk; false when the bounded wait gave up (see #4928).
   */
  public boolean waitAllPagesOfDatabaseAreFlushed(final Database database) {
    final PageManagerFlushThread thread = flushThread;
    if (thread != null)
      return thread.waitAllPagesOfDatabaseAreFlushed(database);
    return true;
  }

  /**
   * Bounded variant of {@link #waitAllPagesOfDatabaseAreFlushed} for readers that want the files to reflect the commits
   * made so far but must not be held hostage by a database under sustained writes (issue #8843): waits at most
   * {@code maxWaitMillis} for the pages pending at the call to reach the disk, and is not extended by later commits.
   *
   * @return {@code true} when that backlog reached the disk, {@code false} when the bound expired first or the
   *     calling thread was interrupted (its interrupt flag is restored). A page whose write failed is not part of the backlog
   *     (see {@link PageManagerFlushThread#registerFailedFlush}).
   */
  public boolean waitPagesPendingNowOfDatabaseAreFlushed(final Database database, final long maxWaitMillis) {
    final PageManagerFlushThread thread = flushThread;
    if (thread == null)
      return true;
    try {
      return thread.waitPagesPendingNowOfDatabaseAreFlushedUntil(database, System.currentTimeMillis() + maxWaitMillis);
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      return false;
    }
  }

  /**
   * Whether a committed page of the database is missing from its file because its write failed (issue #15918). Such a page is not
   * part of the backlog {@link #waitPagesPendingNowOfDatabaseAreFlushed} waits for, so a reader of the files that only wants to know
   * whether they are complete asks this too (issue #15924). One emptiness check in the steady state.
   */
  public boolean hasFailedFlushOf(final Database database) {
    final PageManagerFlushThread thread = flushThread;
    return thread != null && thread.hasFailedFlushOf(database);
  }

  /**
   * Gives the retry of the pages of the database whose write failed up to {@code maxWaitMillis} to put them in their files (issue
   * #15924). Returns at once when there is none, and when the flush of the database is suspended, since nothing is retried then.
   *
   * @return {@code true} when no failed page is left, {@code false} when one still is at the bound or the calling thread was
   *     interrupted (its interrupt flag is restored)
   */
  public boolean waitFailedFlushesOfDatabase(final Database database, final long maxWaitMillis) {
    final PageManagerFlushThread thread = flushThread;
    if (thread == null)
      return true;
    try {
      return thread.waitFailedFlushesOfDatabaseUntil(database, System.currentTimeMillis() + Math.max(0L, maxWaitMillis));
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      return false;
    }
  }

  /**
   * Makes the pages a writer committed WITHOUT the WAL durable, for a writer that must not report its work done before it
   * is (issue #11238): such a commit only hands its pages to the asynchronous flush, so a process killed before the flush
   * wrote them leaves the file without them, and the first WAL-logged change of one of those pages then leaves recovery a
   * version gap it cannot bridge.
   * <p>
   * Waits up to {@code maxWaitMillis} for the pages of {@code fileId} pending at the call to reach the disk (not at all
   * while the flush of the database is suspended: a backup holds the files still, the pages are deferred until it ends),
   * forces THAT file, and answers its pages that are still not on the disk: queued, in flight, deferred by a suspension
   * or refused by the disk. The caller writes those through the WAL instead. The pending pages are collected BEFORE the
   * file is forced, so a page the flush writes in between is either forced or answered.
   * <p>
   * Only the file asked for is waited on and forced (issue #11805): the backlog and the fsync of every other file of the
   * database are not this writer's to pay, and a vector search that rebuilds a small graph pays this on every rebuild
   * while it holds the build lock. The other files keep what they owe for the next {@link FileManager#syncFiles()}.
   *
   * @param totalPages the pages of the file to look at, {@code [0, totalPages)}
   *
   * @return the page numbers of the file whose committed image is not durable yet, empty when every one is
   */
  public int[] flushAndSyncWithoutWAL(final DatabaseInternal database, final int fileId, final int totalPages,
      final long maxWaitMillis) {
    return flushAndSyncWithoutWAL(database, fileId, 0, totalPages, maxWaitMillis);
  }

  /**
   * {@link #flushAndSyncWithoutWAL(DatabaseInternal, int, int, long)} for a writer that wrote only the pages from
   * {@code fromPage} on and already made the ones before durable (issue #14462: an incremental LSM compaction round appends
   * its series to a compacted file whose earlier pages a previous round forced): the queue lookup of every page before it
   * is skipped, so the cost of a round does not grow with the size of the file. The whole file is still forced.
   *
   * @param fromPage   the first page of the file to look at
   * @param totalPages the end of the pages to look at, {@code [fromPage, totalPages)}
   */
  public int[] flushAndSyncWithoutWAL(final DatabaseInternal database, final int fileId, final int fromPage,
      final int totalPages, final long maxWaitMillis) {
    final PageManagerFlushThread thread = flushThread;

    int[] notOnDisk = new int[0];
    int count = 0;
    if (thread != null) {
      for (int pageNumber = Math.max(0, fromPage); pageNumber < totalPages; ++pageNumber)
        if (thread.getCachedPageFromMutablePageInQueue(new PageId(database, fileId, pageNumber)) != null) {
          if (count == notOnDisk.length)
            notOnDisk = Arrays.copyOf(notOnDisk, Math.max(16, count * 2));
          notOnDisk[count++] = pageNumber;
        }

      if (count > 0 && !thread.isSuspended(database))
        count = thread.waitPagesOfFileAreFlushed(database, fileId, notOnDisk, count, maxWaitMillis);
    }

    if (!database.getFileManager().syncFile(fileId)) {
      // WRITTEN BUT NOT FORCED: NONE OF THE PAGES OF THE FILE CAN BE TAKEN FOR DURABLE
      final int first = Math.max(0, fromPage);
      notOnDisk = new int[Math.max(0, totalPages - first)];
      for (int i = 0; i < notOnDisk.length; ++i)
        notOnDisk[i] = first + i;
      return notOnDisk;
    }

    return count == notOnDisk.length ? notOnDisk : Arrays.copyOf(notOnDisk, count);
  }

  /**
   * Makes every page the database committed before the call durable in its data file, for a caller about to declare that
   * nothing else is needed to rebuild that state (issue #11258: the Raft snapshot checkpoint, below which a restart
   * replays no entry). Without it the pages only reach the OS cache: the asynchronous flush writes them without an
   * fsync, and a replicated apply writes them synchronously but without one too, so a power loss after the checkpoint
   * loses them with nothing left to replay.
   * <p>
   * Waits up to {@code maxWaitMillis} for the pages pending at the call to reach the files, then forces every file
   * written since its last fsync. While the flush of the database is suspended (a backup) the pending pages are
   * deferred until it ends, so the wait is not attempted and the call fails at once when any is pending.
   *
   * @return {@code true} when the pages committed before the call are on disk, {@code false} when some were still
   *     pending at the deadline, one could not be written, or an fsync failed
   */
  public boolean flushAndSyncDatabase(final DatabaseInternal database, final long maxWaitMillis) {
    final PageManagerFlushThread thread = flushThread;
    if (thread != null) {
      final long deadline = System.currentTimeMillis() + (thread.isSuspended(database) ? 0L : maxWaitMillis);
      if (!waitPagesPendingNowOfDatabaseAreFlushed(database, Math.max(0L, deadline - System.currentTimeMillis())))
        return false;
      try {
        // A page whose write failed is not pending any more, and not in its file either (issue #15918)
        if (!thread.waitFailedFlushesOfDatabaseUntil(database, deadline))
          return false;
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        return false;
      }
    }
    if (!database.getFileManager().syncFiles())
      return false;
    // #12025: an earlier instance of this path that closed without forcing its pages is answered for now: this instance
    // opened after it, so its open ran the recovery, which leaves every file to be forced by the first sync
    if (database instanceof LocalDatabase local)
      DatabaseFactory.releasePagesLeftToRecoveryByEarlierInstances(local);
    return true;
  }

  /**
   * @param dropped {@code true} when the database's files are about to be deleted: only then are the WAL acks of the
   *                pages deferred by a suspension released (issue #9881, see
   *                {@link PageManagerFlushThread#removeAllPagesOfDatabase(Database, boolean)}).
   */
  public void removeModifiedPagesOfDatabase(final Database database, final boolean dropped) {
    final PageManagerFlushThread thread = flushThread;
    if (thread != null)
      thread.removeAllPagesOfDatabase(database, dropped);
    // Forget the snapshot barrier monitor too, so a closed/dropped Database instance (and everything it pins) can be
    // garbage collected instead of being retained as a map key for the lifetime of the JVM-wide page manager.
    snapshotBarrierLocks.remove(database);
  }

  public void suspendFlushAndExecute(final Database database, final CallableNoReturn callback)
      throws IOException, InterruptedException {
    // #9927: read the flush thread ONCE and release on that instance. A callback that closes the last open database
    // shuts the page manager down and nulls the field. The release on the dead thread is then a no-op: the close
    // already cleared this database's suspension count (removeAllPagesOfDatabase), and setSuspended(db, false)
    // returns at its null-count check before touching the deferred backlog or any signal.
    final PageManagerFlushThread thread = flushThread;
    if (thread == null)
      throw new IllegalStateException(
          "Cannot suspend the page flush of database '" + database.getName() + "': the page manager is not running");

    // FAST PATH (review on PR #8128, round 5): "joined, skip the drain" must never be decided from a peek
    // taken BEFORE the acquire - flushThread.isSuspended(database) followed by a separately-resolved
    // trySuspendUntil left a window in which the peek sees "suspended" (true at that instant) but the
    // suspension it observed finishes releasing - with batches committed meanwhile still in the ASYNC flush queue,
    // not written - before trySuspendUntil's own wait returns, so that call's
    // acquisition is a genuine fresh 0-to-1, not a join of the window the peek observed. Deciding "joined"
    // from the stale peek then skipped the drain over a caller that was actually first, running its callback
    // against files those batches had not yet reached: #8111 again, reintroduced through this interleaving.
    // tryJoinActiveSuspension makes the check and the join one atomic step under the flush thread's own
    // suspendLock(database) - the same lock every transition of its suspension state already uses - so it can
    // never straddle a resume this way: it joins only when the database is suspended AND no resume is in
    // flight for it, in the same instant it acquires.
    if (joinActiveSuspension(thread, database)) {
      // Genuinely nested: this database was already frozen - and, by tryJoinActiveSuspension's own atomicity,
      // genuinely still held by another live suspender - so this window is what an overlapping caller is
      // entitled to (#5068 - "every caller... owns its whole window even when the windows overlap", e.g. a
      // backup calling into a nested verify) - no drain of this thread's own needed, the same instant
      // acquisition the unconditional setSuspended(database, true) call always did before this method took on
      // the #8111 drains. A database that is not suspended, or whose last suspender is still resuming, is
      // refused (not waited on) by tryJoinActiveSuspension and falls through to the drain-then-acquire
      // sequence below, which is correct for both of those cases.
      runAlreadySuspended(thread, database, callback);
      return;
    }

    // #8111: waitForCurrentFlushToComplete alone only waits for a batch ALREADY IN FLIGHT - it is a no-op
    // when the flush thread has not yet picked up the pages a commit just queued. Suspending right after that
    // used to leave those pages sitting in RAM, never written to disk, for the whole window the callback runs
    // in: a full backup taken from the frozen files then archived a bucket at whatever size it had BEFORE the
    // most recent commit, sometimes a bare newly-created file with no data pages in it at all.
    //
    // The check above proved nothing was suspended a moment ago, but a DIFFERENT caller can still win the
    // race to become first while this thread's own step 1 (below, deliberately unlocked and the long part)
    // is running - closed by the re-check inside the lock at step 2, not by anything here.
    //
    // STEP 1: THE BULK DRAIN, DELIBERATELY OUTSIDE EVERY LOCK - the same first step openSnapshot's own barrier
    // takes, and for the same reason (it is the long part, and committers must not queue behind it).
    PageManagerFlushThread.DrainOutcome drained;
    while ((drained = thread.waitBacklogOfDatabaseIsFlushed(database, true)) == PageManagerFlushThread.DrainOutcome.SUSPENDED)
      // Another suspender came first while this thread was draining: its pages are deferred until it leaves, so waiting for them would
      // only run into the timeout (issue #16014). Joined as in the fast path, or drained again if it left meanwhile.
      // No spinning: the join is refused only once the suspension ended or is being resumed, and the drain then parks again
      if (joinActiveSuspension(thread, database)) {
        runAlreadySuspended(thread, database, callback);
        return;
      }

    if (drained == PageManagerFlushThread.DrainOutcome.GAVE_UP)
      throw new IOException(
          "Cannot freeze the files of database '" + database.getName()
              + "': the flush queue did not drain within the timeout, so the on-disk image would not reflect "
              + "the last committed transaction(s)");

    // A page whose write failed has left the queue without reaching its file: let its retry write it. Checked below, once
    // nothing can change the files any more
    thread.waitFailedFlushesOfDatabaseUntil(database, System.currentTimeMillis() + FAILED_FLUSH_MAX_WAIT_MILLIS);

    // STEP 2: THE RESIDUAL DRAIN, WITH PUBLICATION EXCLUDED - reusing openSnapshot's own barrier exactly,
    // rather than a hand-rolled approximation of it. A commit between step 1 finishing and the suspension
    // flag actually being observed by the flush thread is not closed by waitForCurrentFlushToComplete below:
    // that call only waits while nextPagesToFlush still refers to a batch of this database, and a batch that
    // loses the isSuspended(db) race gets DEFERRED - not written - before nextPagesToFlush is cleared, so the
    // wait would report "done" over a page that never reached disk. publishPages holds this same lock across
    // both the synchronous page write and the flush enqueue, so nothing can feed the pipeline while it is
    // held, and the residual drain below converges by construction - exactly openSnapshot's own reasoning for
    // needing this second, locked drain rather than trusting the first one alone.
    //
    // Both locks are released immediately after the suspension is acquired (or nesting is discovered),
    // unlike openSnapshot's barrier: this callback can run for as long as a whole backup, and holding a
    // JVM-wide lock for that would block every committer and Raft apply in the process, not just this
    // database's - the suspension itself is what throttles this database's own writers for the callback's
    // duration, same as before this fix.
    final ReentrantReadWriteLock applyLock = ((DatabaseInternal) database).getTransactionManager().getApplyLock();
    boolean nested = false;
    applyLock.writeLock().lock();
    try {
      lock();
      try {
        // RE-CHECKED HERE RATHER THAN TRUSTED FROM STEP 1 (review on PR #8128), and via the same ATOMIC
        // tryJoinActiveSuspension the fast path above uses (round 5) rather than an isSuspended peek followed
        // by a separately-resolved trySuspendUntil - that pattern's own window (peek sees "suspended", but the
        // suspension it observed finishes releasing before the wait resolves, turning this into a fresh
        // acquisition) applies exactly as much here as it did in the fast path, and this branch is reached
        // precisely when the fast path already declined to join once.
        if (thread.tryJoinActiveSuspension(database)) {
          nested = true;
        } else {
          final long deadline = System.currentTimeMillis() + SNAPSHOT_BARRIER_MAX_MILLIS;

          // FATAL HERE, UNLIKE openSnapshot's OWN TREATMENT OF THE SAME DRAIN (review on PR #8128): that
          // path reads the page CACHE through a shadow/copy-on-write window, so a page still pending when
          // its barrier flips is merely "the snapshot's t0 is a little older than it could have been" -
          // correctness comes from the snapshot mechanism, not from this drain. This path reads the RAW
          // FILES straight off disk once the callback runs, so a page still pending here is a page the
          // callback is about to read stale - exactly the #8111 bug this whole barrier exists to close.
          // Proceeding anyway on a timeout would trade a rare, loud failure for the same silent one #8111
          // was.
          if (!thread.waitPendingPagesOfDatabaseUntil(database, deadline))
            throw new IOException("Cannot freeze the files of database '" + database.getName()
                + "': the flush pipeline did not settle within " + SNAPSHOT_BARRIER_MAX_MILLIS
                + " ms under the publication lock, so the on-disk image would not reflect the last committed "
                + "transaction(s)");

          if (!thread.trySuspendUntil(database, deadline))
            // A CONCURRENT RESUME IS FLUSHING ITS DEFERRED BACKLOG AND WOULD KEEP EVERY COMMITTER IN THE JVM
            // WAITING BEHIND THIS LOCK - GIVE UP INSTEAD OF PROLONGING THAT (same tradeoff openSnapshot makes).
            throw new IOException("Cannot freeze the files of database '" + database.getName()
                + "': the page flush could not be suspended within " + SNAPSHOT_BARRIER_MAX_MILLIS
                + " ms because another suspender is still resuming");
        }
      } finally {
        unlock();
      }
    } finally {
      applyLock.writeLock().unlock();
    }

    if (nested) {
      // Discovered - and joined, via tryJoinActiveSuspension - under the lock above.
      runAlreadySuspended(thread, database, callback);
      return;
    }

    // #5068: the suspension is REFCOUNTED, so every caller (backup, verify, HA snapshot serving, nested
    // scopes per #4958) owns its whole window even when the windows overlap on the same database: flushing
    // is resumed (and the deferred batches flushed) only when the LAST suspender exits - a later, OVERLAPPING
    // caller never reaches this point at all (the fast path and the nested re-check above own every other
    // case). The wait for the in-flight batch runs INSIDE the try so an interrupt during the wait still
    // releases this caller's reference, and covers only the batch already in flight when trySuspendUntil
    // returned - the residual drain above is what guarantees there is nothing else left to catch.
    try {
      thread.waitForCurrentFlushToComplete(database);
      checkNoPageIsMissingFromTheFiles(thread, database);
      CodeUtils.executeIgnoringExceptions(callback, "Error during suspend flush", true);
    } finally {
      thread.setSuspended(database, false);
    }
  }

  /** {@link PageManagerFlushThread#tryJoinActiveSuspension} under the page-manager lock, as every acquisition of a suspension. */
  private boolean joinActiveSuspension(final PageManagerFlushThread thread, final Database database) {
    lock();
    try {
      return thread.tryJoinActiveSuspension(database);
    } finally {
      unlock();
    }
  }

  /**
   * Runs {@code callback} and releases exactly one suspension reference on {@code database} - the whole of
   * what an OVERLAPPING (non-first) suspender needs once it already holds that reference, with no drain: the
   * first suspender already established the frozen window. The CALLER must have already acquired the
   * reference this releases, via {@code tryJoinActiveSuspension} or {@code trySuspendUntil} - acquiring again in here would double-count that
   * reference and leak it forever, since nothing else would ever release the second one (a bug an earlier
   * version of this fix had, caught locally before push by the stress test below).
   * <p>
   * {@code thread} is the flush thread the reference was acquired on, never the field re-read: the callback may have
   * closed the last open database and shut the page manager down (#9927).
   */
  private static void runAlreadySuspended(final PageManagerFlushThread thread, final Database database,
      final CallableNoReturn callback) throws IOException, InterruptedException {
    try {
      // The batch in flight when the first suspender came can still fail: its outcome is part of the answer
      thread.waitForCurrentFlushToComplete(database);
      checkNoPageIsMissingFromTheFiles(thread, database);
      CodeUtils.executeIgnoringExceptions(callback, "Error during suspend flush", true);
    } finally {
      thread.setSuspended(database, false);
    }
  }

  /**
   * Refuses to hand frozen files to their reader while a committed page is missing from them because its write failed (issue
   * #15918): a backup would complete without the page, and nothing would say so.
   */
  private static void checkNoPageIsMissingFromTheFiles(final PageManagerFlushThread thread, final Database database)
      throws IOException {
    if (thread.hasFailedFlushOf(database))
      throw new IOException("Cannot freeze the files of database '" + database.getName()
          + "': at least one committed page could not be written to its file (see the errors logged before), so the on-disk image "
          + "would miss it");
  }

  public boolean isPageFlushingSuspended(final Database database) {
    final PageManagerFlushThread thread = flushThread;
    return thread != null && thread.isSuspended(database);
  }

  // --------------------------------------------------------------------------------- POINT-IN-TIME SNAPSHOT (#6075)

  /**
   * Opens a point-in-time snapshot of every page file of a database: the primitive that replaces
   * {@link #suspendFlushAndExecute} for readers that need the data files to stand still (full backup, HA snapshot
   * ship, HA database verify). Unlike the suspension, which throttles writers for its whole duration and postpones
   * index compaction with it, the only stall is the bounded barrier below; after that writers run at full speed and
   * pay one page read plus one shadow write for the FIRST write to each page that existed at t0.
   * <p>
   * <b>The barrier is the correctness of the whole design, and its ORDER is what makes it correct.</b> Flipping the
   * flag is not the same as opening the window: {@code concurrentPageAccess} grants the per-page write slot with a
   * {@code putIfAbsent}, so at the instant of the flip a writer can already be inside its write section having read
   * {@code activeSnapshots == null}. It would overwrite its page without shadowing it, and the snapshot would hold
   * that page as of t0 plus epsilon, torn against everything else. So every writer is excluded BEFORE t0 is stamped,
   * each by the mechanism that already serializes it:
   * <ol>
   * <li>{@link #waitAllPagesOfDatabaseAreFlushed} drains the flush queue COMPLETELY - not just the in-flight batch
   * the way {@code waitForCurrentFlushToComplete} does. This first drain takes no lock: it is the bulk of the work
   * and there is no reason to make anyone wait for it.</li>
   * <li>The transaction manager's apply lock is taken exclusively, which excludes Raft and crash-recovery replay -
   * the one writer that goes to the files outside the flush pipeline ({@code writePageWithLock}). Applies are
   * serialised on the state machine thread, so this is a single bounded wait.</li>
   * <li>The global page-manager lock is taken. {@link #publishPages} holds it across BOTH halves of publication -
   * the synchronous page write and the {@code scheduleFlushOfPages} enqueue - so from here on no committer can put
   * a page on disk OR into the flush pipeline.</li>
   * <li>The drain is repeated, now under those locks. It is guaranteed to converge because nothing can feed the
   * pipeline any more, and it is normally instant because step 1 already emptied it; what it covers is exactly the
   * commits that landed between step 1 and step 2. The flush thread is then suspended and its in-flight batch
   * awaited, parking the asynchronous path on a BATCH boundary - a batch is one transaction's pages, so a snapshot
   * taken between batches can never hold half a transaction.</li>
   * </ol>
   * <b>Nothing inside those locks may block on the filesystem</b>, for the same reason - which is why the shadow's
   * spill directory is resolved, and the room on that volume read, back in step 1: {@code mkdirs} and
   * {@code getUsableSpace} are unbounded blocking calls, and {@code arcadedb.pageSnapshotSpillPath} exists precisely
   * to name a volume that is not the database's own. What is left inside is arithmetic over the t0 file list, plus
   * the one {@code channel.size()} per file that is definitionally part of t0.
   * <p>
   * <b>Everything in step 4 shares one hard {@link #SNAPSHOT_BARRIER_MAX_MILLIS} deadline</b>, because the lock it
   * holds is JVM-wide: the waits those three steps use elsewhere are uncapped (the in-flight batch wait polls until
   * a synchronous {@code file.write} returns) or capped only by the 60 s progress-based flush timeout, and either
   * would let one sick disk stall every committer of every database in the process. Exhausting the budget is handled
   * per step according to what it costs: a pipeline that has not drained only means t0 may sit slightly behind the
   * last commit, which is logged and accepted, while a suspension that cannot be acquired or an in-flight batch that
   * has not landed abandons the window outright - the batch is half-written by definition - and the consumer falls
   * back to the suspend-and-freeze path, which is slower for one database rather than briefly fatal for all of them.
   * Only then are the per-file page counts and {@code lastTxId} recorded and the window published. Doing these in
   * the other order produces subtly torn snapshots that pass tests and fail in production.
   * <p>
   * <b>Why the drain moved inside the locks</b> (#6125). It used to run entirely outside them, which left a gap
   * between "the pipeline is empty" and "the flush thread is suspended" that a commit could land in; the barrier
   * coped by re-checking and retrying up to three times, and gave up after that with a t0 that could sit behind the
   * last committed transaction. Measured, that retry - not the flush-queue depth, which stays near zero on an SSD -
   * was the whole cost of the barrier: tens of milliseconds under sustained writes against 13 us idle. Holding the
   * publication lock across the residual drain removes the gap by construction, so the barrier is single-pass and
   * {@code lastTxId} is exact. Exactness matters beyond tidiness: the HA snapshot ship writes it into the
   * {@code last-tx-id.bin} recency marker the follower is judged by, and a marker naming a transaction whose pages
   * were still queued claims data the archive does not contain.
   * <p>
   * The obvious inversion does NOT work and must not be reintroduced: suspending the flush thread before the drain
   * makes the drain unable to ever complete, because a suspended thread defers batches instead of writing them.
   * <p>
   * The tempting alternative - a shared read lock on the write path so the flip can take the exclusive side - is
   * correct but adds a permanent cost to the hot path that no flag can turn off. Do not.
   * <p>
   * Windows may overlap freely, on the same database or on different ones: each owns its own shadow and a write
   * captures the same freshly read pre-image into every window that still needs it (challenge C3). Only the barrier
   * is serialized per database, and only for its own duration.
   *
   * <b>Every failure surfaces as {@link PageSnapshotException}</b>, including an I/O error while enumerating the
   * files and an interrupt during the barrier. That is deliberate: a consumer's fallback to the suspend-and-freeze
   * path is only genuinely unconditional if there is ONE exception type to catch - and these callers run inside
   * {@code executeInReadLock}, which wraps a checked exception into something a {@code catch (PageSnapshotException)}
   * would never match, so a leaked {@code IOException} silently disables the fallback.
   * <p>
   * {@link PageSnapshotException#getReason()} tells a caller that wants to distinguish them apart WHY the barrier
   * gave up: {@code SUSPEND_TIMEOUT} is transient and expected under load, {@code FLUSH_TIMEOUT} is a stuck disk
   * rather than a busy one. The unconditional fallback above does not need the distinction; diagnostics and tests do
   * (#6394).
   *
   * @return a handle the caller MUST close, ideally in a try-with-resources: the shadow and any file whose deletion
   *     was deferred for it are released there.
   */
  public PageSnapshot openSnapshot(final DatabaseInternal database) {
    try {
      return openSnapshotInternal(database);
    } catch (final PageSnapshotException e) {
      throw e;
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new PageSnapshotException("Interrupted while opening a snapshot of database '" + database.getName() + "'", e);
    } catch (final Exception e) {
      throw new PageSnapshotException("Cannot open a snapshot of database '" + database.getName() + "'", e);
    }
  }

  /** Feeds the timer over the t0 barrier: a count, a summed duration and the high-water mark (#6125). */
  private void recordSnapshotBarrier(final long elapsedMillis) {
    totalSnapshotBarriers.incrementAndGet();
    totalSnapshotBarrierMillis.addAndGet(elapsedMillis);
    maxSnapshotBarrierMillis.accumulateAndGet(elapsedMillis, Math::max);
  }

  /**
   * Counts a barrier that gave up before publishing a window (#6132, item 2). Always bumps the total, and the split
   * counter for the step that gave up when there is one - the total is what an operator alerts on, the split is what
   * tells them where to look. Paired with {@link #recordSnapshotBarrier}, which times this barrier whether it
   * succeeded or not.
   */
  private void recordSnapshotBarrierFailure(final PageSnapshotException.Reason reason) {
    totalSnapshotBarriersFailed.incrementAndGet();
    if (reason == PageSnapshotException.Reason.SUSPEND_TIMEOUT)
      totalSnapshotBarriersFailedSuspend.incrementAndGet();
    else if (reason == PageSnapshotException.Reason.FLUSH_TIMEOUT)
      totalSnapshotBarriersFailedFlush.incrementAndGet();
  }

  private PageSnapshot openSnapshotInternal(final DatabaseInternal database) throws IOException, InterruptedException {
    if (!database.isOpen() || isDatabaseClosing(database))
      // NOT TIMED AND NOT COUNTED: NOTHING OF THE BARRIER RAN, AND A CALL THAT REFUSED INSTANTLY WOULD OTHERWISE PULL
      // THE AVERAGE THIS METRIC EXISTS TO REPORT TOWARDS ZERO. ASKED BEFORE THE FLUSH THREAD, WHICH THE LAST CLOSE
      // TAKES DOWN WITH IT: "THE DATABASE IS CLOSED" IS THE ANSWER THE CALLER CAN ACT ON. THE RACE WITH A CLOSE IN
      // PROGRESS IS SETTLED BY registerSnapshot, UNDER THE MONITOR THE CLOSE MARKS ITSELF ON - THIS IS ONLY THE
      // CHEAP EARLY ANSWER (#7458), SO THAT A BACKUP ASKING WHILE A CLOSE IS ALREADY WAITING DOES NOT DRAIN AND
      // SUSPEND THE FLUSH PIPELINE OF EVERY DATABASE IN THE JVM ONLY TO BE REFUSED AT THE LAST STEP
      throw new PageSnapshotException(
          "Cannot open a snapshot of database '" + database.getName() + "': the database is closed or closing",
          PageSnapshotException.Reason.CLOSING);

    final PageManagerFlushThread thread = flushThread;
    if (thread == null)
      // NOT TIMED AND NOT COUNTED FOR THE SAME REASON
      throw new PageSnapshotException(
          "Cannot open a snapshot of database '" + database.getName() + "': the page manager is not running",
          PageSnapshotException.Reason.NOT_RUNNING);

    synchronized (snapshotBarrierLock(database)) {
      // THE CLOCK STARTS HERE, NOT AT THE PUBLIC ENTRY POINT: THIS MONITOR ONLY SERIALIZES BARRIERS ON THE SAME
      // DATABASE, AND A SECOND CALLER'S WAIT ON IT IS QUEUEING FOR THE BARRIER RATHER THAN THE BARRIER ITSELF. THE
      // SUSPENSION RELEASE IN THE OUTER finally IS DELIBERATELY INSIDE THE MEASUREMENT - IT FLUSHES WHAT THE
      // SUSPENSION DEFERRED, WHICH IS PART OF WHAT OPENING THE WINDOW COSTS
      final long beginTime = System.currentTimeMillis();
      boolean suspended = false;
      PageSnapshot published = null;
      try {
        // STEP 1: THE BULK DRAIN, DELIBERATELY OUTSIDE EVERY LOCK. IT IS THE LONG PART, AND MAKING COMMITTERS WAIT
        // FOR IT WOULD BE THE STALL THIS DESIGN EXISTS TO REMOVE. WHILE ANOTHER READER KEEPS THE FLUSH SUSPENDED IT WAITS FOR
        // THAT READER, UP TO arcadedb.flushAllPagesTimeout: THE PAGES COMMITTED MEANWHILE REACH THE FILES ONLY WHEN IT LEAVES
        if (thread.waitBacklogOfDatabaseIsFlushed(database, false) != PageManagerFlushThread.DrainOutcome.DRAINED)
          LogManager.instance().log(this, Level.WARNING,
              "Snapshot of database '%s': the flush queue did not drain within the timeout, the snapshot point may be behind the last committed transaction",
              null, database.getName());

        // A PAGE WHOSE WRITE FAILED HAS LEFT THE QUEUE WITHOUT REACHING ITS FILE (#15918): LET ITS RETRY WRITE IT, WHILE
        // NOTHING IS LOCKED. CHECKED BELOW
        thread.waitFailedFlushesOfDatabaseUntil(database, System.currentTimeMillis() + FAILED_FLUSH_MAX_WAIT_MILLIS);

        // RESOLVE THE SHADOW'S SPILL LOCATION AND THE ROOM ON THAT VOLUME HERE, WHILE NOTHING IS LOCKED. BOTH ARE
        // BLOCKING FILESYSTEM CALLS - isDirectory/mkdirs AND getUsableSpace - AND arcadedb.pageSnapshotSpillPath IS
        // MEANT TO POINT AT ANOTHER VOLUME, WHICH IN A REAL DEPLOYMENT MAY WELL BE NETWORK-ATTACHED. NEITHER CAN BE
        // BOUNDED BY A DEADLINE, SO RUNNING THEM UNDER THE JVM-WIDE LOCK WOULD REINTRODUCE EXACTLY THE STALL THE
        // REST OF THIS BARRIER EXISTS TO REMOVE. WHAT STAYS INSIDE THE LOCK IS PURE ARITHMETIC OVER THE t0 FILE LIST
        final File spillDirectory = snapshotSpillDirectory(database);
        final long spillVolumeUsableSpace = spillDirectory.getUsableSpace();

        final ReentrantReadWriteLock applyLock = database.getTransactionManager().getApplyLock();
        applyLock.writeLock().lock();
        try {
          lock();
          try {
            // ONE BUDGET FOR EVERYTHING BELOW, NOT ONE PER STEP: WHAT HAS TO BE BOUNDED IS THE TOTAL TIME THE
            // JVM-WIDE LOCK IS HELD, AND THREE INDEPENDENT CEILINGS WOULD MULTIPLY IT. STARTED ONLY NOW, AFTER BOTH
            // LOCKS ARE IN HAND: TIME SPENT WAITING TO ACQUIRE THEM IS QUEUEING, NOT HOLDING - CHARGING IT TO THE
            // BUDGET WOULD SHRINK THE REAL WAITS UNDER CONTENTION AND MAKE A TIMEOUT BLAME THE WRONG THING
            final long deadline = System.currentTimeMillis() + SNAPSHOT_BARRIER_MAX_MILLIS;

            // STEP 2: THE RESIDUAL DRAIN, WITH PUBLICATION EXCLUDED. publishPages HOLDS THIS SAME LOCK ACROSS BOTH
            // THE SYNCHRONOUS PAGE WRITE AND THE FLUSH ENQUEUE, SO NOTHING CAN FEED THE PIPELINE WHILE WE HOLD IT
            // AND THIS CONVERGES BY CONSTRUCTION. IT COVERS EXACTLY THE COMMITS THAT LANDED SINCE STEP 1, WHICH IS
            // WHY THE RETRY LOOP OF #6075 IS GONE (#6125)
            final boolean settled = thread.waitPendingPagesOfDatabaseUntil(database, deadline);
            if (!settled)
              // NOT FATAL: A SNAPSHOT TAKEN OVER A STILL-QUEUED BATCH IS CONSISTENT, JUST POSSIBLY BEHIND - THE
              // BATCH BOUNDARY IS GUARANTEED BY THE SUSPENSION BELOW, NOT BY THIS DRAIN
              LogManager.instance().log(this, Level.WARNING,
                  "Snapshot of database '%s': the flush pipeline did not settle under the publication lock (%s), the snapshot point may be behind the last committed transaction",
                  null, database.getName(), thread.isSuspended(database) ?
                      "another reader keeps the page flush suspended" :
                      "waited " + SNAPSHOT_BARRIER_MAX_MILLIS + " ms");

            if (!thread.trySuspendUntil(database, deadline))
              // A CONCURRENT RESUME IS FLUSHING ITS DEFERRED BACKLOG (UP TO flushSuspendMaxDeferredRAM) AND WOULD
              // KEEP EVERY COMMITTER IN THE JVM WAITING BEHIND THIS LOCK. GIVE THE WINDOW UP INSTEAD: THE CONSUMER
              // FALLS BACK TO SUSPEND-AND-FREEZE, WHICH IS SLOWER FOR ONE DATABASE RATHER THAN BRIEFLY FATAL FOR ALL
              throw new PageSnapshotException("Cannot open a snapshot of database '" + database.getName()
                  + "': the page flush could not be suspended within " + SNAPSHOT_BARRIER_MAX_MILLIS
                  + " ms because another suspender is still resuming", PageSnapshotException.Reason.SUSPEND_TIMEOUT);
            suspended = true;

            if (!thread.waitForCurrentFlushToCompleteUntil(database, deadline))
              // FATAL, UNLIKE THE DRAIN ABOVE: THE IN-FLIGHT BATCH IS HALF-WRITTEN BY DEFINITION, SO t0 WOULD HOLD
              // HALF A TRANSACTION. A WRITE THAT HAS NOT RETURNED IN THIS LONG IS A SICK DISK, NOT A BUSY ONE
              throw new PageSnapshotException("Cannot open a snapshot of database '" + database.getName()
                  + "': the in-flight page flush did not complete within " + SNAPSHOT_BARRIER_MAX_MILLIS + " ms",
                  PageSnapshotException.Reason.FLUSH_TIMEOUT);

            if (thread.hasFailedFlushOf(database))
              // FATAL TOO (#15918): THE OTHER PAGES OF ITS TRANSACTION ARE ON DISK, SO THE WINDOW WOULD SERVE HALF OF IT, NOT AN
              // OLDER t0. THE CONSUMER FALLS BACK TO SUSPEND-AND-FREEZE, WHICH REFUSES AS WELL IF THE PAGE IS STILL MISSING BY THEN
              throw new PageSnapshotException("Cannot open a snapshot of database '" + database.getName()
                  + "': at least one committed page could not be written to its file (see the errors logged before)",
                  PageSnapshotException.Reason.FLUSH_TIMEOUT);

            if (thread.hasPendingPagesOfDatabase(database)) {
              // NO COMMIT CAN CAUSE THIS ANY MORE, SO THE ONLY REMAINING FEEDER IS INDEX COMPACTION, WHICH SCHEDULES
              // ASYNCHRONOUS WRITES WITHOUT GOING THROUGH publishPages. THOSE ARE HARMLESS FOR CONSISTENCY - THEY GO
              // TO PAGES BEYOND THE t0 PAGE COUNT OF A FILE BEING BUILT, AND ANY THAT DID NOT WOULD BE SHADOWED LIKE
              // ANY OTHER WRITE - BUT THEY DO MEAN THE PIPELINE IS NOT PROVABLY EMPTY, SO SAY SO RATHER THAN LET AN
              // OPERATOR INFER IT FROM BEHAVIOUR
              totalSnapshotBarriersInexact.incrementAndGet();
              LogManager.instance().log(this, Level.FINE,
                  "Snapshot of database '%s': the flush pipeline still holds pages no committer can have queued (index compaction), so the snapshot point may be slightly behind the last committed transaction",
                  null, database.getName());
            }

            if (thread.pageIndex.hasMissingFromFileOf(database))
              // FATAL (#15919), UNLIKE A BATCH STILL QUEUED: NOTHING WILL WRITE THIS PAGE, AND THE REST OF ITS TRANSACTION IS ON
              // DISK, SO THE WINDOW WOULD HOLD HALF OF IT
              throw new PageSnapshotException("Cannot open a snapshot of database '" + database.getName()
                  + "': a committed page could be neither written nor kept for a retry (see the errors logged before)",
                  PageSnapshotException.Reason.FLUSH_TIMEOUT);

            // LIST THE FILES AND PUBLISH THE WINDOW AS ONE ATOMIC STEP AGAINST FileManager.dropFile. Without this a
            // file dropped in the gap - which index compaction can do at any moment, taking no database lock - would
            // be physically deleted, because deferFileDrop only protects windows that are already published, and the
            // snapshot would then be holding a closed channel
            published = database.getFileManager().executeWithFileSetLocked(
                () -> registerSnapshot(buildSnapshot(database, spillDirectory, spillVolumeUsableSpace, settled)));
            return published;
          } finally {
            unlock();
          }
        } finally {
          applyLock.writeLock().unlock();
        }
      } catch (final PageSnapshotException e) {
        // #6132: A BARRIER THAT NEVER PUBLISHES A WINDOW IS INVISIBLE TO EVERY OTHER SNAPSHOT COUNTER - THEY ALL
        // REQUIRE A WINDOW TO EXIST - AND ITS CONSUMER FALLS BACK TO SUSPEND-AND-FREEZE AND STILL COMPLETES, SO THE
        // BACKUP THAT NOW THROTTLES EVERY WRITER ON THE SERVER REPORTS SUCCESS. COUNTED HERE, SPLIT BY THE STEP THAT
        // GAVE UP
        recordSnapshotBarrierFailure(e.getReason());
        throw e;
      } catch (final IOException | InterruptedException | RuntimeException e) {
        recordSnapshotBarrierFailure(PageSnapshotException.Reason.OTHER);
        throw e;
      } finally {
        try {
          if (suspended)
            resumeAfterBarrier(thread, database, published);
        } finally {
          // #6125: TIMED EVEN WHEN THE BARRIER THROWS - A BARRIER THAT FAILS SLOWLY IS EXACTLY AS MUCH OF A STALL AS
          // ONE THAT SUCCEEDS SLOWLY, AND ITS CONSUMER STILL FALLS BACK TO THE PATH THAT THROTTLES WRITERS
          recordSnapshotBarrier(System.currentTimeMillis() - beginTime);
        }
      }
    }
  }

  /**
   * Lifts the flush suspension the t0 barrier took. Its last step, so it runs AFTER the window may already have been
   * published: when it throws, the exception replaces {@code openSnapshot}'s return value and the caller never receives
   * the window. Nobody else can ever close it then, and every later close or drop of the database would wait for it
   * forever in {@link #beginDatabaseClose} (#10657). So the window is released here before the failure propagates, and
   * the barrier is counted as failed. A {@link RuntimeException} leaves {@link #openSnapshot} wrapped in a
   * {@link PageSnapshotException}, so its consumer falls back exactly as for any other failed barrier. An {@link Error}
   * propagates as itself, as it does from every other step of the barrier: it is not a reason to fall back to
   * suspend-and-freeze, but the window is released before it leaves all the same.
   */
  private void resumeAfterBarrier(final PageManagerFlushThread thread, final Database database,
      final PageSnapshot published) {
    try {
      thread.setSuspended(database, false);
    } catch (final RuntimeException | Error e) {
      // WITH NO WINDOW PUBLISHED THE BARRIER ITSELF THREW FIRST, AND ITS catch ALREADY COUNTED THE FAILURE: COUNTING
      // IT AGAIN HERE WOULD REPORT ONE FAILED BARRIER TWICE
      if (published != null) {
        try {
          published.close();
        } catch (final RuntimeException | Error closeFailure) {
          e.addSuppressed(closeFailure);
        }
        recordSnapshotBarrierFailure(PageSnapshotException.Reason.OTHER);
      }
      throw e;
    }
  }

  /**
   * True while at least one point-in-time snapshot window is open on the database: the public counterpart of
   * {@link #isPageFlushingSuspended}, for embedders, diagnostics and tests that need to observe a window's lifetime.
   * <p>
   * Deliberately NOT consulted by the compaction guards. {@code LSMTreeIndex} and {@code LSMVectorIndex} still gate
   * on {@code isPageFlushingSuspended}, which the snapshot path never sets - so compaction runs during a snapshot
   * by construction rather than by a second check that could drift out of step with the first.
   */
  public boolean isSnapshotWindowOpen(final Database database) {
    final PageSnapshot[] snapshots = activeSnapshots;
    if (snapshots == null)
      return false;
    for (final PageSnapshot snapshot : snapshots)
      if (snapshot.isFor(database))
        return true;
    return false;
  }

  /**
   * Deletion of a file dropped while a snapshot window needs it is DEFERRED to the close of the last such window
   * (challenge C2). Called by {@link FileManager#dropFile}.
   * <p>
   * The alternative - postponing compaction for the duration of the window, which is what the
   * {@code isPageFlushingSuspended} guard does today - would keep one of the costs this issue set out to remove: a
   * long backup silently stops LSM and vector index compaction. Deferring the delete instead lets compaction run
   * freely, at the cost of the dropped file's disk space until the window closes.
   *
   * @return {@code true} when the physical delete has been taken over, so the caller must NOT delete the file.
   */
  public boolean deferFileDrop(final Database database, final ComponentFile file) {
    if (activeSnapshots == null)
      return false;

    // UNDER THE REGISTRY LOCK: A WINDOW UNREGISTERS ITSELF (AND ONLY THEN DRAINS ITS RETAINED FILES) UNDER THE SAME
    // LOCK, SO A FILE HANDED OVER HERE IS ALWAYS EITHER TAKEN BY A LIVE WINDOW OR NOT HANDED OVER AT ALL
    synchronized (snapshotRegistryLock) {
      final PageSnapshot[] snapshots = activeSnapshots;
      if (snapshots == null)
        return false;

      int owners = 0;
      for (final PageSnapshot snapshot : snapshots)
        if (snapshot.isFor(database) && snapshot.getFile(file.getFileId()) != null)
          ++owners;

      if (owners == 0)
        return false;

      deferredFileDrops.put(file, new AtomicInteger(owners));
      for (final PageSnapshot snapshot : snapshots)
        if (snapshot.isFor(database) && snapshot.getFile(file.getFileId()) != null)
          snapshot.retainDroppedFile(file);

      LogManager.instance().log(this, Level.FINE,
          "Deferring the deletion of file '%s' until %d snapshot window(s) of database '%s' close", null, file.getFileName(),
          owners, database.getName());
      return true;
    }
  }

  /** Releases one window's claim on a deferred file deletion; the last one performs it. */
  void releaseDeferredFileDrop(final ComponentFile file) {
    final AtomicInteger owners = deferredFileDrops.get(file);
    if (owners == null)
      return;
    if (owners.decrementAndGet() <= 0) {
      deferredFileDrops.remove(file);
      try {
        file.drop();
      } catch (final IOException e) {
        LogManager.instance().log(this, Level.WARNING,
            "Error on deleting file '%s', whose deletion was deferred while a snapshot window was open", e, file.getFileName());
      }
    }
  }

  /**
   * @param spillDirectory          resolved by {@link #snapshotSpillDirectory}, and the usable space on it read,
   *                                BEFORE the barrier took its locks: both are unbounded blocking filesystem calls
   *                                on a volume the operator may have pointed elsewhere (#6125).
   * @param spillVolumeUsableSpace  bytes still usable there at that moment, {@code <= 0} when it could not be read.
   */
  private PageSnapshot buildSnapshot(final DatabaseInternal database, final File spillDirectory,
      final long spillVolumeUsableSpace, final boolean settled) throws IOException {
    final List<PageSnapshot.SnapshotFile> files = new ArrayList<>();
    for (final ComponentFile file : database.getFileManager().getFiles()) {
      // A null slot is a dropped file id, or the reserved slot of a file id that has been allocated but whose file does
      // not exist yet (FileManager.getFiles() lists both as null): neither has content at t0, so both are correctly
      // absent. Any OTHER unusable file would silently shrink the archive while the backup still reported success,
      // which is the worst failure mode a backup has - so it is named in the log rather than dropped quietly.
      if (file == null)
        continue;
      if (!(file instanceof PaginatedComponentFile paginated) || !paginated.isOpen() || paginated.getPageSize() <= 0) {
        LogManager.instance().log(this, Level.FINE,
            "Snapshot of database '%s' skips file '%s' (id=%d): it is not an open paginated file at t0", null,
            database.getName(), file.getFileName(), file.getFileId());
        continue;
      }

      // The page count at t0 is what defines which pages the snapshot covers, so unlike SnapshotFile.lastModified()
      // it CANNOT be made lazy: reading it later would let a page appended after t0 into the snapshot un-shadowed.
      // It is no longer a channel.size() SYSCALL, though, which is a different question and the one #6132 asked:
      // #6126 waved the fstat through as "definitionally part of t0", true about WHEN it must be read and not about
      // what it has to cost. Dozens to hundreds of them - one per bucket, index and compacted sub-index, each with a
      // channelLock acquisition - ran under the JVM-wide lock the rest of this barrier works to keep short, and on a
      // stalled filesystem not one of them was bounded by SNAPSHOT_BARRIER_MAX_MILLIS the way every other step is.
      // PaginatedComponentFile now keeps the count itself; see its `totalPages` field for why it is exact, and
      // PageSnapshotWindowTest.SnapshotBarrierFollowups for the assertion that it agrees with the filesystem at t0.
      files.add(new PageSnapshot.SnapshotFile(paginated.getFileId(), paginated, paginated.getPageSize(),
          (int) paginated.getTotalPages(), paginated.getFileName()));
    }

    final ContextConfiguration configuration = database.getConfiguration();
    final long maxRAM = configuration.getValueAsLong(GlobalConfiguration.PAGE_SNAPSHOT_MAX_RAM) * 1024 * 1024;
    final File spillFile = new File(spillDirectory,
        "snapshot-" + snapshotCounter.incrementAndGet() + "." + PageSnapshot.SHADOW_FILE_EXT);
    final long maxSize = snapshotMaxShadowSize(configuration, files, spillVolumeUsableSpace);

    // With committed pages still pending, the last id names a transaction the files miss: no id rather than a wrong one, or the follower
    // that receives them would be taken for as recent as it (issue #16014)
    final long lastTxId = settled ? database.getTransactionManager().getLastTransactionId() : -1L;
    return new PageSnapshot(database, this, lastTxId, files,
        captureConfigurationFiles(database), new PageShadow(spillFile, maxRAM, maxSize));
  }

  /**
   * Reads {@code configuration.json}, {@code schema.json} and {@code schema.prev.json} whole, as the last step of
   * the t0 barrier (#6114).
   * <p>
   * WHY INSIDE THE BARRIER. The files describe the page set this window is about to serve: which buckets and
   * indexes exist, and which file backs each of them. Read afterwards - which is what every consumer did before
   * this - they are "the page files, plus whatever the configuration looked like shortly after", and the only thing
   * that made that safe was the database read lock the consumer held for its WHOLE operation, excluding DDL. Read
   * here, they belong to the same observation as the file list: this runs inside
   * {@code FileManager.executeWithFileSetLocked}, so no file can be created or dropped between the listing above
   * and these reads, and a backup no longer has to block DDL for its duration.
   * <p>
   * WHY {@code schema.prev.json} IS ONE OF THEM, AND WHY IT HAS TO BE CAPTURED HERE (issue #7637). It is the copy
   * {@code LocalSchema.readConfiguration()} falls back to when {@code schema.json} is missing, zero-length or
   * unparseable, and the second arm of {@code DatabaseFactory.exists()}. A database restored from an archive that
   * omits it has no corruption fallback at all until its first schema save recreates one, while the database it
   * was copied from had one - so a restore quietly produced a less resilient database than its source. Read off
   * the live filesystem AFTER t0 it would be worse than useless: two DDLs after t0 leave the previous copy holding
   * the first one's result, which is a fallback describing a page set the archive does not contain. Captured
   * inside the barrier it is genuinely older than the archived primary, which is the only version worth shipping.
   * <p>
   * WHAT THAT DOES NOT BUY. The file-set lock orders this against file creation and file drop, not against the
   * schema SAVE. #7457 has since moved {@code LocalSchema.recordFileChanges}'s save inside the write-locked DDL
   * callback, so the file set and {@code schema.json} now advance within one write-lock frame; but this barrier
   * takes no DATABASE lock, only the file-set monitor, which the DDL releases between registering a file and
   * saving the schema. A window landing in that gap can still observe a DDL half-applied. It is microseconds wide,
   * it predates this change, and the read lock this path used to hold did not close it either - a DDL already past
   * the write lock was never excluded by a reader.
   * <p>
   * WHY IT IS AFFORDABLE. The rest of this barrier works hard to avoid filesystem calls under the JVM-wide lock -
   * see {@code PageSnapshot.SnapshotFile.lastModified()} and the note on the t0 page count, both of which were
   * moved out or made lock-free for exactly that reason. These are small sequential reads of a few KB with a
   * fixed count, not one per bucket and index, and there is no later point at which the content would still be the
   * t0 one. It is the deliberate exception, not a precedent.
   * <p>
   * A read that fails aborts the window rather than producing one with a missing or stale configuration: an archive
   * whose {@code schema.json} does not match its pages is the failure mode a backup exists to avoid, and the
   * consumers all fall back to the suspend-and-freeze path, which reads these files under a lock as before.
   */
  private List<PageSnapshot.SnapshotConfigFile> captureConfigurationFiles(final DatabaseInternal database)
      throws IOException {
    final List<PageSnapshot.SnapshotConfigFile> captured = new ArrayList<>(CONFIGURATION_FILE_NAMES.length);
    final File databaseDirectory = new File(database.getDatabasePath());

    for (final String fileName : CONFIGURATION_FILE_NAMES) {
      final File file = new File(databaseDirectory, fileName);
      try {
        // TIMESTAMP FIRST, BYTES SECOND. Both writers of these files publish by rename, so a rename landing
        // between the two calls would otherwise stamp the archive entry with a version NEWER than the bytes next
        // to it. Read in this order the mismatch can only go the other way - a stamp slightly behind its content,
        // which is the harmless direction for a zip entry header
        final long lastModified = file.lastModified();
        captured.add(new PageSnapshot.SnapshotConfigFile(fileName, Files.readAllBytes(file.toPath()), lastModified));
      } catch (final NoSuchFileException e) {
        // ABSENT IS A LEGITIMATE STATE, NOT AN ERROR: configuration.json only exists once a setting has been
        // persisted, and schema.json only once the schema has been saved. The consumers already treated a missing
        // file as "nothing to archive", so the entry is simply left out - no entry rather than an empty one, which
        // a restore would extract as a zero-length file where none belongs.
        //
        // LOGGED HERE AND NOT AT THE CONSUMER. The backup used to print "- File 'configuration.json'... not found"
        // because it was the one naming the two files; now that it archives whatever the window carries, only this
        // method knows which file was expected and was not there. Saying so here keeps that line's information
        // without handing the filenames back to every consumer
        LogManager.instance().log(this, Level.FINE,
            "Snapshot of database '%s': configuration file '%s' did not exist at t0, so it is not part of the window",
            null, database.getName(), fileName);
      }
    }
    return captured;
  }

  /**
   * Where this window's shadow spills once its RAM budget is exhausted: {@code arcadedb.pageSnapshotSpillPath} when
   * set, the database directory otherwise (#6125). A shadow can grow to the size of the database, so on a volume
   * sized for the data alone it competes for space with the very files it is protecting.
   * <p>
   * Called from OUTSIDE the barrier's locks on purpose: {@code isDirectory} and {@code mkdirs} are blocking
   * filesystem calls that no deadline can bound, and the whole point of this setting is to name a volume that is not
   * the database's own - plausibly a network-attached one.
   */
  private File snapshotSpillDirectory(final DatabaseInternal database) {
    final String configured = database.getConfiguration().getValueAsString(GlobalConfiguration.PAGE_SNAPSHOT_SPILL_PATH);
    if (configured == null || configured.isBlank())
      return new File(database.getDatabasePath());

    // A VALUE THE DATABASE WAS GIVEN MUST NOT LEAD THE SERVER TO CREATE DIRECTORIES WHERE NOBODY ALLOWED IT: CHECKED HERE,
    // BEFORE mkdirs, AND NOT ONLY WHERE THE SETTING IS CHANGED, SINCE A VALUE CAN REACH THE CONFIGURATION ANOTHER WAY. LIKE
    // AN UNUSABLE PATH IT COSTS A WARNING AND THE DATABASE DIRECTORY, NEVER THE BACKUP
    try {
      GlobalConfiguration.PAGE_SNAPSHOT_SPILL_PATH.checkDatabaseStorageDirectory(configured.trim(), database.getDatabasePath());
    } catch (final SecurityException e) {
      LogManager.instance().log(this, Level.WARNING, "Database '%s': %s. Falling back to the database directory", null,
          database.getName(), e.getMessage());
      return new File(database.getDatabasePath());
    }

    final File directory = new File(configured.trim());
    // THE isDirectory RE-CHECK IS NOT REDUNDANT: TWO WINDOWS OPENING AT ONCE AGAINST A NOT-YET-EXISTING DIRECTORY
    // BOTH CALL mkdirs, AND THE LOSER GETS false FOR A DIRECTORY THAT NOW EXISTS. WITHOUT IT THAT WINDOW WOULD
    // SPILL INTO THE DATABASE DIRECTORY INSTEAD, WHICH IS THE ONE THING THIS SETTING EXISTS TO AVOID
    if (!directory.isDirectory() && !directory.mkdirs() && !directory.isDirectory()) {
      LogManager.instance().log(this, Level.WARNING,
          "Cannot use '%s' as the snapshot shadow spill directory (%s): falling back to the database directory", null,
          directory, GlobalConfiguration.PAGE_SNAPSHOT_SPILL_PATH.getKey());
      return new File(database.getDatabasePath());
    }
    return directory;
  }

  /**
   * The cap on this window's shadow, in bytes (#6125).
   * <p>
   * A positive {@code arcadedb.pageSnapshotMaxSize} is an absolute number of MB and 0 means uncapped, both unchanged.
   * ANY negative value - -1 is merely the spelling the default and the documentation use - sizes it here instead,
   * from the two quantities that actually bound the shadow:
   * <ul>
   * <li>the t0 size of the page files, which the shadow provably cannot exceed - it holds ONE pre-image per page that
   * existed at t0, and pages appended after t0 need none (challenge C7);</li>
   * <li>half the space still usable on the spill volume, so a window can never be the reason the disk fills - but
   * never LESS than {@code arcadedb.pageSnapshotMaxRAM}, because that half of the budget never touches the disk at
   * all (#6132). Below it, a shadow that would have lived entirely in RAM was refused over free space it was never
   * going to use.</li>
   * </ul>
   * The flat 1 GB default this replaces was measured to be undersized for what it protects: on a 128 MB database
   * under a flat-out writer the shadow reached 100% of the database size, so ANY fixed number is simply the database
   * size above which backups silently start falling back to throttling the writers.
   * <p>
   * Pure arithmetic, deliberately: the free space it works from was read before the barrier took its locks, because
   * {@code getUsableSpace()} is a blocking filesystem call and this runs inside them. Package-private for the same
   * reason - being pure, the edge cases around {@code PageShadow}'s "0 means uncapped" sentinel are worth asserting
   * directly rather than through a volume a test cannot fill.
   *
   * @param spillVolumeUsableSpace bytes usable on the spill volume, {@code <= 0} when it could not be read - which
   *                               {@code File.getUsableSpace()} also answers for a path it cannot interrogate, so it
   *                               is not an error signal and must not be read as "no room"
   *
   * @return the cap in bytes, {@code 0} meaning uncapped - which this only ever returns for an explicitly configured
   *     {@code 0} or a t0 page set that is empty, never as a rounding artifact
   */
  static long snapshotMaxShadowSize(final ContextConfiguration configuration,
      final List<PageSnapshot.SnapshotFile> files, final long spillVolumeUsableSpace) {
    final long configured = configuration.getValueAsLong(GlobalConfiguration.PAGE_SNAPSHOT_MAX_SIZE);
    if (configured >= 0)
      return configured * 1024 * 1024;

    long databaseSize = 0;
    for (final PageSnapshot.SnapshotFile file : files)
      databaseSize += file.size();

    // NOTHING TO CAP: NO PAGE EXISTED AT t0, SO NO PRE-IMAGE CAN EVER BE NEEDED AND THE VALUE IS MOOT
    if (databaseSize == 0)
      return 0;

    // WITH NO USABLE READING, FALL BACK TO THE PROVABLE CEILING ALONE RATHER THAN TO NO CAP AT ALL - A 0 CAP MEANS
    // "UNCAPPED" TO THE SHADOW. File.getUsableSpace() ALSO ANSWERS 0 FOR A PATH IT CANNOT INTERROGATE, WHICH IS WHY
    // THIS IS NOT READ AS "NO ROOM"
    if (spillVolumeUsableSpace <= 0)
      return databaseSize;

    // THE RAM BUDGET NEEDS NO DISK, SO IT IS NOT BOUNDED BY DISK (#6132, item 3). The cap covers RAM PLUS spill, and
    // sizing it from the free space alone put it BELOW arcadedb.pageSnapshotMaxRAM whenever the spill volume had less
    // than twice the RAM budget free - 20 MB against a 64 MB default on a volume with 40 MB free. A shadow that would
    // have lived entirely in RAM and never written a byte to that volume was then invalidated at 20 MB, and its
    // backup fell back to throttling every writer because of space it was never going to use, in exactly the case
    // pageSnapshotSpillPath exists for: an operator who pointed it at a small volume.
    final long ramBudget = configuration.getValueAsLong(GlobalConfiguration.PAGE_SNAPSHOT_MAX_RAM) * 1024 * 1024;

    // CLAMPED TO AT LEAST ONE BYTE: THE DIVISION IS INTEGER, SO A VOLUME DOWN TO ITS LAST BYTE COMPUTES 1/2 == 0 AND
    // WOULD HAND THE SHADOW THE SAME "UNCAPPED" SENTINEL THE BRANCH ABOVE EXISTS TO AVOID - INVERTING THIS CAP
    // PRECISELY IN THE DISK-ALMOST-FULL CASE IT IS FOR. A ONE-BYTE CAP INSTEAD BREACHES ON THE FIRST CAPTURE, WHICH
    // IS THE CORRECT ANSWER: THE WINDOW IS ABANDONED AND ITS CONSUMER FALLS BACK.
    // The outer min() is unchanged and still the provable ceiling: whichever of the two budgets wins, no shadow can
    // ever need more than one pre-image per page that existed at t0.
    return Math.max(1L,
        Math.min(databaseSize, Math.max(ramBudget, spillVolumeUsableSpace / SNAPSHOT_MAX_SIZE_FREE_SPACE_DIVISOR)));
  }

  private PageSnapshot registerSnapshot(final PageSnapshot snapshot) {
    final Database database = snapshot.getDatabase();
    final boolean refused;
    synchronized (snapshotRegistryLock) {
      // #7458: DECIDED UNDER THE SAME MONITOR beginDatabaseClose MARKS AND WAITS UNDER, SO A WINDOW IS EITHER SEEN BY
      // THE WAITING CLOSE OR REFUSED HERE - NEVER NEITHER. A CLOSE THAT IS WAITING FOR THE OPEN WINDOWS TO DRAIN MUST
      // NOT BE POSTPONED BY NEW ONES, AND A WINDOW MUST NOT OPEN ON FILES A CLOSE IS ABOUT TO SHUT
      refused = closingDatabases.containsKey(database) || !database.isOpen();
      if (!refused) {
        final PageSnapshot[] current = activeSnapshots;
        final PageSnapshot[] updated = current == null ? new PageSnapshot[1] : Arrays.copyOf(current, current.length + 1);
        updated[updated.length - 1] = snapshot;
        activeSnapshots = updated;
      }
    }

    if (refused) {
      // NOTHING WAS PUBLISHED AND THE SHADOW HAS NOT TOUCHED THE DISK YET: CLOSING THE WINDOW ONLY RELEASES THE
      // OBJECT, AND IT IS DONE OUTSIDE THE REGISTRY MONITOR LIKE EVERY OTHER WINDOW CLOSE
      snapshot.close();
      throw new PageSnapshotException("Cannot open a snapshot of database '" + database.getName()
          + "': the database is closed or closing", PageSnapshotException.Reason.CLOSING);
    }

    totalSnapshotWindowsOpened.incrementAndGet();
    return snapshot;
  }

  /**
   * Marks {@code database} as closing and waits until every snapshot window open on it has been released (#7458).
   * <p>
   * A window is a backup reading the page files without holding the database lock, so a close that went ahead would
   * shut the files underneath it: the window failed, the backup fell back to the frozen-files path against a closed
   * database and failed loudly. That was the safe direction, but the database read lock the snapshot path used to
   * hold made the close simply WAIT for the backup, and this restores that - better than before, in fact, because
   * the wait holds no database lock, so the database keeps serving while the backup finishes. From this call on and
   * until {@link #endDatabaseClose}, {@link #openSnapshot} refuses the database, so a stream of backups cannot
   * postpone the close indefinitely.
   * <p>
   * The wait is unbounded and NOT cut short by an interrupt, exactly like the write lock acquisition it replaces
   * ({@code ReentrantReadWriteLock.lock()} is uninterruptible), and like the durable part of the close that follows it,
   * which runs with the interrupt flag cleared on purpose: an interrupt that let the close go ahead would shut the
   * files under the backups still reading them, which is the failure this method exists to prevent. The interrupt is
   * remembered and restored on the way out, so the caller still sees it. Called holding no lock of this manager - it
   * waits on the registry monitor, which is last in the lock order.
   */
  public void beginDatabaseClose(final Database database) {
    boolean interrupted = false;
    synchronized (snapshotRegistryLock) {
      closingDatabases.merge(database, 1, Integer::sum);

      boolean logged = false;
      boolean reported = false;
      final long waitStart = System.currentTimeMillis();
      for (int open; (open = countSnapshotWindows(database)) > 0; ) {
        // #10657: TERMINATED BY A LINE SEPARATOR. THE FORMATTER STARTS EVERY RECORD WITH ONE INSTEAD OF ENDING WITH IT,
        // SO THE LAST RECORD BEFORE A HANG STAYS A PARTIAL LINE THAT A CONSOLE READER (SUREFIRE) HOLDS BACK FOREVER
        LogManager.instance().log(this, logged ? Level.FINE : Level.INFO,
            "Close of database '%s' is waiting for %d open snapshot window(s) to be released (a backup may still be reading them)%n",
            null, database.getName(), open);
        logged = true;
        final long waited = System.currentTimeMillis() - waitStart;
        if (!reported && waited >= closeWaitReportMillis) {
          reported = true;
          LogManager.instance().log(this, Level.WARNING,
              "Close of database '%s' has waited %d ms for %d snapshot window(s) still open; it goes on waiting until they are released:%n%s",
              null, database.getName(), waited, open, describeSnapshotWindows(database));
        }
        try {
          snapshotRegistryLock.wait(CLOSE_WAIT_POLL_MILLIS);
        } catch (final InterruptedException e) {
          if (!interrupted)
            LogManager.instance().log(this, Level.WARNING,
                "Close of database '%s' interrupted while waiting for %d open snapshot window(s): the wait goes on until they are released, the interrupt is restored afterwards",
                null, database.getName(), open);
          interrupted = true;
        }
      }
    }
    if (interrupted)
      Thread.currentThread().interrupt();
  }

  private boolean isDatabaseClosing(final Database database) {
    synchronized (snapshotRegistryLock) {
      return closingDatabases.containsKey(database);
    }
  }

  /**
   * Releases one closer's mark set by {@link #beginDatabaseClose}; the last one lifts it. Called once the close has
   * completed, whatever its outcome.
   */
  public void endDatabaseClose(final Database database) {
    synchronized (snapshotRegistryLock) {
      closingDatabases.computeIfPresent(database, (k, closers) -> closers > 1 ? closers - 1 : null);
    }
  }

  /**
   * The window's {@code close()} is done: the shadow is closed and the files it retained are released. Wakes a
   * {@link #beginDatabaseClose} waiting for it. A window that was never registered (refused) is not being tracked and
   * this is a no-op for it.
   */
  void snapshotReleased(final PageSnapshot snapshot) {
    synchronized (snapshotRegistryLock) {
      // ONLY A CLOSE OF THIS WINDOW'S DATABASE CAN BE WAITING FOR IT: A RELEASE ON ANOTHER DATABASE WAKES NOBODY
      if (releasingSnapshots.remove(snapshot) && closingDatabases.containsKey(snapshot.getDatabase()))
        snapshotRegistryLock.notifyAll();
    }
  }

  /** Windows still open on the database, plus the ones whose release is in progress. */
  int countSnapshotWindows(final Database database) {
    synchronized (snapshotRegistryLock) {
      int count = 0;
      final PageSnapshot[] snapshots = activeSnapshots;
      if (snapshots != null)
        for (final PageSnapshot snapshot : snapshots)
          if (snapshot.isFor(database))
            ++count;
      for (final PageSnapshot snapshot : releasingSnapshots)
        if (snapshot.isFor(database))
          ++count;
      return count;
    }
  }

  /**
   * #10657: one entry per window {@link #countSnapshotWindows} counts, each ending with a line separator - the
   * opening thread, the window's age and status and, when it was recorded, the stack that opened it. Built only when a
   * close has waited past {@link #closeWaitReportMillis}, so it costs nothing on any other path.
   */
  String describeSnapshotWindows(final Database database) {
    final String eol = System.lineSeparator();
    final StringBuilder buffer = new StringBuilder(512);
    synchronized (snapshotRegistryLock) {
      final PageSnapshot[] snapshots = activeSnapshots;
      if (snapshots != null)
        for (final PageSnapshot snapshot : snapshots)
          if (snapshot.isFor(database))
            snapshot.describeOpener(buffer.append("- open window: "), eol);
      for (final PageSnapshot snapshot : releasingSnapshots)
        if (snapshot.isFor(database))
          snapshot.describeOpener(buffer.append("- window still releasing: "), eol);
    }
    return buffer.toString();
  }

  void unregisterSnapshot(final PageSnapshot snapshot) {
    synchronized (snapshotRegistryLock) {
      final PageSnapshot[] current = activeSnapshots;
      if (current == null)
        return;
      int found = -1;
      for (int i = 0; i < current.length; i++)
        if (current[i] == snapshot) {
          found = i;
          break;
        }
      if (found < 0)
        return;
      // FROM HERE UNTIL snapshotReleased THE WINDOW IS RELEASING: STILL COUNTED BY A WAITING CLOSE (#7458)
      releasingSnapshots.add(snapshot);
      if (current.length == 1) {
        activeSnapshots = null;
        return;
      }
      final PageSnapshot[] updated = new PageSnapshot[current.length - 1];
      System.arraycopy(current, 0, updated, 0, found);
      System.arraycopy(current, found + 1, updated, found, current.length - found - 1);
      activeSnapshots = updated;
    }
  }

  private Object snapshotBarrierLock(final Database database) {
    return snapshotBarrierLocks.computeIfAbsent(database, k -> new Object());
  }

  /**
   * Copies the current on-disk image of a page into every open window that still needs it, from inside the write
   * slot the caller already holds. The image is read ONCE and shared: a window that has not shadowed the page yet
   * sees exactly the same content at t0, because any intervening write would have populated it.
   * <p>
   * A failure here never propagates to the writer - a snapshot must never be able to break the live database - it
   * invalidates the window instead, and every later read through it fails loudly.
   */
  private void capturePreImages(final PageSnapshot[] snapshots, final PageId pageId) {
    final BasicDatabase database = pageId.getDatabase();
    final int fileId = pageId.getFileId();
    final int pageNumber = pageId.getPageNumber();

    byte[] preImage = null;
    int pageSize = 0;

    for (final PageSnapshot snapshot : snapshots) {
      if (!snapshot.isFor(database) || !snapshot.needsPreImage(fileId, pageNumber))
        continue;

      if (preImage == null) {
        final PageSnapshot.SnapshotFile snapshotFile = snapshot.getFile(fileId);
        pageSize = snapshotFile.pageSize();
        byte[] buffer = PRE_IMAGE_BUFFER.get();
        if (buffer.length < pageSize) {
          buffer = new byte[pageSize];
          PRE_IMAGE_BUFFER.set(buffer);
        }

        try {
          snapshotFile.file().readPages(pageNumber, 1, ByteBuffer.wrap(buffer, 0, pageSize));
        } catch (final IOException e) {
          // THE FILE, NOT ONE WINDOW, IS WHAT FAILED: EVERY WINDOW THAT STILL NEEDED THIS PAGE LOSES ITS t0 IMAGE
          for (final PageSnapshot other : snapshots)
            if (other.isFor(database) && other.needsPreImage(fileId, pageNumber))
              other.invalidateOnCaptureError(fileId, pageNumber, e);
          return;
        }
        preImage = buffer;
      }

      snapshot.storePreImage(fileId, pageNumber, preImage, pageSize);
      // #6116: THE COPY-ON-WRITE WORK A WINDOW IS COSTING, AS A RATE. ONE ATOMIC INCREMENT NEXT TO A PAGE READ AND A
      // PAGE COPY, AND ONLY WHEN A WINDOW IS OPEN AND STILL NEEDS THIS PAGE
      totalSnapshotPreImagesCaptured.incrementAndGet();
    }
  }

  /**
   * Bytes of dirty pages currently held in memory because flushing is suspended on some database (a full backup, an HA
   * snapshot ship, an HA verify). Once this crosses {@link com.arcadedb.GlobalConfiguration#FLUSH_SUSPEND_MAX_DEFERRED_RAM}
   * the committing threads OF THE SUSPENDED DATABASES are throttled (issue #6200 - before it, the flush thread stopped
   * draining its queue altogether, which throttled the committers of every open database), so this is the direct
   * measure of how much a long suspension is costing writers.
   *
   * @return 0 when no suspension is in progress, or when the page manager is closed.
   */
  public long getDeferredRAMBytes() {
    final PageManagerFlushThread thread = flushThread;
    return thread != null ? thread.deferredRAMBytes.get() : 0L;
  }

  /**
   * How many times a writer had to WAIT for room in the bounded flush queue instead of being admitted straight away
   * (issue #6259) - that is, how often the disk has not kept up with the write rate.
   * <p>
   * The companion of {@code pageFlushQueueLength} and the number that queue length cannot give: the length is an
   * instant, sampled between two bursts as easily as during one, while this is cumulative evidence that commits were
   * actually held. Rising while the length reads low means the pipeline is saturating in bursts.
   *
   * @return 0 when nothing has ever been throttled, or when the page manager is closed.
   */
  public long getFlushQueueWaits() {
    final PageManagerFlushThread thread = flushThread;
    return thread != null ? thread.queueSlotWaits.get() : 0L;
  }

  /**
   * The same backlog as {@link #getDeferredRAMBytes}, for a single database (issue #6200): the number that says WHICH
   * suspension is costing the heap, which the JVM-wide total cannot.
   *
   * @return 0 when that database has nothing deferred, or when the page manager is closed.
   */
  public long getDeferredRAMBytesOf(final BasicDatabase database) {
    final PageManagerFlushThread thread = flushThread;
    return thread != null ? thread.getDeferredRAMBytesOf(database) : 0L;
  }

  /**
   * Holds the caller while the deferred backlog of ITS database is over the cap (issue #4728). A no-op unless that
   * database is currently suspended - see {@link PageManagerFlushThread#awaitDeferredBacklogUnderCap}, and note that
   * this must never be called with the page-manager lock held (issue #6200).
   * <p>
   * ASSUMPTION, shared with {@code PagesToFlush} and therefore with the whole flush pipeline: a batch carries the
   * pages of ONE database, so the first page names it. Every caller satisfies it - a publication is one
   * transaction's pages, and the direct {@code writePages} callers (LSM compaction, bloom filter, sparse segment
   * builder) write one component of one database - and a mixed batch would already mis-key the deferral, the
   * per-database pending count and the suspension check long before it reached here. Do not introduce one.
   */
  private void awaitDeferredBacklogUnderCap(final List<MutablePage> pages) throws InterruptedException {
    final PageManagerFlushThread thread = flushThread;
    if (thread == null || pages == null || pages.isEmpty())
      return;
    thread.awaitDeferredBacklogUnderCap(pages.getFirst().getPageId().getDatabase());
  }

  /**
   * Test only API.
   */
  public void simulateKillOfDatabase(final Database database) {
    removeAllReadPagesOfDatabase(database);
    final PageManagerFlushThread thread = flushThread;
    if (thread != null)
      thread.removeAllPagesOfDatabase(database);
  }

  /**
   * Purges the pages of a file that is about to be dropped from the flush pipeline and the read cache. The caller drops the file
   * right after ({@link FileManager#dropFile(int)}).
   * <p>
   * The file is marked retired first (issue #15839): a purged page that was not flushed yet is in the file with an older version, or not
   * at all, so from here on no read may be answered from the file. {@link #readPageImage} looks at the mark after it looked for the
   * page, so a read that missed a page because of this purge always sees it.
   */
  public void deleteFile(final Database database, final int fileId) {
    final ComponentFile file = ((DatabaseInternal) database).getFileManager().getFileIfExists(fileId);
    if (file != null)
      file.markRetired();

    // Drain the async flush thread for this fileId first, otherwise its parked pages leak RAM and could be flushed to a dropped file.
    final PageManagerFlushThread thread = flushThread;
    if (thread != null)
      thread.removeAllPagesOfFile(database, fileId);

    for (final CachedPage p : readCache.values()) {
      final PageId pageId = p.getPageId();
      if (pageId.getDatabase().equals(database) && pageId.getFileId() == fileId)
        // #4933: accounting driven by the value actually removed (see removeAllReadPagesOfDatabase).
        removePageFromCache(pageId);
    }
  }

  PageManagerFlushThread getFlushThread() {
    return flushThread;
  }

  /**
   * The version of the page's copy that the flush pipeline still holds for its file (committed, not written yet), -1 when the file holds
   * the newest version. Reads no page and caches nothing.
   */
  public long getPendingVersionOfPage(final PageId pageId) {
    final PageManagerFlushThread thread = flushThread;
    return thread == null ? -1L : thread.pendingVersionOf(pageId);
  }

  /**
   * The version of the most recent committed copy of a page this node holds: the read cache, the flush pipeline or the
   * file, in that order. {@code 0} for a page that does not exist yet.
   */
  public int getMostRecentVersionOfPage(final PageId pageId, final int pageSize) throws IOException {
    CachedPage page = readCache.get(pageId);
    if (page == null)
      page = loadPage(pageId, pageSize, false, true);

    if (page != null)
      return page.getVersion();

    // NOT EXISTS, RETURN 0
    return 0;
  }

  public ImmutablePage getImmutablePage(final PageId pageId, final int pageSize, final boolean isNew,
      final boolean createIfNotExists) throws IOException {
    final CachedPage page = getCachedPage(pageId, pageSize, isNew, createIfNotExists);
    if (page != null)
      // RETURN ALWAYS A VIEW OF THE PAGE. THIS PREVENTS CONCURRENCY ON THE BUFFER POSITION
      return page.useAsImmutable();
    return null;
  }

  /**
   * The shared {@link CachedPage} itself, through the same funnel as {@link #getImmutablePage}, for a reader that only reads single
   * values at absolute positions ({@link CachedPage#readByte}) and so does not need the per-call view that builds an
   * {@link ImmutablePage}, its Binary and the buffer around it (#10654). {@code null} when the page is not there.
   */
  public CachedPage getCachedPageForRead(final PageId pageId, final int pageSize) throws IOException {
    return getCachedPage(pageId, pageSize, false, false);
  }

  /**
   * {@link #getImmutablePage(PageId, int, boolean, boolean) getImmutablePage(pageId, pageSize, false, true)}, through the same
   * funnel, but answered with the cached page's shared view ({@link CachedPage#getSharedImmutableView()}) instead of a new one per
   * call: for a reader that reads the page at absolute positions only (#10654).
   */
  public ImmutablePage getSharedImmutablePage(final PageId pageId, final int pageSize) throws IOException {
    final CachedPage page = getCachedPage(pageId, pageSize, false, true);
    return page != null ? page.getSharedImmutableView() : null;
  }

  /**
   * {@link #getSharedImmutablePage} for a reader that keeps nothing of the page, nor a view of it, past the read it is part of: the only
   * readers a scan may take the array of a page back from (issue #16310). Any other reader of a page of the scan's ring keeps the page.
   */
  public ImmutablePage getSharedPageForTransientReads(final PageId pageId, final int pageSize) throws IOException {
    final CachedPage page = getCachedPage(pageId, pageSize, false, true, true);
    return page != null ? page.getSharedImmutableView() : null;
  }

  /**
   * Makes the page reads of the calling thread go through the buffers of a scan until {@link #exitScan}, which must run in a finally.
   *
   * @return the buffers that were in use, to give to {@link #exitScan}
   */
  static ScanBuffers enterScan(final ScanBuffers buffers) {
    final ScanBuffers previous = SCAN_BUFFERS.get();
    SCAN_BUFFERS.set(buffers);
    return previous;
  }

  static void exitScan(final ScanBuffers previous) {
    if (previous == null)
      SCAN_BUFFERS.remove();
    else
      SCAN_BUFFERS.set(previous);
  }

  /** The buffers of the scan reading a batch on the calling thread, when it is a scan of that file, or null. */
  static ScanBuffers currentScanOf(final PageId pageId) {
    final ScanBuffers buffers = SCAN_BUFFERS.get();
    return buffers != null && buffers.isOf(pageId) ? buffers : null;
  }

  /** Whether a bucket of {@code bytes} is too large to be worth evicting other pages for when it is scanned (issue #16310). */
  boolean isLargeScan(final long bytes) {
    return bytes > maxRAM / LARGE_SCAN_CACHE_DIVISOR;
  }

  /** The cap of the read cache: the configured one, or a part of it while the process is short of memory (issue #16310). */
  private long readCacheCap() {
    if (MemoryPressure.lastLevel() == MemoryPressure.NONE)
      return maxRAM;
    return switch (MemoryPressure.getLevel()) {
      case MemoryPressure.NONE -> maxRAM;
      case MemoryPressure.HIGH -> maxRAM / 2;
      default -> maxRAM / 4;
    };
  }

  public MutablePage getMutablePage(final PageId pageId, final int pageSize, final boolean isNew, final boolean createIfNotExists)
      throws IOException {
    return getMutablePage(pageId, pageSize, isNew, createIfNotExists, null);
  }

  /**
   * As above, the copy written into {@code recycled} when it is an array of the page's length (see {@link CachedPage#useAsMutable(byte[])}).
   * The caller must OWN {@code recycled}: nothing else may hold or read that array after the call, because the copy of the page is
   * written into it. Counted in {@link PPageManagerStats#txPageBuffersRecycled} when it was used.
   */
  public MutablePage getMutablePage(final PageId pageId, final int pageSize, final boolean isNew, final boolean createIfNotExists,
      final byte[] recycled) throws IOException {
    final CachedPage page = getCachedPage(pageId, pageSize, isNew, createIfNotExists);
    if (page != null) {
      // RETURN ALWAYS A VIEW OF THE PAGE. THIS PREVENT CONCURRENCY ON THE BUFFER POSITION
      final MutablePage mutable = page.useAsMutable(recycled);
      if (recycled != null && mutable.getContent().array() == recycled)
        totalTxPageBuffersRecycled.incrementAndGet();
      return mutable;
    }
    return null;
  }

  /**
   * Counts a resolved commutative edge-append merge: a commit-time page conflict avoided by replaying appends
   * on the newer version instead of failing the whole transaction. Surfaced via {@link #getStats()}.
   */
  public void incrementEdgeAppendMerges() {
    totalEdgeAppendMerges.incrementAndGet();
  }

  /**
   * Counts a resolved disjoint-slot page merge: a commit-time page conflict avoided by re-applying this
   * transaction's slot writes (inserts / in-place updates of records the concurrent commit left untouched) on
   * the newer committed page instead of failing the whole transaction. Surfaced via {@link #getStats()}.
   */
  public void incrementTxPageSlotMerges() {
    totalTxPageSlotMerges.incrementAndGet();
  }

  /**
   * Counts a vertex the commit wrote as the merge of the edge-list heads it moved and the ones a concurrent transaction moved
   * (issue #11498): a same-record conflict avoided, where the slot merge above avoids conflicts between different records.
   * Surfaced via {@link #getStats()}.
   */
  public void incrementEdgeListHeadMerges() {
    totalEdgeListHeadMerges.incrementAndGet();
  }

  /**
   * Counts a page merge declined because the page could not PROVE that every byte this transaction wrote to it was
   * replayable by that merge (#5596). The transaction falls back to an ordinary retry, so this is never a
   * correctness problem - but a non-zero and growing value means some writer is dirtying a mergeable page without
   * declaring it ({@code MutablePage.beginCoveredWrite}), i.e. contention that used to be absorbed is now being
   * retried. Watch it next to {@link PPageManagerStats#edgeAppendMerges}/{@link PPageManagerStats#txPageSlotMerges}: a jump here with a dip
   * there is exactly the shape of a forgotten declaration.
   * <p>
   * COUNTING SEMANTICS: this is "commit attempts that FAILED on a coverage decline", not "pages declined". The
   * report is made from the commit loop's terminal branch, which then rethrows, so a transaction whose commit
   * touched several undeclared pages contributes exactly one - and a retry that fails the same way contributes one
   * more. That is the right granularity for the question the metric answers (is a writer missing a declaration, and
   * is it costing retries?); do not read it as a page count or divide it by anything.
   */
  public void incrementMergesDeclinedByCoverage() {
    totalMergesDeclinedByCoverage.incrementAndGet();
  }

  /**
   * Counts a chunk-chain read that met a moved page and completed anyway (#6217): a page the read walked was at a
   * newer version by the time the read validated it, and none of the bytes this record owns on that page had
   * changed, so the assembled record is the committed one and the read returns it. Before #6217 that read failed and
   * was retried, and after {@code arcadedb.txRetries} attempts it raised a {@link ConcurrentModificationException}
   * on a record no writer had touched - continuation chunks of unrelated records share pages by design.
   * <p>
   * This is the read-path twin of {@link #incrementTxPageSlotMerges()}: both count a false conflict that did NOT
   * happen, so a rise here is contention being absorbed rather than a problem. Watch it next to
   * {@link PPageManagerStats#chunkChainReadRetries}, which counts the reads that had to restart because the record
   * really had moved.
   * <p>
   * COUNTING SEMANTICS: one per read ATTEMPT that completed after comparing, however many of its pages had moved.
   */
  public void incrementChunkChainReadRevalidations() {
    totalChunkChainReadRevalidations.incrementAndGet();
  }

  /**
   * Counts a chunk-chain read ATTEMPT thrown away because the record itself changed under it (see
   * {@link #incrementChunkChainReadRevalidations()} for the case that no longer counts as one). The last attempt of a
   * read that gives up contributes here too, right before it raises {@link ConcurrentModificationException}, so this
   * is "restarts", not "failed reads".
   * <p>
   * CONTENTION, and nothing else, since #6258: a chain that could not be WALKED used to be counted here as well and
   * retried like a busy record, which made this counter mean two unrelated things at once and put a corrupted record
   * on the contention chart. Such a chain now raises {@code BrokenChunkChainException} where it is found and
   * contributes nothing here. Restarts also stop as soon as another attempt provably cannot read anything else, so a
   * rise here is writers meeting readers rather than a budget being spent on a verdict already settled.
   */
  public void incrementChunkChainReadRetries() {
    totalChunkChainReadRetries.incrementAndGet();
  }

  public void checkPageVersion(final MutablePage page, final boolean isNew) throws IOException {
    final PageId pageId = page.getPageId();

    final DatabaseInternal database = (DatabaseInternal) pageId.getDatabase();
    final FileManager fileManager = database.getFileManager();

    if (!fileManager.existsFile(pageId.getFileId()))
      throw new ConcurrentModificationException(
          "Concurrent modification on page " + pageId + ". The file with id " + pageId.getFileId()
              + " does not exist anymore. Please retry the operation (threadId=" + Thread.currentThread().threadId() + ")");

    int mostRecentPageVersion = getMostRecentVersionOfPage(pageId, page.getPhysicalSize());

    // #6965: a version the replication log has already assigned to this page, but that this node has not applied yet,
    // IS the most recent one. Validating against the stale local copy would let the transaction ship a delta computed
    // on a superseded image, and the leader would refuse it at append time anyway - refuse it here, before the round
    // trip. Null on a standalone database and on replicas, so the common path pays one volatile read. Only phase 1
    // consults it: the phase-2 bump in updatePageVersion runs at the entry's log position, where the reservation
    // it would find is the entry's own.
    if (database.getEmbedded() instanceof LocalDatabase localDatabase) {
      final PageVersionReservations reservations = localDatabase.getPageVersionReservations();
      if (reservations != null) {
        final int reserved = reservations.reservedVersion(pageId);
        if (reserved > mostRecentPageVersion)
          mostRecentPageVersion = reserved;
      }
    }

    if (mostRecentPageVersion != page.getVersion()) {
      totalConcurrentModificationExceptions.incrementAndGet();

      if (page.getVersion() == 0 && mostRecentPageVersion > 1) {
        final ComponentFile file = fileManager.getFile(page.pageId.getFileId());

        // @TODO: TEMPORARY PATCH TO OVERCOME THE ISSUE OF PAGES NOT UPDATED IN THE FILE MANAGER
        final Component component = page.pageId.getDatabase().getSchema().getFileById(page.pageId.getFileId());
        if (component instanceof LocalBucket b) {
          final int realPages = (int) (file.getSize() / b.pageSize);
          try {
            if (realPages > b.pageCount.get()) {
              LogManager.instance().log(this, Level.SEVERE,
                  "New page %s cannot be written because already present in file '%s' with version %d. Updating page count (threadId=%d)",
                  page, file.getFileName(), mostRecentPageVersion, Thread.currentThread().threadId());

              b.updatePageCount(realPages);
            }
          } catch (ConcurrentModificationException e) {
            // IGNORE IT
          }
        }
      }

      throw new ConcurrentModificationException(
          "Concurrent modification on page " + pageId + " in file '" + fileManager.getFile(pageId.getFileId()).getFileName()
              + "' (current v." + page.getVersion() + " <> database v." + mostRecentPageVersion
              + "). Please retry the operation (threadId=" + Thread.currentThread().threadId() + ")");
    }
  }

  /**
   * Waits, at most {@code timeoutMs}, until the replication layer holds no version of the page that this node has not applied
   * yet (see {@link PageVersionReservations}), which is exactly what makes {@link #checkPageVersion} refuse the page with a
   * {@link ConcurrentModificationException} while the local copy itself has not moved. Such a reservation lasts for the
   * round trip of the entry that took it, so retrying the refused commit at once meets the same reservation every time
   * (issue #12470); a caller that retries, or that cannot, calls this first.
   * <p>
   * Only a reservation ABOVE the local version counts, the same test the check applies: one at or below it is a leftover
   * that fences nothing. Nothing is locked while waiting (the reservation lookup is a map read), so the wait can
   * neither hold up nor be held up by the entry it waits for. Answers at once on a standalone database and on a replica,
   * where no reservations are installed.
   *
   * @return {@code true} when the page holds no reservation ahead of the local copy, {@code false} when the wait gave up
   * or was interrupted (the interrupt flag is set again): the caller goes on and meets the refusal itself
   */
  public boolean awaitReservedVersionApplied(final PageId pageId, final int pageSize, final long timeoutMs) throws IOException {
    if (!(((DatabaseInternal) pageId.getDatabase()).getEmbedded() instanceof LocalDatabase localDatabase))
      return true;

    final long deadline = System.nanoTime() + timeoutMs * 1_000_000L;
    long pauseMs = 1L;
    while (true) {
      // Read per round: an in-place restart of the replication layer installs its hook again, and an uninstalled one
      // (null) leaves nothing to wait for
      final PageVersionReservations reservations = localDatabase.getPageVersionReservations();
      if (reservations == null)
        return true;
      final int reserved = reservations.reservedVersion(pageId);
      if (reserved < 0 || reserved <= getMostRecentVersionOfPage(pageId, pageSize))
        return true;

      if (System.nanoTime() - deadline >= 0)
        return false;

      try {
        Thread.sleep(pauseMs);
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        return false;
      }
      // Backed off (1, 2, 4, 8, 10 ms): the entry normally lands within a few milliseconds, and a poll is two lookups
      pauseMs = Math.min(pauseMs * 2, 10L);
    }
  }

  /**
   * Atomic convenience form of {@link #validateAndBumpVersions} + {@link #publishPages}. NOTE: since #4936
   * the engine commit path no longer calls this - commit2ndPhase invokes the two halves separately with the
   * WAL append in between, so validate+publish are NOT atomic under one lock there. Kept as public API for
   * embedded users and backward compatibility; new engine code should call the halves explicitly and state
   * what serializes the gap.
   */
  public void updatePages(final Map<PageId, MutablePage> newPages, final Map<PageId, MutablePage> modifiedPages,
      final boolean asyncFlush) throws IOException, InterruptedException {
    publishPages(validateAndBumpVersions(newPages, modifiedPages), newPages, asyncFlush);
  }

  /**
   * First half of {@link #updatePages}: validates every page against the most recent committed version and
   * bumps the (transaction-private) page versions, WITHOUT publishing anything. #4936: the commit calls this
   * BEFORE appending the transaction to the WAL, so the append is the point of no return - a WAL record can
   * only ever exist for a transaction that already passed validation. Any {@link ConcurrentModificationException}
   * fires before anything durable exists, so crash recovery can never partially replay an aborted transaction.
   * The bump only mutates the transaction's own MutablePage instances: if the WAL append still fails
   * (e.g. interrupt), the reset() discards them and nothing observable happened.
   */
  public List<MutablePage> validateAndBumpVersions(final Map<PageId, MutablePage> newPages,
      final Map<PageId, MutablePage> modifiedPages) throws IOException, InterruptedException {
    lock();
    try {
      final List<MutablePage> pagesToWrite = new ArrayList<>((newPages != null ? newPages.size() : 0) + modifiedPages.size());

      if (newPages != null)
        for (final MutablePage p : newPages.values())
          pagesToWrite.add(updatePageVersion(p, true));

      for (final MutablePage p : modifiedPages.values())
        pagesToWrite.add(updatePageVersion(p, false));

      return pagesToWrite;
    } finally {
      unlock();
    }
  }

  /**
   * Second half of {@link #updatePages}: publishes the validated pages (read cache + flush scheduling).
   * Runs AFTER the WAL append (#4936): from the caller's perspective the transaction is committed once the
   * WAL is durable, and a failure here leaves the WAL to replay the pages on recovery. Releasing the global
   * PageManager lock between the two halves is safe only because the caller serializes committers per page
   * by other means: commit1stPhase holds the per-file commit locks until reset(), so no other transaction can
   * validate, bump or publish these pages in the gap.
   * <p>
   * A replica used to be exempt from that (lockedFiles was left EMPTY, on the assumption that the
   * single-threaded Raft apply serialized everything), but the apply only orders the WRITE side: concurrent
   * local transactions still validated against the same base page version and each shipped a delta stamped
   * with the same next version, which the state machine spliced together. Replicas now take the same locks
   * and hold them until their entry has been applied locally (#5503).
   */
  public void publishPages(final List<MutablePage> pagesToWrite, final Map<PageId, MutablePage> newPages,
      final boolean asyncFlush) throws IOException, InterruptedException {
    publishPages(pagesToWrite, newPages, asyncFlush, null);
  }

  /**
   * @param onPublicationStart run under the page-manager lock right before the first page is handed over, after the waits that
   *                           can block or be interrupted with nothing published (#10768): from that call on a failure can leave
   *                           part of the pages visible. {@code null} for none
   */
  public void publishPages(final List<MutablePage> pagesToWrite, final Map<PageId, MutablePage> newPages,
      final boolean asyncFlush, final Runnable onPublicationStart) throws IOException, InterruptedException {
    // BOTH WAITS ARE OUTSIDE THE LOCK, AND THAT IS THE ENTIRE POINT (issues #6200 and #6259). Publication holds the
    // JVM-wide page-manager lock across BOTH of its halves - the page write and the flush enqueue - because the
    // snapshot t0 barrier (#6075/#6125) rests on exactly that, so the enqueue cannot move out; what can, and must, is
    // everything the enqueue might WAIT for. Served one line lower, inside lock(), each of these would be charged to
    // every committer of every database in the process:
    //   - #6200: while a database is suspended its dirty pages pile up in RAM, and the cap that bounds that backlog
    //     is served by holding ITS committers.
    //   - #6259: when the bounded flush queue fills - a write burst, a slow volume, an fsync spike - the committer
    //     waits for room HERE, and reaches its offer inside the lock with a slot already reserved for it.
    boolean flushSlotReserved = false;
    if (asyncFlush) {
      awaitDeferredBacklogUnderCap(pagesToWrite);
      flushSlotReserved = reserveFlushQueueSlot(pagesToWrite);
    }

    boolean handedOver = false;
    lock();
    try {
      // Write pages (and put in readCache) BEFORE updating pageCount, otherwise concurrent
      // transactions can observe pageCount > readCache state and treat the new page as a
      // pre-existing empty page (sparse-file semantics), allowing two records' chunk chains
      // to land on the same physical slot.
      handedOver = true;
      // ODD WHILE THE PAGES OF ONE TRANSACTION ARE BEING PUBLISHED (#9369): they reach the read cache one by one, so a reader
      // can see the index page of the commit and the record page of the previous one. See getPublicationSequence().
      // Only the outermost publication moves the counter: the lock is reentrant, and an inner call that turned it even again while the
      // outer one is still publishing would let a reader accept a torn state. beginPublication() counts the nesting, and it also
      // keeps the counter odd while a replicated apply (#10941), which does not hold this lock, publishes at the same time
      beginPublication();
      try {
        if (onPublicationStart != null)
          onPublicationStart.run();
        writePagesNoBackpressure(pagesToWrite, asyncFlush, flushSlotReserved, publishPagesHookForTesting);

        if (newPages != null)
          for (final MutablePage p : newPages.values()) {
            final PageId pid = p.getPageId();
            final PaginatedComponent component = (PaginatedComponent) ((DatabaseInternal) pid.getDatabase()).getSchema()
                .getFileByIdIfExists(pid.getFileId());
            if (component != null)
              component.updatePageCount(pid.getPageNumber() + 1);
          }
      } finally {
        // Even again also when the publication failed midway: the cache then holds a partial publish, a failure path in which
        // the database is fenced anyway, and a sequence left odd would stall every lookup that waits for it
        endPublication();
      }

    } finally {
      unlock();
      if (flushSlotReserved && !handedOver)
        // Not a live path TODAY - nothing between the reservation and the hand-off below can throw, lock() being a
        // plain ReentrantLock - but it is not a comment about today: this covers ANY future statement inserted
        // between them that throws, which is exactly the refactor that would otherwise strand a reservation. And a
        // stranded one is silent and permanent: the flush pipeline is one slot smaller for the life of the process,
        // with nothing in a running system ever pointing at it (review of #6269).
        releaseFlushQueueSlot(pagesToWrite);
    }
  }

  /**
   * The phase-2 half of the version check: validates against the local copy only, by design. On a replicated leader
   * this runs on the Raft apply thread at the entry's own log position, where the only reservation
   * {@link #checkPageVersion} could find for the page (#6965) is this very entry's, so consulting the reservations
   * here would refuse every replicated commit. The direct writers that also come through here (index compaction,
   * bloom filters, vector graphs) are therefore NOT checked against in-flight replicated entries: they run under the
   * database write lock, which excludes local committers but not replica entries, and closing that window is the
   * cluster-wide DDL exclusion tracked as #7438.
   */
  public MutablePage updatePageVersion(final MutablePage page, final boolean isNew) throws IOException, InterruptedException {
    final PageId pageId = page.getPageId();

    final int mostRecentPageVersion = getMostRecentVersionOfPage(pageId, page.getPhysicalSize());
    if (mostRecentPageVersion != page.getVersion()) {
      totalConcurrentModificationExceptions.incrementAndGet();

      final FileManager fileManager = ((DatabaseInternal) pageId.getDatabase()).getFileManager();
      if (page.getVersion() == 0 && mostRecentPageVersion > 1) {
        LogManager.instance().log(this, Level.SEVERE,
            "Page %s is new and has version 0, but the file '%s' has been modified. Please retry the operation (threadId=%d)",
            null, page, fileManager.getFile(pageId.getFileId()).getFileName(), Thread.currentThread().threadId());
      }

      throw new ConcurrentModificationException(
          "Concurrent modification on page " + pageId + " in file '" + fileManager.getFile(pageId.getFileId()).getFileName()
              + "' (current v." + page.getVersion() + " <> database v." + mostRecentPageVersion
              + "). Please retry the operation (threadId=" + Thread.currentThread().threadId() + ")");
    }

    page.incrementVersion();
    page.updateMetadata();

    if (LogManager.instance().isLoggable(this, Level.FINE))
      LogManager.instance()
          .log(this, Level.FINE, "Updated page %s (size=%d records=%d threadId=%d)", null, page, page.getPhysicalSize(),
              page.readShort(0), Thread.currentThread().threadId());

    return page;
  }

  public void overwritePage(final MutablePage page) throws IOException {
    page.clearWrittenSynchronously();
    final int stripe = beginVersionPublication(page.pageId);
    try {
      readCache.remove(page.pageId);

      flushPage(page);
    } finally {
      endVersionPublication(stripe);
    }

    if (LogManager.instance().isLoggable(this, Level.FINE))
      LogManager.instance().log(this, Level.FINE, "Overwritten page %s (size=%d threadId=%d)", null, page, page.getPhysicalSize(),
          Thread.currentThread().threadId());
  }

  /**
   * Writes a page to disk holding the per-page I/O lock so concurrent readers never observe partially-written bytes. This is used by
   * {@link TransactionManager#applyChanges} during replicated/recovery replay, which writes pages directly outside the normal flush
   * path. Unlike {@link #flushPage}, it does not touch the read cache: the caller is responsible for publishing the written image
   * afterwards through {@link #putPageInReadCache}. Evicting instead is not enough: {@link #loadPage} caches after releasing the I/O
   * lock, so a reader that read the page just before this write would cache its older image into the emptied slot, while a cached
   * newer image makes that late put lose the version-monotonic merge.
   */
  public void writePageWithLock(final PaginatedComponentFile file, final MutablePage page) throws IOException {
    // ACQUIRE A LOCK ON THE I/O OPERATION TO AVOID PARTIAL READS/WRITES (same interlock used by flushPage and loadPage)
    concurrentPageAccess(page.pageId, true, () -> {
      final int written = file.write(page);
      totalPagesWrittenSize.addAndGet(written);
    });
    totalPagesWritten.incrementAndGet();
  }

  /**
   * Writes to disk, and takes out of the asynchronous flush pipeline, any page still pending for {@code pageId}.
   * <p>
   * Callers that write a page directly to its file instead of going through the flush queue
   * ({@link TransactionManager#applyChanges} during replicated / recovery replay) must call this first. A committed
   * page is published to the read cache and to the flush thread's index before it reaches the disk, and while that
   * older copy is still pending {@link #loadPage} resolves the page from the queue instead of from the file - so the
   * replicated write stays invisible to every later read - and the eventual flush of that copy overwrites the
   * replicated page, rolling its version backwards. Pushing the pending copy to disk here (rather than discarding it)
   * preserves its content, which is the only baseline the WAL delta can be applied on top of.
   */
  void materializePendingFlushOfPage(final Database database, final PageId pageId)
      throws IOException, InterruptedException {
    final PageManagerFlushThread thread = flushThread;
    if (thread == null)
      return;

    // A publication too (#14184): from the detach until flushPage reaches the file the newest copy is neither in the flush queue nor
    // in the file, and once the read cache dropped it a reader would load the file's older image and cache it
    final int stripe = beginVersionPublication(pageId);
    try {
      materializeDetachedPendingCopies(database, pageId, thread);
    } finally {
      endVersionPublication(stripe);
    }
  }

  private void materializeDetachedPendingCopies(final Database database, final PageId pageId, final PageManagerFlushThread thread)
      throws IOException, InterruptedException {
    final List<MutablePage> pending = thread.detachPendingPages(database, pageId);
    if (pending.isEmpty())
      return;

    // The flush thread may have taken a batch before the detach reached it: let the in-flight write finish, or it
    // could still land after the caller's write and revert the page on disk. An interrupt here leaves the copies
    // detached but not yet written: they stay durable because their WAL acks have NOT been released
    // (notifyPageFlushed runs inside flushPage below), so their WAL entries are preserved and replayed on the next
    // open.
    thread.waitForCurrentFlushToComplete(database);

    // Successive commits can leave more than one copy pending. The most recent one is a full page image covering
    // every older one, so writing it alone puts the whole pending content on disk.
    MutablePage mostRecent = pending.getFirst();
    for (int i = 1; i < pending.size(); i++)
      if (pending.get(i).getVersion() > mostRecent.getVersion())
        mostRecent = pending.get(i);

    try {
      flushPage(mostRecent);
    } catch (final IOException | RuntimeException | Error e) {
      // Detached, the copy is in neither the queue nor the file: kept readable as a failed flush (and retried from there), or once the
      // read cache evicts it a reader and the next version probe get the older file image. Its WAL ack, and those of the older
      // copies, stay withheld, so the WAL still replays them
      if (!thread.tryRegisterFailedFlush(mostRecent))
        thread.pageIndex.putBackFailed(mostRecent);
      throw e;
    }

    // The superseded copies will never be written. Release their WAL acks - as the dropped-file purge does - or the
    // stale pending count would keep their WAL files alive forever (the close-time ack gate, #4928). takeWALFile
    // makes the release exactly-once.
    for (int i = 0; i < pending.size(); i++) {
      final MutablePage page = pending.get(i);
      if (page != mostRecent) {
        final WALFile walFile = page.takeWALFile();
        if (walFile != null)
          walFile.notifyPageFlushed();
      }
    }

    // The read cache holds the same pending copy: drop it so the caller reads the content just written.
    removePageFromCache(pageId);
  }

  public PPageManagerStats getStats() {
    final PPageManagerStats stats = new PPageManagerStats();
    stats.maxRAM = maxRAM;
    stats.readCacheRAM = totalReadCacheRAM.get();
    // readCache and flushThread are populated by startup() (the 0 -> 1 acquire transition), which is called on first DB
    // open. When no database has been opened yet (e.g. a profiler snapshot taken at server
    // startup) they're still null - report empty cache/queue rather than NPE.
    stats.readCachePages = readCache != null ? readCache.size() : 0;
    stats.pagesRead = totalPagesRead.get();
    stats.pagesReadSize = totalPagesReadSize.get();
    stats.pagesWritten = totalPagesWritten.get();
    stats.pagesWrittenSize = totalPagesWrittenSize.get();
    final PageManagerFlushThread thread = flushThread;
    stats.pageFlushQueueLength = thread != null ? thread.queue.size() : 0;
    stats.pageFlushQueueMaxPerDatabase = thread != null ? thread.maxSlotsUsedByAnyDatabase() : 0;
    stats.cacheHits = cacheHits.sum();
    stats.cacheMiss = cacheMiss.sum();
    stats.concurrentModificationExceptions = totalConcurrentModificationExceptions.get();
    stats.edgeAppendMerges = totalEdgeAppendMerges.get();
    stats.txPageSlotMerges = totalTxPageSlotMerges.get();
    stats.txPageBuffersRecycled = totalTxPageBuffersRecycled.get();
    stats.edgeListHeadMerges = totalEdgeListHeadMerges.get();
    stats.mergesDeclinedByCoverage = totalMergesDeclinedByCoverage.get();
    stats.chunkChainReadRevalidations = totalChunkChainReadRevalidations.get();
    stats.chunkChainReadRetries = totalChunkChainReadRetries.get();
    stats.evictionRuns = evictionRuns.get();
    stats.pagesEvicted = pagesEvicted.get();
    stats.snapshotWindowsOpened = totalSnapshotWindowsOpened.get();
    stats.snapshotWindowsInvalidated = totalSnapshotWindowsInvalidated.get();
    stats.snapshotWindowsOverflowed = totalSnapshotWindowsOverflowed.get();
    stats.snapshotWindowsFailed = totalSnapshotWindowsFailed.get();
    stats.snapshotPreImagesCaptured = totalSnapshotPreImagesCaptured.get();
    stats.snapshotBarriers = totalSnapshotBarriers.get();
    stats.snapshotBarrierMillis = totalSnapshotBarrierMillis.get();
    stats.snapshotBarrierMaxMillis = maxSnapshotBarrierMillis.get();
    stats.snapshotBarriersInexact = totalSnapshotBarriersInexact.get();
    stats.snapshotBarriersFailed = totalSnapshotBarriersFailed.get();
    stats.snapshotBarriersFailedSuspend = totalSnapshotBarriersFailedSuspend.get();
    stats.snapshotBarriersFailedFlush = totalSnapshotBarriersFailedFlush.get();
    stats.deferredRAMBytes = getDeferredRAMBytes();
    stats.flushQueueWaits = getFlushQueueWaits();
    stats.pagesFailedToFlush = thread != null ? thread.getFailedFlushPageCount() : 0L;
    collectSnapshotGauges(stats);
    return stats;
  }

  /**
   * Fills in the per-window readings of {@link PPageManagerStats} from the currently open snapshot windows (#6116).
   * <p>
   * Reads the published array ONCE, without the registry lock: a window that closes underneath this reports its last
   * values, which is what any sampled gauge does. The shadow accessors take the shadow's own monitor, which the
   * capture path also holds for the duration of one page copy - at the one-per-scrape rate this is called at, that
   * is immaterial, but it is the reason this is not called from anywhere hotter than a metrics scrape.
   */
  private void collectSnapshotGauges(final PPageManagerStats stats) {
    final PageSnapshot[] snapshots = activeSnapshots;
    if (snapshots == null)
      return;

    final long now = System.currentTimeMillis();
    long oldestOpenedOn = Long.MAX_VALUE;
    for (final PageSnapshot snapshot : snapshots) {
      ++stats.snapshotWindowsOpen;
      stats.snapshotShadowedPages += snapshot.getShadowedPages();
      final long shadowBytes = snapshot.getShadowSizeInBytes();
      stats.snapshotShadowBytes += shadowBytes;
      stats.snapshotShadowSpilledBytes += snapshot.getShadowSpilledBytes();

      final long maxBytes = snapshot.getShadowMaxSizeInBytes();
      if (maxBytes > 0)
        // THE MAXIMUM, NOT THE AVERAGE: WHAT MATTERS IS HOW CLOSE THE CLOSEST WINDOW IS TO BREACHING, BECAUSE THAT
        // IS THE ONE WHOSE BACKUP IS ABOUT TO RESTART ON THE SUSPEND-AND-FREEZE PATH
        stats.snapshotShadowUsagePerc = Math.max(stats.snapshotShadowUsagePerc, 100.0 * shadowBytes / maxBytes);

      oldestOpenedOn = Math.min(oldestOpenedOn, snapshot.getOpenedOn());
    }

    if (oldestOpenedOn != Long.MAX_VALUE)
      stats.snapshotOldestWindowMillis = Math.max(0L, now - oldestOpenedOn);
  }

  /**
   * Counts a window that lost its point in time: the fallback-path early warning. The total is kept alongside the
   * per-reason split (#6125) rather than derived from it, so a future invalidation reason that forgets to extend the
   * split still shows up in the total an operator alerts on.
   */
  void incrementSnapshotWindowsInvalidated(final PageSnapshot.STATUS reason) {
    totalSnapshotWindowsInvalidated.incrementAndGet();
    if (reason == PageSnapshot.STATUS.OVERFLOWED)
      totalSnapshotWindowsOverflowed.incrementAndGet();
    else if (reason == PageSnapshot.STATUS.FAILED)
      totalSnapshotWindowsFailed.incrementAndGet();
  }

  /**
   * Opens a bulk scan on the calling thread, to be closed in a {@code finally} or try-with-resources (issue #11011). The pages
   * the thread reads from disk while it is open are put in the read cache as usual, so the scan itself gets every hit it
   * would, but they belong to the scan: they are the first ones evicted, and the ones no other reader used meanwhile leave the
   * cache when the scan closes. A scan that reads a whole graph to build a structure answering for it (a Graph Analytical
   * View) would otherwise fill the cache with pages nobody reads again and push out the ones queries use. Pages the cache held
   * before, and pages another reader touches, are left to the cache's own policy. A scan opened inside another on the same
   * thread joins it.
   * <p>
   * The scan belongs to the calling thread: pages read by other threads, a scan fanned out to workers included, are not its
   * own and stay in the cache. It must be closed on the thread that opened it.
   */
  public BulkScan beginBulkScan() {
    final BulkScan current = BULK_SCAN.get();
    if (current != null) {
      ++current.depth;
      return current;
    }
    final BulkScan scan = new BulkScan(this);
    BULK_SCAN.set(scan);
    return scan;
  }

  /** The scope opened by {@link #beginBulkScan()}. */
  public static final class BulkScan implements AutoCloseable {
    private final PageManager manager;
    private       int         depth = 1;
    private       long        releasedPages;
    private       long        releasedBytes;

    private BulkScan(final PageManager manager) {
      this.manager = manager;
    }

    /** Pages, and their bytes, this scan loaded that left the cache when it closed. */
    public long getReleasedPages() {
      return releasedPages;
    }

    public long getReleasedBytes() {
      return releasedBytes;
    }

    @Override
    public void close() {
      if (--depth > 0)
        return;
      BULK_SCAN.remove();
      manager.releaseBulkScanPages(this);
    }
  }

  /**
   * Walks the whole read cache once, so its cost is the cache's size, which a scan rare enough to be worth one (a view build)
   * affords: keeping the scan's own list of the pages it loaded instead would hold an entry per page read, the graph's size.
   */
  private void releaseBulkScanPages(final BulkScan scan) {
    final ConcurrentMap<PageId, CachedPage> cache = readCache;
    if (cache == null)
      return;
    final boolean[] removed = new boolean[1];
    for (final CachedPage page : cache.values()) {
      if (page.getLoadedByBulkScan() != scan)
        continue;
      // Conditional on the instance, not on equals(), which matches any instance of the same version: a page another reader
      // loaded and cached in its place is not the scan's, and neither is a newer version a commit put there
      removed[0] = false;
      cache.computeIfPresent(page.getPageId(), (id, current) -> {
        if (current != page || current.getLoadedByBulkScan() != scan)
          return current;
        removed[0] = true;
        return null;
      });
      if (removed[0]) {
        totalReadCacheRAM.addAndGet(-1L * page.getPhysicalSize());
        ++scan.releasedPages;
        scan.releasedBytes += page.getPhysicalSize();
      }
    }
  }

  public void removePageFromCache(final PageId pageId) {
    final CachedPage page = readCache.remove(pageId);
    if (page != null)
      totalReadCacheRAM.addAndGet(-1L * page.getPhysicalSize());
  }

  /**
   * On-heap bytes currently held by the page READ cache, across every open database.
   * <p>
   * Every one of them is evictable: {@link #evictOldestPages} drops the page and the next reader loads it from disk
   * again. That makes this figure the reclaimable part of what a post-collection heap reading reports as live, which
   * is what lets a caller about to allocate a lot of heap - the vector index graph rebuild of issue #7184 - tell "the
   * heap is full" apart from "the heap is full of cached pages".
   */
  public long getReadCacheRAM() {
    return totalReadCacheRAM.get();
  }

  /**
   * Gives up at least {@code bytesToFree} bytes of the page read cache, oldest pages first, so a caller that is
   * about to allocate that much heap for something else actually gets it (issue #7184).
   * <p>
   * The counterpart of {@link #getReadCacheRAM()}: a caller that treated the cache as reclaimable when deciding
   * whether its allocation fits has to <em>reclaim</em> it, or the decision was merely optimistic - the cached pages
   * are strongly referenced and no collection would have taken them. The pages come back from disk on the next read,
   * so this costs I/O and nothing else.
   * <p>
   * Uses the ordinary eviction path, and therefore the ordinary eviction policy (least recently used, larger pages
   * first on a tie). Deliberately not clamped to {@code maxRAM}: the point here is to go BELOW the configured cache
   * size on purpose, temporarily, in exchange for something the caller values more.
   * <p>
   * <b>Cost.</b> {@link #evictOldestPages} sorts the whole read cache under this class's monitor, so the price is set
   * by how many pages are cached and NOT by how many bytes are asked for - one sort whether the caller wants 4 MB or
   * 4 GB. That is the same price the routine {@link #checkForPageDisposal()} pays, minus its 100 ms throttle, so a
   * caller has to be rare: the vector-index rebuild this was added for happens once per rebuild, holding a JVM-wide
   * permit. Anything on a per-request path wants a different mechanism, not this one.
   * <p>
   * A handover, not a reservation: the bytes are unreferenced when this returns, so the next collection can take
   * them, and concurrent readers are free to cache pages of their own again immediately. Nothing here can promise a
   * caller that the heap it was given up for is still there when it asks - which is why this is used to correct a
   * reading that would otherwise be pessimistic, never to justify an allocation that only fits if it is exact.
   * <p>
   * <b>The cache is process-wide, so the eviction is too.</b> {@link #INSTANCE} serves every open database, and the
   * pages given up here are simply the least recently used ones - which may well belong to a database other than the
   * caller's. That is how {@code arcadedb.maxPageRAM} already works (one budget, one LRU, every database competing in
   * it), so this adds no new sharing, but it does mean a large vector-index rebuild on one database can show up as a
   * cache-miss spike on an unrelated one. Whoever adds the next caller should want that trade for the same reason
   * this one does: the heap is shared whether or not the eviction policy admits it.
   *
   * @param bytesToFree how much to give up; anything not positive is a no-op
   *
   * @return bytes actually freed, which can be less than asked for when the cache held less than that
   */
  public long reclaimReadCacheRAM(final long bytesToFree) {
    if (bytesToFree <= 0)
      return 0L;

    final long before = totalReadCacheRAM.get();
    if (before <= 0)
      return 0L;

    evictOldestPages(Math.min(bytesToFree, before), before);

    return Math.max(0L, before - totalReadCacheRAM.get());
  }

  /**
   * Opens a publication: the pages of one transaction are about to reach the read cache one by one. The counter turns odd on the
   * first one in flight, nested or concurrent ones only count. Every call must be paired with {@link #endPublication()} in a
   * {@code finally}. {@link #publishPages} does it under the page-manager lock, the replicated apply (#10941) without it.
   * Package-private: {@link TransactionManager} is the only other caller.
   */
  void beginPublication() {
    synchronized (publicationGate) {
      // Joining a publication in flight never waits: no hold can be granted while one is, and a nested call (the reentrant lock of
      // publishPages) waiting for a hold that waits for its own outer publication would stall both
      if (publicationsInFlight == 0 && (publicationHolds > 0 || publicationHoldsWaiting > 0))
        awaitPublicationHoldsReleased();
      if (publicationsInFlight++ == 0)
        ++publicationSequence;
    }
  }

  /**
   * Called holding {@link #publicationGate}, by a publication that would start one while {@link #callWithPublicationsHeld} holds it
   * off or is about to: it defers to the callers waiting for a hold for at most {@link #PUBLICATION_DEFER_NANOS}, so a reader waiting
   * for the instant between two publications gets it, then refuses new holds and waits only for the granted ones to be released,
   * so readers coming one after another cannot starve it. Not interruptible: a publication cannot give up.
   */
  private void awaitPublicationHoldsReleased() {
    final long deferUntil = System.nanoTime() + PUBLICATION_DEFER_NANOS;
    boolean overdue = false;
    boolean interrupted = false;
    ++publicationsWaiting;
    try {
      // A publication that started meanwhile is joined at once: no hold is granted while one is in flight
      while (publicationsInFlight == 0 && (publicationHolds > 0 || (!overdue && publicationHoldsWaiting > 0))) {
        if (!overdue && System.nanoTime() - deferUntil >= 0) {
          overdue = true;
          ++publicationsOverdue;
          continue;
        }
        try {
          // Woken by the release of the last hold, or by a waiting reader that gave up; the timeout only re-checks the deferral
          publicationGate.wait(1L);
        } catch (final InterruptedException e) {
          interrupted = true;
        }
      }
    } finally {
      --publicationsWaiting;
      if (overdue)
        --publicationsOverdue;
      if (interrupted)
        Thread.currentThread().interrupt();
    }
  }

  /**
   * Whether the calling thread is inside {@link #callWithPublicationsHeld}: a commit it makes there is refused before it takes any lock
   * ({@code TransactionContext.commit1stPhase}).
   */
  public boolean isHoldingPublications() {
    synchronized (publicationGate) {
      // A handful at most: the reads in their last attempt at this moment
      return publicationHolds > 0 && publicationHolders.contains(Thread.currentThread());
    }
  }

  /**
   * Runs {@code callable} at a moment no publication is open and holds the next one off until it returns, so that everything it
   * reads from the read cache is one committed state. Readers that validate a short read against the newest committed images use it
   * when the publication sequence moved under them: on a replica the replicated apply publishes its entries back to back without
   * the page-manager lock, so a validation that only checks the sequence can find it moved on every attempt (#11455). It waits up to
   * {@code maxWaitNanos} for the publications in flight to end; a publication that would start meanwhile defers to the waiting
   * callers for a bounded time ({@link #awaitPublicationHoldsReleased}). Holds are shared: callers can hold at the same time.
   * <p>
   * The callable must be short (it delays every commit and apply of the JVM while it runs), must not publish, and must not wait for
   * anything a publication holds: it can load pages, which takes neither the page-manager lock nor a publication.
   * <p>
   * The caller takes the database lock BEFORE it asks for the hold, never inside the callable: a commit holds the database read lock
   * while it waits for the holds to be released, so a callable that takes that lock (a record load by RID) waits for a lock the fair
   * lock refuses it once a schema change queued behind the commit, while the commit waits for this hold (#13112).
   * {@code ConsistentKeyLookup.readAgainstOneCommit} does it for the readers of records.
   *
   * @return what {@code callable} returned, or {@code null} without running it when the publications did not end within
   * {@code maxWaitNanos}, or when the waiting thread is interrupted (its interrupt is kept)
   */
  public <T> T callWithPublicationsHeld(final long maxWaitNanos, final Callable<T> callable) throws Exception {
    synchronized (publicationGate) {
      final long deadline = System.nanoTime() + maxWaitNanos;
      ++publicationHoldsWaiting;
      try {
        while (publicationsInFlight > 0 || publicationsOverdue > 0) {
          final long remaining = deadline - System.nanoTime();
          if (remaining <= 0)
            return null;
          try {
            publicationGate.wait(Math.max(1L, remaining / 1_000_000L));
          } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
          }
        }
        ++publicationHolds;
        publicationHolders.add(Thread.currentThread());
      } finally {
        if (--publicationHoldsWaiting == 0 && publicationsWaiting > 0)
          // a publication deferring to the waiting callers stops deferring once none is left
          publicationGate.notifyAll();
      }
    }
    try {
      return callable.call();
    } finally {
      synchronized (publicationGate) {
        publicationHolders.remove(Thread.currentThread());
        if (--publicationHolds == 0 && publicationsWaiting > 0)
          publicationGate.notifyAll();
      }
    }
  }

  /**
   * Closes a publication opened by {@link #beginPublication()}: the counter turns even again when the last one in flight ends.
   */
  void endPublication() {
    synchronized (publicationGate) {
      if (--publicationsInFlight == 0) {
        ++publicationSequence;
        if (publicationHoldsWaiting > 0)
          publicationGate.notifyAll();
      }
    }
  }

  /**
   * A counter that moves twice for every transaction published by {@link #publishPages} or applied from the log of a replica: it
   * is odd while the pages of one are being put in the read cache and even otherwise. A transaction's pages become visible one at a time, so a reader that
   * touches two of them - an index page and the record page it points to - can see them at different commits. Sampling this
   * before the first read and again after the last tells whether a commit overlapped: the two samples must be equal and even
   * for the reads to have seen one state (#9369). Reading it costs a volatile load and takes no lock. It does not cover
   * {@link #writePages}, which index compaction uses to rewrite pages with the same content and no record change, so it
   * cannot pair an index entry with a record of another state.
   */
  public long getPublicationSequence() {
    return publicationSequence;
  }

  /**
   * {@link #getPublicationSequence()} once no publication is open, waiting up to {@code maxWaitNanos} for an open one to end: a reader
   * that needs one committed state for a short read (Task 14 of #10662) waits out the publication instead of reading into it. Spins
   * briefly, then parks in short steps; takes no lock. An interrupted thread gives up after the spins and keeps its interrupt.
   *
   * @return the sequence, even unless the wait ran out first
   */
  public long awaitPublicationEnd(final long maxWaitNanos) {
    long sequence = publicationSequence;
    if ((sequence & 1) == 0)
      return sequence;
    final long deadline = System.nanoTime() + maxWaitNanos;
    for (int spins = 0; ; spins++) {
      if (spins < PUBLICATION_WAIT_SPINS)
        Thread.onSpinWait();
      else if (Thread.currentThread().isInterrupted())
        // parkNanos returns at once while interrupted: the odd sequence reads as moved, a retryable outcome, instead of a hot spin
        return publicationSequence;
      else
        LockSupport.parkNanos(PUBLICATION_WAIT_PARK_NANOS);
      sequence = publicationSequence;
      if ((sequence & 1) == 0 || System.nanoTime() - deadline >= 0)
        return sequence;
    }
  }

  public void writePages(final List<MutablePage> updatedPages, final boolean asyncFlush) throws IOException, InterruptedException {
    // Entry point of the asynchronous writers that do NOT go through publishPages (LSM index compaction): they hold
    // no page-manager lock, so the deferred-backlog cap of #4728 (issue #6200) and the flush-queue admission control
    // (issue #6259) are both served right here, in the same order and for the same reasons as in publishPages.
    boolean flushSlotReserved = false;
    if (asyncFlush) {
      awaitDeferredBacklogUnderCap(updatedPages);
      flushSlotReserved = reserveFlushQueueSlot(updatedPages);
    }
    writePagesNoBackpressure(updatedPages, asyncFlush, flushSlotReserved, null);
  }

  /**
   * {@link #writePages} without the two waits that must be served before the page-manager lock, for the caller that
   * has already served them: {@link #publishPages} (issues #6200 and #6259).
   *
   * @param flushSlotReserved a flush-pipeline slot taken by the caller, on the pages' own database's budget, before it
   *                          took the lock. This method owns it from here on - handing it to the enqueue, or giving it
   *                          back on any path that does not reach one - so the caller must not release it again.
   */
  private void writePagesNoBackpressure(final List<MutablePage> updatedPages, final boolean asyncFlush,
      final boolean flushSlotReserved, final Runnable midway) throws IOException, InterruptedException {
    boolean handedOver = false;
    // the page after which midway runs: the first half of the pages is in the read cache then, the second half is not
    final int half = midway == null ? -1 : (updatedPages.size() + 1) / 2 - 1;
    // the publications an asynchronous publication started, closed in the finally once every page is in the flush pipeline: until the
    // enqueue, a page the cache evicts is in neither the cache, the queue nor the file
    final int[] stripes = asyncFlush ? new int[updatedPages.size()] : null;
    int started = 0;
    try {
      if (asyncFlush) {
        int i = 0;
        for (final MutablePage page : updatedPages) {
          page.clearWrittenSynchronously();
          stripes[i] = beginVersionPublication(page.getPageId());
          started = i + 1;
          putPageInReadCache(new CachedPage(page, true));
          if (i++ == half)
            midway.run();
        }
        handedOver = true;
        // Read once, without a null check: the caller writes pages of an OPEN database, whose lifecycle reference
        // keeps the flush thread alive for the whole call (#9927 - only a dereference AFTER that reference can be
        // released, as in suspendFlushAndExecute, needs the instance captured up front).
        flushThread.scheduleFlushOfPages(updatedPages,
            flushSlotReserved ? updatedPages.getFirst().getPageId().getDatabase() : null);
      } else {
        // SYNCHRONOUS FLUSH
        final PageManagerFlushThread thread = flushThread;
        // A pending batch keeps the very ArrayList its caller passed (PagesToFlush), and the detach below removes pages
        // from pending batches: a caller that queued a list asynchronously and passes the same instance here would
        // see it change under this loop. Any other list type was copied by the batch, so it cannot be shared.
        final List<MutablePage> pages = updatedPages instanceof ArrayList ? new ArrayList<>(updatedPages) : updatedPages;
        int i = 0;
        for (final MutablePage page : pages) {
          // a synchronous page is published once it is in the file and the cache: its own bracket ends there, so a reader of its
          // stripe does not wait for the I/O of the rest of the commit
          final int stripe = beginVersionPublication(page.getPageId());
          try {
            publishSynchronously(page, thread);
          } finally {
            endVersionPublication(stripe);
          }
          if (i++ == half)
            midway.run();
        }
      }
    } finally {
      for (int k = 0; k < started; k++)
        endVersionPublication(stripes[k]);
      if (flushSlotReserved && !handedOver)
        // The read-cache loop above threw, or anything a later refactor puts before the hand-off does: the enqueue
        // was never reached, so the slot goes back rather than being held by a publication that is not going to
        // happen. Unlike its twin in publishPages this one IS reachable today - putPageInReadCache does I/O.
        releaseFlushQueueSlot(updatedPages);
    }
  }

  /** One page of a synchronous publication: written to its file, then put in the read cache. */
  private void publishSynchronously(final MutablePage page, final PageManagerFlushThread thread) throws IOException {
    // An older copy of this page can still be in the asynchronous pipeline: committed before the database
    // switched to synchronous flush, or by a commit that asked for async flush. Written after this page it would
    // revert it on disk (issue #13441). The write is therefore recorded under the page's I/O lock, which makes the
    // flush thread skip any older copy from then on, and the copies leave the pipeline only once this image is on
    // disk and in the read cache: a write that fails leaves the pipeline exactly as it was, and no read can fall
    // back to the file's older image in between.
    final boolean pending = thread != null && thread.hasPendingCopy(page.pageId);
    page.clearWrittenSynchronously();
    final boolean written = flushPage(page, pending ? thread : null);
    // ADD THE PAGE IN TO READ CACHE. FROM THIS POINT THE PAGE IS NEVER MODIFIED, SO IT CAN BE CACHED
    putPageInReadCache(new CachedPage(page, false));
    // Only a write that reached the file supersedes the copies: one skipped for a fenced or closed database leaves
    // them where they are, a copy with no WAL behind it included
    if (pending && written) {
      releaseWALOfSupersededCopies(thread.detachCopiesSupersededBy(page));
      // Again, after the copies left the index: a read that missed the cache in between can have filled it with
      // the older pending image, and the version-monotonic put replaces it
      putPageInReadCache(new CachedPage(page, false));
    }
  }

  /**
   * Releases the WAL acks of the pending copies a synchronous write superseded, once that write is on disk (issue
   * #13441): they will never be written, and the pending count they hold would otherwise keep their WAL files alive
   * forever (the close-time ack gate, #4928). takeWALFile makes the release exactly-once against the flush thread,
   * which may have skipped one of them already.
   */
  private static void releaseWALOfSupersededCopies(final List<MutablePage> superseded) {
    for (int i = 0; i < superseded.size(); i++) {
      final WALFile walFile = superseded.get(i).takeWALFile();
      if (walFile != null)
        walFile.notifyPageFlushed();
    }
  }

  /**
   * Reserves the flush-queue slot the enqueue inside the page-manager lock will need, waiting HERE - outside that
   * lock - for as long as the queue is full (issue #6259). See
   * {@link PageManagerFlushThread#reserveQueueSlot(com.arcadedb.database.BasicDatabase)} for why the wait cannot live
   * where the enqueue does, and why the budget it draws on is the batch's own database's (issue #6281).
   *
   * @return {@code false} when there is nothing to enqueue, or when the flush thread is shutting down: either way no
   *     reservation is held and none has to be released.
   */
  private boolean reserveFlushQueueSlot(final List<MutablePage> pages) throws InterruptedException {
    final PageManagerFlushThread thread = flushThread;
    if (thread == null || pages == null || pages.isEmpty())
      return false;
    return thread.reserveQueueSlot(pages.getFirst().getPageId().getDatabase());
  }

  /**
   * Gives back a reservation that never reached an enqueue. Re-reads the field rather than capturing the thread that
   * granted it: the only way to observe a different one here is a full page-manager shutdown and restart in the
   * window, which needs every database in the JVM to have been closed mid-publication - and would have thrown at the
   * enqueue long before reaching this.
   */
  private void releaseFlushQueueSlot(final List<MutablePage> pages) {
    final PageManagerFlushThread thread = flushThread;
    if (thread != null && pages != null && !pages.isEmpty())
      thread.releaseQueueReservation(pages.getFirst().getPageId().getDatabase());
  }

  /**
   * Whether the recovery of a fenced database can bring the page back, so that the flush can drop it: a WAL record of its own
   * transaction describes it, already in a WAL file (which is attached to the page) or still queued by the group commit. That does
   * not hold for the page of a transaction with no WAL (txWAL=false, a bulk load), including the one whose failed publication
   * fenced the database (#10768): nothing can replay it, so dropping it lost a record the caller was told it holds, or the work of
   * transactions that had committed, depending on whether this thread reached the page before the fence or after it.
   * <p>
   * The WAL sync ticket does not answer this (issue #16328): a page with no WAL record carries the ticket of whatever group commit
   * was pending when it was published. It is written once that WAL is durable, as on a database that is not fenced.
   */
  private static boolean isReplayedByRecovery(final MutablePage page) {
    return page.isDescribedByWAL() || page.getWALFile() != null;
  }

  /**
   * @return {@code true} when the page reached its file, {@code false} when there was nothing to write it to (a closed,
   * fenced or dropped database or file) and it was released instead.
   */
  protected boolean flushPage(final MutablePage page) throws IOException {
    return flushPage(page, null);
  }

  /**
   * @param recordSyncWriteIn not null for a synchronous write that found the page pending: the write is recorded there
   *                          under the page's I/O lock, so that no pending copy lands after it (issue #13441)
   */
  private boolean flushPage(final MutablePage page, final PageManagerFlushThread recordSyncWriteIn) throws IOException {
    final DatabaseInternal database = (DatabaseInternal) page.getPageId().getDatabase();

    final boolean open = database.isOpen();
    if (!open || (database.isFencedForRecovery() && isReplayedByRecovery(page))) {
      // A fenced database (#5053) is a "close and reopen to run recovery" state: isOpen() is still true, but
      // every page still queued here that a WAL record describes will be replayed from the WAL on the mandatory
      // reopen anyway, so writing it now through this async pipeline is moot - handled exactly like the
      // closed/dropped case below. A page NO record describes is written instead (see isReplayedByRecovery).
      LogManager.instance()
          .log(this, Level.SEVERE,
              "Cannot flush page %s because the database is %s (described by the WAL=%s, WAL file=%s, WAL sync ticket=%d)", null, page,
              open ? "fenced for recovery" : "closed", page.isDescribedByWAL(), page.getWALFile(), page.getWALSyncTicket());
      // The page will never be flushed and its content is irrelevant (the database is closed, being dropped,
      // or fenced): release its WAL ack so the close-time ack gate (#4928) is not tripped by a pending count
      // that can never be satisfied - flushPage() is never called again for this page once the database is
      // closed, so without this the page's WALFile.pagesToFlush counter is stranded above zero forever and
      // TransactionManager.close()'s retry loop burns its whole budget waiting on it (issue #6440). Mirrors
      // the "file dropped" branch a few lines below and PageManagerFlushThread.removePagesOfFileFromBatch.
      // takeWALFile makes the release exactly-once against a racing caller of the same page.
      final WALFile walFile = page.takeWALFile();
      if (walFile != null)
        walFile.notifyPageFlushed();
      return false;
    }

    final Consumer<PageId> stateCheckedHook = flushStateCheckedHookForTesting;
    if (stateCheckedHook != null)
      stateCheckedHook.accept(page.pageId);

    // The state of the database was decided on above, once. getFileManager() would ask again and refuse a database fenced in the
    // meantime: the page was then left to a recovery that cannot replay it when no WAL record describes it (issue #16328). A page
    // the WAL describes is written too, as if the fence had landed a moment later. A concurrent close is handled below, by file
    final FileManager fileManager = database.getEmbedded() instanceof LocalDatabase localDatabase ?
        localDatabase.getFileManagerWhileFenced() :
        database.getFileManager();
    final int fileId = page.pageId.getFileId();

    // ONE lookup, not an existsFile() followed by a get: they hit the same map, and the second answering null is
    // the same "the file is gone" the first one used to report - now handled here rather than twice.
    final PaginatedComponentFile file = (PaginatedComponentFile) fileManager.getFileIfExists(fileId);
    if (file != null) {
      if (file.isDropped() || !file.isOpen()) {
        // ONE decision point for both facts, and isDropped() is what it turns on. Asking them separately - "is it
        // dropped?" then, a few lines later, "is it closed?" - leaves a window in which a drop landing between the
        // two reports a superseded page as a live file's failed write, which is the WARNI half of issue #7363.
        // There is no such window here: drop() raises `dropped` BEFORE close() clears `open`, and both are
        // volatile, so whichever of the two this thread observes first it sees a consistent pair.
        if (file.isDropped()) {
          discardPageOfDroppedFile(page, file, null);
          return false;
        }
        throw new DatabaseMetadataException("Cannot flush pages on disk because file '" + file.getFileName() + "' is closed");
      }

      if (LogManager.instance().isLoggable(this, Level.FINE))
        LogManager.instance()
            .log(this, Level.FINE, "Flushing page %s to disk (threadId=%d)...", null, page, Thread.currentThread().threadId());

      // The WAL rule under group commit (arcadedb.txWalGroupCommit): the commit published this page before flushing the WAL
      // that describes it, so the page waits for that flush - or runs it - before it reaches the data file. A page on disk
      // with no durable WAL behind it would be a partial transaction after a power loss, with nothing for recovery to replay
      if (page.isSupersededOnDisk())
        // Taken out by a synchronous commit (issue #13441): nothing to wait for, nothing to write
        return false;

      final long walSyncTicket = page.getWALSyncTicket();
      if (walSyncTicket > 0)
        try {
          database.getTransactionManager().awaitWALDurableForPageWrite(walSyncTicket);
        } catch (final IOException e) {
          // the same verdict as a committer whose wait fails: published pages whose WAL may not be durable
          if (database.getEmbedded() instanceof LocalDatabase localDatabase)
            localDatabase.fenceForRecovery("the WAL flush a page flush waited for failed", e);
          throw e;
        }

      final PageWriteFaultInjector faultInjector = pageWriteFaultInjector;
      if (faultInjector != null)
        faultInjector.onPageWrite(page.pageId);

      try {
        // ACQUIRE A LOCK ON THE I/O OPERATION TO AVOID PARTIAL READS/WRITES
        concurrentPageAccess(page.pageId, true, () -> {
          // Read under the lock the synchronous write takes too (issue #13441): either this copy lands before the
          // newer image, or it is marked by now and never lands
          if (page.isSupersededOnDisk())
            return;
          if (recordSyncWriteIn == null) {
            if (page.isWrittenSynchronously())
              // This very image is in the file already, and its writer may have forced the file since (issue #16081)
              return;
            // A synchronous write already put a newer image there (issue #13441): a copy the flush thread held between
            // poll and publication, out of reach of the detach. Skipped like a detached one, and released here, since
            // no writer has it in its list: the newer image is already on disk
            final PageManagerFlushThread thread = flushThread;
            if (thread != null && thread.isOlderThanASyncWrite(page)) {
              page.markSupersededOnDisk();
              final WALFile walFile = page.takeWALFile();
              if (walFile != null)
                walFile.notifyPageFlushed();
              return;
            }
          }
          final int written = file.write(page);
          totalPagesWrittenSize.addAndGet(written);
          if (recordSyncWriteIn != null) {
            recordSyncWriteIn.recordSyncWrite(page);
            page.markWrittenSynchronously();
          }
        });
      } catch (final IllegalArgumentException | FileNotFoundException e) {
        // The two - and only two - ways PaginatedComponentFile.write() reports "the file went away under me",
        // caught by type rather than by catching everything and letting isDropped() decide: a coincidentally
        // dropped file must not turn some unrelated failure into a FINE line and a released WAL ack.
        //   IllegalArgumentException: an index compaction drops the sub-index file it replaced while this thread
        // is between the isOpen() check above and the write, so close() has nulled the channel under its own
        // write lock. Unchecked, so it used to escape every catch in PageManagerFlushThread and land on its
        // top-level handler as "Error on processing page flush requests" at SEVERE (issue #7363).
        //   FileNotFoundException: the same event a moment later. A write already inside the channel gets
        // ClosedChannelException, and the reopen that correctly handles an ACCIDENTAL close refuses to re-create
        // a file that was closed on purpose or already deleted, reporting it as this.
        // Loud either way, and about a page that is superseded by construction - the file it belongs to has been
        // deleted, so there is nowhere for it to go and nothing to lose. Re-checking isDropped() - raised BEFORE
        // the close, see ComponentFile - is what separates that from a live file whose write genuinely failed,
        // which still propagates with its own reporting intact.
        // getPageNumber() >= 0 as well as isDropped(): write() raises IllegalArgumentException for an invalid
        // page number too, which says nothing about the file and must not be absorbed just because the file
        // happens to have been dropped at that instant.
        if (!file.isDropped() || page.pageId.getPageNumber() < 0)
          throw e;
        discardPageOfDroppedFile(page, file, e);
        return false;
      }

      if (page.isSupersededOnDisk())
        // A synchronous commit took this copy out of the pipeline (issue #13441), whether or not it was written above:
        // the newer image is on disk or about to be, and its writer releases this copy's WAL ack once it is
        return false;

      if (recordSyncWriteIn == null && page.isWrittenSynchronously())
        // On disk through the synchronous write (issue #16081), which updates the page count and releases the WAL ack itself
        return true;

      try {
        final PaginatedComponent component = (PaginatedComponent) database.getSchema().getFileByIdIfExists(fileId);
        if (component != null)
          component.updatePageCount(page.pageId.getPageNumber() + 1);

        totalPagesWritten.incrementAndGet();

        database.getTransactionManager().notifyPageFlushed(page);
      } catch (final DatabaseIsClosedException e) {
        // The database was closed concurrently after the isOpen() check above.
        // The page data has already been written to disk, so we can safely skip
        // the metadata updates - but the WAL ack must still happen (issue #6440): the write above already
        // succeeded, so skipping just this call (as opposed to the metadata update) would strand the page's
        // WALFile.pagesToFlush counter above zero forever even though its content is safely on disk.
        final WALFile walFile = page.takeWALFile();
        if (walFile != null)
          walFile.notifyPageFlushed();
      } catch (final DatabaseOperationException e) {
        // The database was fenced for recovery (#5053) concurrently after the isOpen()/isFencedForRecovery()
        // check above - the same race the DatabaseIsClosedException catch above handles for a close. Only
        // swallow it for that reason: getSchema() throws this broad exception type for several unrelated
        // conditions too, and a genuine one must still propagate to the caller.
        if (!database.isFencedForRecovery())
          throw e;
        // The page data has already been written to disk; recovery on the next open replays it from the WAL
        // regardless, so the metadata update is skippable exactly like the closed-database case above.
        final WALFile walFile = page.takeWALFile();
        if (walFile != null)
          walFile.notifyPageFlushed();
      }

      return true;
    }

    discardPageOfDroppedFile(page, null, null);
    return false;
  }

  /**
   * Quietly retires a page queued against a file that has been dropped - an index compaction replacing a
   * sub-index, a bucket or index drop. The page will never be flushed and its content is irrelevant (the file is
   * gone), so this is FINE and not a failure: the alternative, logging at SEVERE/WARNI on a path an operator
   * watches for real corruption, is exactly what issue #7363 is about.
   * <p>
   * Its WAL ack is still released, or the stale pending count would make every later clean close preserve the WAL
   * for nothing (the close-time ack gate, #4928). {@code takeWALFile} makes the release exactly-once against the
   * racing dropped-file batch purge.
   *
   * @param file  the file the page was addressed to, or {@code null} when it has already left the file manager
   * @param cause  what the write failed with, when the drop was observed by a failed write rather than up front;
   *               reported so the FINE line still names it and this can never hide an unexpected failure silently
   */
  private void discardPageOfDroppedFile(final MutablePage page, final PaginatedComponentFile file,
      final Exception cause) {
    if (LogManager.instance().isLoggable(this, Level.FINE))
      LogManager.instance()
          .log(this, Level.FINE, "Cannot flush page %s because the file %shas been dropped (threadId=%d)%s", null, page,
              file != null ? "'" + file.getFileName() + "' " : "", Thread.currentThread().threadId(),
              cause != null ? ": " + cause.getClass().getSimpleName() + " - " + cause.getMessage() : "...");

    final WALFile walFile = page.takeWALFile();
    if (walFile != null)
      walFile.notifyPageFlushed();
  }

  private CachedPage loadPage(final PageId pageId, final int size, final boolean createIfNotExists, final boolean cache)
      throws IOException {
    if (!cache)
      return readPageImage(pageId, size, createIfNotExists, false, null);

    // An image that came from the queue or the file is offered to the read cache only if no publication of a version of this
    // page's stripe started after the first look (see publicationsStarted). Otherwise the image may already be superseded by a
    // version that was committed, evicted again and not yet (or no longer) visible to the look, and it is read again
    final int stripe = publicationStripe(pageId);
    for (int attempt = 1; ; attempt++) {
      final int finishedBefore = publicationsFinished.get(stripe);
      final boolean quiet = publicationsStarted.get(stripe) == finishedBefore;

      final CachedPage page = readPageImage(pageId, size, createIfNotExists, true, null);

      final Consumer<PageId> hook = TEST_LOADED_IMAGE_HOOK;
      if (hook != null)
        hook.accept(pageId);

      if (page == null) {
        // "no such page" is validated like an image: the first committed version of a new page can be in none of the cache, the
        // queue and the file while it is published (evicted before its enqueue, or detached by a replay before its write)
        if (quiet && publicationsStarted.get(stripe) == finishedBefore)
          return null;
      } else if (quiet && putLoadedPageInReadCache(page, stripe, finishedBefore))
        return page;

      if (attempt >= LOAD_ATTEMPTS)
        // The image is not served as it is, even when the look before it was quiet: a refused offer means a publication of the stripe
        // started after the look, so the image may be the file copy a commit of this page had already superseded (a version put in
        // the cache and evicted before its flush enqueue), and getMostRecentVersionOfPage answers the version check of a commit with it
        return loadAfterQuietLook(pageId, size, createIfNotExists, stripe);
      Thread.yield();
    }
  }

  /**
   * The last resort of {@link #loadPage}: waits for a look at the stripe with no publication in flight, then reads the image, and serves it
   * (cached) only if the stripe stayed quiet until the put; otherwise it looks again. The image is then the newest committed one.
   * <p>
   * The wait cannot deadlock: every publication is closed in a finally, and none loads a page or takes, inside its bracket, a lock a
   * loading thread may hold. A commit publishes under the page-manager lock, which a commit's own version probe holds too, but takes it
   * before its bracket opens. The cache puts inside a bracket may run an eviction pass, which takes only this object's monitor and loads
   * nothing. The replay's materialize waits inside its bracket for the flush thread, which takes neither. A bracket is short: the cache
   * puts and the enqueue of an asynchronous commit, one page's write and cache put for a synchronous commit or a replay, the in-flight
   * batch and one page write for a materialize. A wait past QUIET_STRIPE_WARN_NANOS is logged; past QUIET_STRIPE_GIVE_UP_NANOS, or on an
   * interrupt, the read fails with a retryable {@link ConcurrentModificationException}, never with an image that may be superseded.
   */
  private CachedPage loadAfterQuietLook(final PageId pageId, final int size, final boolean createIfNotExists, final int stripe)
      throws IOException {
    final long start = System.nanoTime();
    final long warnAt = start + QUIET_STRIPE_WARN_NANOS;
    final long giveUpAt = start + QUIET_STRIPE_GIVE_UP_NANOS;
    boolean warned = false;
    for (int spins = 0; ; spins++) {
      final int finishedBefore = publicationsFinished.get(stripe);
      if (publicationsStarted.get(stripe) == finishedBefore) {
        final CachedPage page = readPageImage(pageId, size, createIfNotExists, true, null);
        // served only if no publication started during the read either: one that did (a replay detaching the newer queued copy
        // before the read looked at the queue) can have left the read nothing but the superseded file image, so look again
        if (page == null) {
          if (publicationsStarted.get(stripe) == finishedBefore)
            return null;
        } else if (putLoadedPageInReadCache(page, stripe, finishedBefore))
          return page;
      }
      final long now = System.nanoTime();
      if (now - giveUpAt > 0 || Thread.currentThread().isInterrupted())
        // The image read meanwhile is not served: it may be the superseded one, and the version check of a commit would pass on it.
        // The read fails as a retryable conflict instead, the interrupt flag kept
        throw new ConcurrentModificationException(
            "Page " + pageId + " could not be read at a moment with no publication in flight on it" + (Thread.currentThread().isInterrupted() ?
                " (interrupted)" :
                " within " + QUIET_STRIPE_GIVE_UP_NANOS / 1_000_000 + "ms") + ", retry");
      if (!warned && now - warnAt > 0) {
        warned = true;
        LogManager.instance().log(this, Level.WARNING,
            "Load of page %s waited more than %dms for the publications in flight on its stripe to end (threadId=%d)", null, pageId,
            QUIET_STRIPE_WARN_NANOS / 1_000_000, Thread.currentThread().threadId());
      }
      // a few yields cover the common publication (a cache put and an enqueue), then back off so a stripe kept busy by a hot writer
      // does not burn a core per waiting reader
      if (spins < QUIET_STRIPE_SPINS)
        Thread.yield();
      else
        LockSupport.parkNanos(QUIET_STRIPE_PARK_NANOS);
    }
  }

  /**
   * Reads the page for the scan running on this thread, without offering it to the read cache, which is full (issue #16310). The image is
   * served under the rule of {@link #loadPage}: only if no publication of the page's stripe was open, nor started, since the look at the
   * flush queue and the file. That count is kept with the page, so the ring answers with it for as long as it holds.
   *
   * @return null when the page does not exist, or when no quiet look came in a few attempts: the ordinary load then decides
   */
  private ScanBuffers.ScanPage loadPageForScan(final PageId pageId, final int size, final boolean createIfNotExists,
      final ScanBuffers scan) throws IOException {
    final int stripe = publicationStripe(pageId);
    for (int attempt = 1; attempt <= LOAD_ATTEMPTS; attempt++) {
      final int finishedBefore = publicationsFinished.get(stripe);
      if (publicationsStarted.get(stripe) == finishedBefore) {
        final byte[] buffer = scan.takePageBuffer(size);
        final CachedPage page = readPageImage(pageId, size, createIfNotExists, false, buffer);

        final Consumer<PageId> hook = TEST_LOADED_IMAGE_HOOK;
        if (hook != null)
          hook.accept(pageId);

        final boolean inBuffer = page != null && page.getByteBuffer().array() == buffer;
        final boolean quiet = publicationsStarted.get(stripe) == finishedBefore;
        if (!inBuffer || !quiet)
          scan.returnPageBuffer(buffer);
        if (page == null)
          return null;
        if (quiet)
          return scan.put(page, finishedBefore, inBuffer);
      }
      Thread.yield();
    }
    return null;
  }

  /**
   * The newest image of the page the flush queue or the file holds. Nothing is cached here.
   *
   * @param buffer where to read the page of the file, or null for a new array. A page of the queue, or a new one, is not in it
   */
  private CachedPage readPageImage(final PageId pageId, final int size, final boolean createIfNotExists, final boolean cache,
      final byte[] buffer) throws IOException {
    final DatabaseInternal database = (DatabaseInternal) pageId.getDatabase();

    // ASSURE THE PAGE IS NOT IN THE FLUSHING QUEUE. A single read with no null check: the page belongs to an OPEN
    // database, whose lifecycle reference keeps the flush thread alive for the whole call (#9927).
    CachedPage page = flushThread.getCachedPageFromMutablePageInQueue(pageId);
    if (page == null) {
      final PaginatedComponentFile file = (PaginatedComponentFile) database.getFileManager().getFile(pageId.getFileId());

      final boolean isNewPage = pageId.getPageNumber() >= file.getTotalPages();
      if (!createIfNotExists && isNewPage) {
        // AVOID CREATING AN EMPTY PAGE JUST TO CHECK THE VERSION
        if (file.isRetired())
          throw fileRemoved(pageId, null);
        return null;
      }

      checkForPageDisposal();

      page = buffer != null && !isNewPage ? new CachedPage(pageId, buffer) : new CachedPage(this, pageId, size);

      if (!isNewPage) {
        // ACQUIRE A LOCK ON THE I/O OPERATION TO AVOID PARTIAL READS/WRITES
        final CachedPage finalPage = page;
        try {
          concurrentPageAccess(pageId, false, () -> file.read(finalPage));
        } catch (final IllegalArgumentException | FileNotFoundException e) {
          // Issue #12139: the two ways PaginatedComponentFile.read() reports "the file went away under me", the same pair the
          // flush path absorbs. A DROP INDEX, a bucket drop or an index compaction - local, or applied from the leader - closes
          // the file after this thread resolved it above and before it read the page: IllegalArgumentException when the
          // channel is already null, FileNotFoundException when the close lands inside the read and the reopen refuses to
          // re-create a file closed on purpose. Either reached the client as a non-database error although a retry succeeds.
          // It is the race the commit's file lock check reports as "has been removed", and answers the same retryable way.
          // isDropped() - raised BEFORE the close - keeps any other closed file (the database closing under the read) and an
          // invalid page number on their own errors.
          if (!file.isDropped() || pageId.getPageNumber() < 0)
            throw e;
          throw fileRemoved(pageId, e);
        }
        // A page read for a bulk scan is its until another reader wants it (issue #11011)
        if (cache)
          page.setLoadedByBulkScan(BULK_SCAN.get());
      }

      // Issue #15839: the drop purged the pages of the file not flushed yet (see deleteFile), so a page past its end is not a new, blank
      // one, and a page in it can be an older version. Checked after the look at the queue and the file, not before
      if (file.isRetired())
        throw fileRemoved(pageId, null);

      page.loadMetadata();

      if (LogManager.instance().isLoggable(this, Level.FINE))
        LogManager.instance().log(this, Level.FINE, "Loaded page %s (threadId=%d)", null, page, Thread.currentThread().threadId());
    }

    totalPagesRead.incrementAndGet();
    totalPagesReadSize.addAndGet(page.getPhysicalSize());

    return page;
  }

  private static ConcurrentModificationException fileRemoved(final PageId pageId, final Exception cause) {
    return new ConcurrentModificationException("File with id '" + pageId.getFileId() + "' has been removed", cause);
  }

  /**
   * The single funnel every physical page read and write goes through, and therefore the natural home of the
   * copy-on-write hook of issue #6075: putting it in the write branch here covers {@link #flushPage} (the normal
   * sync/async flush path) and {@link #writePageWithLock} (Raft and recovery replay) BY CONSTRUCTION - they are the
   * only two physical page-write call sites in the engine - with no new lock and no new lock-ordering risk, and the
   * pre-image capture is serialized against concurrent readers of the same page for free.
   * <p>
   * <b>Nothing runs before the {@code null} check</b>: no {@code PageId} allocation, no map lookup, no extra lock.
   * With no window open the whole hook is one volatile read and a perfectly predicted branch.
   */
  private void concurrentPageAccess(final PageId pageId, final boolean writeAccess, final ConcurrentPageAccessCallback callback)
      throws IOException {
    // ACQUIRE A LOCK ON THE I/O OPERATION TO AVOID PARTIAL READS/WRITES
    while (true) {
      // Fail loud on interrupt instead of silently skipping the I/O (#4924). The interrupt is only checked
      // BEFORE acquiring the per-page slot, so an in-flight read/write is never torn. Returning here without
      // running the callback would let a caller cache a zero-filled page (loadPage) or ack a flush that never
      // reached disk via notifyPageFlushed (flushPage) - both silently lose committed data. The interrupt flag
      // is left set so upper layers still observe the cancellation.
      if (Thread.currentThread().isInterrupted())
        throw new InterruptedIOException("Interrupted while acquiring I/O lock for page " + pageId);

      if (pendingFlushPages.putIfAbsent(pageId, writeAccess) == null)
        try {
          if (writeAccess) {
            final PageSnapshot[] snapshots = activeSnapshots;
            if (snapshots != null)
              capturePreImages(snapshots, pageId);
          }
          callback.access();
          return;
        } finally {
          pendingFlushPages.remove(pageId);
        }

      // WAIT AND RETRY
      Thread.yield();
    }
  }

  private void checkForPageDisposal() {
    // Runs on every page access, so no clock is read below the cap (#12971). Above it the coarse clock is enough for the 100 ms window
    final long totalRAM = totalReadCacheRAM.get();
    final long cap = readCacheCap();
    if (totalRAM < cap || !isEvictionDue(totalRAM, cap))
      return;

    // #16310: a scan of a large bucket finds the cache full all the time, because it fills it and then reads past it. It needs no room
    if (!isOverHardCap(totalRAM, cap) && isScanningPastTheCache())
      return;

    evictIfStillDue();
  }

  private static boolean isScanningPastTheCache() {
    final ScanBuffers scan = SCAN_BUFFERS.get();
    return scan != null && scan.isBypassingCache();
  }

  private static boolean isOverHardCap(final long totalRAM, final long cap) {
    return totalRAM > cap + cap / EVICTION_OVERSHOOT_DIVISOR;
  }

  private boolean isEvictionDue(final long totalRAM, final long cap) {
    return isOverHardCap(totalRAM, cap) || CoarseClock.currentTimeMillis() - lastCheckForRAM >= EVICTION_THROTTLE_MS;
  }

  /**
   * Runs the throttled eviction pass, unless one that ran while this thread waited for the monitor already did the job. Every
   * thread that passes the throttle while a pass is running queues here, and the pass re-arms the throttle only when it ends:
   * without this second look each of them ran a full sort of the cache of its own right after, one per thread and per window,
   * freeing that many times what a window is meant to (measured with 8 reader threads over a 16 MB cap: 36-48 passes in the 5
   * windows of the run).
   */
  private synchronized void evictIfStillDue() {
    final long totalRAM = totalReadCacheRAM.get();
    final long cap = readCacheCap();
    if (totalRAM < cap || !isEvictionDue(totalRAM, cap))
      return;

    // NEVER LESS THAN WHAT IS OVER THE CAP (#16310)
    evictOldestPages(Math.max(totalRAM * freePageRAM / 100, totalRAM - cap), totalRAM);
  }

  /** A cached page with the eviction keys it had when an eviction run read them. */
  private record EvictionCandidate(CachedPage page, boolean bulkScan, long lastAccessed, long size) {
  }

  private static final Comparator<EvictionCandidate> EVICTION_ORDER = (o1, o2) -> {
    // PAGES ONLY A BULK SCAN READ GO FIRST (ISSUE #11011)
    final int bulkScan = Boolean.compare(o2.bulkScan(), o1.bulkScan());
    if (bulkScan != 0)
      return bulkScan;

    final int lastAccessed = Long.compare(o1.lastAccessed(), o2.lastAccessed());
    if (lastAccessed != 0)
      return lastAccessed;

    // SAME TIMESTAMP, CHECK THE PAGE SIZE: LARGER PAGE SHOULD BE REMOVED FIRST THAN OTHERS
    final int pageSize = -Long.compare(o1.size(), o2.size());
    if (pageSize != 0)
      return pageSize;

    return o1.page().getPageId().compareTo(o2.page().getPageId());
  };

  private synchronized void evictOldestPages(final long ramToFree, final long totalRAM) {
    evictionRuns.incrementAndGet();

    if (LogManager.instance().isLoggable(this, Level.FINE))
      LogManager.instance()
          .log(this, Level.FINE, "Reached max RAM for page cache. Freeing pages from cache (target=%d current=%d max=%d threadId=%d)",
              null, ramToFree, totalRAM, maxRAM, Thread.currentThread().threadId());

    // GET THE <DISPOSE_PAGES_PER_CYCLE> OLDEST PAGES
    // ORDER PAGES BY BULK SCAN FIRST (ISSUE #11011: NO OTHER READER WANTED THEM), THEN LAST ACCESS + SIZE. THE KEYS ARE READ ONCE
    // PER PAGE BEFORE THE SORT: READERS MOVE THEM CONCURRENTLY, AND A KEY THAT CHANGES WHILE THE SORT COMPARES IT WOULD BREAK THE
    // ORDER'S CONTRACT
    final List<EvictionCandidate> candidates = new ArrayList<>(readCache.size());
    for (final CachedPage page : readCache.values())
      candidates.add(new EvictionCandidate(page, page.getLoadedByBulkScan() != null, page.getLastAccessed(), page.getPhysicalSize()));
    candidates.sort(EVICTION_ORDER);

    // REMOVE OLDEST PAGES FROM RAM
    long freedRAM = 0;
    for (final EvictionCandidate candidate : candidates) {
      final CachedPage page = candidate.page();
      final CachedPage removedPage = readCache.remove(page.getPageId());
      if (removedPage != null) {
        // Account the entry ACTUALLY removed, not the TreeSet snapshot: the version-monotonic put can swap
        // a same-PageId entry for a different instance between the snapshot and this remove (#4925/#4933).
        freedRAM += removedPage.getPhysicalSize();
        totalReadCacheRAM.addAndGet(-1L * removedPage.getPhysicalSize());
        pagesEvicted.incrementAndGet();

        if (freedRAM > ramToFree)
          break;
      }
    }

    final long newTotalRAM = totalReadCacheRAM.get();

    if (LogManager.instance().isLoggable(this, Level.FINE))
      LogManager.instance()
          .log(this, Level.FINE, "Freed %s RAM (current=%s max=%s threadId=%d)", null, FileUtils.getSizeAsString(freedRAM),
              FileUtils.getSizeAsString(newTotalRAM), FileUtils.getSizeAsString(maxRAM), Thread.currentThread().threadId());

    if (newTotalRAM > maxRAM)
      LogManager.instance().log(this, Level.WARNING, "Cannot free pages in RAM (current=%s > max=%s threadId=%d)", null,
          FileUtils.getSizeAsString(newTotalRAM), FileUtils.getSizeAsString(maxRAM), Thread.currentThread().threadId());

    lastCheckForRAM = CoarseClock.currentTimeMillis();
  }

  private static int publicationStripe(final PageId pageId) {
    // the PageId's own hash, cached and consistent with its equality: the database takes part, so the same page address in two
    // databases does not always share a stripe, and two equal PageIds (the publisher's and the reader's) always do
    final int h = pageId.hashCode();
    return (h ^ (h >>> 16)) & (PUBLICATION_STRIPES - 1);
  }

  /** Marks a publication of a new version of {@code pageId} as started. Pair with {@link #endVersionPublication} in a finally. */
  int beginVersionPublication(final PageId pageId) {
    final int stripe = publicationStripe(pageId);
    publicationsStarted.incrementAndGet(stripe);
    return stripe;
  }

  void endVersionPublication(final int stripe) {
    publicationsFinished.incrementAndGet(stripe);
  }

  // Reused per-thread slot for the RAM delta decided inside VERSION_MONOTONIC_MERGE: keeps the put hot
  // path allocation-free (a capturing lambda + holder array per call would rely on escape analysis that is
  // not guaranteed under a megamorphic merge call site).
  private static final ThreadLocal<long[]> PUT_RAM_DELTA = ThreadLocal.withInitial(() -> new long[1]);

  // #4925: version-monotonic merge. Keeps whichever version is newer; an EQUAL version replaces on purpose
  // (identical content, freshest instance, zero RAM delta). Static and non-capturing: merge() hands the new
  // page in as the second argument, so this function allocates nothing per call.
  private static final BiFunction<CachedPage, CachedPage, CachedPage> VERSION_MONOTONIC_MERGE = (prev, cur) -> {
    if (cur.getVersion() >= prev.getVersion()) {
      PUT_RAM_DELTA.get()[0] = cur.getPhysicalSize() - prev.getPhysicalSize();
      return cur;
    }
    // STALE WRITE ATTEMPT: KEEP THE NEWER CACHED VERSION, NO ACCOUNTING CHANGE
    PUT_RAM_DELTA.get()[0] = 0;
    return prev;
  };

  void putPageInReadCache(final CachedPage page) {
    // #12244: a PageId compares its database by PATH, so a page cached for a CLOSED instance is a hit for the next
    // instance opened on the same directory. The close purges the instance's pages, but a reader of it that loaded a
    // page before that purge caches it only after (loadPage puts once the I/O lock is released). When the files under
    // the path were replaced meanwhile (a Raft follower's snapshot install: close, swap, reopen), that image answered
    // for the page instead of the newer file: the next replicated entry on it was refused with a WAL version gap.
    final BasicDatabase database = page.getPageId().getDatabase();
    if (!database.isOpen())
      return;

    // #4925: version-monotonic put. A reader that started a disk read of version N before a committer
    // cached version N+1 must not overwrite the newer committed page with its stale image: the poisoned
    // cache would serve vN to every subsequent reader AND to the commit-time version probe, letting a later
    // transaction pass its MVCC check and silently overwrite the lost committed update. The RAM delta is
    // decided inside the same atomic merge so the accounting always matches the actual cache content.
    final long[] ramDelta = PUT_RAM_DELTA.get();
    // Default covers the absent-key case: merge() inserts the page WITHOUT invoking the remapping function.
    ramDelta[0] = page.getPhysicalSize();
    readCache.merge(page.getPageId(), page, VERSION_MONOTONIC_MERGE);
    if (ramDelta[0] != 0)
      totalReadCacheRAM.addAndGet(ramDelta[0]);

    // #12244: checked again AFTER the put. The close marks the instance closed (a volatile write) before it purges its
    // pages, so either the purge sees this page, or this read sees the instance closed and takes the page back itself
    if (!database.isOpen())
      removeOwnPageFromCache(page);

    checkForPageDisposal();
  }

  /**
   * Offers an image loaded from the file or the flush queue to the read cache. Unlike {@link #putPageInReadCache} it is refused, and
   * answers {@code false}, when a publication of the page's stripe started after {@code finishedBefore} was read: the check runs
   * INSIDE the compute, so it is atomic with the publisher's own put and with an eviction of the same key (both are bin-locked on it).
   */
  private boolean putLoadedPageInReadCache(final CachedPage page, final int stripe, final int finishedBefore) {
    final BasicDatabase database = page.getPageId().getDatabase();
    if (!database.isOpen())
      return true;

    final long[] ramDelta = PUT_RAM_DELTA.get();
    ramDelta[0] = 0;
    // The offer travels in a per-thread slot read by a function built once per page manager, so a cache-miss load (every page of
    // a bulk scan) allocates neither a capturing lambda nor a holder per call, as putPageInReadCache does not
    final LoadedImageOffer offer = LOADED_IMAGE_OFFER.get();
    offer.page = page;
    offer.stripe = stripe;
    offer.finishedBefore = finishedBefore;
    offer.accepted = false;
    final boolean accepted;
    try {
      readCache.compute(page.getPageId(), offerLoadedImage);
    } finally {
      accepted = offer.accepted;
      offer.page = null;
    }
    if (!accepted)
      return false;
    if (ramDelta[0] != 0)
      totalReadCacheRAM.addAndGet(ramDelta[0]);

    if (!database.isOpen())
      removeOwnPageFromCache(page);

    checkForPageDisposal();
    return true;
  }

  /** Removes {@code page} from the read cache only if the cache still holds that very instance (#12244). */
  private void removeOwnPageFromCache(final CachedPage page) {
    final boolean[] removed = new boolean[1];
    readCache.computeIfPresent(page.getPageId(), (id, cached) -> {
      if (cached != page)
        return cached;
      removed[0] = true;
      return null;
    });
    if (removed[0])
      totalReadCacheRAM.addAndGet(-1L * page.getPhysicalSize());
  }

  /**
   * <b>A read answering is not the same fact as the file holding the page, and no caller can tell the two apart</b> (issue
   * #6351, note). The read cache is consulted FIRST and the flush queue second ({@link #loadPage}), so a resident image answers
   * for a page whose bytes may not be on disk yet - which is the whole point of both, and correct - and only a miss in both ever
   * reaches {@code file.getTotalPages()}. With {@code createIfNotExists} the read invents a zero page rather than refusing at
   * all.
   * <p>
   * So a guard must never infer "this page exists" from a read having succeeded. It has to read the BYTES and say what makes
   * them legal content, the way {@link Dictionary#reload()} does with the per-page header every dictionary page carries. Making
   * residency prove it corresponds to the file would be a large change on the hottest path in the engine, for a hazard nobody
   * has demonstrated; this note is here so the next person who finds a guard behaving oddly does not have to rediscover why.
   */
  private CachedPage getCachedPage(final PageId pageId, final int pageSize, final boolean isNew, final boolean createIfNotExists)
      throws IOException {
    return getCachedPage(pageId, pageSize, isNew, createIfNotExists, false);
  }

  /** @param transientRead whether the caller keeps nothing of the page past the read it is part of, see {@link #getSharedPageForTransientReads} */
  private CachedPage getCachedPage(final PageId pageId, final int pageSize, final boolean isNew, final boolean createIfNotExists,
      final boolean transientRead) throws IOException {
    // #6282, item 4: the ONE place a logical page read can be made to fail on demand. See PageReadFaultInjector for
    // why it is here and not at the physical read, and for what it costs when nothing is installed (a null field).
    final PageReadFaultInjector faultInjector = pageReadFaultInjector;
    if (faultInjector != null)
      faultInjector.onPageRead(pageId);

    checkForPageDisposal();

    CachedPage page = readCache.get(pageId);
    if (page == null) {
      final ScanBuffers scan = SCAN_BUFFERS.get();
      if (scan != null && scan.isBypassingCache(pageId)) {
        final CachedPage scanned = getPageOfScan(pageId, pageSize, createIfNotExists, transientRead, scan);
        if (scanned != null)
          return scanned;
      }

      // #4958: count the miss BEFORE returning the freshly loaded page. The counter used to be bumped
      // only on the page-not-found fall-through below, so cacheMiss stayed at ~0 forever and the
      // hit/miss ratio in the stats was meaningless.
      cacheMiss.increment();

      page = loadPage(pageId, pageSize, createIfNotExists, true);
      if (page == null) {
        if (isNew)
          return null;
      } else
        return page;

    } else {
      cacheHits.increment();
      page.updateLastAccesses();
      // Another reader wants a page a bulk scan loaded: from now on it is an ordinary page, kept by the cache's own policy
      final BulkScan loadedBy = page.getLoadedByBulkScan();
      if (loadedBy != null && loadedBy != BULK_SCAN.get())
        page.setLoadedByBulkScan(null);
    }

    if (page == null)
      throw new IllegalArgumentException(
          "Page id '" + pageId + "' does not exist (threadId=" + Thread.currentThread().threadId() + ")");

    return page;
  }

  /**
   * The page a scan of a large bucket asks for and the read cache does not have: from the ring of the scan, or read into it when the
   * cache has no room (issue #16310). While the cache has room its pages go there, as those of any other reader.
   *
   * @return null when the ordinary load has to answer
   */
  private CachedPage getPageOfScan(final PageId pageId, final int pageSize, final boolean createIfNotExists,
      final boolean transientRead, final ScanBuffers scan) throws IOException {
    ScanBuffers.ScanPage page = scan.get(pageId);
    if (page != null && publicationsStarted.get(publicationStripe(pageId)) == page.publications)
      cacheHits.increment();
    else {
      if (totalReadCacheRAM.get() + pageSize < readCacheCap())
        return null;
      page = loadPageForScan(pageId, pageSize, createIfNotExists, scan);
      if (page == null)
        return null;
      cacheMiss.increment();
    }
    if (!transientRead)
      page.keep();
    return page.page;
  }
}
