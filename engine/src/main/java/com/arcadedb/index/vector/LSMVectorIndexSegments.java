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
import com.arcadedb.log.LogManager;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.utility.DedicatedThreadPool.PoolStats;
import io.github.jbellis.jvector.graph.GraphIndexBuilder;
import io.github.jbellis.jvector.graph.GraphSearcher;
import io.github.jbellis.jvector.graph.ListRandomAccessVectorValues;
import io.github.jbellis.jvector.graph.SearchResult;
import io.github.jbellis.jvector.graph.disk.OnDiskGraphIndex;
import io.github.jbellis.jvector.graph.similarity.BuildScoreProvider;
import io.github.jbellis.jvector.graph.similarity.DefaultSearchScoreProvider;
import io.github.jbellis.jvector.graph.similarity.ScoreFunction;
import io.github.jbellis.jvector.util.Bits;
import io.github.jbellis.jvector.vector.VectorSimilarityFunction;
import io.github.jbellis.jvector.vector.VectorizationProvider;
import io.github.jbellis.jvector.vector.types.VectorTypeSupport;
import io.github.jbellis.jvector.vector.types.VectorFloat;

import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.ForkJoinWorkerThread;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.function.IntFunction;
import java.util.function.IntPredicate;
import java.util.logging.Level;

/**
 * The published set of delta segments of an LSM vector index and the search over them.
 * <p>
 * The set is an immutable array replaced wholesale (under the index write lock, by the caller). A reader takes a
 * {@link #snapshot()} and searches it; replacing the array never closes anything, so a snapshot taken before a
 * {@link #publish} stays searchable. Closing a replaced segment is up to the caller, after the publish.
 * <p>
 * A schema reload leaves a window in which two instances of one index share a base: the predecessor can still publish a cut or a
 * merge between the moment its successor loaded the segment list and its own {@code onSuperseded()}. No vector is lost then (the
 * successor's gap rebuild puts back into its buffer whatever its loaded segments do not hold, and segment numbers are unique in the
 * JVM, so no file is overwritten). Such a segment is listed, not orphaned: the predecessor's publish rewrote {@code .vecsegs}
 * naming it, so the next open loads it, unless a later rewrite of the list by the successor (which names only the segments it
 * publishes) left it out, in which case that open sweeps its files.
 */
public final class LSMVectorIndexSegments {
  private static final Segment[]         NONE = new Segment[0];
  private static final VectorTypeSupport VTS  = VectorizationProvider.getInstance().getVectorTypeSupport();

  /** The JVM-wide pool every vector index cuts its delta segments on. */
  public static final BuildPool BUILD_POOL = new BuildPool(GlobalConfiguration.VECTOR_INDEX_SEGMENT_BUILD_THREADS.getValueAsInteger());

  /**
   * The next segment number of each index base, for the whole JVM (issue #13954). Two instances of one index can be alive on the
   * same base at once (a schema-reload successor and the instance it replaces, a closed instance whose cut outlived the close and
   * the reopened one), each with the {@code .vecsegs} it read. A segment's files are renamed into place with REPLACE_EXISTING, so
   * two of them handing out the same number could overwrite each other's published files; reserving every number here means no
   * two writers of the JVM ever share one, and a segment's final names belong to it alone (which is also what lets a merge or a
   * rebuild delete them by number). Seeded from the list each reserver read, the larger of the two winning, so a number persisted
   * by an earlier run is never handed out again. One small entry per base the JVM ever cut a segment of.
   */
  private static final ConcurrentHashMap<String, AtomicInteger> NEXT_NUMBER = new ConcurrentHashMap<>();

  /**
   * The numbers of each base reserved by a writer that has not ended yet (issue #13954): its files may be on disk under staged or
   * final names without being listed. Added by {@link #reserveNumber}, removed by {@link #releaseNumber} once the writer listed its
   * segment or removed its files.
   */
  private static final ConcurrentHashMap<String, Set<Integer>> IN_FLIGHT = new ConcurrentHashMap<>();

  /**
   * The segment graph bodies this JVM read through and found matching their CRC32C, per index base, each as its segment number and
   * that checksum (issue #13954). Only the open after an unclean shutdown verifies bodies; a schema-reload successor of that session
   * loads the same segments again and skips the ones listed here. A number is never handed out twice per base in this JVM, and the
   * checksum is part of the key, so an entry cannot vouch for other bytes. Filled only by such opens, one small entry per segment.
   */
  private static final ConcurrentHashMap<String, Set<Long>> VERIFIED_BODIES = new ConcurrentHashMap<>();

  /** Searchers kept idle per segment. */
  private static final int POOL_SIZE = 4;

  /** A segment is immutable, so the searcher pool epoch never moves. */
  private static final long EPOCH = 0L;

  /** The segments published for search, replaced as a whole (copy on write). */
  private volatile Segment[] published = NONE;

  /**
   * The dedicated pool that builds delta segments (issue #13954), shared by all the vector indexes of the JVM and sized by
   * {@code arcadedb.vectorIndex.segmentBuildThreads}. Daemon threads named {@code ArcadeDB-VectorSegmentBuild-N}.
   * <p>
   * <b>Deviation from the {@code DedicatedThreadPool} checklist, argued:</b> no task waits for a thread (at most one task per
   * thread is admitted, by a semaphore) and a refused task is neither queued nor run on the submitter. The submitter is a writer that has just committed (or a replication apply), and a
   * segment build there would put seconds of graph construction on a commit thread, which caller-runs would do. A refusal is counted
   * as a skipped cut and the refused submitter is remembered, at most once each, in refusal order: a worker that frees its thread asks
   * the oldest again before its own submitter's next turn, and a task runs one cut and then asks for its next turn, so one index with
   * a backlog cannot hold the threads while another waits. A retry runs on whichever thread frees an admission or finds one free: a
   * worker ending its task, a submitter refused in the window between its refusal and its remembering, or one whose submission
   * failed. That thread can be a writer concluding its commit, and the retry is another index's (possibly another database's)
   * {@code maybeCutSegment}: it reads a buffer size, the configuration and a directory, and submits, nothing more. The graph is always
   * built on a pool thread. A closed, dropped or retired index is forgotten ({@link #forget}). {@link #getRejectedCount()} is the saturation signal ({@code pool=vector_segment_build}, {@code tasks.rejected}).
   * <p>
   * Admission is a semaphore rather than a {@code SynchronousQueue}: a worker finishing a task is not yet back polling the queue,
   * so a task submitted right after the previous one ended would be refused by a pool with a free thread. The permit is released
   * before the submitter's {@code afterRelease} callback runs, which is where an index clears its "cut in flight" flag, so the
   * next cut of the same index always finds the permit its previous cut held.
   * <p>
   * The JVector builder needs fork-join executors for its SIMD and cleanup work. They are a fork-join pool of the same size that
   * this pool owns, never {@code ForkJoinPool.commonPool()}.
   */
  public static final class BuildPool {
    private final ThreadPoolExecutor executor;
    private final Semaphore          admitted;
    private final ForkJoinPool       forkJoin;
    private final AtomicLong         rejected = new AtomicLong();
    // The submitters refused for want of a thread, in refusal order, at most one entry each: a worker freeing its thread asks the
    // oldest again (issue #13954), so an index that stopped writing is not left with a buffer past the segment size. Both are only
    // touched under pendingLock, so a registration and a forget() never interleave; a retry is run outside it
    private final Object                    pendingLock    = new Object();
    private final ArrayDeque<Object>        pendingOrder   = new ArrayDeque<>();
    private final HashMap<Object, Runnable> pendingRetries = new HashMap<>();
    // Test hooks: run right after a submission is refused, and between the two halves of remembering a refusal
    private volatile Runnable onRefusalForTest;
    private volatile Runnable whileRememberingForTest;

    // Set while this thread runs a pass over this pool's remembered retries, see retryPending
    private final ThreadLocal<Boolean> inRetryPass = new ThreadLocal<>();

    private static final int TASK_NEW       = 0;
    private static final int TASK_STARTED   = 1;
    private static final int TASK_CANCELLED = 2;

    /** The most threads a pool can have: a fork-join pool refuses more than {@code 0x7fff}, and the class would not initialise. */
    static final int MAX_THREADS = 0x7fff;

    BuildPool(final int threads) {
      this(threads, workerFactory());
    }

    /** @param workers the factory of the pool's worker threads, a test's own to make thread creation fail */
    BuildPool(final int threads, final ThreadFactory workers) {
      this(threads, workers, 60_000L, new LinkedBlockingQueue<>());
    }

    /**
     * @param keepAliveMs how long an idle worker waits for a task before it ends, a test's own to make a worker end on demand
     * @param queue       the executor's queue, a test's own to act between the executor's look at its workers and its re-check
     */
    BuildPool(final int configuredThreads, final ThreadFactory workers, final long keepAliveMs, final BlockingQueue<Runnable> queue) {
      final int threads = Math.min(MAX_THREADS, Math.max(1, configuredThreads));
      if (threads != configuredThreads)
        LogManager.instance().log(this, Level.WARNING, "%d delta segment build threads asked for, %d used", configuredThreads, threads);
      this.admitted = new Semaphore(threads);
      // The queue only ever holds a task admitted while its worker is still returning from the previous one: the semaphore bounds
      // the tasks in the pool to the thread count
      this.executor = new ThreadPoolExecutor(threads, threads, keepAliveMs, TimeUnit.MILLISECONDS, queue, workers,
          new ThreadPoolExecutor.AbortPolicy());
      this.executor.allowCoreThreadTimeOut(true);

      final AtomicInteger forkSeq = new AtomicInteger();
      this.forkJoin = new ForkJoinPool(threads, pool -> {
        final ForkJoinWorkerThread t = ForkJoinPool.defaultForkJoinWorkerThreadFactory.newThread(pool);
        t.setName("ArcadeDB-VectorSegmentBuild-FJ-" + forkSeq.incrementAndGet());
        t.setDaemon(true);
        return t;
      }, null, false);
    }

    /**
     * Submits {@code task} if a thread is free. A refused submitter that wants the next free turn asks for it with
     * {@link #rememberRefusal} once it has undone what the submission began: a retry can run as soon as it is remembered, on whichever
     * thread frees an admission, so it must find the submitter in the state a fresh submission expects.
     *
     * @param afterRelease run on the worker once the task ended and its admission was given back; never run when the task was
     *                     not taken, nor when the submission failed
     *
     * @return whether the task was taken; {@code false} when every thread is taken, counted as a rejection
     *
     * @throws Error or RuntimeException when the submission itself fails (the executor could not start a worker): the admission is
     *               given back first, and the submitter ends what it began
     */
    boolean trySubmit(final Runnable task, final Runnable afterRelease) {
      if (!admitted.tryAcquire()) {
        rejected.incrementAndGet();
        final Runnable refusalHook = onRefusalForTest;
        if (refusalHook != null)
          refusalHook.run();
        return false;
      }
      // A task the executor queued and then could not start a worker for stays in the queue after the submission failed: a later
      // worker would run it with an admission it no longer holds. Whoever moves the state first decides: the worker runs the task, or
      // the failed submission cancels it, and a cancelled task returns without running or giving an admission back
      final AtomicInteger state = new AtomicInteger(TASK_NEW);
      final Runnable wrapper = () -> {
        if (!state.compareAndSet(TASK_NEW, TASK_STARTED))
          return;
        try {
          task.run();
        } finally {
          admitted.release();
          // Before this worker's own afterRelease, which may ask for its submitter's next turn: a submitter refused meanwhile goes first
          retryPending();
          afterRelease.run();
        }
      };
      try {
        executor.execute(wrapper);
        return true;
      } catch (final RejectedExecutionException e) {
        if (!cancel(state, wrapper))
          return true;
        rejected.incrementAndGet();
        return false;
      } catch (final Throwable e) {
        // Anything else (no native thread left for a worker): the task never runs, so its admission is given back here, or the pool
        // would lose a thread for good. Unless a worker took it in the meantime: then it was submitted after all
        if (!cancel(state, wrapper))
          return true;
        throw e;
      }
    }

    /** Cancels a task whose submission failed, unless a worker already started it; gives its admission back when cancelled. */
    private boolean cancel(final AtomicInteger state, final Runnable wrapper) {
      if (!state.compareAndSet(TASK_NEW, TASK_CANCELLED))
        return false;
      executor.remove(wrapper);
      admitted.release();
      // The admission is free again: a submitter refused while this one held it is asked now, as the end of a task would ask it
      retryPending();
      return true;
    }

    /**
     * Remembers a submitter {@link #trySubmit} refused: {@code retry} is run, once, by the next worker that frees its thread, before that
     * worker's own {@code afterRelease}, so a submitter refused while every thread was busy gets the next free turn even if nothing
     * asks for it again. At most one retry per {@code owner} is remembered, however often it is refused. Called by the submitter once it
     * undid what its refused submission began (an index clears its "cut in flight" flag first): a thread freed meanwhile runs the retry
     * at once, from here, and a retry that still found the refused submission's state would be spent on nothing.
     *
     * @param owner the submitter, the key of its remembered retry
     * @param retry run on a worker thread once a thread frees; it must only submit, never do the work itself
     */
    void rememberRefusal(final Object owner, final Runnable retry) {
      if (register(owner, retry) && admitted.availablePermits() > 0)
        // A worker that freed its thread between the refusal and the registration found nothing to retry: asked here instead, or the
        // refusal would wait for the next task to end
        retryPending();
    }

    /**
     * Remembers a submitter whose submission failed (the executor could not start a worker), for the next task to end: never asked
     * from here, since a pool that cannot start a thread would fail the retry the same way, over and over, on the submitter's stack.
     * Called once the submitter undid what its submission began, as {@link #rememberRefusal} is.
     */
    void rememberFailedSubmission(final Object owner, final Runnable retry) {
      register(owner, retry);
    }

    /** @return whether {@code owner} was not remembered yet and now is */
    private boolean register(final Object owner, final Runnable retry) {
      if (owner == null || retry == null)
        return false;
      synchronized (pendingLock) {
        if (pendingRetries.putIfAbsent(owner, retry) != null)
          return false;
        final Runnable hook = whileRememberingForTest;
        if (hook != null)
          hook.run();
        pendingOrder.add(owner);
      }
      return true;
    }

    /**
     * Runs the retries of the submitters refused the longest ago while a thread is free: a retry that finds nothing left to do takes no
     * thread, and the next one is asked. A failing retry is logged, never thrown at the worker. A retry runs outside {@code pendingLock}:
     * it submits, and a refusal of it registers again.
     * <p>
     * One pass asks at most as many submitters as were waiting when it started. A retry whose submission fails gives its admission
     * back and registers again at the tail; without the bound the pass would find the admission free and ask it again, for as long
     * as the pool cannot start a thread, on whatever thread runs the pass (a writer whose own submission failed, or a worker). The
     * submitters it does not reach are asked by the next pass: the next task's end, refusal or failed submission.
     * <p>
     * Not reentrant on one thread: a retry whose submission fails cancels it, and that cancel (or a refusal of the retry) would start a
     * pass of its own, inside this one, asking the rest again; with several submitters waiting the work would multiply. Such an inner
     * call returns at once and this pass carries on. Per thread, not for the pool: a pass on another thread is no reason for this one
     * not to ask.
     */
    private void retryPending() {
      if (inRetryPass.get() != null)
        return;
      inRetryPass.set(Boolean.TRUE);
      try {
        retryPendingOnce();
      } finally {
        inRetryPass.remove();
      }
    }

    private void retryPendingOnce() {
      int left;
      synchronized (pendingLock) {
        left = pendingOrder.size();
      }
      while (left-- > 0 && admitted.availablePermits() > 0) {
        final Runnable retry;
        synchronized (pendingLock) {
          final Object owner = pendingOrder.poll();
          if (owner == null)
            return;
          retry = pendingRetries.remove(owner);
        }
        if (retry == null)
          continue;
        try {
          retry.run();
        } catch (final Throwable e) {
          LogManager.instance().log(this, Level.WARNING, "A delta segment cut asked again after a refusal failed: %s", e.getMessage());
        }
      }
    }

    /**
     * Forgets the refusal remembered for {@code owner}, if any: a submitter that closes, is dropped or is retired calls it, so this
     * JVM-wide pool keeps no reference to it (its retry captures it, and with it its buffer). Out of the refusal order too, which
     * also holds it: a linear walk of that queue, which holds at most one entry per index refused and not yet asked again.
     */
    void forget(final Object owner) {
      if (owner == null)
        return;
      synchronized (pendingLock) {
        if (pendingRetries.remove(owner) != null)
          pendingOrder.remove(owner);
      }
    }

    /** Whether the pool holds {@code owner} anywhere, as a remembered retry or in the refusal order. For tests. */
    boolean remembers(final Object owner) {
      synchronized (pendingLock) {
        return pendingRetries.containsKey(owner) || pendingOrder.contains(owner);
      }
    }

    void setOnRefusalForTest(final Runnable hook) {
      onRefusalForTest = hook;
    }

    void setWhileRememberingForTest(final Runnable hook) {
      whileRememberingForTest = hook;
    }

    /** Submitters refused for want of a thread, waiting for one. */
    int pendingCount() {
      synchronized (pendingLock) {
        return pendingRetries.size();
      }
    }

    private static ThreadFactory workerFactory() {
      final AtomicInteger workerSeq = new AtomicInteger();
      return r -> {
        final Thread t = new Thread(r, "ArcadeDB-VectorSegmentBuild-" + workerSeq.incrementAndGet());
        t.setDaemon(true);
        return t;
      };
    }

    ForkJoinPool forkJoin() {
      return forkJoin;
    }

    /**
     * Stops the pool's threads, the fork-join ones included, and refuses every later submission. Only for a pool a test built: the
     * JVM's {@link #BUILD_POOL} lives as long as the JVM, its threads are daemons that end after their keep-alive. A task still queued
     * is dropped without its {@code afterRelease}, so a test shuts its pool down only once the cuts it submitted there ended.
     */
    void shutdown() {
      executor.shutdownNow();
      forkJoin.shutdownNow();
      synchronized (pendingLock) {
        pendingRetries.clear();
        pendingOrder.clear();
      }
    }

    public PoolStats getPoolStats() {
      return new PoolStats(executor.getPoolSize(), executor.getActiveCount(), executor.getQueue().size(), admitted.availablePermits(),
          executor.getCompletedTaskCount(), 0L, 0L);
    }

    /** Cuts refused because every thread was busy, which nothing ran in their place. */
    public long getRejectedCount() {
      return rejected.get();
    }
  }

  /**
   * Builds the graph of one segment over {@code vectors} (ordinal i = {@code vectors.get(i)}) with the graph parameters of the
   * index, single pass on the calling thread, and writes it with its ids under the file's staging names (see
   * {@link LSMVectorIndexSegmentFile#writeStaged}): nothing is visible under the final names until the caller publishes it.
   *
   * @param cancelled   polled before every insertion and once more before the write: a build of an index that is closing stops
   *                    early, within one insertion (the cleanup between the last insertion and the write cannot be stopped)
   * @param beforeWrite run once the graph is built, before {@code cancelled} is polled for the write: up to there the build touches
   *                    nothing but its own copies, from there it writes files
   *
   * @return the checksums of the files written, or {@code null} when the build was cancelled (nothing written)
   */
  static LSMVectorIndexSegmentFile.Written buildAndWrite(final LSMVectorIndexSegmentFile file, final List<VectorFloat<?>> vectors, final int[] ids,
      final int dimensions, final VectorSimilarityFunction similarity, final int maxConnections, final int beamWidth,
      final float neighborOverflow, final float alpha, final boolean addHierarchy, final BooleanSupplier cancelled,
      final Runnable beforeWrite) throws IOException {
    final ListRandomAccessVectorValues values = new ListRandomAccessVectorValues(vectors, dimensions);
    final ForkJoinPool pool = BUILD_POOL.forkJoin();
    try (final GraphIndexBuilder builder = new GraphIndexBuilder(BuildScoreProvider.randomAccessScoreProvider(values, similarity),
        dimensions, maxConnections, beamWidth, neighborOverflow, alpha, addHierarchy, true, pool, pool)) {
      // Polled before every insertion, a cheap check next to an insertion's beam search, so a build its index abandoned gives the
      // build pool its thread back within one insertion: 256 insertions of a 20,000-vector segment took up to half a second
      for (int i = 0; i < vectors.size(); i++) {
        if (cancelled.getAsBoolean())
          return null;
        builder.addGraphNode(i, vectors.get(i));
      }
      if (cancelled.getAsBoolean())
        return null;
      builder.cleanup();
      beforeWrite.run();
      if (cancelled.getAsBoolean())
        return null;
      return file.writeStaged(builder.getGraph(), values, ids, dimensions, similarity);
    }
  }

  /**
   * Reserves a segment number of {@code base}, never handed out before in this JVM and not below {@code listedNext} (the
   * {@code nextNumber} of the {@code .vecsegs} the caller read).
   */
  static int reserveNumber(final String base, final int listedNext) {
    final AtomicInteger counter = NEXT_NUMBER.computeIfAbsent(base, k -> new AtomicInteger());
    final Set<Integer> inFlight = IN_FLIGHT.computeIfAbsent(base, k -> ConcurrentHashMap.newKeySet());
    while (true) {
      final int current = counter.get();
      final int number = Math.max(current, listedNext);
      if (counter.compareAndSet(current, number + 1)) {
        // Before the caller writes a byte under it: the open sweep of a sibling instance never deletes the files of a number in flight
        inFlight.add(number);
        return number;
      }
    }
  }

  /** Records that the graph body of segment {@code number} of {@code base}, with CRC32C {@code graphChecksum}, was verified. */
  static void bodyVerified(final String base, final int number, final long graphChecksum) {
    VERIFIED_BODIES.computeIfAbsent(base, k -> ConcurrentHashMap.newKeySet()).add(bodyKey(number, graphChecksum));
  }

  /** Whether {@link #bodyVerified} recorded segment {@code number} of {@code base} with that checksum. */
  static boolean isBodyVerified(final String base, final int number, final long graphChecksum) {
    final Set<Long> verified = VERIFIED_BODIES.get(base);
    return verified != null && verified.contains(bodyKey(number, graphChecksum));
  }

  /** Forgets the verified body of segment {@code number} of {@code base}, whose files are deleted; the base too once it holds none. */
  static void forgetVerifiedBody(final String base, final int number) {
    VERIFIED_BODIES.computeIfPresent(base, (k, verified) -> {
      verified.removeIf(key -> (int) (key >>> 32) == number);
      return verified.isEmpty() ? null : verified;
    });
  }

  /** Carries the verified bodies of {@code from} to {@code to}: a re-key moves the files unchanged, under the same numbers. */
  static void moveVerifiedBodies(final String from, final String to) {
    final Set<Long> verified = VERIFIED_BODIES.remove(from);
    if (verified != null && !verified.isEmpty())
      VERIFIED_BODIES.computeIfAbsent(to, k -> ConcurrentHashMap.newKeySet()).addAll(verified);
  }

  /** How many verified bodies {@link #VERIFIED_BODIES} holds for {@code base}. For tests. */
  static int verifiedBodiesForTest(final String base) {
    final Set<Long> verified = VERIFIED_BODIES.get(base);
    return verified == null ? 0 : verified.size();
  }

  private static long bodyKey(final int number, final long graphChecksum) {
    // The CRC32C is 32 bits wide: the number in the high half, the checksum in the low one
    return ((long) number << 32) | (graphChecksum & 0xFFFFFFFFL);
  }

  /** The writer of {@code number} ended: its segment is listed, or its files are gone. */
  static void releaseNumber(final String base, final int number) {
    final Set<Integer> inFlight = IN_FLIGHT.get(base);
    if (inFlight != null)
      inFlight.remove(number);
  }

  /**
   * Marks {@code number} of {@code base}, a number already listed, as in flight while its files are rewritten (a compaction's
   * {@code writeIds} stages a file under it, a re-key moves its files to the base): the open sweep of a sibling instance leaves them.
   *
   * @return whether this call marked it, i.e. whether the caller has to {@link #releaseNumber} it
   */
  static boolean holdNumber(final String base, final int number) {
    return IN_FLIGHT.computeIfAbsent(base, k -> ConcurrentHashMap.newKeySet()).add(number);
  }

  /** Raises the next number of {@code base} to at least {@code next}: a base the segments of another one move to never reuses theirs. */
  static void seedNumber(final String base, final int next) {
    NEXT_NUMBER.computeIfAbsent(base, k -> new AtomicInteger()).accumulateAndGet(next, Math::max);
  }

  /** Whether a writer of this JVM still holds {@code number} of {@code base}. */
  static boolean isNumberInFlight(final String base, final int number) {
    final Set<Integer> inFlight = IN_FLIGHT.get(base);
    return inFlight != null && inFlight.contains(number);
  }

  /**
   * Deletes the segment files of {@code base} that no list names and no writer of this JVM holds (issue #13954): the final names
   * ({@code <base>.<n>.vecseg}, {@code <base>.<n>.vecsegord}) of a number the list on disk does not name, and the staged names
   * ({@code <base>.<n>.vecseg.<writer>.tmp}, {@code <base>.<n>.vecsegord.<writer>.tmp}) of any number, left by a crash between
   * a write and its publish. A listed file is never deleted.
   * <p>
   * The order is what keeps a live writer's files safe: the directory is listed first, so a file in it belongs to a number reserved
   * before; the writers in flight are asked next, so one still running is skipped; the list is read last, so a writer that ended
   * since had its segment listed already (or removed its files itself).
   *
   * @return the files deleted
   */
  static int sweepOrphanFiles(final String base) {
    final Path basePath = Path.of(base);
    final Path directory = basePath.getParent();
    if (directory == null || !Files.isDirectory(directory))
      return 0;
    final String prefix = basePath.getFileName().toString() + ".";

    final List<Path> candidates = new ArrayList<>();
    final List<Integer> candidateNumbers = new ArrayList<>();
    try (final DirectoryStream<Path> files = Files.newDirectoryStream(directory,
        file -> file.getFileName().toString().startsWith(prefix))) {
      for (final Path file : files) {
        final int number = segmentNumberOf(file.getFileName().toString().substring(prefix.length()));
        if (number >= 0) {
          candidates.add(file);
          candidateNumbers.add(number);
        }
      }
    } catch (final IOException | RuntimeException e) {
      LogManager.instance().log(LSMVectorIndexSegments.class, Level.WARNING, "Could not list the segment files of '%s': %s", base,
          e.getMessage());
      return 0;
    }
    if (candidates.isEmpty())
      return 0;

    final Set<Integer> inFlight = IN_FLIGHT.get(base);
    final Set<Integer> inFlightNow = inFlight != null ? Set.copyOf(inFlight) : Set.of();
    final LSMVectorIndexSegmentList list = new LSMVectorIndexSegmentList(base);
    final LSMVectorIndexSegmentList.Content listed = list.read();
    // A list on disk that cannot be read names nothing this sweep can trust: leave everything for an open that can read it
    if (listed == null && Files.exists(list.getFilePath()))
      return 0;
    final Set<Integer> listedNumbers = new HashSet<>();
    if (listed != null)
      for (final LSMVectorIndexSegmentList.Entry entry : listed.entries())
        listedNumbers.add(entry.number());

    int deleted = 0;
    for (int i = 0; i < candidates.size(); i++) {
      final Path file = candidates.get(i);
      final int number = candidateNumbers.get(i);
      if (inFlightNow.contains(number))
        continue;
      final boolean staged = file.getFileName().toString().endsWith(".tmp");
      if (!staged && listedNumbers.contains(number))
        continue;
      try {
        if (Files.deleteIfExists(file))
          deleted++;
      } catch (final IOException e) {
        LogManager.instance().log(LSMVectorIndexSegments.class, Level.WARNING, "Could not remove the orphan segment file '%s': %s",
            file, e.getMessage());
      }
    }
    return deleted;
  }

  /**
   * The segment number of a file name past {@code <base>.}: {@code <n>.vecseg}, {@code <n>.vecsegord}, or either followed by
   * {@code .<writer>.tmp}; -1 for anything else.
   */
  static int segmentNumberOf(final String rest) {
    final int dot = rest.indexOf('.');
    if (dot < 1 || dot > 9)
      return -1;
    int number = 0;
    for (int i = 0; i < dot; i++) {
      final char c = rest.charAt(i);
      if (c < '0' || c > '9')
        return -1;
      number = number * 10 + (c - '0');
    }
    final String kind = rest.substring(dot + 1);
    for (final String ext : new String[] { LSMVectorIndexSegmentFile.GRAPH_EXT, LSMVectorIndexSegmentFile.IDS_EXT }) {
      if (kind.equals(ext))
        return number;
      if (kind.startsWith(ext + ".") && kind.endsWith(".tmp") && kind.length() > ext.length() + ".tmp".length() + 1)
        return number;
    }
    return -1;
  }

  /**
   * Forgets the numbers of {@code base}, whose index was dropped or whose segments moved to another base: its segment files and list
   * are gone from it. Its verified bodies too, so {@link #VERIFIED_BODIES} holds no base that has no segment any more (a re-key moves
   * them first, see {@link #moveVerifiedBodies}).
   */
  static void forgetNumbers(final String base) {
    VERIFIED_BODIES.remove(base);
    NEXT_NUMBER.remove(base);
    final Set<Integer> inFlight = IN_FLIGHT.get(base);
    if (inFlight != null && inFlight.isEmpty())
      IN_FLIGHT.remove(base, inFlight);
  }

  /** The {@code nextNumber} to persist in the {@code .vecsegs} of {@code base}: past every number reserved and every one listed. */
  static int nextNumber(final String base, final int listedNext) {
    final AtomicInteger counter = NEXT_NUMBER.get(base);
    return Math.max(listedNext, counter != null ? counter.get() : 0);
  }

  /**
   * The segments a full rebuild keeps and the ones it drops: a segment is dropped when every id it holds is covered or dead, i.e. a
   * tombstone (negative id) or an id {@code coveredOrDead} accepts. The caller's predicate says "present in the new main graph's
   * ordinal map, or no longer live"; a segment holding one live id the new main graph lacks (a vector the build missed, one cut
   * while it ran) stays, and its searches skip the covered ids as they already do. Nothing is closed here.
   */
  static Classified classify(final Segment[] current, final IntPredicate coveredOrDead) {
    int dropped = 0;
    final boolean[] drop = new boolean[current.length];
    for (int s = 0; s < current.length; s++) {
      boolean everyIdGone = true;
      for (final int id : current[s].loaded.ordinalToVectorId())
        if (id >= 0 && !coveredOrDead.test(id)) {
          everyIdGone = false;
          break;
        }
      if (everyIdGone) {
        drop[s] = true;
        dropped++;
      }
    }
    if (dropped == 0)
      return new Classified(current, NONE);
    final Segment[] keep = new Segment[current.length - dropped];
    final Segment[] gone = new Segment[dropped];
    int k = 0;
    int g = 0;
    for (int s = 0; s < current.length; s++)
      if (drop[s])
        gone[g++] = current[s];
      else
        keep[k++] = current[s];
    return new Classified(keep, gone);
  }

  /** What {@link #classify} decided: the segments to keep published, in their order, and the ones to drop. */
  record Classified(Segment[] keep, Segment[] drop) {
  }

  /**
   * The segments a merge replaces with one: the smallest by vector count (the oldest first among equals), taken until merging them
   * leaves {@code target} segments or one more would take their vectors past {@code maxVectors}, whichever comes first, and always
   * at least two. The bound keeps one merge's cost (and its transient heap) to a few segments' worth, whatever the backlog; the
   * cut task merges again while the count is still past the bound. Empty when there are no more than {@code target}.
   */
  static Segment[] mergeVictims(final Segment[] current, final int target, final long maxVectors) {
    final int goal = Math.max(1, target);
    if (current.length <= goal)
      return NONE;
    final Segment[] bySize = current.clone();
    Arrays.sort(bySize, Comparator.comparingInt((Segment s) -> s.entry.count()).thenComparingInt(s -> s.entry.number()));
    final int wanted = current.length - goal + 1;
    int taken = 0;
    long vectors = 0;
    while (taken < wanted) {
      final long withNext = vectors + bySize[taken].entry.count();
      if (taken >= 2 && withNext > maxVectors)
        break;
      vectors = withNext;
      taken++;
    }
    return Arrays.copyOf(bySize, taken);
  }

  /**
   * Reads the vectors of the ordinals {@code [fromOrdinal, toOrdinal)} of {@code segment} whose id is not a tombstone and that
   * {@code keep} accepts, appending the ids to {@code ids} from {@code at} and a copy of each vector to {@code vectors}. <b>The
   * caller holds the index read lock</b>: a segment is closed only under the write lock.
   *
   * @return the new fill of {@code ids}
   */
  static int readVectors(final Segment segment, final int fromOrdinal, final int toOrdinal, final IntPredicate keep, final int[] ids,
      final int at, final List<VectorFloat<?>> vectors) {
    final int[] own = segment.loaded.ordinalToVectorId();
    final OnDiskGraphIndex graph = segment.loaded.graph();
    int fill = at;
    final GraphSearcher searcher = segment.pool.borrow(graph, EPOCH);
    boolean read = false;
    try {
      final OnDiskGraphIndex.View view = (OnDiskGraphIndex.View) searcher.getView();
      for (int ordinal = Math.max(0, fromOrdinal); ordinal < Math.min(own.length, toOrdinal); ordinal++) {
        final int id = own[ordinal];
        if (id < 0 || !keep.test(id))
          continue;
        final VectorFloat<?> vector = VTS.createFloatVector(graph.getDimension());
        view.getVectorInto(ordinal, vector, 0);
        ids[fill++] = id;
        vectors.add(vector);
      }
      read = true;
    } finally {
      if (read)
        segment.pool.release(searcher, graph, EPOCH);
      else
        segment.pool.discard(searcher);
    }
    return fill;
  }

  /**
   * One opened segment: its list entry, the loaded graph with its ids and a searcher pool of its own.
   */
  static final class Segment implements AutoCloseable {
    final LSMVectorIndexSegmentList.Entry      entry;
    final LSMVectorIndexSegmentFile.Loaded     loaded;
    final GraphSearcherPool                    pool;
    private final AtomicBoolean                closed;
    // The reverse lookup when the id array cannot be binary searched itself (a compaction left tombstones in it): its live ids,
    // ascending, and the ordinal of each. Both null when the id array is strictly ascending
    private final int[]                        liveIds;
    private final int[]                        liveOrdinals;

    Segment(final LSMVectorIndexSegmentList.Entry entry, final LSMVectorIndexSegmentFile.Loaded loaded) {
      this(entry, loaded, new GraphSearcherPool(POOL_SIZE), new AtomicBoolean());
    }

    private Segment(final LSMVectorIndexSegmentList.Entry entry, final LSMVectorIndexSegmentFile.Loaded loaded,
        final GraphSearcherPool pool, final AtomicBoolean closed) {
      this.entry = entry;
      this.loaded = loaded;
      this.pool = pool;
      this.closed = closed;
      final int[] ids = loaded.ordinalToVectorId();
      boolean ascending = true;
      for (int i = 0; i < ids.length && ascending; i++)
        ascending = ids[i] >= 0 && (i == 0 || ids[i] > ids[i - 1]);
      if (ascending) {
        this.liveIds = null;
        this.liveOrdinals = null;
      } else {
        // (id << 32) | ordinal, sorted: the live ids ascending whatever the order of the map, without boxing
        int live = 0;
        for (final int id : ids)
          if (id >= 0)
            live++;
        final long[] keys = new long[live];
        for (int ordinal = 0, i = 0; ordinal < ids.length; ordinal++)
          if (ids[ordinal] >= 0)
            keys[i++] = ((long) ids[ordinal] << 32) | ordinal;
        Arrays.sort(keys);
        this.liveIds = new int[live];
        this.liveOrdinals = new int[live];
        for (int i = 0; i < live; i++) {
          liveIds[i] = (int) (keys[i] >>> 32);
          liveOrdinals[i] = (int) keys[i];
        }
      }
    }

    /**
     * The same segment naming its ordinals by {@code ordinalToVectorId} (a compaction renumbered the ids, issue #13954): the graph,
     * its file handle and the searcher pool are shared, as is the closed flag, so closing either closes the graph once. The segment
     * this one replaces is no longer published and is never closed on its own.
     */
    Segment withIds(final LSMVectorIndexSegmentList.Entry entry, final int[] ordinalToVectorId) {
      return new Segment(entry, loaded.withIds(ordinalToVectorId), pool, closed);
    }

    /** The ordinal holding {@code vectorId}, or -1 when the segment does not hold it (a tombstone never matches). */
    int ordinalOf(final int vectorId) {
      if (vectorId < 0)
        return -1;
      if (liveIds != null) {
        final int position = Arrays.binarySearch(liveIds, vectorId);
        return position < 0 ? -1 : liveOrdinals[position];
      }
      final int[] ids = loaded.ordinalToVectorId();
      if (ids.length == 0 || vectorId < ids[0] || vectorId > ids[ids.length - 1])
        return -1;
      final int ordinal = Arrays.binarySearch(ids, vectorId);
      return ordinal < 0 ? -1 : ordinal;
    }

    @Override
    public void close() throws IOException {
      if (closed.compareAndSet(false, true)) {
        pool.clear();
        loaded.close();
      }
    }
  }

  @FunctionalInterface
  interface SegmentHitConsumer {
    void accept(int vectorId, RID rid, float score);
  }

  Segment[] snapshot() {
    return published;
  }

  void publish(final Segment[] next) {
    published = next;
  }

  int count() {
    return published.length;
  }

  long vectors() {
    long total = 0;
    for (final Segment segment : published)
      total += segment.entry.count();
    return total;
  }

  /**
   * The exact score of every vector of a segment graph on the engine's scale, which {@code LSMVectorIndex.scoreToDistance} reads
   * back: EUCLIDEAN is {@code 1 / d^2}, where jvector's own exact provider answers {@code 1 / (1 + d^2)} (issue #14155).
   */
  private static DefaultSearchScoreProvider exactScores(final VectorFloat<?> query, final VectorSimilarityFunction similarity,
      final OnDiskGraphIndex.View view) {
    final ScoreFunction.ExactScoreFunction exact = ordinal -> FlatVectorCache.similarity(similarity, query, view.getVector(ordinal));
    return new DefaultSearchScoreProvider(exact, exact);
  }

  /**
   * Searches every segment of {@code segments} for the {@code k} nearest vectors to {@code query}, with a beam of {@code max(k, efSearch)}. An ordinal is accepted only when its
   * id is not negative (a compaction tombstone), live, not covered by the main graph, and its RID is allowed ({@code null} = all). Hits are
   * scored with the exact vectors stored inline in the segment graph. {@code guard}, the bound of the caller's search, is checked
   * before each segment; {@code null} for none.
   */
  void search(final Segment[] segments, final VectorFloat<?> query, final VectorSimilarityFunction similarity, final int k,
      final int efSearch, final IntPredicate liveVectorId, final IntPredicate coveredByMain, final Set<RID> allowedRIDs,
      final IntFunction<RID> ridOfVectorId, final WorkGuard guard, final SegmentHitConsumer out) {
    for (final Segment segment : segments) {
      // Per segment, as the walk of each is bounded by its beam: the search's bound is never overrun by more than one segment's walk
      if (guard != null)
        guard.check();
      final int[] ids = segment.loaded.ordinalToVectorId();
      final OnDiskGraphIndex graph = segment.loaded.graph();

      final Bits accept = ordinal -> {
        if (ordinal < 0 || ordinal >= ids.length)
          return false;
        final int id = ids[ordinal];
        if (id < 0 || !liveVectorId.test(id) || coveredByMain.test(id))
          return false;
        return allowedRIDs == null || allowedRIDs.contains(ridOfVectorId.apply(id));
      };

      final GraphSearcher searcher = segment.pool.borrow(graph, EPOCH);
      boolean searched = false;
      try {
        final OnDiskGraphIndex.View view = (OnDiskGraphIndex.View) searcher.getView();
        final DefaultSearchScoreProvider scores = exactScores(query, similarity, view);
        final SearchResult result = searcher.search(scores, k, Math.max(k, efSearch), 0.0f, 0.0f, accept);
        searched = true;
        for (final SearchResult.NodeScore hit : result.getNodes()) {
          // Checked again: the filter is the contract here, not an assumption about which nodes the walk can return (an entry
          // node, a result evicted earlier and handed back by a later pass)
          if (!accept.get(hit.node))
            continue;
          final int id = ids[hit.node];
          out.accept(id, ridOfVectorId.apply(id), hit.score);
        }
      } finally {
        if (searched)
          segment.pool.release(searcher, graph, EPOCH);
        else
          segment.pool.discard(searcher);
      }
    }
  }

  /**
   * The members {@code vectorIds} of an allow-list that the segments of {@code segments} hold, scored exactly against {@code query} on
   * the vectors stored inline in the segment graph, without a walk: an allow-list small next to the segments is read member by member,
   * because a filtered walk of a whole segment for it costs more and is only approximate. An id is handed over only when it is not
   * negative, live and not covered by the main graph. {@code vectorIds} need not be sorted; each one costs a binary search per
   * segment ({@link Segment#ordinalOf}: the id array itself, or the live-id lookup of a segment a compaction left tombstones in). The vectors are read into one scratch vector, so nothing is allocated per member.
   */
  void collectMembers(final Segment[] segments, final VectorFloat<?> query, final VectorSimilarityFunction similarity, final int[] vectorIds,
      final int count, final IntPredicate liveVectorId, final IntPredicate coveredByMain, final IntFunction<RID> ridOfVectorId,
      final WorkGuard guard, final SegmentHitConsumer out) {
    if (count == 0)
      return;
    VectorFloat<?> scratch = null;
    int examined = 0;
    for (final Segment segment : segments) {
      if (guard != null)
        guard.check();
      final int[] ids = segment.loaded.ordinalToVectorId();
      if (ids.length == 0)
        continue;
      final OnDiskGraphIndex graph = segment.loaded.graph();
      GraphSearcher searcher = null;
      boolean read = false;
      try {
        for (int i = 0; i < count; i++) {
          if (guard != null)
            guard.checkPeriodically(++examined);
          final int id = vectorIds[i];
          // Through the segment's lookup: after a compaction its id array holds tombstones and is no longer binary searchable
          final int ordinal = segment.ordinalOf(id);
          if (ordinal < 0 || !liveVectorId.test(id) || coveredByMain.test(id))
            continue;
          if (searcher == null)
            searcher = segment.pool.borrow(graph, EPOCH);
          final OnDiskGraphIndex.View view = (OnDiskGraphIndex.View) searcher.getView();
          if (scratch == null)
            scratch = VTS.createFloatVector(query.length());
          view.getVectorInto(ordinal, scratch, 0);
          out.accept(id, ridOfVectorId.apply(id), similarity.compare(query, scratch));
        }
        read = true;
      } finally {
        if (searcher != null) {
          if (read)
            segment.pool.release(searcher, graph, EPOCH);
          else
            segment.pool.discard(searcher);
        }
      }
    }
  }

  /**
   * Opens a resumable walk of every segment of {@code segments}, for a search that deepens its walks pass by pass (the grouped search,
   * whose main graph walk resumes until the groups fill). The walk holds one searcher per segment until {@link SegmentWalk#close}.
   *
   * @param scorer the score of a vector id on the scale of the caller's own search, when that is not the exact similarity (a BINARY
   *               index walks its graph on its one-bit codes): the segments are then walked and scanned on that scale too, so
   *               their rows, how deep they are walked and the caller's candidates are compared on one scale. {@code null} for the
   *               exact similarity on the vectors stored inline
   * @param guard  the bound of the caller's search, checked at each resumption and periodically by the scan; {@code null} for none
   */
  SegmentWalk openWalk(final Segment[] segments, final VectorFloat<?> query, final VectorSimilarityFunction similarity,
      final IntPredicate liveVectorId, final IntPredicate coveredByMain, final Set<RID> allowedRIDs, final IntFunction<RID> ridOfVectorId,
      final VectorIdScorer scorer, final WorkGuard guard) {
    return new SegmentWalk(segments, query, similarity, liveVectorId, coveredByMain, allowedRIDs, ridOfVectorId, scorer, guard);
  }

  /** The score of a vector id on the scale of a search; {@code NaN} when it cannot be scored. */
  @FunctionalInterface
  interface VectorIdScorer {
    float score(int vectorId);
  }

  /**
   * A walk of every segment that can be deepened in step with a resumed main graph walk, and finished by a scan of what it did not
   * reach. Every vector is offered at most once: {@link #first} and {@link #deepenTo} hand over the nodes of a JVector walk and its
   * resumptions, which never return a node twice, and {@link #drainRest} only the ordinals neither of them handed over. Single
   * thread, one query.
   */
  static final class SegmentWalk {
    // The floor, by the bits of the main graph's unreadable-node score: no real score is a negative zero
    private static final float UNSCORABLE = -0.0f;
    private final Segment[]                segments;
    private final VectorFloat<?>           query;
    private final VectorSimilarityFunction similarity;
    private final IntPredicate             liveVectorId;
    private final IntPredicate             coveredByMain;
    private final Set<RID>                 allowedRIDs;
    private final IntFunction<RID>         ridOfVectorId;
    private final VectorIdScorer           scorer;
    private final WorkGuard                guard;
    private final GraphSearcher[]          searchers;
    // The ordinals each segment's walk handed over, so the final scan offers only the others
    private final int[][]                  offered;
    private final int[]                    offeredCount;
    // Whether the last walk of a segment came back full: only then can a deeper walk find more
    private final boolean[]                full;
    // The lowest score each segment's walks handed over: how deep the walk has gone, not a bound on what it left (an approximate walk
    // can leave a row nearer than that, reachable only past a frontier node that scores lower)
    private final float[]                  lowest;
    private final boolean[]                drained;
    private       int                      walks;
    private       int                      handed;

    private SegmentWalk(final Segment[] segments, final VectorFloat<?> query, final VectorSimilarityFunction similarity,
        final IntPredicate liveVectorId, final IntPredicate coveredByMain, final Set<RID> allowedRIDs, final IntFunction<RID> ridOfVectorId,
        final VectorIdScorer scorer, final WorkGuard guard) {
      this.segments = segments;
      this.scorer = scorer;
      this.guard = guard;
      this.query = query;
      this.similarity = similarity;
      this.liveVectorId = liveVectorId;
      this.coveredByMain = coveredByMain;
      this.allowedRIDs = allowedRIDs;
      this.ridOfVectorId = ridOfVectorId;
      this.searchers = new GraphSearcher[segments.length];
      this.offered = new int[segments.length][];
      this.offeredCount = new int[segments.length];
      this.full = new boolean[segments.length];
      this.lowest = new float[segments.length];
      Arrays.fill(lowest, Float.POSITIVE_INFINITY);
      this.drained = new boolean[segments.length];
    }

    private boolean accepts(final int[] ids, final int ordinal) {
      if (ordinal < 0 || ordinal >= ids.length)
        return false;
      final int id = ids[ordinal];
      if (id < 0 || !liveVectorId.test(id) || coveredByMain.test(id))
        return false;
      return allowedRIDs == null || allowedRIDs.contains(ridOfVectorId.apply(id));
    }

    /** The first walk of every segment, for {@code topK} vectors with a beam of {@code max(topK, efSearch)}. */
    void first(final int topK, final int efSearch, final SegmentHitConsumer out) {
      for (int s = 0; s < segments.length; s++) {
        if (guard != null)
          guard.check();
        final Segment segment = segments[s];
        final int[] ids = segment.loaded.ordinalToVectorId();
        final Bits accept = ordinal -> accepts(ids, ordinal);
        final GraphSearcher searcher = segment.pool.borrow(segment.loaded.graph(), EPOCH);
        searchers[s] = searcher;
        final OnDiskGraphIndex.View view = (OnDiskGraphIndex.View) searcher.getView();
        final SearchResult result = searcher.search(scoreProvider(ids, view), topK, Math.max(topK, efSearch), 0.0f, 0.0f, accept);
        walks++;
        hand(s, result, topK, out);
      }
    }

    /**
     * The walk's score provider: the exact similarity on the inline vectors, or the caller's {@link VectorIdScorer} by the vector id of
     * each ordinal. An unscorable one scores the floor with the bits of an unreadable node of the main graph
     * ({@link LSMVectorIndex#isUnreadableNodeScore}), so the walk ranks it last and {@link #hand} drops it, as the buffer's scan and the
     * main graph's candidates do: it must not be offered with a score its vector does not have.
     */
    private DefaultSearchScoreProvider scoreProvider(final int[] ids, final OnDiskGraphIndex.View view) {
      if (scorer == null)
        return exactScores(query, similarity, view);
      final ScoreFunction.ExactScoreFunction byId = ordinal -> {
        if (ordinal < 0 || ordinal >= ids.length || ids[ordinal] < 0)
          return UNSCORABLE;
        final float score = scorer.score(ids[ordinal]);
        return Float.isNaN(score) ? UNSCORABLE : score;
      };
      return new DefaultSearchScoreProvider(byId, byId);
    }

    /**
     * Deepens, by {@code step} vectors at a time, the walk of every segment whose last walk came back full and has not yet offered a
     * row as far as {@code score} (on the walk's scale), until it has or the segment runs dry. A caller about to admit a candidate of that score
     * from another source asks this first, so the segment's rows nearer than the candidate that its walk finds are offered before the
     * candidate takes its place. That is the guarantee of the walk, not of the data: the walk is approximate, as the main graph's own
     * walk is, and a row reached only through a frontier node that scores below the page can be nearer than every row handed over (no
     * bound on what lies behind a frontier exists in a proximity graph, and JVector exposes none). The buffer's scan, scored whole,
     * ordered every row exactly; a segment orders its rows as well as an ANN walk does, and the rows its walks never reach are offered
     * by {@link #drainRest} when the caller's own walk runs dry. A segment is walked no deeper than the rows nearer than the candidates
     * the caller actually admits, which is at most what that scan cost before the cut.
     */
    void deepenTo(final float score, final int step, final SegmentHitConsumer out) {
      for (int s = 0; s < segments.length; s++) {
        while (full[s] && !drained[s] && searchers[s] != null && lowest[s] > score) {
          if (guard != null)
            guard.check();
          final SearchResult result = searchers[s].resume(step, step);
          walks++;
          hand(s, result, step, out);
        }
      }
    }

    /**
     * Offers every acceptable vector the walks of a segment cut short did not hand over, scored on the walk's scale (exactly on the
     * vectors stored inline, or by the caller's scorer): the scan the buffer would have been given had the vectors never been cut out
     * of it. Checks the guard periodically, as the buffer's scan does.
     */
    void drainRest(final SegmentHitConsumer out) {
      VectorFloat<?> scratch = null;
      int scanned = 0;
      for (int s = 0; s < segments.length; s++) {
        if (drained[s])
          continue;
        drained[s] = true;
        final int[] ids = segments[s].loaded.ordinalToVectorId();
        final BitSet seen = new BitSet(ids.length);
        for (int i = 0; i < offeredCount[s]; i++)
          seen.set(offered[s][i]);
        // Skipped only when the walks handed over every ordinal. A walk that ran dry (a short page) proves nothing more: JVector
        // drops for good a node that scores exactly as the worst row of a full page, and never reaches a node no edge leads to.
        // One never walked (a search with no graph to walk) is scanned whole
        if (seen.nextClearBit(0) >= ids.length)
          continue;
        if (searchers[s] == null)
          searchers[s] = segments[s].pool.borrow(segments[s].loaded.graph(), EPOCH);
        final OnDiskGraphIndex.View view = (OnDiskGraphIndex.View) searchers[s].getView();
        if (scratch == null && scorer == null)
          scratch = VTS.createFloatVector(query.length());
        for (int ordinal = seen.nextClearBit(0); ordinal < ids.length; ordinal = seen.nextClearBit(ordinal + 1)) {
          if (guard != null)
            guard.checkPeriodically(++scanned);
          final int id = ids[ordinal];
          if (id < 0 || !liveVectorId.test(id) || coveredByMain.test(id))
            continue;
          // Resolved once, for the allow-list and for the row
          final RID rid = ridOfVectorId.apply(id);
          if (rid == null || (allowedRIDs != null && !allowedRIDs.contains(rid)))
            continue;
          final float score;
          if (scorer != null)
            score = scorer.score(id);
          else {
            view.getVectorInto(ordinal, scratch, 0);
            score = similarity.compare(query, scratch);
          }
          if (Float.isNaN(score))
            continue;
          handed++;
          out.accept(id, rid, score);
        }
      }
    }

    /** Whether a segment's walk is still cut at its depth: a deeper walk could have offered more of it. */
    boolean cutShort() {
      for (int s = 0; s < segments.length; s++)
        if (full[s] && !drained[s])
          return true;
      return false;
    }

    /** Vectors offered so far, by the walks and the scan. */
    int handed() {
      return handed;
    }

    /** Segment walks performed, a first walk and each resumption counting one. */
    int walks() {
      return walks;
    }

    private void hand(final int s, final SearchResult result, final int asked, final SegmentHitConsumer out) {
      final SearchResult.NodeScore[] nodes = result.getNodes();
      full[s] = nodes.length >= asked;
      final int[] ids = segments[s].loaded.ordinalToVectorId();
      int[] list = offered[s];
      if (list == null)
        list = offered[s] = new int[Math.max(16, nodes.length)];
      for (final SearchResult.NodeScore hit : nodes) {
        if (offeredCount[s] == list.length)
          list = offered[s] = Arrays.copyOf(list, list.length * 2);
        list[offeredCount[s]++] = hit.node;
        if (hit.score < lowest[s])
          lowest[s] = hit.score;
        // Walked, so neither offered again by the scan nor counted as a row unless the filter accepts it now: a resumption hands back
        // results a previous pass kept aside, judged against the filter as it stood then. A row the caller's scorer cannot score is
        // walked too, at the floor, and never offered (the scan would score it NaN and skip it as well)
        if (!accepts(ids, hit.node) || (scorer != null && LSMVectorIndex.isUnreadableNodeScore(hit.score)))
          continue;
        handed++;
        final int id = ids[hit.node];
        out.accept(id, ridOfVectorId.apply(id), hit.score);
      }
    }

    /**
     * Hands every searcher back to its segment's pool, or discards them all when the search did not complete: a walk stopped halfway
     * must not be handed to the next query.
     */
    void close(final boolean completed) {
      for (int s = 0; s < segments.length; s++) {
        final GraphSearcher searcher = searchers[s];
        if (searcher == null)
          continue;
        searchers[s] = null;
        if (!completed)
          segments[s].pool.discard(searcher);
        else
          segments[s].pool.release(searcher, segments[s].loaded.graph(), EPOCH);
      }
    }
  }
}
