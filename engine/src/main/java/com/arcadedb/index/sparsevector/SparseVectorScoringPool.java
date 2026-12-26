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
import com.arcadedb.database.TransactionContext;
import com.arcadedb.index.IndexException;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.utility.DedicatedThreadPool;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Level;

/**
 * JVM-wide dedicated executor for per-segment parallel scoring of {@code LSM_SPARSE_VECTOR}
 * top-K queries. Lazy singleton; daemon threads, so the JVM exits cleanly even if no caller
 * ever invokes {@link #close()}.
 * <p>
 * <b>Why a dedicated pool, not {@code QueryEngineManager}'s.</b> Sparse-vector scoring tasks
 * are fine-grained: each task scores a few thousand postings against the query in tens of
 * milliseconds. Long-running graph algorithms (PageRank, connected components) run for seconds
 * on the same {@code QueryEngineManager} pool; mixing the two produces bad-neighbour latency
 * for both - scoring queries queue behind graph chunks, and graph algorithms queue behind
 * waves of scoring tasks. Isolating into its own pool sized for fast, frequent fan-out keeps
 * each workload's tail latency predictable.
 * <p>
 * <b>"No JDK common ForkJoinPool" rule.</b> The common pool is shared with user-supplied
 * scripts (Gremlin, Polyglot, custom SQL functions) and has no back-pressure; long-running
 * engine work there can starve user code, the JDK reference handler, and parallel GC. Sparse
 * scoring belongs here, not on {@code ForkJoinPool.commonPool()}. See
 * {@link com.arcadedb.query.QueryEngineManager} class javadoc for the full rule.
 * <p>
 * <b>Graceful degradation.</b> The queue is bounded; on saturation the rejection handler runs
 * the task inline on the submitter's thread instead of throwing, so a scoring fan-out facing a
 * saturated pool degrades to single-threaded execution per chunk - loses parallelism, but always
 * returns a correct top-K. The fallback count is exposed via {@link #getPoolStats()} so
 * dashboards can surface saturation.
 * <p>
 * <b>Two kinds of work land here (#4085).</b> {@code SQLFunctionVectorSparseNeighbors} fans out
 * per-bucket {@code topK} calls when a query targets multiple buckets (partitioned types, or types
 * with multiple physical buckets), and {@link PaginatedSparseVectorEngine#topK} splits a single
 * index's traversal into RID ranges. The two never nest: a fan-out already running on a worker will
 * not split again, which {@link #isPoolThread()} enforces, because a nested fan-out on a bounded
 * queue deadlocks rather than degrading.
 * <p>
 * <b>Range splitting is not free, which is why it is adaptive.</b> Each range prunes against its own
 * top-K watermark instead of the global one, so it does more work than its share - about 1.9x total
 * CPU for an 8-way split on a learned-sparse corpus. A query claims the workers it wants up front
 * ({@link #tryReserveWorkers(int)}), and the claim is refused once the queries already in flight can
 * keep the pool's worth of threads busy by themselves. Measured on an 18-worker box at 500k
 * documents: one client 13.7 -> 3.1 ms p50 with every query split, four clients 13.6 -> 4.1 ms and
 * throughput up 61%, sixteen clients within 5% of serial throughput with 2 queries out of 8289
 * split. So the split shows up when there are cores going spare and steps out of the way when there
 * are not. The pool is sized
 * through the {@link GlobalConfiguration#SPARSE_VECTOR_SCORING_POOL_THREADS} / {@code _QUEUE_SIZE}
 * knobs, and the split through {@code SPARSE_VECTOR_SCORING_MAX_PARTITIONS} /
 * {@code _MIN_POSTINGS_FOR_PARTITIONING}.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public final class SparseVectorScoringPool extends DedicatedThreadPool {

  /** How long a wait for a task of the pool lasts before the bound of the command is read again, see {@link #awaitGuarded}. */
  private static final long GUARDED_WAIT_SLICE_MS = 50;

  // Lazy-init via the initialization-on-demand holder idiom. The pool only allocates its
  // ThreadPoolExecutor when something actually calls {@link #getInstance()} - which today is
  // either the server-side {@link com.arcadedb.server.monitor.PoolMetrics} binder (when a
  // server starts), or a future caller in PaginatedSparseVectorEngine.topK once #4085 wires
  // the dispatch. Embedded JVMs that never touch sparse vectors pay zero allocations for this
  // class. The holder class is not loaded until the {@code getInstance} call inside
  // {@link Holder} runs, which the JLS guarantees is thread-safe and at-most-once.
  private static final class Holder {
    static final SparseVectorScoringPool INSTANCE = new SparseVectorScoringPool();
  }

  /**
   * How much caller-side concurrency is treated as enough to keep the pool busy without help:
   * splitting stops once {@code inFlightQueries * this > poolSize}, i.e. at half the pool's worth of
   * concurrent queries.
   * <p>
   * A literal rather than a setting, deliberately. It shapes only the middle of the range - an
   * operator who wants splitting off, or always on, already has
   * {@link GlobalConfiguration#SPARSE_VECTOR_SCORING_MAX_PARTITIONS} for both - so exposing it would
   * add a knob that is hard to reason about and easy to set wrongly. Measured at 1, 4 and 16
   * concurrent clients on an 18-worker pool: full split when idle, still a 61% throughput gain at
   * four, and within 5% of serial at sixteen. If a machine is found where that shape is wrong, this
   * is the number to revisit, and it is named so it can be found.
   */
  private static final int CALLER_LOAD_GATE_FACTOR = 2;

  /**
   * How far the ranges of concurrently forced splits may oversubscribe the pool before the setting is
   * assumed to be working against the query that asked for it.
   * <p>
   * Mechanistic rather than a client count: {@code inFlight * partitions} ranges competing for
   * {@code ceiling} workers is when a query's own ranges start queueing behind its neighbours', which
   * is what turns the split from a latency win into a latency loss. Two independent harnesses put the
   * crossover at this factor - between 4 and 8 clients forcing 8 ranges on 18 workers, and around 4
   * clients forcing 8 on 12 - and it is a rough shape rather than a prediction, which is why it drives
   * only a log line and never a decision. The crossover itself is hardware and workload specific and
   * is deliberately not quoted in the setting's documentation.
   */
  private static final int SELF_DEFEATING_OVERSUBSCRIPTION = 2;

  /**
   * Marks a thread as belonging to this pool. Read by {@link #isPoolThread()} to stop a fan-out
   * from nesting inside another one, which on a pool with a bounded queue is a deadlock rather
   * than a slowdown: the outer tasks occupy every worker and block waiting on inner tasks that sit
   * in the queue with nobody left to run them. The caller-runs rejection policy does not save it,
   * because the queue accepts long before it rejects.
   * <p>
   * Set on the worker itself rather than per task so it survives whatever the task does, and so a
   * task that spawns further work inherits nothing it should not.
   */
  private static final ThreadLocal<Boolean> POOL_THREAD = new ThreadLocal<>();

  /** Workers claimed by in-flight range fan-outs; see {@link #tryReserveWorkers(int)}. */
  private final AtomicInteger reservedWorkers         = new AtomicInteger();
  /** Caller-thread top-K calls in flight JVM-wide, split or not; see {@link #queryStarted()}. */
  private final AtomicInteger inFlightQueries         = new AtomicInteger();
  /** Top-K calls running on a worker, i.e. the per-bucket fan-out. Occupy capacity, never split. */
  private final AtomicInteger poolThreadQueries       = new AtomicInteger();
  /** Cumulative queries that were split into RID ranges rather than run on the caller thread. */
  private final AtomicLong    splitQueries            = new AtomicLong();
  private final AtomicLong    lastExplicitSplitWarnMs = new AtomicLong(0L);

  private SparseVectorScoringPool() {
    // Pool construction, the counted-and-throttled saturation warning and the PoolStats all come from
    // DedicatedThreadPool (issue #6324, item 4). Caller-runs rather than a RejectedExecutionException: the
    // alternative would force every caller to implement a fallback path of its own, which is more error-prone than
    // doing it once, and a fan-out that degrades to single-threaded still returns a correct top-K.
    super("ArcadeDB-SparseVectorScorer-", resolveThreads(), resolveQueueSize(), SaturationPolicy.CALLER_RUNS,
        (body, name) -> new Thread(() -> {
          POOL_THREAD.set(Boolean.TRUE);
          body.run();
        }, name), "Sparse-vector scoring pool",
        "the fan-out degrades to single-threaded per chunk but still returns a correct top-K",
        GlobalConfiguration.SPARSE_VECTOR_SCORING_POOL_THREADS, GlobalConfiguration.SPARSE_VECTOR_SCORING_QUEUE_SIZE);
  }

  /**
   * 0 = auto-size to available cores (with a floor of {@link #DEFAULT_THREADS_FLOOR}). Any explicit positive value
   * wins, so an operator can pin the pool size to e.g. half the cores on a box that also runs Gremlin / Polyglot
   * scripts that compete for CPU. Negative values are coerced for safety; the configuration validator already rejects
   * them at GlobalConfiguration parse time, but the coercion here makes test-side bypasses safe too.
   * <p>
   * A negative configured value silently falling back to a default is exactly the kind of misconfiguration that hides
   * bad sizing, so it is reported at WARNING and an operator whose setting did not stick sees something. Static
   * because it is an argument to the super constructor, and so runs before there is a pool to log against.
   */
  private static int resolveThreads() {
    final int configuredThreads = GlobalConfiguration.SPARSE_VECTOR_SCORING_POOL_THREADS.getValueAsInteger();
    if (configuredThreads < 0)
      LogManager.instance().log(SparseVectorScoringPool.class, Level.WARNING,
          "Sparse-vector scoring pool: negative configured thread count (%d), falling back to auto-size (max(%d, cores))",
          configuredThreads, DEFAULT_THREADS_FLOOR);
    return autoSizeThreads(configuredThreads);
  }

  /** The queue counterpart of {@link #resolveThreads()}, reporting a configured value that did not stick the same way. */
  private static int resolveQueueSize() {
    final int configuredQueueSize = GlobalConfiguration.SPARSE_VECTOR_SCORING_QUEUE_SIZE.getValueAsInteger();
    if (configuredQueueSize < 0)
      LogManager.instance().log(SparseVectorScoringPool.class, Level.WARNING,
          "Sparse-vector scoring pool: negative configured queue size (%d), falling back to default %d",
          configuredQueueSize, DEFAULT_QUEUE_SIZE);
    return queueSizeOrDefault(configuredQueueSize);
  }

  public static SparseVectorScoringPool getInstance() {
    return Holder.INSTANCE;
  }

  /**
   * True when the calling thread sits in a transaction on {@code databasePath} that has already modified pages.
   * <p>
   * Such a query must not be split, whether into RID ranges by the engine or into one search per bucket by the SQL
   * function. A worker resolves its page reads through its own transaction
   * context, so it sees committed pages only - it cannot see what the caller's open transaction has
   * written but not committed. That is invisible for the usual read-only query, and wrong for the
   * one that matters: a {@code put} heavy enough to trigger a memtable flush writes a whole new
   * segment inside the caller's transaction, and a query issued later in that same transaction has
   * to score it. Staying serial in that case costs a query that was already paying for a flush
   * nothing measurable, and removes the whole class of "sees stale data inside its own transaction"
   * bug. The same holds for records: a group key resolved on a worker reads the committed record, never the
   * caller's pending or updated one, so a grouped search would bucket the transaction's own rows under the wrong group
   * (issue #8002).
   */
  public static boolean callerHoldsUncommittedChanges(final String databasePath) {
    final DatabaseContext.DatabaseContextTL ctx = DatabaseContext.INSTANCE.getContextIfExists(databasePath);
    if (ctx == null)
      return false;
    // Every transaction on the stack, not just the innermost. begin() on an already-active
    // transaction pushes a nested one, so a caller can sit in a fresh inner transaction with no
    // changes of its own while an outer one holds modified pages. Asking only the innermost would
    // report "clean" and let the query split, and the workers - reading committed pages through a
    // context of their own - would silently not see the outer transaction's writes. That is the
    // exact class of bug this guard exists to remove, so it has to look at all of them.
    for (int i = 0; i < ctx.transactions.size(); i++) {
      final TransactionContext tx = ctx.transactions.get(i);
      if (tx != null && tx.isActive() && tx.hasChanges())
        return true;
    }
    return false;
  }

  /**
   * True when the calling thread is one of this pool's workers, i.e. when it is already executing a
   * fan-out task. Callers use it to refuse to fan out again - see {@link #POOL_THREAD}. Also true on
   * a thread that ran a task inline through the caller-runs policy only if that thread is itself a
   * worker; a plain caller running a rejected task stays a non-pool thread, which is correct: it has
   * a whole worker's worth of nothing else to do.
   */
  public static boolean isPoolThread() {
    return Boolean.TRUE.equals(POOL_THREAD.get());
  }

  /**
   * Whether the queries already in flight on caller threads can keep this pool's worth of threads
   * busy without any help, which is the point at which splitting stops paying for itself.
   * <p>
   * Deliberately the only place this comparison is written. Both the gate that refuses a split and
   * the warning that reports one granted anyway ask this question, and they have to agree by
   * construction rather than by two authors keeping two expressions in step.
   */
  private boolean callersAloneCanSaturate() {
    return inFlightQueries.get() * CALLER_LOAD_GATE_FACTOR > executor.getMaximumPoolSize();
  }

  /**
   * Claim up to {@code desired} workers for a range fan-out, returning how many were actually granted
   * (possibly 0). The caller must hand back exactly what it was granted with
   * {@link #releaseWorkers(int)}.
   * <p>
   * <b>Why a reservation instead of just reading how busy the pool is.</b> Splitting a query buys
   * latency by burning extra CPU - each range prunes against its own weaker watermark - so it is only
   * worth doing with capacity nobody else wants. Sizing that from {@link ThreadPoolExecutor#getActiveCount()}
   * looked sufficient and measured otherwise: at 16 concurrent clients on an 18-worker pool it still
   * split 57% of queries and gave up 14% of throughput, because every client samples an
   * instantaneously-idle pool at the same moment and they all decide to split. A reservation is a
   * claim rather than an observation, so the capacity a query is about to use is already gone from
   * the next query's view of it.
   */
  public int tryReserveWorkers(final int desired) {
    if (desired <= 0)
      return 0;
    final int ceiling = executor.getMaximumPoolSize();
    // Callers are the load the pool cannot see. A query runs on its caller's thread, so N concurrent
    // queries already occupy N threads before a single task is submitted, and getActiveCount() stays
    // near zero right up until the machine is full. Measured on an 18-worker box: at 16 concurrent
    // clients the pool looks idle at every sampling instant, splits a third of the queries anyway,
    // and gives up throughput for it. Refusing to split once the callers alone can keep the pool's
    // worth of threads busy is what makes the default safe under load, and it costs nothing when
    // idle - one caller against 18 workers splits all the way.
    if (callersAloneCanSaturate())
      return 0;
    // Work on the pool that never went through a reservation - the per-bucket fan-out submits
    // straight to the executor - still occupies workers, so it counts against what is grantable or a
    // split would oversubscribe against it.
    //
    // Counted rather than read from ThreadPoolExecutor.getActiveCount(), which looks like the
    // obvious source and is a trap: it takes the pool's main lock and walks the worker set, so every
    // query serializes on it. Measured at 16 concurrent clients, with splitting almost entirely
    // gated off, it cost 29% of throughput on its own - a decision path more expensive than the
    // decision. Two atomic reads do the same job.
    final int onPool = poolThreadQueries.get();
    while (true) {
      final int current = reservedWorkers.get();
      final int free = ceiling - current - onPool;
      if (free <= 0)
        return 0;
      final int grant = Math.min(desired, free);
      if (reservedWorkers.compareAndSet(current, current + grant))
        return grant;
    }
  }

  /**
   * Registers a sparse-vector top-K as in flight, whatever shape it ends up taking. Callers must
   * pair it with {@link #queryFinished()}. Counting queries rather than tasks is the point: the
   * concurrency that matters for the split decision arrives on caller threads, which never touch
   * this pool unless a query decides to fan out.
   * <p>
   * <b>Queries already running on a worker are counted separately.</b> The per-bucket fan-out submits
   * one {@code topK} per bucket, so a single user query against an 8-bucket type would otherwise
   * register as eight and trip the load gate for unrelated queries on an otherwise quiet box. Those
   * eight are real load, but of a different kind: they occupy workers, which
   * {@link #tryReserveWorkers(int)} subtracts from what it can grant, whereas the caller-thread count
   * measures the load nothing else can see. Splitting the two keeps each honest. The pairing stays
   * symmetric either way, since a thread's pool membership never changes.
   */
  public void queryStarted() {
    if (isPoolThread())
      poolThreadQueries.incrementAndGet();
    else
      inFlightQueries.incrementAndGet();
  }

  public void queryFinished() {
    if (isPoolThread())
      poolThreadQueries.decrementAndGet();
    else
      inFlightQueries.decrementAndGet();
  }

  /** Sparse-vector top-K calls currently executing across the JVM. Test and diagnostics hook. */
  public int getInFlightQueries() {
    return inFlightQueries.get();
  }

  /**
   * Records that a query was split into RID ranges. Counted here rather than only per index so an
   * operator can tell "nothing is splitting" apart from "nothing is querying" - the two look
   * identical on the pool's own gauges, since a query that stays serial never touches this pool.
   */
  public void querySplit() {
    splitQueries.incrementAndGet();
  }

  /** Cumulative queries split into RID ranges since JVM start. */
  public long getSplitQueryCount() {
    return splitQueries.get();
  }

  /**
   * Throttled WARNING for a split that only happened because an operator configured an explicit
   * partition count, at a moment the adaptive default would have refused it.
   * <p>
   * Behaviour is unchanged - an explicit setting is a deliberate "do not throttle me" and is still
   * honoured. The point is that the setting is JVM-wide and long-lived, so whoever configured it
   * months ago is rarely the person watching latency today; without a signal, the trade it makes
   * (throughput for latency, under exactly the load where that hurts) is invisible. Same 60-second
   * throttle as the saturation warning, so a busy server gets one nudge rather than a stream.
   */
  public void warnExplicitSplitUnderLoad(final int partitions) {
    final int ceiling = executor.getMaximumPoolSize();
    final int inFlight = inFlightQueries.get();
    // Two independent reasons to speak, and the contention one alone is not enough.
    //
    // callersAloneCanSaturate is "the adaptive default would have refused this", asked through the
    // same predicate the gate uses rather than a copy of it, so tuning the gate cannot make this
    // warning lie. But it only trips once callers alone could keep the pool busy - half the pool's
    // worth of queries - and the measured point where a forced split starts making the FORCING
    // query slower arrives earlier than that. On an 18-thread pool the gate needs 10 queries in
    // flight; the crossover sat between 4 and 8. So a purely contention-based trigger stays silent
    // through the region where the setting has already turned against the person who set it.
    final boolean wouldHaveBeenRefused = callersAloneCanSaturate();
    final boolean defeatsItself =
        (long) inFlight * partitions > (long) ceiling * SELF_DEFEATING_OVERSUBSCRIPTION;
    if (!wouldHaveBeenRefused && !defeatsItself)
      return;
    final long now = System.currentTimeMillis();
    final long last = lastExplicitSplitWarnMs.get();
    if (now - last > WARN_THROTTLE_INTERVAL_MS && lastExplicitSplitWarnMs.compareAndSet(last, now))
      LogManager.instance().log(this, Level.WARNING,
          "Sparse-vector top-K split into %d ranges by an explicit %s=%d with %d queries in flight (including this one) on a "
              + "%d-thread pool. The adaptive default (0) would have kept this query on its caller thread, and past a handful of "
              + "concurrent queries a forced split stops helping anything at all: measured at 16 concurrent clients on an 18-thread "
              + "pool, a forced 8-way split returned 0.52x the throughput of no split, a median 1.85x worse AND a p99 2.5x worse, for "
              + "1.9x the CPU per query. There is no regime above light concurrency where this setting wins - not median, not "
              + "throughput, not tail. Set %s=0 to let the engine decide per query.",
          partitions, GlobalConfiguration.SPARSE_VECTOR_SCORING_MAX_PARTITIONS.getKey(),
          GlobalConfiguration.SPARSE_VECTOR_SCORING_MAX_PARTITIONS.getValueAsInteger(), inFlight, ceiling,
          GlobalConfiguration.SPARSE_VECTOR_SCORING_MAX_PARTITIONS.getKey(),
          GlobalConfiguration.SPARSE_VECTOR_SCORING_MAX_PARTITIONS.getKey());
  }

  /**
   * Claim for an operator who configured an explicit partition count: granted whether or not the pool
   * is busy, but never beyond what the pool can actually hold.
   * <p>
   * Saturates at the pool ceiling rather than adding blindly. An explicit setting means "do not
   * throttle me", and it still does not - the caller splits into the ranges it asked for whatever
   * this returns, including 0. What it must not do is <i>claim</i> capacity that does not exist: the
   * count is what every other query's gate reads, and a query recording four times the pool's worth
   * of workers would stop every concurrent query from splitting for its whole duration, far beyond
   * the contention it actually causes. Past the ceiling the extra ranges are queued, not running, so
   * counting them would describe parallelism the machine is not providing.
   *
   * @return the number actually recorded, which the caller must hand back with
   *         {@link #releaseWorkers(int)} - not the number it asked for.
   */
  public int reserveWorkers(final int count) {
    if (count <= 0)
      return 0;
    final int ceiling = executor.getMaximumPoolSize();
    while (true) {
      final int current = reservedWorkers.get();
      final int granted = Math.min(count, ceiling - current);
      if (granted <= 0)
        return 0;
      if (reservedWorkers.compareAndSet(current, current + granted))
        return granted;
    }
  }

  /** Hands back workers claimed through {@link #tryReserveWorkers} / {@link #reserveWorkers}. */
  public void releaseWorkers(final int count) {
    if (count > 0)
      reservedWorkers.addAndGet(-count);
  }

  /** Workers currently claimed by in-flight range fan-outs. Test and diagnostics hook. */
  public int getReservedWorkers() {
    return reservedWorkers.get();
  }

  /**
   * Runs every task and returns their answers in the same order: the per-bucket searches of a multi-bucket fan-out (#4085)
   * and the per-bucket document-frequency counts an IDF search needs. A single task runs on the calling thread: there is no
   * parallelism to gain and no pool dispatch to pay for. So does every task when {@code serial} is set, for a caller whose
   * transaction a worker could not see, and when the caller already is a worker ({@link #isPoolThread()}), which must not
   * fan out again.
   * <p>
   * Per-bucket indexes are independent: different buckets contain disjoint RID ranges, so the tasks share no mutable state
   * and need no coordination. Each is submitted to this pool; its CallerRuns rejection policy guarantees the call always
   * completes - worst case it runs inline on the submitter thread, which is exactly the serial fallback. On whatever thread it
   * lands, a task runs as the user bound to the calling thread ({@link CallerUser}).
   */
  public static <T> List<T> runAll(final DatabaseInternal database, final List<Callable<T>> tasks, final boolean serial) {
    return runAll(database, tasks, serial, WorkGuard.forCommandDeadline(null));
  }

  /**
   * {@link #runAll(DatabaseInternal, List, boolean)} whose wait for the tasks also ends with the abort of {@code guard}: the
   * wait is cut in slices of {@link #GUARDED_WAIT_SLICE_MS} and the guard is read between two of them, so a command whose
   * deadline has passed or whose statement was terminated stops waiting for tasks queued behind other work of the pool. The
   * tasks that have not started are dropped and the ones running stop at their own next check of the same bound.
   */
  public static <T> List<T> runAll(final DatabaseInternal database, final List<Callable<T>> tasks, final boolean serial,
      final WorkGuard guard) {
    final List<T> out = new ArrayList<>(tasks.size());
    if (serial || tasks.size() <= 1 || isPoolThread()) {
      for (final Callable<T> task : tasks) {
        try {
          out.add(task.call());
        } catch (final RuntimeException e) {
          throw e;
        } catch (final Exception e) {
          throw new IndexException("Sparse-vector fan-out task failed", e);
        }
      }
      return out;
    }

    final ExecutorService pool = getInstance().getExecutorService();
    final List<Future<T>> futures = new ArrayList<>(tasks.size());
    for (final Callable<T> task : tasks)
      futures.add(pool.submit(CallerUser.bind(database, task)));
    // Drain ALL futures even when one fails: a partial drain leaves the still-running tasks
    // contending for index I/O after the caller has moved on. Collect the per-future errors,
    // attach the rest as suppressed, then throw the first. On interrupt, cancel outstanding work
    // so we do not pay for compute we will never observe.
    // <p>
    // Single deadline across the whole fan-out: caps the total wall-clock at
    // SPARSE_VECTOR_SCORING_TIMEOUT_SECONDS regardless of bucket count. A per-future timeout
    // would let N wedged buckets accumulate up to N * timeoutSeconds before the caller sees an
    // error (e.g. 16 buckets * 30s = 8-minute hang for a deadlocked compaction). The deadline
    // approach keeps the worst case at a single timeoutSeconds. timeoutSeconds <= 0 disables
    // the deadline entirely (untimed gets); not recommended in production.
    final int timeoutSeconds = GlobalConfiguration.SPARSE_VECTOR_SCORING_TIMEOUT_SECONDS.getValueAsInteger();
    final long deadlineNs = timeoutSeconds > 0
        ? System.nanoTime() + TimeUnit.SECONDS.toNanos(timeoutSeconds)
        : Long.MAX_VALUE;
    final List<Throwable> errors = new ArrayList<>();
    // The abort of the command's guard, from whichever task met it first: it is what the caller sees, whatever else failed
    RuntimeException abort = null;
    for (final Future<T> f : futures) {
      try {
        // The shared deadline bounds the wait, as the guard does; a future that is done is collected whatever either says
        out.add(awaitGuarded(f, deadlineNs, timeoutSeconds > 0, guard));
      } catch (final RuntimeException e) {
        if (WorkGuard.isAbort(e))
          // Not interrupted: a running task is stopped by the same bound at its next check, and an interrupt reaching a
          // thread in the middle of a file read is not a way to stop it
          for (final Future<?> other : futures)
            other.cancel(false);
        throw e;
      } catch (final InterruptedException ie) {
        Thread.currentThread().interrupt();
        for (final Future<?> other : futures)
          other.cancel(true);
        throw abortOr(abort, new IndexException("Interrupted during sparse-vector fan-out", ie));
      } catch (final TimeoutException te) {
        // Cancel every still-pending future so the pool stops working on results we will not
        // observe. The cancelled-from-the-pool task may still throw an InterruptedException
        // inside its IO; we don't await those (cancel(true) returns immediately).
        for (final Future<?> other : futures)
          other.cancel(true);
        throw abortOr(abort, new IndexException("Sparse-vector fan-out timed out after "
            + timeoutSeconds + "s (configurable via "
            + GlobalConfiguration.SPARSE_VECTOR_SCORING_TIMEOUT_SECONDS.getKey() + ")", te));
      } catch (final ExecutionException ee) {
        final Throwable cause = ee.getCause() != null ? ee.getCause() : ee;
        // isAbort only accepts runtime exceptions
        if (abort == null && WorkGuard.isAbort(cause))
          abort = (RuntimeException) cause;
        else
          errors.add(cause);
      }
    }
    if (abort != null) {
      for (final Throwable error : errors)
        abort.addSuppressed(error);
      throw abort;
    }
    if (!errors.isEmpty()) {
      final Throwable first = errors.getFirst();
      final RuntimeException toThrow = first instanceof RuntimeException re ? re
          : new IndexException("Sparse-vector fan-out failed", first);
      for (int i = 1; i < errors.size(); i++)
        toThrow.addSuppressed(errors.get(i));
      throw toThrow;
    }
    return out;
  }

  /**
   * What a failing wait throws: the abort of the command's guard when a task already met it, with {@code failure} kept as its
   * suppressed exception, so the caller sees the abort and not the scoring failure that came after it; {@code failure}
   * itself otherwise.
   */
  static RuntimeException abortOr(final RuntimeException abort, final RuntimeException failure) {
    if (abort == null)
      return failure;
    abort.addSuppressed(failure);
    return abort;
  }

  /**
   * Waits for {@code future} until it is done, the shared fan-out deadline passes or {@code guard} aborts, whichever comes
   * first. The wait is cut in slices of {@link #GUARDED_WAIT_SLICE_MS}, so a task that sits in the queue behind other work of
   * the pool does not keep its caller past the bound of the command. A future that is already done is collected whatever the
   * deadline says: nothing is outstanding, so a timeout would be reported for nothing.
   *
   * @param bounded whether {@code deadlineNs} (a {@link System#nanoTime()} value) applies
   *
   * @throws TimeoutException the shared deadline passed before the future was done
   */
  static <T> T awaitGuarded(final Future<T> future, final long deadlineNs, final boolean bounded, final WorkGuard guard)
      throws InterruptedException, ExecutionException, TimeoutException {
    final long sliceNs = TimeUnit.MILLISECONDS.toNanos(GUARDED_WAIT_SLICE_MS);
    while (!future.isDone()) {
      guard.check();
      // A slice never outlasts the command's own deadline, so the wait ends when it passes, not up to a slice later
      long waitNs = Math.min(sliceNs, TimeUnit.MILLISECONDS.toNanos(Math.max(1L, guard.millisToDeadline())));
      if (bounded) {
        final long remainingNs = deadlineNs - System.nanoTime();
        if (remainingNs <= 0L)
          throw new TimeoutException("deadline elapsed before draining future");
        waitNs = Math.min(waitNs, remainingNs);
      }
      try {
        return future.get(waitNs, TimeUnit.NANOSECONDS);
      } catch (final TimeoutException slice) {
        // not done yet: the next pass reads the guard and the shared deadline again
      }
    }
    return future.get();
  }

}
