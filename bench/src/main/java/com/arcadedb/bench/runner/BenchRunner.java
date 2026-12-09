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
package com.arcadedb.bench.runner;

import com.arcadedb.bench.model.CaseResult;
import com.arcadedb.bench.model.Metric;
import com.arcadedb.bench.workload.Scale;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import java.util.function.Predicate;

/**
 * Runs the cases of a workload: prepare, warm-ups (discarded), then the measured repetitions. A failing or timed-out case is
 * recorded and the run goes on with the next case. A workload that declares its own repetitions or warm-ups
 * ({@link Workload#reps()}, {@link Workload#warmup()}) runs those instead of the run's, and its cases record them.
 * <p>
 * Each step has its own timeout: {@code prepare} (which may load the data set) is bounded by the prepare timeout, and every
 * warm-up and repetition by the step timeout. An optional case cap bounds the whole case, as a hang detector over the sum. A
 * single deadline over the whole case would make a workload whose repetitions are each well inside the limit time out only
 * because it has many of them (#12839).
 */
public final class BenchRunner {
  private final int      reps;
  private final int      warmup;
  private final Duration stepTimeout;
  private final Duration prepareTimeout;
  // zero = no cap over the whole case
  private final Duration caseTimeout;
  private final Duration interruptGrace;

  /** The wall clock stepping this far ahead of the monotonic one during a case means the host slept or was suspended. */
  private static final long HOST_NOT_QUIET_MILLIS = 1000;

  /** The two clocks read at the start and end of each case; replaceable so a test can fake a sleeping host. */
  record ClockPair(LongSupplier wallMillis, LongSupplier monoNanos) {
    static final ClockPair SYSTEM = new ClockPair(System::currentTimeMillis, System::nanoTime);
  }

  private final ClockPair clocks;

  private static final String WORKER_STILL_RUNNING = "teardown skipped: worker still running";

  /** The name of the thread that watches a case's worker for a stall; it never outlives its case. */
  static final String WATCHDOG_THREAD = "bench-stall-watchdog";
  /** A worker whose stack and {@link Progress} have not changed for this long is stalled: the server gets a thread dump. */
  private static final Duration STALL_THRESHOLD = Duration.ofSeconds(40);
  private static final Duration STALL_PERIOD    = Duration.ofSeconds(5);
  /** The most thread dumps of one run: the watchdog lives as long as the runner, which serves the whole run. */
  private static final int      MAX_DUMPS       = 3;
  /** How long the end of a case waits for a thread dump the watchdog is taking. */
  private static final Duration DUMP_GRACE      = Duration.ofSeconds(30);

  private Duration                stallPeriod = STALL_PERIOD;
  private StallWatchdog           watchdog;
  // the worker of the running case and the guard dumps go through; read by the watchdog thread
  private volatile Thread         worker;
  private volatile ServerGuard    dumpGuard;

  // set by runCase for run(), on the caller's thread
  private boolean lastWorkerStopped = true;
  // the case whose worker outlived its timeout: it still loads the host, so no later case of any workload is measured
  private String  abandoned;

  /** {@code stepTimeout} bounds prepare and every warm-up and repetition; the case as a whole has no cap. */
  public BenchRunner(final int reps, final int warmup, final Duration stepTimeout) {
    this(reps, warmup, stepTimeout, stepTimeout, Duration.ZERO);
  }

  /**
   * @param stepTimeout    the limit of each warm-up and each measured repetition
   * @param prepareTimeout the limit of {@code prepare}, which may load the data set
   * @param caseTimeout    the limit of the whole case, prepare included; {@link Duration#ZERO} for none
   */
  public BenchRunner(final int reps, final int warmup, final Duration stepTimeout, final Duration prepareTimeout,
      final Duration caseTimeout) {
    this(reps, warmup, stepTimeout, prepareTimeout, caseTimeout, Duration.ofSeconds(5));
  }

  BenchRunner(final int reps, final int warmup, final Duration stepTimeout, final Duration interruptGrace) {
    this(reps, warmup, stepTimeout, stepTimeout, Duration.ZERO, interruptGrace);
  }

  BenchRunner(final int reps, final int warmup, final Duration stepTimeout, final Duration prepareTimeout,
      final Duration caseTimeout, final Duration interruptGrace) {
    this(reps, warmup, stepTimeout, prepareTimeout, caseTimeout, interruptGrace, ClockPair.SYSTEM);
  }

  BenchRunner(final int reps, final int warmup, final Duration stepTimeout, final Duration prepareTimeout,
      final Duration caseTimeout, final Duration interruptGrace, final ClockPair clocks) {
    if (reps < 1)
      throw new IllegalArgumentException("reps must be at least 1, got " + reps);
    if (warmup < 0)
      throw new IllegalArgumentException("warmup must not be negative, got " + warmup);
    if ((stepTimeout.isZero() || stepTimeout.isNegative()))
      throw new IllegalArgumentException("step timeout must be positive, got " + stepTimeout);
    if ((prepareTimeout.isZero() || prepareTimeout.isNegative()))
      throw new IllegalArgumentException("prepare timeout must be positive, got " + prepareTimeout);
    if (caseTimeout.isNegative())
      throw new IllegalArgumentException("case timeout must not be negative (zero = no cap), got " + caseTimeout);
    this.reps = reps;
    this.warmup = warmup;
    this.stepTimeout = stepTimeout;
    this.prepareTimeout = prepareTimeout;
    this.caseTimeout = caseTimeout;
    this.interruptGrace = interruptGrace;
    this.clocks = clocks;
    this.watchdog = newWatchdog(STALL_THRESHOLD);
  }

  /** Shorter stall timing for a test; the dump budget starts afresh. */
  void stallTiming(final Duration period, final Duration threshold) {
    this.stallPeriod = period;
    this.watchdog = newWatchdog(threshold);
  }

  private StallWatchdog newWatchdog(final Duration threshold) {
    return new StallWatchdog(() -> {
      final Thread t = worker;
      return t == null ? new StackTraceElement[0] : t.getStackTrace();
    }, Progress::count, System::nanoTime, threshold, MAX_DUMPS, n -> {
      final ServerGuard g = dumpGuard;
      try {
        return g != null && g.threadDump(n);
      } catch (final RuntimeException e) {
        System.err.println("warning: thread dump " + n + " of the server under test failed: " + describe(e));
        return false;
      }
    });
  }

  /** The step the worker is in, when it started and how long it may take; replaced by the worker as it moves on. */
  private record Step(String name, long startNanos, long timeoutNanos) {
    long overdueNanos(final long now) {
      return now - startNanos - timeoutNanos;
    }
  }

  public List<CaseResult> run(final Workload w, final WorkloadContext ctx, final Predicate<String> caseFilter) {
    return run(w, ctx, caseFilter, done -> {
    });
  }

  /**
   * As {@link #run(Workload, WorkloadContext, Predicate)}, and after every case (once its teardown is done) hands {@code onCase}
   * an immutable copy of this workload's results so far, so a caller can persist them while the run goes on.
   */
  public List<CaseResult> run(final Workload w, final WorkloadContext ctx, final Predicate<String> caseFilter,
      final Consumer<List<CaseResult>> onCase) {
    return run(w, ctx, null, caseFilter, onCase);
  }

  /**
   * As {@link #run(Workload, WorkloadContext, Predicate, Consumer)}, and before every case after the first asks {@code guard}
   * (null = no check) whether the server is still alive. A dead server amends the case it died in (a failed or timed-out case
   * gets {@code "server died: <reason>; "} before its error, an ok one a {@code serverDied} note), hands {@code onCase} the
   * amended list and is restarted; the next case gets a {@code serverRestarted} note. A second death, or a restart that fails,
   * records every remaining case of the workload as not run.
   * <p>
   * With a guard, a watchdog samples the stack of each case's worker every 5 s; a stack unchanged for 40 s while no
   * {@link Progress} is made (no latency sample recorded, no new step) asks the guard for a thread dump of the server (at most 3
   * per run), and the case gets a {@code stallDumps} note with the number taken during it.
   * A stall that gets no dump (a native image, a failed dump, the budget spent) is counted in a {@code stallsWithoutDump} note.
   */
  public List<CaseResult> run(final Workload w, final WorkloadContext ctx, final ServerGuard guard,
      final Predicate<String> caseFilter, final Consumer<List<CaseResult>> onCase) {
    final List<CaseResult> results = new ArrayList<>();
    dumpGuard = guard;
    WorkloadContext current = ctx;
    int deaths = 0;
    // why the remaining cases are not run; null while the workload goes on
    String stopped = null;
    for (final String caseName : w.cases(ctx.scale())) {
      if (caseFilter != null && !caseFilter.test(caseName))
        continue;
      boolean restarted = false;
      if (guard != null && stopped == null && !results.isEmpty() && abandoned == null
          && !Thread.currentThread().isInterrupted()) {
        final String reason = deathReason(guard);
        // a check cut short by an interrupt of the run says nothing about the server: the cases below are not started
        if (reason != null && !Thread.currentThread().isInterrupted()) {
          final int last = results.size() - 1;
          results.set(last, diedIn(results.get(last), reason));
          onCase.accept(List.copyOf(results));
          if (++deaths > 1)
            stopped = "not started: server died twice";
          else {
            try {
              current = guard.restart();
              restarted = true;
            } catch (final Throwable t) {
              stopped = "server restart failed: " + describe(t);
            }
          }
        }
      }
      CaseResult result;
      if (Thread.currentThread().isInterrupted())
        result = result(w, current, caseName, List.of(), CaseResult.Status.FAILED, "not started: the run was interrupted");
      else if (abandoned != null)
        result = result(w, current, caseName, List.of(), CaseResult.Status.FAILED,
            "not started: the worker of case '" + abandoned + "' is still running");
      else if (stopped != null)
        result = result(w, current, caseName, List.of(), CaseResult.Status.FAILED, stopped);
      else {
        final long wallStart = clocks.wallMillis().getAsLong();
        final long monoStart = clocks.monoNanos().getAsLong();
        final CaseResult ran = runCase(w, current, caseName);
        final long wallDelta = clocks.wallMillis().getAsLong() - wallStart;
        final long monoDeltaMillis = TimeUnit.NANOSECONDS.toMillis(clocks.monoNanos().getAsLong() - monoStart);
        final long ahead = wallDelta - monoDeltaMillis;
        result = ahead > HOST_NOT_QUIET_MILLIS ?
            ran.withNote("hostNotQuiet", "wall clock ran " + ahead + " ms ahead of the monotonic clock") :
            ran;
        if (!lastWorkerStopped)
          abandoned = caseName;
      }
      if (restarted)
        result = result.withNote("serverRestarted", true);
      results.add(result);
      onCase.accept(List.copyOf(results));
    }
    return results;
  }

  /** A liveness check that throws cannot tell the server is alive: it counts as a death, so a fresh server takes over. */
  private static String deathReason(final ServerGuard guard) {
    try {
      return guard.deathReason();
    } catch (final Throwable t) {
      return "liveness check failed: " + describe(t);
    }
  }

  /** The case the server died in: a failed or timed-out one says so in its error, an ok one keeps its status and gets a note. */
  private static CaseResult diedIn(final CaseResult r, final String reason) {
    if (r.status() == CaseResult.Status.OK)
      return r.withNote("serverDied", reason);
    return r.withStatus(r.status(), "server died: " + reason + "; " + r.error());
  }

  /** Whether a timed-out worker could not be stopped: every later case is then recorded as not started. */
  public boolean hasAbandonedWorker() {
    return abandoned != null;
  }

  // each case gets its own worker thread, so a worker hung past an interrupt is abandoned and cannot block the next case
  private CaseResult runCase(final Workload w, final WorkloadContext ctx, final String caseName) {
    final ExecutorService executor = Executors.newSingleThreadExecutor(r -> {
      final Thread t = new Thread(r, "bench-runner");
      t.setDaemon(true);
      worker = t;
      return t;
    });
    final long caseStart = System.nanoTime();
    final long caseTimeoutNanos = caseLimitOf(w, ctx.scale()).toNanos();
    final AtomicReference<Step> step = new AtomicReference<>(new Step("prepare", caseStart, prepareLimitOf(w, ctx.scale()).toNanos()));
    // a flag of its own: a measure() that swallows the interrupt must not let the worker start another repetition
    final AtomicBoolean cancelled = new AtomicBoolean();
    // what the worker ended with, read after a timeout once the worker has stopped: a cancelled future gives no value
    final AtomicReference<CaseResult> outcome = new AtomicReference<>();
    final Future<CaseResult> future = executor.submit(() -> {
      CaseResult r;
      try {
        r = execute(w, ctx, caseName, cancelled, step);
      } catch (final CaseFailedWithMetrics e) {
        r = result(w, ctx, caseName, e.metrics(), CaseResult.Status.FAILED, e.getMessage());
      } catch (final Throwable t) {
        r = result(w, ctx, caseName, List.of(), CaseResult.Status.FAILED, describe(t));
      }
      outcome.set(r);
      return r;
    });
    final int dumpsBefore = watchdog.dumpsTaken();
    final int undumpedBefore = watchdog.stallsWithoutDump();
    final ScheduledExecutorService stallWatch = dumpGuard != null ? startWatchdog() : null;
    CaseResult result;
    boolean workerStopped = true;
    try {
      result = await(future, step, caseStart, caseTimeoutNanos);
    } catch (final TimeoutException e) {
      cancelled.set(true);
      future.cancel(true);
      executor.shutdownNow();
      workerStopped = awaitStopped(executor);
      final String error = e.getMessage() + (workerStopped ? "" : "; " + WORKER_STILL_RUNNING);
      // a worker that stopped in the grace keeps what it measured (a soak cut short publishes its slopes); the status stays
      // TIMEOUT, so the gate neither judges these metrics nor takes them as a baseline. A worker still running publishes none
      final CaseResult measured = workerStopped ? outcome.get() : null;
      result = measured != null && !measured.metrics().isEmpty() ?
          measured.withStatus(CaseResult.Status.TIMEOUT, error) :
          result(w, ctx, caseName, List.of(), CaseResult.Status.TIMEOUT, error);
    } catch (final InterruptedException e) {
      cancelled.set(true);
      future.cancel(true);
      executor.shutdownNow();
      Thread.currentThread().interrupt();
      workerStopped = false;
      result = result(w, ctx, caseName, List.of(), CaseResult.Status.FAILED, "interrupted; " + WORKER_STILL_RUNNING);
    } catch (final Exception e) {
      result = result(w, ctx, caseName, List.of(), CaseResult.Status.FAILED, describe(e));
    } finally {
      executor.shutdown();
      stopWatchdog(stallWatch);
    }
    lastWorkerStopped = workerStopped;
    if (workerStopped) {
      try {
        w.teardown(ctx);
      } catch (final Throwable t) {
        // the metrics, histograms and notes measured stay: only the status says the case did not end cleanly
        if (result.status() == CaseResult.Status.OK)
          result = result.withStatus(CaseResult.Status.FAILED, "teardown: " + describe(t));
      }
    }
    final int dumps = watchdog.dumpsTaken() - dumpsBefore;
    if (dumps > 0)
      result = result.withNote("stallDumps", dumps);
    final int undumped = watchdog.stallsWithoutDump() - undumpedBefore;
    if (undumped > 0)
      result = result.withNote("stallsWithoutDump", undumped);
    return result;
  }

  private ScheduledExecutorService startWatchdog() {
    watchdog.reset();
    final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
      final Thread t = new Thread(r, WATCHDOG_THREAD);
      t.setDaemon(true);
      return t;
    });
    final long period = stallPeriod.toNanos();
    scheduler.scheduleAtFixedRate(() -> {
      // a throwing task would never run again
      try {
        watchdog.sample();
      } catch (final Throwable t) {
        // the next sample tries again
        System.err.println("warning: the stall watchdog failed to sample the case worker: " + describe(t));
      }
    }, period, period, TimeUnit.NANOSECONDS);
    return scheduler;
  }

  /** Stops the case's watchdog, letting a dump in progress finish first, so its thread never outlives the case. */
  private void stopWatchdog(final ScheduledExecutorService scheduler) {
    if (scheduler == null)
      return;
    scheduler.shutdown();
    try {
      if (!scheduler.awaitTermination(DUMP_GRACE.toNanos(), TimeUnit.NANOSECONDS)) {
        scheduler.shutdownNow();
        scheduler.awaitTermination(interruptGrace.toNanos(), TimeUnit.NANOSECONDS);
      }
    } catch (final InterruptedException e) {
      scheduler.shutdownNow();
      Thread.currentThread().interrupt();
    }
  }

  /**
   * Waits for the worker, re-reading its current step after every wake-up: the wait ends at the earlier of the current step's
   * deadline and the case cap, and a timeout is declared only when one of them has passed. The exception message names it.
   */
  private static CaseResult await(final Future<CaseResult> future, final AtomicReference<Step> step, final long caseStart,
      final long caseTimeoutNanos) throws InterruptedException, ExecutionException, TimeoutException {
    while (true) {
      final Step s = step.get();
      final long now = System.nanoTime();
      final long stepOverdue = s.overdueNanos(now);
      if (stepOverdue >= 0)
        throw new TimeoutException(s.name() + " exceeded " + TimeUnit.NANOSECONDS.toMillis(s.timeoutNanos()) + " ms");
      long wait = -stepOverdue;
      if (caseTimeoutNanos > 0) {
        final long caseLeft = caseStart + caseTimeoutNanos - now;
        if (caseLeft <= 0)
          throw new TimeoutException(
              "case exceeded " + TimeUnit.NANOSECONDS.toMillis(caseTimeoutNanos) + " ms (during " + s.name() + ")");
        wait = Math.min(wait, caseLeft);
      }
      try {
        return future.get(wait, TimeUnit.NANOSECONDS);
      } catch (final TimeoutException e) {
        // the worker may have moved on to a later step meanwhile: look again
      }
    }
  }

  private boolean awaitStopped(final ExecutorService executor) {
    try {
      return executor.awaitTermination(interruptGrace.toNanos(), TimeUnit.NANOSECONDS);
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      return false;
    }
  }

  /** An abandoned worker (its case timed out) ends at the next repetition instead of measuring on. */
  private static void stopIfCancelled(final AtomicBoolean cancelled) throws InterruptedException {
    if (cancelled.get() || Thread.currentThread().isInterrupted())
      throw new InterruptedException("case abandoned");
  }

  private CaseResult execute(final Workload w, final WorkloadContext ctx, final String caseName, final AtomicBoolean cancelled,
      final AtomicReference<Step> step) throws Exception {
    final int reps = repsOf(w);
    final int warmup = warmupOf(w);
    if (reps < 1)
      throw new IllegalArgumentException("workload '" + w.name() + "' declares reps " + reps + ", must be at least 1");
    if (warmup < 0)
      throw new IllegalArgumentException("workload '" + w.name() + "' declares warmup " + warmup + ", must not be negative");
    w.prepare(ctx, caseName);
    final long stepNanos = stepLimitOf(w).toNanos();
    for (int i = 0; i < warmup; i++) {
      stopIfCancelled(cancelled);
      step.set(new Step("warm-up " + (i + 1) + "/" + warmup, System.nanoTime(), stepNanos));
      Progress.advance();
      w.measure(ctx, caseName);
    }

    // metric name -> per-rep medians, in first-seen order
    final Map<String, List<Double>> values = new LinkedHashMap<>();
    final Map<String, Metric> first = new LinkedHashMap<>();
    final JSONArray histograms = new JSONArray();
    for (int i = 0; i < reps; i++) {
      stopIfCancelled(cancelled);
      step.set(new Step("rep " + (i + 1) + "/" + reps, System.nanoTime(), stepNanos));
      Progress.advance();
      final Measurement measurement = w.measure(ctx, caseName);
      if (measurement.histogram() != null)
        histograms.put(measurement.histogram());
      for (final Metric m : measurement.perRep()) {
        first.putIfAbsent(m.name(), m);
        values.computeIfAbsent(m.name(), k -> new ArrayList<>()).add(m.median());
      }
    }
    final List<Metric> metrics = new ArrayList<>(first.size());
    for (final Map.Entry<String, Metric> e : first.entrySet()) {
      final List<Double> list = values.get(e.getKey());
      final double[] v = new double[list.size()];
      for (int i = 0; i < v.length; i++)
        v[i] = list.get(i);
      final Metric f = e.getValue();
      metrics.add(new Metric(f.name(), f.unit(), f.better(), Stats.median(v), v));
    }
    final CaseResult r = result(w, ctx, caseName, metrics, CaseResult.Status.OK, null);
    return new CaseResult(r.workload(), r.caseName(), r.scale(), r.params(), r.reps(), r.warmup(), r.metrics(), r.status(), r.error(),
        r.notes(), histograms);
  }

  /**
   * The failure and every cause under it, {@code "A: msg; caused by B: msg"}. A remote client reports a transport failure as
   * a generic "Error on executing remote operation" whose cause is the only part that says what broke. A cycle in the chain
   * ends the walk.
   */
  static String describe(final Throwable t) {
    final StringBuilder b = new StringBuilder();
    final Set<Throwable> seen = Collections.newSetFromMap(new IdentityHashMap<>());
    for (Throwable c = t; c != null && seen.add(c); c = c.getCause()) {
      if (c != t)
        b.append("; caused by ");
      b.append(c.getClass().getName()).append(": ").append(c.getMessage());
    }
    return b.toString();
  }

  private CaseResult result(final Workload w, final WorkloadContext ctx, final String caseName, final List<Metric> metrics,
      final CaseResult.Status status, final String error) {
    final JSONObject params = ctx.params() == null ? new JSONObject() : ctx.params();
    return new CaseResult(w.name(), caseName, ctx.scale().name(), params, repsOf(w), warmupOf(w), metrics, status, error);
  }

  /** The repetitions a case of the workload runs: its own when it declares them, the run's otherwise. */
  public int repsOf(final Workload w) {
    return w.reps().orElse(reps);
  }

  /** The warm-ups a case of the workload runs: its own when it declares them, the run's otherwise. */
  public int warmupOf(final Workload w) {
    return w.warmup().orElse(warmup);
  }

  /** The limit of each warm-up and repetition of a case of the workload: its own when it declares one, the run's otherwise. */
  public Duration stepLimitOf(final Workload w) {
    return w.stepLimit().orElse(stepTimeout);
  }

  /** The limit of the load of a case of the workload at this scale: the larger of its own, when it declares one, and the run's. */
  public Duration prepareLimitOf(final Workload w, final Scale scale) {
    final Duration declared = w.prepareLimit(scale).orElse(prepareTimeout);
    return declared.compareTo(prepareTimeout) > 0 ? declared : prepareTimeout;
  }

  /**
   * The cap over a whole case of the workload at this scale. A workload that declares its own step limit or prepare limit gets at
   * least its load plus its warm-ups and repetitions at their limit, so the run's cap does not cut it; the run's cap otherwise,
   * and none (zero) stays none.
   */
  public Duration caseLimitOf(final Workload w, final Scale scale) {
    if (caseTimeout.isZero() || (w.stepLimit().isEmpty() && w.prepareLimit(scale).isEmpty()))
      return caseTimeout;
    final Duration needed = prepareLimitOf(w, scale).plus(stepLimitOf(w).multipliedBy((long) repsOf(w) + warmupOf(w)));
    return needed.compareTo(caseTimeout) > 0 ? needed : caseTimeout;
  }
}
