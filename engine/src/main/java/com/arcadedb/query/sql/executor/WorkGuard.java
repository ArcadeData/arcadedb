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
package com.arcadedb.query.sql.executor;

import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.PartialResultTimeoutException;
import com.arcadedb.exception.QueryTerminatedException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.query.RunningQuery;
import com.arcadedb.query.RunningQueryRegistry;
import com.arcadedb.utility.WaitBound;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Lock;

/**
 * Cooperative abort check for a loop whose length is a property of the data rather than of the statement.
 * <p>
 * The point of a guard rather than a step is granularity. A checkpoint placed <em>between</em> two batches of
 * rows - which is all {@code TimeoutStep} can be - bounds nothing when the unbounded work happens inside one
 * batch: a filter that scans a hundred million records before yielding its first row spends the whole scan
 * inside a single {@code hasNext()}, and the enclosing step is not re-entered until that call returns. A guard
 * put in the scan loop itself is inside the unbounded thing (issues #6216, #6266).
 * <p>
 * The deadline is read once from the {@link CommandContext} and then only compared, so nesting cannot extend
 * the budget: a subquery, a procedure call or a per-row expansion all share the command's single deadline. The
 * clock is read only when a deadline is actually configured, so with {@code arcadedb.command.timeout} at its
 * default of 0 a check costs one field load and one comparison, and no syscall.
 * <p>
 * A statement registered in a {@link RunningQueryRegistry} can also be terminated on request
 * (issue #9680). Unlike the deadline, that flag is read on every check rather than once, because it is set while the
 * guard is already looping; it costs one volatile load, and a statement nobody registered - every embedded call - still
 * gets the shared guard that checks nothing.
 * <p>
 * {@link #forCommand(CommandContext, String)} additionally consumes a pending thread interrupt so that a
 * cancelled query stops rather than running to the end. The flag is CLEARED rather than restored, matching
 * {@code ShortestPathStep} and {@code SQLFunctionShortestPath}: the exception aborts the whole call, and
 * leaving the flag set would poison the next task to run on a pooled query thread.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public final class WorkGuard implements WaitBound {
  /**
   * Iterations between two checks in {@link #checkPeriodically(int)}. One less than a power of two so the
   * throttle is a single AND, and small enough that the work between two checks stays well under a
   * millisecond for any realistic inner-loop body.
   */
  private static final int CHECK_INTERVAL_MASK = 1023;

  /** Longest single park of {@link #sleep(long)}: how late a terminated statement or a reached deadline is noticed by a wait. */
  private static final long SLEEP_SLICE_NANOS = TimeUnit.MILLISECONDS.toNanos(100);

  /**
   * Shared instance for the default configuration - no deadline, no interrupt check and no statement that can be
   * terminated. Returned instead of a fresh object so that guarding a hot loop costs nothing at all when the operator
   * is disabled, which is the case for every embedded query on a database that has not set
   * {@code arcadedb.command.timeout}.
   */
  private static final WorkGuard UNBOUNDED = new WorkGuard("the command", null, Long.MAX_VALUE, false, false, null);

  private final String         what;
  private final CommandContext context;
  private final long           deadline;
  private final boolean        interruptible;
  /**
   * Whether reaching {@link #deadline} means "yield what you have" rather than "fail" - a SQL
   * {@code TIMEOUT n RETURN} clause. Read once with the deadline rather than on every check, because the two are
   * one fact about the bound and a check is a field load and a comparison.
   */
  private final boolean        yieldPartialResults;
  /**
   * The registry entry of the statement, whose termination flag every check reads (issue #9680). Held by reference and
   * read on each check, unlike the deadline: a termination arrives while the guard is already looping.
   */
  private final RunningQuery   runningQuery;

  private WorkGuard(final String what, final CommandContext context, final long deadline, final boolean interruptible,
      final boolean yieldPartialResults, final RunningQuery runningQuery) {
    this.what = what;
    this.context = context;
    this.deadline = deadline;
    this.interruptible = interruptible;
    this.yieldPartialResults = yieldPartialResults;
    this.runningQuery = runningQuery;
  }

  /**
   * Returns a guard bound by the command's deadline (see {@link CommandContext#getCommandDeadline()}) and by a
   * thread interrupt. The deadline belongs to the command, not to this guard, so creating one per step
   * execution, per row or per nested plan does not hand the statement a fresh budget each time.
   *
   * @param context the command context the deadline is read from; {@code null} leaves only the interrupt check
   * @param what    what to name in the abort message, e.g. {@code "algo.pageRank()"}
   */
  public static WorkGuard forCommand(final CommandContext context, final String what) {
    // No shared instance here even when nothing is configured: the guard still tests the interrupt flag, and
    // it has to name the caller when it aborts.
    if (context == null)
      return new WorkGuard(what, null, Long.MAX_VALUE, true, false, RunningQuery.current());

    return new WorkGuard(what, context, context.getCommandDeadline(), true, context.isCommandDeadlinePartial(),
        context.getRunningQuery());
  }

  /**
   * Returns a guard bound by the command's deadline only, leaving the thread interrupt flag alone. Used on the
   * generic executor paths, where a pending interrupt may have been set for a reason unrelated to this
   * statement and consuming it would change behaviour beyond the timeout this guard exists to enforce.
   */
  public static WorkGuard forCommandDeadline(final CommandContext context) {
    if (context == null) {
      final RunningQuery runningQuery = RunningQuery.current();
      return runningQuery == null ? UNBOUNDED :
          new WorkGuard("the command", null, Long.MAX_VALUE, false, false, runningQuery);
    }

    final long deadline = context.getCommandDeadline();
    final RunningQuery runningQuery = context.getRunningQuery();
    // The shared instance only when there is neither a bound nor a statement that can be terminated: an embedded call
    // keeps the free check, a statement a client can stop does not.
    if (deadline == Long.MAX_VALUE && runningQuery == null)
      return UNBOUNDED;

    return new WorkGuard("the command", context, deadline, false, context.isCommandDeadlinePartial(), runningQuery);
  }

  /**
   * Returns a guard bound by an absolute deadline that no {@link CommandContext} carries - the Java {@code Select} API
   * keeps its own - and by the termination of the statement running on this thread, if one was registered. Leaves the
   * thread interrupt flag alone, like {@link #forCommandDeadline(CommandContext)}.
   *
   * @param what     what to name in the abort message
   * @param deadline epoch millis, or {@link Long#MAX_VALUE} for none
   */
  public static WorkGuard forDeadline(final String what, final long deadline) {
    final RunningQuery runningQuery = RunningQuery.current();
    if (deadline == Long.MAX_VALUE && runningQuery == null)
      return UNBOUNDED;
    return new WorkGuard(what, null, deadline, false, false, runningQuery);
  }

  /**
   * This bound for work that runs on a thread of a pool: it names the same work and reads the same deadline and the same
   * statement, but leaves the interrupt flag of the thread alone. A pooled worker's flag belongs to whoever cancels its task,
   * and consuming it here would hide the cancellation from the pool.
   */
  public WorkGuard withoutInterrupt() {
    return interruptible ? new WorkGuard(what, context, deadline, false, yieldPartialResults, runningQuery) : this;
  }

  /**
   * The heap tracker of the query this guard was made for, or null for a guard made without a command context.
   */
  public QueryHeapTracker getQueryHeapTracker() {
    return context != null ? context.getQueryHeapTracker() : null;
  }

  /**
   * Whether {@code t} is one of the aborts {@link #check()} raises (deadline, termination, interrupt), as opposed to a failure
   * of the work itself. A layer that wraps the failures of work run on other threads uses it to let an abort through unchanged,
   * so the caller sees the abort and not a wrapper around it. An interrupt is raised as a plain {@link CommandExecutionException},
   * which is why that type is accepted here: only a guard that is interruptible raises it, and the guards read on pool threads
   * are not (see {@link #withoutInterrupt()}).
   */
  public static boolean isAbort(final Throwable t) {
    return t instanceof TimeoutException || t instanceof QueryTerminatedException || t instanceof CommandExecutionException;
  }

  /**
   * Whether {@link #check()} can ever abort: there is a deadline, a statement that can be terminated or an interrupt to
   * test. A caller that would have to pay for being able to stop - a wait moved off its thread - asks this first.
   */
  public boolean canAbort() {
    return runningQuery != null || interruptible || deadline < Long.MAX_VALUE;
  }

  /**
   * Milliseconds left before the deadline, {@link Long#MAX_VALUE} when there is none and 0 once it has passed. For a
   * caller that has to WAIT rather than loop: it sizes each timed wait so the deadline is never slept through, and calls
   * {@link #check()} between two waits (issue #9896).
   */
  public long millisToDeadline() {
    if (deadline == Long.MAX_VALUE)
      return Long.MAX_VALUE;
    return Math.max(0L, deadline - System.currentTimeMillis());
  }

  /**
   * Waits {@code millis} like {@link Thread#sleep(long)}, but in short slices that each end in a {@link #check()}, so the
   * wait stops soon after the statement is terminated or the command deadline passes instead of running to the end of the
   * duration it was asked for. A slice is never longer than what is left of the deadline, so the deadline is not slept
   * through either. A guard that has nothing to check (no deadline, no statement that can be terminated, no interrupt check)
   * waits in one piece, as {@link Thread#sleep(long)} does.
   * <p>
   * A value that is not positive is no wait at all. A thread interrupt is not consumed here: it ends the wait with the
   * {@link InterruptedException} the caller already handles, and {@link #check()} consumes it only for a guard that was asked
   * to (see {@link #forCommand(CommandContext, String)}).
   *
   * @throws InterruptedException if the thread is interrupted while it waits
   */
  @Override
  public void sleep(final long millis) throws InterruptedException {
    if (millis <= 0)
      return;

    // Saturates at Long.MAX_VALUE, so a value of any size is a wait that never runs out rather than a negative one
    final long totalNanos = TimeUnit.MILLISECONDS.toNanos(millis);

    if (!canAbort()) {
      TimeUnit.NANOSECONDS.sleep(totalNanos);
      return;
    }

    final long begin = System.nanoTime();
    long remainingNanos = totalNanos;
    while (remainingNanos > 0) {
      check();
      final long sliceNanos = Math.min(remainingNanos, Math.min(SLEEP_SLICE_NANOS,
          TimeUnit.MILLISECONDS.toNanos(Math.max(1L, millisToDeadline()))));
      TimeUnit.NANOSECONDS.sleep(sliceNanos);
      remainingNanos = totalNanos - (System.nanoTime() - begin);
    }
  }

  /**
   * Takes {@code lock} like {@link Lock#lock()}, but waits in short slices that each start with a {@link #check()}, so the wait for a
   * lock held for long ends soon after the statement is terminated or the command deadline passes. A thread interrupt does not end the
   * wait, as it does not end {@link Lock#lock()}: the flag is set again once the wait is over. A free lock is taken without a check, and
   * a guard that has nothing to check waits in one piece.
   */
  @Override
  public void lock(final Lock lock) {
    if (lock.tryLock())
      return;
    if (!canAbort()) {
      // noopengrep: lock-not-released-in-finally - the lock primitive of this method: the caller pairs it with unlock() in a finally
      lock.lock();
      return;
    }

    boolean interrupted = false;
    try {
      while (true)
        try {
          if (tryLock(lock, Long.MAX_VALUE))
            return;
        } catch (final InterruptedException e) {
          interrupted = true;
        }
    } finally {
      if (interrupted)
        Thread.currentThread().interrupt();
    }
  }

  /**
   * Takes {@code lock} like {@link Lock#tryLock(long, TimeUnit)}, in the slices of {@link #lock(Lock)}.
   *
   * @param maxWaitMs the longest wait in milliseconds, {@link Long#MAX_VALUE} for no limit
   *
   * @return {@code false} when the lock was not free in time
   */
  public boolean tryLock(final Lock lock, final long maxWaitMs) throws InterruptedException {
    final long maxWaitNanos = TimeUnit.MILLISECONDS.toNanos(maxWaitMs);
    final long begin = System.nanoTime();
    long remainingNanos = maxWaitNanos;
    while (remainingNanos > 0) {
      check();
      final long sliceNanos = Math.min(remainingNanos,
          Math.min(SLEEP_SLICE_NANOS, TimeUnit.MILLISECONDS.toNanos(Math.max(1L, millisToDeadline()))));
      if (lock.tryLock(sliceNanos, TimeUnit.NANOSECONDS))
        return true;
      remainingNanos = maxWaitNanos - (System.nanoTime() - begin);
    }
    return false;
  }

  /**
   * Aborts the call if the statement was terminated, the query thread was interrupted or the command deadline has
   * passed. Call from a loop whose single iteration already costs enough to swallow a flag test.
   */
  @Override
  public void check() {
    if (runningQuery != null)
      runningQuery.checkNotTerminated(what);
    if (interruptible && Thread.interrupted())
      throw new CommandExecutionException(what + " has been interrupted");
    if (deadline < Long.MAX_VALUE && System.currentTimeMillis() > deadline) {
      // The bound is named by the context rather than assumed to be the setting: a SQL TIMEOUT clause pins its
      // own deadline here too, and reporting the configuration's value for it would be a lie.
      final String message = what + " exceeded the " + (context != null ? context.getCommandDeadlineDescription() : "timeout");
      // A RETURN-strategy clause asked for the rows produced so far. The guard still has to stop by throwing -
      // it sits inside the loop - but it throws something the owning step recognizes as a request to end the
      // result set rather than to fail (issue #6304).
      throw yieldPartialResults ? new PartialResultTimeoutException(message) : new TimeoutException(message);
    }
  }

  /**
   * {@link #check()} throttled for a hot inner loop whose single iteration is too small to justify a flag
   * test of its own. Checking only at the enclosing loop leaves abort latency proportional to the inner
   * loop's length, and that length is data - node2vec's context window may span a whole walk, so one walk
   * alone is O(walkLength&sup2;). Testing every 1024 iterations instead bounds the latency by a fixed amount
   * of work at the cost of one AND and one branch per iteration.
   * <p>
   * "Every 1024" describes a counter that keeps climbing. The counter belongs to the caller, so a loop whose
   * counter <em>restarts</em> - the negative-sampling loop runs {@code ns} from 0 again for every
   * (position, context) pair - also tests on its first iteration every time round. That is deliberate rather
   * than a redundancy to remove: it costs one flag test per restart, and it is what keeps a small
   * {@code negSamples} responsive, since the enclosing context checkpoint fires only about once every 1024
   * positions when the window is narrow.
   *
   * @param iterationCounter the caller's loop counter; its absolute value does not matter, only that it
   *                         advances by one per iteration
   */
  public void checkPeriodically(final int iterationCounter) {
    if ((iterationCounter & CHECK_INTERVAL_MASK) == 0)
      check();
  }
}
