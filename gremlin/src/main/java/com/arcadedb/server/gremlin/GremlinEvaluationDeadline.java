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
package com.arcadedb.server.gremlin;

import org.apache.tinkerpop.gremlin.process.traversal.util.TraversalInterruptedException;

import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * The server's {@code evaluationTimeout}, applied to a request whose own setting is longer or absent altogether (0). TinkerPop
 * takes the timeout of an evaluation from the request when it carries one, and for a script from a
 * {@code with('evaluationTimeout', n)} in its text, so the server value is enforced here rather than by rewriting the request.
 * <p>
 * It ends the evaluation the way TinkerPop's own timer does, by interrupting the thread that runs it, and it counts from the
 * same moment: the hand-over of the request to the Gremlin pool, so the wait for a worker is part of it. A request that waited
 * longer than that is not evaluated.
 * <p>
 * Every method acts on the request the calling thread runs.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
final class GremlinEvaluationDeadline implements Runnable {
  private static final ScheduledThreadPoolExecutor            TIMER     = newTimer();
  private static final ThreadLocal<Long>                      SUBMITTED = new ThreadLocal<>();
  private static final ThreadLocal<GremlinEvaluationDeadline> ARMED     = new ThreadLocal<>();

  private final Thread             worker;
  private       ScheduledFuture<?> scheduled;
  private       boolean            over;
  private       boolean            interrupted;

  private GremlinEvaluationDeadline(final Thread worker) {
    this.worker = worker;
  }

  /** Records when the request this thread runs was handed to the pool, as {@link System#nanoTime()}; {@code null} clears it. */
  static void setSubmissionTime(final Long nanoTime) {
    if (nanoTime != null)
      SUBMITTED.set(nanoTime);
    else
      SUBMITTED.remove();
  }

  /** Whether the request this thread runs has already reached {@code timeoutMs}, typically while waiting for a worker. */
  static boolean isExpired(final long timeoutMs) {
    return remainingNanos(timeoutMs) <= 0;
  }

  /**
   * Interrupts this thread when the request it runs reaches {@code timeoutMs}, unless {@link #disarm()} comes first. A request
   * that already reached it is not evaluated, and is answered as a timeout: the two kinds of request need a different signal
   * for that. TinkerPop answers an exception raised before a bytecode traversal starts as a generic server error, so there the
   * thread is interrupted at once, which the first step of the traversal reports before doing anything.
   *
   * @throws TraversalInterruptedException when a script has no time left
   */
  static void arm(final long timeoutMs, final boolean bytecode) {
    final long remaining = remainingNanos(timeoutMs);
    if (remaining <= 0 && !bytecode)
      throw new TraversalInterruptedException();

    final GremlinEvaluationDeadline deadline = new GremlinEvaluationDeadline(Thread.currentThread());
    synchronized (deadline) {
      if (remaining <= 0)
        deadline.run();
      else
        deadline.scheduled = TIMER.schedule(deadline, remaining, TimeUnit.NANOSECONDS);
    }
    ARMED.set(deadline);
  }

  private static long remainingNanos(final long timeoutMs) {
    final long timeout = TimeUnit.MILLISECONDS.toNanos(timeoutMs);
    final Long submitted = SUBMITTED.get();
    return submitted == null ? timeout : timeout - (System.nanoTime() - submitted);
  }

  /** Ends the deadline of this thread's request, if any, and takes back an interrupt it raised: the thread is reused. */
  static void disarm() {
    final GremlinEvaluationDeadline deadline = ARMED.get();
    if (deadline != null) {
      ARMED.remove();
      deadline.cancel();
    }
  }

  @Override
  public synchronized void run() {
    if (!over) {
      interrupted = true;
      worker.interrupt();
    }
  }

  private synchronized void cancel() {
    over = true;
    if (scheduled != null)
      scheduled.cancel(false);
    if (interrupted)
      Thread.interrupted();
  }

  private static ScheduledThreadPoolExecutor newTimer() {
    final ScheduledThreadPoolExecutor timer = new ScheduledThreadPoolExecutor(1, runnable -> {
      final Thread thread = new Thread(runnable, "arcadedb-gremlin-deadline");
      thread.setDaemon(true);
      return thread;
    });
    timer.setRemoveOnCancelPolicy(true);
    // NO THREAD IS KEPT WHILE NOTHING IS SCHEDULED
    timer.setKeepAliveTime(60, TimeUnit.SECONDS);
    timer.allowCoreThreadTimeOut(true);
    return timer;
  }
}
