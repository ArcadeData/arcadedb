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

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.log.LogManager;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.IntConsumer;
import java.util.logging.Level;

/**
 * Commits the worker's open transaction batch, reports that the worker has stopped writing, and parks it there until
 * released. One of these per worker is what {@link DatabaseAsyncExecutorImpl#quiesceWorkers()} is made of (issue
 * #6303, item 2).
 * <p>
 * <b>The commit is half the point, not preparation for it.</b> A worker opens a transaction when it starts and keeps
 * it open across up to {@link com.arcadedb.GlobalConfiguration#ASYNC_TX_BATCH_SIZE} tasks, so a worker that has
 * merely stopped taking new work is still holding every record of the current batch uncommitted and invisible to any
 * scan (issue #6281). Parking such a worker would freeze the writes without publishing them, which is the worse half
 * of both worlds: an index build would then scan a bucket that provably does not contain them.
 * <p>
 * <b>And the report is the other half.</b> The pause this replaces was scheduled and forgotten - the build began
 * whether or not any worker had reached it - so a task already queued ahead of the pause could still be writing while
 * the scan ran. {@code parked} is counted down exactly once per task, by whichever of {@link #execute} or
 * {@link #completed} gets there first, so a worker that dies before parking releases the waiter instead of leaving it
 * to time out.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class DatabaseAsyncParkWorker extends DatabaseAsyncAbstractTask {
  /** Bounds how often the park re-reads the shutdown flag, so a closing executor is not held by a lost release. */
  private static final long          PARK_POLL_MILLIS = 500;
  private final        CountDownLatch flushed;
  private final        CountDownLatch parked;
  private final        CountDownLatch release;
  private final        AtomicBoolean  reportedFlushed  = new AtomicBoolean();
  private final        AtomicBoolean  reported         = new AtomicBoolean();

  /** Parks one worker on its own, with no regard for the others. */
  public DatabaseAsyncParkWorker(final CountDownLatch parked, final CountDownLatch release) {
    this(new CountDownLatch(1), parked, release);
  }

  /**
   * @param flushed one count per worker parked together: each hands the incoming edges of its last batch over to the others, and none
   *                counts as parked before it has wired those it got from all of them (#15856)
   */
  DatabaseAsyncParkWorker(final CountDownLatch flushed, final CountDownLatch parked, final CountDownLatch release) {
    this.flushed = flushed;
    this.parked = parked;
    this.release = release;
  }

  @Override
  public void execute(final DatabaseAsyncExecutorImpl.AsyncThread async, final DatabaseInternal database) {
    try {
      if (database.isTransactionActive()) {
        // #7615: same test-only fault-injection hook commitBatch() fires - lets a test reproduce a
        // conflict on THIS out-of-band commit deterministically too, without a real quiesce race.
        final IntConsumer hook = DatabaseAsyncExecutorImpl.TEST_BEFORE_BATCH_COMMIT_HOOK;
        if (hook != null)
          hook.accept(1);

        database.commit();
        // #6470/#7673: a real, durable commit of the worker's shared batch, so the executor-wide durability
        // signal fires here too, exactly as at the periodic boundary (commitBatch()).
        async.onOk();
        // #7615: those commands are durably committed now - drop the stale references so a LATER periodic
        // boundary commit that fails and retries by replay (commitBatch()) cannot replay them a second time.
        async.clearPendingBatchCommands();
      }
    } catch (final Exception e) {
      // The batch could not be published. Say so and still park: the quiescing caller has to be released either way,
      // and it is going to scan data this worker's batch was supposed to be part of - a silent skip here is exactly
      // the shape of failure issue #6281 was about.
      LogManager.instance().log(this, Level.SEVERE,
          "Error on committing the pending asynchronous batch of database '%s' before parking its worker", e,
          database.getName());
      async.onError(e);
      // #7615: every DatabaseAsyncCommand buffered since the last commit is discarded by this failed
      // publish too - told individually here instead of only through the executor-wide onError() above.
      async.notifyPendingBatchCommandsAndAbandon(e);
      // This catch swallows rather than rethrows (by design: the quiescing caller must be released either
      // way, see the class javadoc), so - unlike every other site that closes this shared batch -
      // executeTask()'s own `!nested && isTransactionActive()` rollback is never reached for this failure.
      // Made unconditional here instead of assuming database.commit()'s own failure paths always leave the
      // transaction inactive.
      if (database.isTransactionActive())
        database.rollback();
    } finally {
      try {
        // #15856: BEFORE THE WORKER COUNTS AS PARKED, OR WHAT THIS COMMIT OWES THE OTHER WORKERS WOULD WAIT FOR THE RELEASE
        async.handOffIncomingEdges();
        async.flushBatchBeforeTask();
        signalFlushed();
        if (awaitFlushed(async))
          async.wireIncomingEdgesHandedOver();
      } catch (final InterruptedException e) {
        // SHUTDOWN IN PROGRESS
        Thread.currentThread().interrupt();
      } finally {
        signalFlushed();
        signalParked();
      }
    }

    try {
      // Bounded rounds rather than one untimed await: a worker must not be held here past its own executor's
      // shutdown, which is the one release that never arrives from the quiescing caller.
      boolean released = false;
      while (!released && !async.isShutdown())
        released = release.await(PARK_POLL_MILLIS, TimeUnit.MILLISECONDS);
    } catch (final InterruptedException e) {
      // SHUTDOWN IN PROGRESS
      Thread.currentThread().interrupt();
    }
  }

  /**
   * Also reached when the task is dropped without executing - a worker that exited leaves its queue to
   * {@code drainQueueNotifyingWaiters} - so a quiescing caller is released by a dead worker rather than waiting out
   * its whole timeout for one that is never going to park.
   */
  @Override
  public void completed() {
    signalFlushed();
    signalParked();
  }

  /** Answers {@code false} when the caller gave up, or the executor is closing, before every worker got here. */
  private boolean awaitFlushed(final DatabaseAsyncExecutorImpl.AsyncThread async) throws InterruptedException {
    while (!flushed.await(PARK_POLL_MILLIS, TimeUnit.MILLISECONDS))
      if (release.getCount() == 0 || async.isShutdown())
        return false;
    return true;
  }

  private void signalFlushed() {
    if (reportedFlushed.compareAndSet(false, true))
      flushed.countDown();
  }

  private void signalParked() {
    if (reported.compareAndSet(false, true))
      parked.countDown();
  }

  @Override
  public boolean requiresActiveTx() {
    return false;
  }

  @Override
  boolean runsAsSubmitter() {
    return false;
  }

  @Override
  public String toString() {
    return "ParkWorker";
  }
}
