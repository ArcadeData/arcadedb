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

import com.arcadedb.exception.QueryTerminatedException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.query.RunningQuery;
import com.arcadedb.query.RunningQueryRegistry;
import com.arcadedb.utility.StallAwareStopwatch;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link WorkGuard#lock(Lock)} and {@link WorkGuard#tryLock(Lock, long)}: a wait that takes the lock as soon as it is free, as the
 * ones of {@link Lock} do, and ends with the deadline or the termination of the command when it is not.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
// A hang detector, not a latency bound
@Timeout(value = 2, unit = TimeUnit.MINUTES)
class WorkGuardLockTest {
  /** A tripwire between a wait that stops with its command and one that lasts as long as the lock is held. */
  private static final long TRIPWIRE_MS = 10_000;

  private final ReentrantLock lock = new ReentrantLock();

  private static WorkGuard bounded() {
    return WorkGuard.forDeadline("the wait", System.currentTimeMillis() + 100_000);
  }

  @Test
  void aFreeLockIsTakenEvenAfterTheDeadline() {
    WorkGuard.forDeadline("the wait", System.currentTimeMillis() - 1).lock(lock);
    assertThat(lock.isHeldByCurrentThread()).isTrue();
  }

  @Test
  void aLockReleasedBeforeTheDeadlineIsTaken() throws Exception {
    for (final WorkGuard guard : new WorkGuard[] { WorkGuard.forCommandDeadline(null), bounded() }) {
      final Thread holder = holdUntilWaitedFor(false);
      guard.lock(lock);
      assertThat(lock.isHeldByCurrentThread()).isTrue();
      lock.unlock();
      holder.join();
    }
  }

  @Test
  void aLockReleasedWithinTheLongestWaitIsTaken() throws Exception {
    final Thread holder = holdUntilWaitedFor(false);
    assertThat(bounded().tryLock(lock, 90_000)).isTrue();
    assertThat(lock.isHeldByCurrentThread()).isTrue();
    holder.join();
  }

  @Test
  void aLockHeldLongerThanTheLongestWaitIsNotTaken() throws Exception {
    final CountDownLatch release = new CountDownLatch(1);
    final Thread holder = holdUntil(release);
    try {
      // More than two slices, so the wait is made of several
      final long begin = System.nanoTime();
      assertThat(bounded().tryLock(lock, 350)).isFalse();
      assertThat(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - begin)).isGreaterThanOrEqualTo(350L);
      assertThat(lock.isHeldByCurrentThread()).isFalse();
    } finally {
      release.countDown();
      holder.join();
    }
  }

  @Test
  void aWaitEndsWithTheDeadlineOrTheTerminationOfTheStatement() throws Exception {
    final CountDownLatch release = new CountDownLatch(1);
    final Thread holder = holdUntil(release);
    final RunningQueryRegistry registry = new RunningQueryRegistry();
    try {
      final StallAwareStopwatch watch = StallAwareStopwatch.start();
      final WorkGuard guard = WorkGuard.forDeadline("the wait", System.currentTimeMillis() + 300);
      assertThatThrownBy(() -> guard.lock(lock)).isInstanceOf(TimeoutException.class);

      try (final RunningQuery statement = registry.register("db", "admin", "test", null, null, RunningQuery.Client.NONE)) {
        final WorkGuard terminable = WorkGuard.forCommandDeadline(null);
        statement.terminate("root");
        assertThatThrownBy(() -> terminable.lock(lock)).isInstanceOf(QueryTerminatedException.class);
      }
      watch.assertGaveUpWithin(TRIPWIRE_MS, "a wait that stops with its command from one that lasts as long as the lock is held");
      assertThat(lock.isHeldByCurrentThread()).isFalse();
    } finally {
      release.countDown();
      holder.join();
    }
  }

  @Test
  void anInterruptDoesNotEndTheWaitAndIsKept() throws Exception {
    final Thread holder = holdUntilWaitedFor(true);
    try {
      bounded().lock(lock);
      assertThat(lock.isHeldByCurrentThread()).isTrue();
      assertThat(Thread.currentThread().isInterrupted()).isTrue();
    } finally {
      // Not left to the next test, nor to the join
      Thread.interrupted();
    }
    holder.join();
  }

  /** The lock is held by another thread until {@code release}. */
  private Thread holdUntil(final CountDownLatch release) throws InterruptedException {
    return hold(() -> {
      try {
        release.await();
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    });
  }

  /** The lock is held by another thread until the calling one waits for it, and has noticed an interrupt when asked to. */
  private Thread holdUntilWaitedFor(final boolean interrupt) throws InterruptedException {
    final Thread waiter = Thread.currentThread();
    return hold(() -> {
      awaitWaiter(waiter);
      if (interrupt) {
        waiter.interrupt();
        // The wait consumes the flag, and goes on
        while (waiter.isInterrupted())
          Thread.onSpinWait();
        awaitWaiter(waiter);
      }
    });
  }

  private void awaitWaiter(final Thread waiter) {
    while (!lock.hasQueuedThread(waiter))
      Thread.onSpinWait();
  }

  private Thread hold(final Runnable whileHeld) throws InterruptedException {
    final CountDownLatch held = new CountDownLatch(1);
    final Thread holder = new Thread(() -> {
      lock.lock();
      try {
        held.countDown();
        whileHeld.run();
      } finally {
        lock.unlock();
      }
    });
    // A test that fails before it waits does not keep the JVM alive
    holder.setDaemon(true);
    holder.start();
    held.await();
    return holder;
  }
}
