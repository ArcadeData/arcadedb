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
package com.arcadedb.server.backup;

import com.arcadedb.utility.StallAwareStopwatch;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A frequency schedule is "every N minutes", not "N minutes of backups owed" (issue #14632). Run at a plain fixed rate, a backup
 * that outlasted several periods was followed the moment it ended by every tick it missed, back to back, each one a full backup of
 * the same data. The missed ticks are now dropped, and the cadence of backups shorter than the period is left as it was.
 */
class FrequencyScheduleCatchUpTest {

  @Test
  void ticksMissedWhileABackupRanAreNotRunBackToBack() throws Exception {
    final long periodNanos = TimeUnit.MILLISECONDS.toNanos(200);
    final int runsToObserve = 3;
    final long[] startNanos = new long[runsToObserve];
    final AtomicInteger runs = new AtomicInteger();
    final CountDownLatch firstStarted = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    final CountDownLatch observed = new CountDownLatch(runsToObserve);

    final BackupScheduler scheduler = new BackupScheduler(null, "target/frequency-catch-up", null);
    scheduler.start();
    try {
      // At or before the scheduler's own first slot, so each slot index computed here is a lower bound of the real one.
      final long firstSlotNanos = System.nanoTime() + periodNanos;
      scheduler.scheduleFrequencyBased("db", () -> {
        final int run = runs.getAndIncrement();
        if (run < runsToObserve) {
          startNanos[run] = System.nanoTime();
          observed.countDown();
        }
        if (run == 0) {
          firstStarted.countDown();
          try {
            release.await();
          } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        }
      }, periodNanos, TimeUnit.NANOSECONDS);

      assertThat(firstStarted.await(10, TimeUnit.SECONDS)).isTrue();
      // The first run outlasts three and a half periods: released mid-slot, so the ticks it missed cannot straddle a boundary.
      TimeUnit.NANOSECONDS.sleep(periodNanos * 7 / 2);
      release.countDown();

      assertThat(observed.await(10, TimeUnit.SECONDS)).isTrue();

      // Each run starts on a slot no earlier run took. A stall can only delay a start into a later slot, never an earlier one.
      // The missed ticks a fixed rate fired the moment the long run ended all landed in the slot the release happened in.
      long previousSlot = -1;
      for (int i = 0; i < runsToObserve; i++) {
        final long slot = (startNanos[i] - firstSlotNanos) / periodNanos;
        assertThat(slot).as("slot of run %d (previous run started in slot %d)", i, previousSlot).isGreaterThan(previousSlot);
        previousSlot = slot;
      }
    } finally {
      release.countDown();
      scheduler.stop();
    }
  }

  @Test
  void backupsShorterThanThePeriodKeepTheConfiguredCadence() throws Exception {
    final long periodMs = 500;
    final long runMs = periodMs * 2 / 5;
    final int runsToObserve = 3;
    final long[] startNanos = new long[runsToObserve];
    final long[] startStallNanos = new long[runsToObserve];
    final AtomicInteger runs = new AtomicInteger();
    final CountDownLatch observed = new CountDownLatch(runsToObserve);

    final BackupScheduler scheduler = new BackupScheduler(null, "target/frequency-cadence", null);
    scheduler.start();
    try {
      scheduler.scheduleFrequencyBased("db", () -> {
        final int run = runs.getAndIncrement();
        if (run >= runsToObserve)
          return;
        startStallNanos[run] = StallAwareStopwatch.jvmStallNanos();
        startNanos[run] = System.nanoTime();
        observed.countDown();
        try {
          Thread.sleep(runMs);
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }, periodMs, TimeUnit.MILLISECONDS);

      assertThat(observed.await(10, TimeUnit.SECONDS)).isTrue();

      final long last = runsToObserve - 1;
      final long elapsedMs = TimeUnit.NANOSECONDS.toMillis(startNanos[runsToObserve - 1] - startNanos[0]);
      final long stallMs = TimeUnit.NANOSECONDS.toMillis(Math.max(0L, startStallNanos[runsToObserve - 1] - startStallNanos[0]));
      // On the cadence: 2 periods (1000 ms). Counted from the end of each run instead: 2 * (period + run) = 1400 ms.
      assertThat(elapsedMs - stallMs)
          .as("%d starts %d ms apart (of which %d ms JVM stall, discounted): the period runs from start to start, it does not "
              + "grow by the duration of each backup. This bound IS the assertion: loosening it deletes the test", runsToObserve,
              elapsedMs, stallMs)
          .isLessThan(last * periodMs + last * runMs / 2);
    } finally {
      scheduler.stop();
    }
  }
}
