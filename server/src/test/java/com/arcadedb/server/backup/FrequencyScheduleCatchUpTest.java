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

import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A frequency schedule is "every N minutes", not "N minutes of backups owed". Run at a fixed rate, a backup that outlasts several
 * periods is followed the moment it ends by every tick it missed, back to back: each a full backup of the same data. The period now
 * runs from the end of one run to the start of the next, so the missed ticks collapse into none.
 */
class FrequencyScheduleCatchUpTest {
  private static final long PERIOD_MS = 300;

  @Test
  void ticksMissedWhileABackupRanAreNotRunBackToBack() throws Exception {
    final BackupScheduler scheduler = new BackupScheduler(null, "target/frequency-catch-up", null);
    scheduler.start();
    try {
      final AtomicInteger runs = new AtomicInteger();
      final CountDownLatch release = new CountDownLatch(1);
      final CountDownLatch firstStarted = new CountDownLatch(1);

      scheduler.scheduleFrequencyBased("db", () -> {
        if (runs.incrementAndGet() == 1) {
          firstStarted.countDown();
          try {
            release.await();
          } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        }
      }, PERIOD_MS, TimeUnit.MILLISECONDS);

      assertThat(firstStarted.await(10, TimeUnit.SECONDS)).isTrue();
      // the first run outlasts five periods
      Thread.sleep(5 * PERIOD_MS);
      release.countDown();

      // well inside one period after it ended: at a fixed rate the five missed ticks run here, one after the other
      Thread.sleep(PERIOD_MS / 3);
      assertThat(runs.get()).as("runs started right after the long one ended").isEqualTo(1);
    } finally {
      scheduler.stop();
    }
  }
}
