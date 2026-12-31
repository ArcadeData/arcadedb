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
import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.engine.PageManagerFlushThread.DrainOutcome;
import com.arcadedb.utility.StallAwareStopwatch;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #16014: the drain that precedes a snapshot or a flush suspension, when the pipeline cannot become empty: another reader holds
 * the flush suspended, or commits never pause.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class DrainBeforeFreezeTest extends TestHelper {
  private DatabaseInternal       db;
  private PageManager            pageManager;
  private PageManagerFlushThread flush;

  @BeforeEach
  void createType() {
    db = (DatabaseInternal) database;
    pageManager = db.getPageManager();
    flush = pageManager.getFlushThread();
    db.getSchema().createDocumentType("Doc", 1);
    pageManager.waitAllPagesOfDatabaseAreFlushed(db);
  }

  @AfterEach
  void removeInjector() {
    PageManager.setPageWriteFaultInjector(null);
  }

  /** The pages deferred by the other reader reach the files when it leaves: a snapshot opened after that holds them. */
  @Test
  @Timeout(120)
  void aSnapshotWaitsForTheEndOfASuspensionOfAnotherReader() throws Exception {
    final AtomicBoolean suspended = new AtomicBoolean(true);
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final AtomicBoolean openedDuringTheSuspension = new AtomicBoolean();
    final AtomicLong lastTxId = new AtomicLong(-1L);
    flush.setSuspended(db, true);
    final Thread reader = new Thread(() -> {
      try (final PageSnapshot snapshot = pageManager.openSnapshot(db)) {
        openedDuringTheSuspension.set(suspended.get());
        lastTxId.set(snapshot.getLastTxId());
      } catch (final Throwable e) {
        failure.set(e);
      }
    });
    try {
      insertDocument();
      reader.start();
      // Until it is parked in the drain, or it ended because it did not wait
      while (reader.isAlive() && !isInTheDrain(reader))
        Thread.sleep(5);
      assertThat(reader.isAlive()).as("the snapshot must wait for the other reader").isTrue();
    } finally {
      suspended.set(false);
      flush.setSuspended(db, false);
    }
    reader.join();

    assertThat(failure.get()).isNull();
    assertThat(openedDuringTheSuspension).isFalse();
    assertThat(lastTxId.get()).isEqualTo(db.getTransactionManager().getLastTransactionId()).isNotNegative();
  }

  /** The residual drain runs with every committer of the JVM behind the lock, and nothing can write the deferred pages meanwhile. */
  @Test
  void theResidualDrainDoesNotWaitForDeferredPages() throws Exception {
    final Object timeout = db.getConfiguration().getValue(GlobalConfiguration.FLUSH_ALL_PAGES_TIMEOUT);
    db.getConfiguration().setValue(GlobalConfiguration.FLUSH_ALL_PAGES_TIMEOUT, 100L);
    flush.setSuspended(db, true);
    try {
      insertDocument();
      assertThat(flush.hasPendingPagesOfDatabase(db)).isTrue();

      final StallAwareStopwatch stopwatch = StallAwareStopwatch.start();
      assertThat(flush.waitPendingPagesOfDatabaseUntil(db, System.currentTimeMillis() + 60_000L)).isFalse();
      stopwatch.assertGaveUpWithin(30_000L, "a residual drain that gives up at once from one that spends its whole deadline");

      // The suspension outlives the wait of the snapshot, which opens all the same
      try (final PageSnapshot snapshot = pageManager.openSnapshot(db)) {
        assertThat(snapshot.getLastTxId()).as("the files miss the last transaction, so its id must not be claimed").isEqualTo(-1L);
      }
    } finally {
      db.getConfiguration().setValue(GlobalConfiguration.FLUSH_ALL_PAGES_TIMEOUT, timeout);
      flush.setSuspended(db, false);
    }
    assertThat(flush.hasPendingPagesOfDatabase(db)).isFalse();
  }

  /** A second reader that is already draining when the first one suspends the flush: it joins it, instead of timing out and failing. */
  @Test
  @Timeout(120)
  void aReaderDrainingWhenAnotherOneSuspendsTheFlushJoinsIt() throws Exception {
    final CountDownLatch writing = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    PageManager.setPageWriteFaultInjector(id -> {
      if (!db.equals(id.getDatabase()))
        return;
      writing.countDown();
      try {
        release.await(60, TimeUnit.SECONDS);
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    });
    insertDocument();
    assertThat(writing.await(30, TimeUnit.SECONDS)).isTrue();

    final CountDownLatch executed = new CountDownLatch(1);
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final Thread reader = new Thread(() -> {
      try {
        pageManager.suspendFlushAndExecute(db, executed::countDown);
      } catch (final Throwable e) {
        failure.set(e);
      }
    });
    reader.start();
    boolean suspended = false;
    try {
      // Parked in the drain: the page being written keeps it there
      while (reader.isAlive() && !isInTheDrain(reader))
        Thread.sleep(5);

      flush.setSuspended(db, true);
      suspended = true;
      // Deferred: pending for as long as the suspension lasts
      insertDocument();
      release.countDown();

      assertThat(executed.await(30, TimeUnit.SECONDS)).as("the reader must run during the suspension of the other one").isTrue();
      assertThat(pageManager.isPageFlushingSuspended(db)).isTrue();
      assertThat(flush.hasPendingPagesOfDatabase(db)).isTrue();
    } finally {
      release.countDown();
      if (suspended)
        flush.setSuspended(db, false);
      reader.join();
    }
    assertThat(failure.get()).isNull();
    assertThat(pageManager.isPageFlushingSuspended(db)).isFalse();
  }

  /** The backlog found at the call is written, and new pages keep coming: the reader goes on to its barrier, which excludes them. */
  @Test
  @Timeout(120)
  void theDrainEndsUnderCommitsThatNeverPause() {
    // Not started: the test plays both the flush and the commits
    final PageManagerFlushThread notStarted = new PageManagerFlushThread(pageManager, new ContextConfiguration());
    notStarted.backlogSettleMaxMillis = 50L;
    final AtomicBoolean committing = new AtomicBoolean(true);
    notStarted.pageIndex.put(page(0));
    final Thread commits = new Thread(() -> {
      for (int i = 1; committing.get(); i++) {
        notStarted.pageIndex.put(page(i));
        notStarted.pageIndex.remove(page(i - 1).getPageId());
        notStarted.flushedPagesPerDatabase.computeIfAbsent(db, k -> new AtomicLong()).incrementAndGet();
        Thread.onSpinWait();
      }
    });
    commits.start();
    try {
      assertThat(notStarted.waitBacklogOfDatabaseIsFlushed(db, false)).isEqualTo(DrainOutcome.DRAINED);
      assertThat(notStarted.hasPendingPagesOfDatabase(db)).isTrue();
    } finally {
      committing.set(false);
    }
  }

  private static boolean isInTheDrain(final Thread thread) {
    for (final StackTraceElement frame : thread.getStackTrace())
      if (frame.getMethodName().equals("waitBacklogOfDatabaseIsFlushed"))
        return thread.getState() == Thread.State.TIMED_WAITING;
    return false;
  }

  private MutablePage page(final int pageNumber) {
    return new MutablePage(new PageId(db, 999_888, pageNumber), 1024, new byte[1024], 0, 0);
  }

  private void insertDocument() {
    db.transaction(() -> db.newDocument("Doc").set("v", 0).save());
  }
}
