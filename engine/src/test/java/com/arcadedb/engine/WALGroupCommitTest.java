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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.Profiler;
import com.arcadedb.TestHelper;
import com.arcadedb.database.Binary;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.exception.TransactionException;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Schema;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.CallableNoReturn;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Group commit ({@code arcadedb.txWalGroupCommit}): with a WAL flush configured, the commit appends its WAL without
 * flushing it under the file locks and waits for a flush shared with the commits around it before returning.
 * <p>
 * The commits run on new threads: a thread's transaction context reads the setting when it is created, and the test
 * thread's was created with the database, before {@link #beginTest()} turned the setting on.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class WALGroupCommitTest extends TestHelper {
  private static final String TYPE = "GroupCommit";
  private static final String NO_WAL_TYPE = "NoWAL";

  @Override
  protected void beginTest() {
    database.getConfiguration().setValue(GlobalConfiguration.TX_WAL_FLUSH, 1);
    database.getConfiguration().setValue(GlobalConfiguration.TX_WAL_GROUP_COMMIT, true);
    final DocumentType type = database.getSchema().createDocumentType(TYPE);
    type.createProperty("id", String.class);
    type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "id");
  }

  @Test
  void everyCommitWaitsForAFlushOfItsWAL() throws Exception {
    final long commitsBefore = stat("groupCommits");
    final long syncsBefore = stat("groupCommitSyncs");

    runInThreads(1, 50);

    // one at a time nothing can share a flush, and each commit returned only once one covered it
    assertThat(stat("groupCommits") - commitsBefore).isEqualTo(50);
    assertThat(stat("groupCommitSyncs") - syncsBefore).isBetween(1L, 50L);
    assertThat(database.countType(TYPE, false)).isEqualTo(50);
  }

  /** Group commit is the default: a database that only asks for a WAL flush gets it. */
  @Test
  void aWALFlushIsGroupCommittedByDefault() throws Exception {
    assertThat(GlobalConfiguration.TX_WAL_GROUP_COMMIT.getDefValue()).isEqualTo(true);
    database.getConfiguration().setValue(GlobalConfiguration.TX_WAL_GROUP_COMMIT, GlobalConfiguration.TX_WAL_GROUP_COMMIT.getDefValue());
    final long commitsBefore = stat("groupCommits");

    runInThreads(2, 10);

    assertThat(stat("groupCommits") - commitsBefore).isEqualTo(20);
    assertThat(database.countType(TYPE, false)).isEqualTo(20);
  }

  /** The full flush (txWalFlush 2) goes through the same shared flush, with the file's metadata. */
  @Test
  void fullFlushCommitsAreGroupCommittedToo() throws Exception {
    database.getConfiguration().setValue(GlobalConfiguration.TX_WAL_FLUSH, 2);
    final long commitsBefore = stat("groupCommits");

    runInThreads(4, 10);

    assertThat(stat("groupCommits") - commitsBefore).isEqualTo(40);
    reopenDatabase();
    assertThat(database.countType(TYPE, false)).isEqualTo(40);
  }

  @Test
  void concurrentCommitsSurviveACrash() throws Exception {
    final long commitsBefore = stat("groupCommits");

    runInThreads(8, 50);

    assertThat(stat("groupCommits") - commitsBefore).isEqualTo(400);
    assertThat(stat("groupCommitSyncs")).isPositive();

    // every commit returned with its WAL flushed: recovery must find all of them, the pages included
    ((DatabaseInternal) database).kill();
    // the killed instance is still registered: closing it deregisters it without the flush a clean close would do
    database.close();
    database = factory.open();

    assertThat(database.countType(TYPE, false)).isEqualTo(400);
    database.transaction(() -> {
      for (int t = 0; t < 8; t++)
        for (int i = 0; i < 50; i++)
          assertThat(database.lookupByKey(TYPE, "id", t + "-" + i).hasNext()).isTrue();
    });
  }

  /**
   * Group commits mixed with commits that do not defer their flush on the same type, so each reads pages the others published:
   * a synchronous page flush (its WAL flush is its own, after the pending group commits are flushed) and txWalFlush 0 (its
   * pages wait for the group commits they may carry). All of them must survive a crash and recover without a version gap.
   */
  @Test
  void groupCommitsMixedWithCommitsThatDoNotDeferSurviveACrash() throws Exception {
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final List<Thread> workers = new ArrayList<>();
    for (int t = 0; t < 6; t++) {
      final int thread = t;
      final Thread worker = new Thread(() -> {
        try {
          database.begin();
          if (thread == 4)
            ((DatabaseInternal) database).getTransaction().setAsyncFlush(false);
          else if (thread == 5)
            ((DatabaseInternal) database).getTransaction().setWALFlush(WALFile.FlushType.NO);
          database.rollback();
          for (int i = 0; i < 50; i++) {
            final int item = i;
            database.transaction(() -> database.newDocument(TYPE).set("id", "mixed-" + thread + "-" + item).save());
          }
        } catch (final Throwable e) {
          failure.compareAndSet(null, e);
        }
      });
      workers.add(worker);
      worker.start();
    }
    for (final Thread worker : workers)
      worker.join();
    assertThat(failure.get()).isNull();

    ((DatabaseInternal) database).kill();
    database.close();
    database = factory.open();

    assertThat(database.countType(TYPE, false)).isEqualTo(300);
  }

  /**
   * A flush that fails after the pages were published: the commit must not report success, and the database is fenced so that
   * nothing commits on top of a transaction that may not be durable. The close keeps the WAL (the fenced database's pages
   * were discarded, not written) and the reopen's recovery replays it.
   * <p>
   * The page flush is suspended so that the commit is the one that runs the failing flush (see
   * {@link #withPageFlushSuspended}): when the flush thread runs it first, the fence lands while the commit is still
   * publishing, and the commit fails on the fence instead of on its own flush.
   */
  @Test
  void aFailedFlushFailsTheCommitAndFencesTheDatabase() throws Exception {
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final TransactionManager transactionManager = ((DatabaseInternal) database).getTransactionManager();
    transactionManager.walSyncFaultInjector = file -> {
      throw new IOException("injected WAL flush failure");
    };
    try {
      withPageFlushSuspended(() -> {
        final Thread worker = new Thread(() -> {
          try {
            database.transaction(() -> database.newDocument(TYPE).set("id", "flush-failure").save());
          } catch (final Throwable e) {
            failure.set(e);
          }
        });
        worker.start();
        worker.join();
      });
    } finally {
      transactionManager.walSyncFaultInjector = null;
    }

    assertThat(failure.get()).isInstanceOf(TransactionException.class).hasMessageContaining("could not be flushed");
    assertThat(((DatabaseInternal) database).isFencedForRecovery()).isTrue();

    database.close();
    database = factory.open();
    assertThat(((DatabaseInternal) database).isFencedForRecovery()).isFalse();
    // looked up, not counted: the cached record count is persisted at close and would answer 1 even for a lost record
    database.transaction(() -> assertThat(database.lookupByKey(TYPE, "id", "flush-failure").hasNext()).isTrue());
  }

  /**
   * Many commits waiting on flush passes that all fail: none of them may report success, every one is released (no thread
   * stays parked on a pass), and whatever they wrote is recovered by the reopen.
   */
  @Test
  void failedFlushesReleaseEveryWaiterWithoutASuccess() throws Exception {
    final TransactionManager transactionManager = ((DatabaseInternal) database).getTransactionManager();
    transactionManager.walSyncFaultInjector = file -> {
      // long enough for the other commits to queue on this pass
      try {
        Thread.sleep(20);
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
      throw new IOException("injected WAL flush failure");
    };
    final AtomicInteger succeeded = new AtomicInteger();
    final AtomicInteger failed = new AtomicInteger();
    final List<Thread> workers = new ArrayList<>();
    try {
      for (int t = 0; t < 8; t++) {
        final int thread = t;
        final Thread worker = new Thread(() -> {
          try {
            database.transaction(() -> database.newDocument(TYPE).set("id", "fail-" + thread).save());
            succeeded.incrementAndGet();
          } catch (final Throwable e) {
            failed.incrementAndGet();
          }
        });
        workers.add(worker);
        worker.start();
      }
      for (final Thread worker : workers) {
        worker.join(30_000);
        assertThat(worker.isAlive()).as("a commit stayed parked on a failed flush pass").isFalse();
      }
    } finally {
      transactionManager.walSyncFaultInjector = null;
    }

    assertThat(succeeded.get()).isZero();
    assertThat(failed.get()).isEqualTo(8);
    assertThat(((DatabaseInternal) database).isFencedForRecovery()).isTrue();

    database.close();
    database = factory.open();
    assertThat(((DatabaseInternal) database).isFencedForRecovery()).isFalse();
  }

  /**
   * Issue #16328: the page of a txWAL=false commit published while a group commit is pending carries that commit's ticket, but no WAL
   * record describes it. A fenced database must write it, once the WAL it waits for is durable, instead of leaving it to a
   * recovery that has nothing to replay.
   */
  @Test
  void aPageWithoutWALPublishedDuringAGroupCommitSurvivesAFence() throws Exception {
    final List<PageId> written = commitWithoutWALDuringAGroupCommitThenFence(false);

    database.close();
    database = factory.open();
    assertThat(((DatabaseInternal) database).isFencedForRecovery()).isFalse();
    final long[] found = { 0 };
    database.iterateType(NO_WAL_TYPE, false).forEachRemaining(r -> found[0]++);
    assertThat(found[0]).as("the record of the committed txWAL=false transaction").isEqualTo(1);
    assertThat(written).as("its page must have been written while the database was fenced").isNotEmpty();
    database.transaction(() -> assertThat(database.lookupByKey(TYPE, "id", "pending").hasNext()).isTrue());
  }

  /** The WAL rule holds on a fenced database too: with the flush of the pending group commit failing, that page stays out of its file. */
  @Test
  void aPageWithoutWALIsNotWrittenBeforeTheGroupCommitItMayCarryIsDurable() throws Exception {
    final List<PageId> written = commitWithoutWALDuringAGroupCommitThenFence(true);
    assertThat(written).as("no page may reach its file before the WAL it depends on").isEmpty();

    database.close();
    ((DatabaseInternal) database).getTransactionManager().walSyncFaultInjector = null;
    database = factory.open();
    database.transaction(() -> assertThat(database.lookupByKey(TYPE, "id", "pending").hasNext()).isTrue());
  }

  /**
   * Commits a txWAL=false record of {@link #NO_WAL_TYPE} while a group commit is held inside its WAL flush, fences the database, and
   * lets the flush end or, with {@code failWALFlush}, fail from then on. The page flush is suspended meanwhile, and has written what
   * it could when this returns.
   *
   * @return the pages of {@link #NO_WAL_TYPE} written to their file
   */
  private List<PageId> commitWithoutWALDuringAGroupCommitThenFence(final boolean failWALFlush) throws Exception {
    final DatabaseInternal db = (DatabaseInternal) database;
    final int noWALFileId = db.getSchema().createDocumentType(NO_WAL_TYPE, 1).getBuckets(false).getFirst().getFileId();
    assertThat(PageManager.INSTANCE.waitAllPagesOfDatabaseAreFlushed(db)).isTrue();

    final List<PageId> written = Collections.synchronizedList(new ArrayList<>());
    final CountDownLatch flushing = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    final TransactionManager transactionManager = db.getTransactionManager();
    transactionManager.walSyncFaultInjector = file -> {
      flushing.countDown();
      try {
        release.await(30, TimeUnit.SECONDS);
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
      if (failWALFlush)
        throw new IOException("injected WAL flush failure");
    };
    PageManager.setPageWriteFaultInjector(pageId -> {
      if (pageId.getFileId() == noWALFileId && db.getName().equals(pageId.getDatabase().getName()))
        written.add(pageId);
    });
    try {
      withPageFlushSuspended(() -> {
        final Thread groupCommit = new Thread(() -> {
          try {
            database.transaction(() -> database.newDocument(TYPE).set("id", "pending").save());
          } catch (final TransactionException e) {
            // expected when its WAL flush fails
          }
        });
        groupCommit.start();
        try {
          assertThat(flushing.await(30, TimeUnit.SECONDS)).as("the group commit must reach its WAL flush").isTrue();
          assertThat(transactionManager.getPendingWALSyncTicket()).isPositive();

          db.begin();
          db.getTransaction().setUseWAL(false);
          db.newDocument(NO_WAL_TYPE).set("id", "no-wal").save();
          db.commit();
          ((LocalDatabase) db.getEmbedded()).fenceForRecovery("test: fenced while a page with no WAL record waits for its flush");
        } finally {
          release.countDown();
          groupCommit.join();
        }
      });
      // written by the resume, or after it by the flush thread when that had not polled the batch yet
      assertThat(PageManager.INSTANCE.waitAllPagesOfDatabaseAreFlushed(db)).isTrue();
    } finally {
      PageManager.setPageWriteFaultInjector(null);
      if (!failWALFlush)
        transactionManager.walSyncFaultInjector = null;
    }
    assertThat(db.isFencedForRecovery()).isTrue();
    return written;
  }

  /**
   * The close of a fenced database keeps the WAL also without group commit (#5053 regime): the reopen recovers the committed
   * records whatever the flush pipeline did with their pages while the database was fenced.
   */
  @Test
  void aFencedDatabaseKeepsItsWALOnCloseWithoutGroupCommit() throws Exception {
    database.getConfiguration().setValue(GlobalConfiguration.TX_WAL_GROUP_COMMIT, false);
    runInThreads(1, 10);

    ((LocalDatabase) ((DatabaseInternal) database).getEmbedded()).fenceForRecovery("test: fenced after the commits");
    database.close();
    assertThat(new File(getDatabasePath()).listFiles((dir, name) -> name.endsWith(".wal"))).isNotEmpty();

    database = factory.open();
    assertThat(((DatabaseInternal) database).isFencedForRecovery()).isFalse();
    database.transaction(() -> {
      for (int i = 0; i < 10; i++)
        assertThat(database.lookupByKey(TYPE, "id", "0-" + i).hasNext()).isTrue();
    });
  }

  /**
   * The WAL rule: a page of a group commit reaches its data file only after the shared flush of its WAL completed. The flush is
   * slowed down so the background page flush gets to the page while it is still running; every page write of this database
   * must then come after a completed flush. Removing the wait in {@code PageManager.flushPage} makes it fail.
   */
  @Test
  void aPageReachesItsDataFileOnlyAfterItsWALIsFlushed() throws Exception {
    final TransactionManager transactionManager = ((DatabaseInternal) database).getTransactionManager();
    // the pages of the schema created in beginTest() must not be flushed while the probe below is installed
    assertThat(PageManager.INSTANCE.waitAllPagesOfDatabaseAreFlushed(database)).isTrue();
    final long syncsBefore = stat("groupCommitSyncs");
    final List<Long> syncsAtPageWrite = Collections.synchronizedList(new ArrayList<>());
    transactionManager.walSyncFaultInjector = file -> {
      try {
        Thread.sleep(300);
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    };
    PageManager.setPageWriteFaultInjector(pageId -> {
      if (database.getName().equals(pageId.getDatabase().getName()))
        syncsAtPageWrite.add(stat("groupCommitSyncs") - syncsBefore);
    });
    try {
      runInThreads(1, 1);
      PageManager.INSTANCE.waitAllPagesOfDatabaseAreFlushed(database);
    } finally {
      PageManager.setPageWriteFaultInjector(null);
      transactionManager.walSyncFaultInjector = null;
    }

    assertThat(syncsAtPageWrite).isNotEmpty().allMatch(completedFlushes -> completedFlushes >= 1);
  }

  /**
   * Issue #10509: the WAL write of a group commit happens after the commit released its file locks, so the next commit on the
   * same type does not queue behind a write that the shared flush can slow down. Every WAL write of this commit must find no
   * file locked. Writing under the locks, as before, makes it fail.
   * <p>
   * The page flush is suspended (see {@link #withPageFlushSuspended}): the flush thread may run the shared flush, and so write
   * the record, while the commit still holds the locks it is about to release, which says nothing about the commit.
   */
  @Test
  void aGroupCommitWritesItsWALOutsideTheFileLocks() throws Exception {
    final TransactionManager transactionManager = ((DatabaseInternal) database).getTransactionManager();
    final List<Integer> locksHeldAtWALWrite = Collections.synchronizedList(new ArrayList<>());
    final Callable<Void> probe = () -> {
      locksHeldAtWALWrite.add(transactionManager.getLockStats().size());
      return null;
    };
    ((DatabaseInternal) database).registerCallback(DatabaseInternal.CALLBACK_EVENT.TX_AFTER_WAL_WRITE, probe);
    try {
      withPageFlushSuspended(() -> runInThreads(1, 5));
    } finally {
      ((DatabaseInternal) database).unregisterCallback(DatabaseInternal.CALLBACK_EVENT.TX_AFTER_WAL_WRITE, probe);
    }

    assertThat(locksHeldAtWALWrite).hasSize(5).allMatch(held -> held == 0);
  }

  /**
   * A WAL write that fails is retried by the next flush pass, never skipped: no commit may report success while a transaction
   * it may have read was lost. Every commit that succeeded must be found after the reopen.
   */
  @Test
  void aFailedWALWriteNeverLetsALaterCommitSucceedWithoutIt() throws Exception {
    final TransactionManager transactionManager = ((DatabaseInternal) database).getTransactionManager();
    final AtomicInteger writes = new AtomicInteger();
    transactionManager.walSyncFaultInjector = new TransactionManager.WALSyncFaultInjector() {
      @Override
      public void beforeSync(final WALFile file) {
      }

      @Override
      public void beforeWrite(final long txId) throws IOException {
        // the third WAL write fails once
        if (writes.incrementAndGet() == 3)
          throw new IOException("injected WAL write failure");
      }
    };
    final List<String> committed = Collections.synchronizedList(new ArrayList<>());
    final AtomicInteger failed = new AtomicInteger();
    final List<Thread> workers = new ArrayList<>();
    try {
      for (int t = 0; t < 4; t++) {
        final int thread = t;
        final Thread worker = new Thread(() -> {
          for (int i = 0; i < 5; i++) {
            final String id = "write-" + thread + "-" + i;
            try {
              database.transaction(() -> database.newDocument(TYPE).set("id", id).save());
              committed.add(id);
            } catch (final Throwable e) {
              failed.incrementAndGet();
            }
          }
        });
        workers.add(worker);
        worker.start();
      }
      for (final Thread worker : workers) {
        worker.join(30_000);
        assertThat(worker.isAlive()).as("a commit stayed parked on a failed WAL write").isFalse();
      }
    } finally {
      transactionManager.walSyncFaultInjector = null;
    }

    assertThat(failed.get()).isPositive();
    assertThat(((DatabaseInternal) database).isFencedForRecovery()).isTrue();

    database.close();
    database = factory.open();
    database.transaction(() -> {
      for (final String id : committed)
        assertThat(database.lookupByKey(TYPE, "id", id).hasNext()).as("committed " + id).isTrue();
    });
  }

  /**
   * A group commit's WAL record is written after its pages were published, so the flush pipeline can release a page (its file
   * was dropped) before the record reaches the WAL. The write must not count that page as waiting for its flush: nothing
   * would ever acknowledge it, and every later clean close would keep the WAL for recovery.
   */
  @Test
  void aPageReleasedBeforeItsWALRecordIsWrittenIsNotCounted() throws Exception {
    final DatabaseInternal db = (DatabaseInternal) database;
    final WALFile walFile = new WALFile(new File(getDatabasePath(), "released-page.wal").getAbsolutePath());
    try {
      final int pageSize = 65_536;
      // a file id no file has: the flush pipeline releases the page as the page of a dropped file
      final MutablePage page = new MutablePage(new PageId(db, 999_999, 0), pageSize, new byte[pageSize], 0, 0);
      page.writeByteArray(0, new byte[] { 1, 2, 3 });
      final Binary buffer = WALFile.writeTransactionToBuffer(List.of(page), 1);

      PageManager.INSTANCE.flushPage(page);
      walFile.writeTransactionToFile(db, List.of(page), WALFile.FlushType.NO, walFile, 1, buffer);

      assertThat(walFile.getPendingPagesToFlush()).isZero();
    } finally {
      walFile.drop();
    }
  }

  /**
   * Issue #10509: the group commit and the commit file locks are visible from the profiler (server metrics, Studio), not only
   * from {@code TransactionManager.getStats()}. Lower bounds: the profiler sums every database of the JVM.
   */
  @Test
  void theGroupCommitAndTheCommitLocksReachTheProfiler() throws Exception {
    runInThreads(4, 10);

    final JSONObject json = Profiler.INSTANCE.toJSON();
    assertThat(json.getJSONObject("walGroupCommits").getLong("count")).isGreaterThanOrEqualTo(40);
    assertThat(json.getJSONObject("walGroupCommitSyncs").getLong("count")).isPositive();
    assertThat(json.getJSONObject("commitLockHolds").getLong("count")).isGreaterThanOrEqualTo(40);
    assertThat(json.getJSONObject("commitLockHoldTime").getLong("count")).isPositive();
    assertThat(json.getJSONObject("commitLockHandOffs").getLong("count")).isNotNegative();
    assertThat(json.getJSONObject("commitLockHandOffTime").getLong("count")).isNotNegative();
  }

  /** A thread with the synchronous page flush never defers: its pages would reach their data files inside the commit. */
  @Test
  void aSynchronousPageFlushNeverDefers() throws Exception {
    final long commitsBefore = stat("groupCommits");
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final Thread worker = new Thread(() -> {
      try {
        database.begin();
        ((DatabaseInternal) database).getTransaction().setAsyncFlush(false);
        database.rollback();
        for (int i = 0; i < 10; i++) {
          final int item = i;
          database.transaction(() -> database.newDocument(TYPE).set("id", "sync-" + item).save());
        }
      } catch (final Throwable e) {
        failure.set(e);
      }
    });
    worker.start();
    worker.join();

    assertThat(failure.get()).isNull();
    assertThat(stat("groupCommits")).isEqualTo(commitsBefore);
    assertThat(database.countType(TYPE, false)).isEqualTo(10);
  }

  @Test
  void withoutTheSettingNothingIsDeferred() throws Exception {
    database.getConfiguration().setValue(GlobalConfiguration.TX_WAL_GROUP_COMMIT, false);
    final long commitsBefore = stat("groupCommits");

    runInThreads(2, 20);

    assertThat(stat("groupCommits")).isEqualTo(commitsBefore);
    assertThat(database.countType(TYPE, false)).isEqualTo(40);
  }

  @Test
  void aClosedDatabaseKeepsEveryGroupCommit() throws Exception {
    runInThreads(4, 25);

    reopenDatabase();

    assertThat(database.countType(TYPE, false)).isEqualTo(100);
  }

  private void runInThreads(final int threads, final int commitsPerThread) throws Exception {
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final List<Thread> workers = new ArrayList<>();
    for (int t = 0; t < threads; t++) {
      final int thread = t;
      final Thread worker = new Thread(() -> {
        try {
          for (int i = 0; i < commitsPerThread; i++) {
            final int item = i;
            database.transaction(() -> database.newDocument(TYPE).set("id", thread + "-" + item).save());
          }
        } catch (final Throwable e) {
          failure.compareAndSet(null, e);
        }
      });
      workers.add(worker);
      worker.start();
    }
    for (final Thread worker : workers)
      worker.join();
    assertThat(failure.get()).isNull();
  }

  /**
   * Runs {@code body} with the page flush of this database suspended. A published page of a group commit carries its WAL
   * ticket, and the flush thread that reaches it before the WAL is durable runs the shared flush itself (the WAL rule in
   * {@code PageManager.flushPage}): that can happen between the commit publishing its pages and releasing its file locks, so
   * which of the two writes and flushes the record is a matter of scheduling. Suspended, the flush thread defers the pages
   * instead of flushing them, and every flush is run by a commit waiting for its own. {@code suspendFlushAndExecute} logs and
   * swallows what its callback throws, so a failure is carried out and rethrown here.
   */
  private void withPageFlushSuspended(final CallableNoReturn body) throws Exception {
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final AtomicBoolean ran = new AtomicBoolean();
    ((DatabaseInternal) database).getPageManager().suspendFlushAndExecute(database, () -> {
      try {
        body.call();
        ran.set(true);
      } catch (final Throwable e) {
        failure.set(e);
      }
    });
    if (failure.get() instanceof Error error)
      throw error;
    if (failure.get() instanceof Exception exception)
      throw exception;
    assertThat(ran.get()).as("the body run with the page flush suspended must have completed").isTrue();
  }

  private long stat(final String name) {
    final Map<String, Object> stats = ((DatabaseInternal) database).getTransactionManager().getStats();
    return (Long) stats.get(name);
  }
}
