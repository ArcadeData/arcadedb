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
package com.arcadedb.index;

import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.DeferredReadEvents;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.engine.LocalBucket;
import com.arcadedb.event.AfterRecordReadListener;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14558: under REPEATABLE_READ an index lookup that overlapped any commit released every page the transaction had pinned of
 * the files it read, the pages that EARLIER statements of the transaction read included. The next read of a record then answered the
 * newest committed state: two identical index reads of one transaction answered different values, and an update built on the old
 * value passed the version check at commit (a lost update).
 * <p>
 * The overlap is made deterministic with the observer of the records a lookup loads, which needs a read listener to be there: it
 * commits a record of an unrelated type from another thread while the lookup is loading its first record, which is inside the window
 * the lookup samples the publication sequence around.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class RepeatableReadIndexLookupSnapshotIssue14558Test extends TestHelper {
  private static final int RECORDS  = 10;
  private static final int WIDE     = 40;
  private static final int WIDE_PAD = 3_000;

  private RID                          counterRid;
  private final AtomicInteger          overlaps       = new AtomicInteger();
  private final AtomicInteger          loadsAfterOverlap = new AtomicInteger();
  private final AtomicReference<Runnable> overlapWork = new AtomicReference<>();
  private final AtomicReference<Thread> reader        = new AtomicReference<>();
  private AfterRecordReadListener      listener;

  @Override
  protected void beginTest() {
    database.transaction(() -> {
      final DocumentType counter = database.getSchema().buildDocumentType().withName("Counter").withTotalBuckets(1).create();
      counter.createProperty("id", Type.INTEGER);
      counter.createProperty("n", Type.INTEGER);
      counter.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "id");
      for (int i = 0; i < RECORDS; i++) {
        final MutableDocument document = database.newDocument("Counter").set("id", i).set("n", 0).save();
        if (i == 0)
          counterRid = document.getIdentity();
      }

      database.getSchema().buildDocumentType().withName("Other").withTotalBuckets(1).create().createProperty("v", Type.INTEGER);

      // records of about 3 KB: the bucket spans several pages, so the record read earlier and the one looked up later can be on
      // different ones
      final DocumentType wide = database.getSchema().buildDocumentType().withName("Wide").withTotalBuckets(1).create();
      wide.createProperty("id", Type.INTEGER);
      wide.createProperty("n", Type.INTEGER);
      wide.createProperty("pad", Type.STRING);
      wide.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "id");
      final String pad = "x".repeat(WIDE_PAD);
      for (int i = 0; i < WIDE; i++)
        database.newDocument("Wide").set("id", i).set("n", 0).set("pad", pad).save();
    });

    listener = record -> record;
    DeferredReadEvents.setRecordLoadedObserver(() -> {
      if (Thread.currentThread() != reader.get())
        return;
      final Runnable work = overlapWork.getAndSet(null);
      if (work != null) {
        overlaps.incrementAndGet();
        work.run();
      } else if (overlaps.get() > 0)
        loadsAfterOverlap.incrementAndGet();
    });
    database.getSchema().getType("Counter").getEvents().registerListener(listener);
    database.getSchema().getType("Wide").getEvents().registerListener(listener);
  }

  @AfterEach
  void unregister() {
    DeferredReadEvents.setRecordLoadedObserver(null);
    overlapWork.set(null);
    if (listener != null && database != null && database.isOpen()) {
      database.getSchema().getType("Counter").getEvents().unregisterListener(listener);
      database.getSchema().getType("Wide").getEvents().unregisterListener(listener);
    }
  }

  private TypeIndex counterIndex() {
    return (TypeIndex) database.getSchema().getIndexByName("Counter[id]");
  }

  /**
   * A transaction read a record by RID, another one changed it, and a lookup of it through the index overlaps a commit that touched
   * an unrelated type: the lookup must answer what the transaction pinned, not the newest state.
   */
  @Test
  @Timeout(120)
  void consistentKeyLookupKeepsWhatAnEarlierReadPinnedWhenAnUnrelatedCommitOverlaps() throws Exception {
    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      assertThat(nOfRid(counterRid)).isEqualTo(0);

      inAnotherThread(() -> database.newDocument("Counter").set("id", 100).set("n", 0).save());
      setNInAnotherThread(counterRid, 1);

      overlapWithAnUnrelatedCommit();
      final List<IndexCursorEntry> entries = ConsistentKeyLookup.lookup((DatabaseInternal) database, counterIndex(),
          List.<Object[]>of(new Object[] { 0 }));
      assertThat(overlaps.get()).as("the unrelated commit landed inside the lookup").isEqualTo(1);
      assertThat(loadsAfterOverlap.get()).as("the lookup was made again").isGreaterThanOrEqualTo(1);
      assertThat(entries).hasSize(1);
      assertThat(entries.getFirst().record.asDocument().getInteger("n")).isEqualTo(0);

      // identical reads of one transaction agree, by index and by RID
      assertThat(ConsistentKeyLookup.lookup((DatabaseInternal) database, counterIndex(), List.<Object[]>of(new Object[] { 0 }))
          .getFirst().record.asDocument().getInteger("n")).isEqualTo(0);
      assertThat(nOfRid(counterRid)).isEqualTo(0);
    } finally {
      database.rollback();
    }
  }

  /** Same through the SQL point lookup: {@code SELECT n FROM Counter WHERE id = 0} twice in one transaction. */
  @Test
  @Timeout(120)
  void sqlIndexLookupKeepsWhatAnEarlierReadPinnedWhenAnUnrelatedCommitOverlaps() throws Exception {
    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      assertThat(nBySql("Counter", 0)).isEqualTo(0);

      setNInAnotherThread(counterRid, 1);

      overlapWithAnUnrelatedCommit();
      assertThat(nBySql("Counter", 0)).isEqualTo(0);
      assertThat(overlaps.get()).as("the unrelated commit landed inside the lookup").isEqualTo(1);
      assertThat(loadsAfterOverlap.get()).as("the lookup was made again").isGreaterThanOrEqualTo(1);

      assertThat(nBySql("Counter", 0)).isEqualTo(0);
      assertThat(nOfRid(counterRid)).isEqualTo(0);
    } finally {
      database.rollback();
    }
  }

  /**
   * The read-modify-write of the issue: a transaction reads {@code n} through the index, another one increments it, and the first
   * writes its own increment of what it read. Both increments are acknowledged only if the second one is refused with a retryable
   * conflict, or the counter would show one.
   */
  @Test
  @Timeout(120)
  void aReadModifyWriteThatReadAnOldValueDoesNotCommitOverAConcurrentIncrement() throws Exception {
    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      final int read = nBySql("Counter", 0);
      assertThat(read).isEqualTo(0);

      setNInAnotherThread(counterRid, read + 1);

      overlapWithAnUnrelatedCommit();
      assertThatThrownBy(() -> {
        database.command("sql", "UPDATE Counter SET n = " + (read + 1) + " WHERE id = 0");
        database.commit();
      }).isInstanceOf(NeedRetryException.class);
      assertThat(overlaps.get()).as("the unrelated commit landed inside the lookup").isEqualTo(1);
      assertThat(loadsAfterOverlap.get()).as("the lookup was made again").isGreaterThanOrEqualTo(1);
    } finally {
      if (database.isTransactionActive())
        database.rollback();
    }

    // the increment that was acknowledged is the one that stays
    assertThat(committedN(counterRid)).isEqualTo(1);
  }

  /**
   * A record committed after the transaction pinned its page is still found (#13159), and only the page that lacked it is read again:
   * a record of another page of the bucket, read earlier, keeps answering what the transaction read.
   */
  @Test
  @Timeout(120)
  void aRecordCommittedOnAPinnedPageIsFoundWithoutReleasingTheOtherPagesOfTheBucket() throws Exception {
    final int newId = 1_000;
    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      // pins every page of the bucket
      final List<RID> rids = new ArrayList<>();
      database.scanType("Wide", false, record -> {
        rids.add(record.getIdentity());
        return true;
      });
      assertThat(rids).hasSize(WIDE);

      final RID created = createWideInAnotherThread(newId);
      final int maxRecordsInPage = ((LocalBucket) database.getSchema().getBucketById(created.getBucketId())).getMaxRecordsInPage();
      final long createdPage = created.getPosition() / maxRecordsInPage;
      assertThat(rids.stream().map(r -> r.getPosition() / maxRecordsInPage).distinct().count()).as("pages the transaction pinned")
          .isGreaterThan(1);
      assertThat(rids.stream().anyMatch(r -> r.getPosition() / maxRecordsInPage == createdPage))
          .as("the new record is on a page the transaction pinned before").isTrue();

      // a record of another page changes meanwhile
      final RID other = rids.stream().filter(r -> r.getPosition() / maxRecordsInPage != createdPage).findFirst().orElseThrow();
      setNInAnotherThread(other, 7);

      assertThat(nBySql("Wide", newId)).as("the record committed on a pinned page").isEqualTo(0);
      assertThat(nOfRid(other)).as("a record of a page nothing was missing on").isEqualTo(0);
    } finally {
      database.rollback();
    }
  }

  /** Same through a range scan of the index: the entry of the record committed on a pinned page is reconciled, and found. */
  @Test
  @Timeout(120)
  void aRecordCommittedOnAPinnedPageIsFoundByARangeScan() throws Exception {
    final int newId = 1_000;
    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      final AtomicInteger lastPage = new AtomicInteger(-1);
      database.scanType("Wide", false, record -> {
        lastPage.accumulateAndGet((int) pageOf(record.getIdentity()), Math::max);
        return true;
      });

      final RID created = createWideInAnotherThread(newId);
      assertThat(pageOf(created)).as("the new record is on a page of the bucket the transaction pinned").isLessThanOrEqualTo(lastPage.get());

      try (final ResultSet rs = database.query("sql", "SELECT id FROM Wide WHERE id >= " + (newId - 1) + " ORDER BY id")) {
        assertThat(rs.hasNext()).isTrue();
        assertThat((int) rs.next().getProperty("id")).isEqualTo(newId);
        assertThat(rs.hasNext()).isFalse();
      }
    } finally {
      database.rollback();
    }
  }

  /**
   * The reconcile of a range scan when the key moves twice: the entry it read names a record a commit deleted, and the key now names a
   * replacement created on a page the transaction pinned before it existed. The page of the deleted record is read again, and so must
   * the page of the replacement be, or the row is dropped.
   */
  @Test
  @Timeout(120)
  void aReplacementOnAPinnedPageIsFoundByARangeScan() throws Exception {
    // where a small record of the bucket lands now: a probe is created and taken away again, so its page is known and its slot free
    final RID probe = createWideInAnotherThread(-1);
    final long targetPage = pageOf(probe);
    inAnotherThread(() -> database.deleteRecord(database.lookupByRID(probe, true)));

    // one record of that page, which the transaction reads, and one of another page, which it never does, to be replaced
    final List<RID> rids = new ArrayList<>();
    final List<Integer> ids = new ArrayList<>();
    database.transaction(() -> database.scanType("Wide", false, record -> {
      rids.add(record.getIdentity());
      ids.add(record.asDocument().getInteger("id"));
      return true;
    }));
    int pinnedAt = -1;
    int replacedAt = -1;
    for (int i = 0; i < rids.size(); i++)
      if (pageOf(rids.get(i)) == targetPage)
        pinnedAt = i;
      else
        replacedAt = i;
    assertThat(pinnedAt).as("a record on the page the next record lands on").isGreaterThanOrEqualTo(0);
    assertThat(replacedAt).as("a record on another page").isGreaterThanOrEqualTo(0);
    final RID pinnedRid = rids.get(pinnedAt);
    final RID replacedRid = rids.get(replacedAt);
    final int replaced = ids.get(replacedAt);

    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      // pins the page of the record that stays, and the index pages as they are now: the entry of the replaced key is read from them
      assertThat(nBySql("Wide", ids.get(pinnedAt))).isEqualTo(0);
      assertThat(nOfRid(pinnedRid)).isEqualTo(0);

      // the record of the page nothing pinned is replaced by one that lands on the page the transaction pinned
      final AtomicReference<RID> replacement = new AtomicReference<>();
      inAnotherThread(() -> {
        database.deleteRecord(database.lookupByRID(replacedRid, true));
        replacement.set(database.newDocument("Wide").set("id", replaced).set("n", 0).set("pad", "").save().getIdentity());
      });
      assertThat(pageOf(replacement.get())).as("the replacement is on the page the transaction pinned").isEqualTo(targetPage);

      try (final ResultSet rs = database.query("sql", "SELECT id FROM Wide WHERE id >= " + replaced + " AND id < " + (replaced + 1) + " ORDER BY id")) {
        assertThat(rs.hasNext()).isTrue();
        assertThat((int) rs.next().getProperty("id")).isEqualTo(replaced);
        assertThat(rs.hasNext()).isFalse();
      }
    } finally {
      database.rollback();
    }
  }

  private long pageOf(final RID rid) {
    return rid.getPosition() / ((LocalBucket) database.getSchema().getBucketById(rid.getBucketId())).getMaxRecordsInPage();
  }

  /**
   * The shape of the report: one writer commits to the counter and to an unrelated type without pause, and REPEATABLE_READ readers read
   * the counter by RID, by index, by index and by RID again. Every read of one transaction must answer the same value.
   */
  @Test
  @Tag("slow")
  @Timeout(300)
  void readersOfARepeatableReadTransactionAgreeWhileAWriterCommits() throws Exception {
    final int readers = 3;
    final int transactionsPerReader = 400;
    final AtomicBoolean stop = new AtomicBoolean();
    final AtomicInteger violations = new AtomicInteger();
    final AtomicReference<Throwable> error = new AtomicReference<>();

    final Thread writer = new Thread(() -> {
      try {
        while (!stop.get())
          database.transaction(() -> {
            final MutableDocument counter = database.lookupByRID(counterRid, true).asDocument().modify();
            counter.set("n", counter.getInteger("n") + 1).save();
            database.newDocument("Other").set("v", 1).save();
          });
      } catch (final Throwable t) {
        error.compareAndSet(null, t);
      }
    });

    final List<Thread> threads = new ArrayList<>();
    for (int r = 0; r < readers; r++) {
      final Thread readerThread = new Thread(() -> {
        try {
          for (int i = 0; i < transactionsPerReader; i++) {
            database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
            try {
              final int byRid = nOfRid(counterRid);
              final int byIndex = nBySql("Counter", 0);
              final int byIndexAgain = nBySql("Counter", 0);
              final int byRidAgain = nOfRid(counterRid);
              if (byRid != byIndex || byRid != byIndexAgain || byRid != byRidAgain)
                violations.incrementAndGet();
            } finally {
              database.rollback();
            }
          }
        } catch (final Throwable t) {
          error.compareAndSet(null, t);
        }
      });
      threads.add(readerThread);
    }

    writer.start();
    try {
      threads.forEach(Thread::start);
      for (final Thread thread : threads)
        thread.join();
    } finally {
      // an interrupted join must not leave the writer committing into a database the teardown drops
      stop.set(true);
      writer.join(30_000);
      for (final Thread thread : threads)
        thread.join(30_000);
      assertThat(writer.isAlive()).as("the writer ended").isFalse();
    }

    assertThat(error.get()).isNull();
    assertThat(violations.get()).as("transactions that read two values of one record").isZero();
  }

  /** The helper below fails a test whose worker is late, but not while the worker runs: the teardown drops the database. */
  @Test
  @Timeout(120)
  void aLateWorkerHasEndedWhenTheHelperFails() {
    final AtomicBoolean ended = new AtomicBoolean();
    assertThatThrownBy(() -> inAnotherThread(() -> {
      sleepUntilInterrupted();
      // does not stop for the interrupt, and keeps going for longer than the helper gave it
      sleep(1_000);
      ended.set(true);
    }, 200)).isInstanceOf(AssertionError.class).hasMessageContaining("still running");
    assertThat(ended).isTrue();
  }

  /** Same when the wait itself is interrupted, once and then again while the helper waits for the worker to end. */
  @Test
  @Timeout(120)
  void theWorkerOfAnInterruptedWaitHasEndedWhenTheHelperThrows() {
    final Thread caller = Thread.currentThread();
    final AtomicBoolean ended = new AtomicBoolean();
    assertThatThrownBy(() -> inAnotherThread(() -> {
      caller.interrupt();
      sleepUntilInterrupted();
      caller.interrupt();
      sleep(1_000);
      ended.set(true);
    }, 30_000)).isInstanceOf(InterruptedException.class);
    assertThat(ended).isTrue();
    // nothing of it is left for the teardown
    Thread.interrupted();
  }

  private static void sleepUntilInterrupted() {
    try {
      Thread.sleep(60_000);
    } catch (final InterruptedException ignored) {
      // the interrupt the worker waited for
    }
  }

  private static void sleep(final long ms) {
    try {
      Thread.sleep(ms);
    } catch (final InterruptedException e) {
      throw new IllegalStateException(e);
    }
  }

  private int nOfRid(final RID rid) {
    return database.lookupByRID(rid, true).asDocument().getInteger("n");
  }

  private int committedN(final RID rid) {
    final AtomicInteger n = new AtomicInteger(-1);
    inAnotherThreadUnchecked(() -> n.set(nOfRid(rid)));
    return n.get();
  }

  private int nBySql(final String type, final int id) {
    try (final ResultSet rs = database.query("sql", "SELECT n FROM " + type + " WHERE id = " + id)) {
      assertThat(rs.hasNext()).isTrue();
      final int n = rs.next().getProperty("n");
      assertThat(rs.hasNext()).isFalse();
      return n;
    }
  }

  /** The next record the transaction loads makes another thread commit a record of a type the lookup never reads. */
  private void overlapWithAnUnrelatedCommit() {
    reader.set(Thread.currentThread());
    overlaps.set(0);
    overlapWork.set(() -> inAnotherThreadUnchecked(() -> database.newDocument("Other").set("v", 1).save()));
  }

  private void setNInAnotherThread(final RID rid, final int n) throws InterruptedException {
    inAnotherThread(() -> database.lookupByRID(rid, true).asDocument().modify().set("n", n).save());
  }

  private RID createWideInAnotherThread(final int id) throws InterruptedException {
    final AtomicReference<RID> rid = new AtomicReference<>();
    inAnotherThread(() -> rid.set(database.newDocument("Wide").set("id", id).set("n", 0).set("pad", "").save().getIdentity()));
    return rid.get();
  }

  private void inAnotherThreadUnchecked(final Runnable write) {
    try {
      inAnotherThread(write);
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
  }

  /** Commits {@code write} in its own transaction, on another thread, and waits for it. */
  private void inAnotherThread(final Runnable write) throws InterruptedException {
    inAnotherThread(write, 30_000);
  }

  /**
   * Returns or throws only once the worker has ended: the teardown drops the database, which a worker still running would be writing
   * into. A worker that is late, or whose wait is interrupted, is interrupted and then waited for without a bound, so a worker that
   * never ends hangs the test.
   */
  private void inAnotherThread(final Runnable write, final long timeoutInMs) throws InterruptedException {
    final AtomicReference<Throwable> error = new AtomicReference<>();
    final Thread writer = new Thread(() -> {
      try {
        database.transaction(write::run);
      } catch (final Throwable t) {
        error.set(t);
      }
    });
    writer.start();
    InterruptedException interrupted = null;
    try {
      writer.join(timeoutInMs);
    } catch (final InterruptedException e) {
      interrupted = e;
    }

    final boolean late = writer.isAlive();
    if (late) {
      writer.interrupt();
      while (writer.isAlive())
        try {
          writer.join();
        } catch (final InterruptedException e) {
          interrupted = e;
        }
    }

    if (interrupted != null)
      throw interrupted;
    assertThat(late).as("the worker was still running after " + timeoutInMs + " ms").isFalse();
    assertThat(error.get()).isNull();
  }
}
