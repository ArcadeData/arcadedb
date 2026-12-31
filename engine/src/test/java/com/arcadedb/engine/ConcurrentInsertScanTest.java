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

import com.arcadedb.TestHelper;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15721: once two transactions insert into the same page, each of them is given slots past the ones of the other, and
 * its own image of the page keeps the skipped slots as holes. The summary of the record table (#10612) was dropped by every
 * such insert, so each remaining insert of the transaction walked the whole table, holding the monitor every other insert of
 * the bucket waits on, and walked the table of the committed page once more (#11498). The cost is measured by the slots read
 * ({@link LocalBucket#getInsertSlotsReadForTesting()}), never by the clock.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class ConcurrentInsertScanTest extends TestHelper {
  private static final int COMMITTED = 200;
  private static final int OTHERS    = 50;
  private static final int INSERTS   = 200;
  /** A handful of walks of a page of about 450 slots, where one walk per insert reads tens of thousands. */
  private static final long FEW_WALKS = 5_000L;

  private int nextId = 0;

  private LocalBucket bucket() {
    return (LocalBucket) database.getSchema().getType("T").getBuckets(false).getFirst();
  }

  private void createTypeWithRecords() {
    database.getSchema().createDocumentType("T", 1);
    database.transaction(() -> insert(0, COMMITTED));
    nextId = COMMITTED;
  }

  private List<RID> insert(final int firstId, final int count) {
    final List<RID> rids = new ArrayList<>(count);
    for (int i = 0; i < count; i++) {
      final MutableDocument doc = database.newDocument("T").set("id", firstId + i);
      doc.save();
      rids.add(doc.getIdentity());
    }
    return rids;
  }

  private List<RID> insertNext(final int count) {
    final int firstId = nextId;
    nextId += count;
    return insert(firstId, count);
  }

  /** Inserts and commits {@code count} records on another thread, and waits for it. */
  private List<RID> commitFromAnotherTransaction(final int count) throws Exception {
    final int firstId = nextId;
    nextId += count;
    final AtomicReference<List<RID>> rids = new AtomicReference<>();
    runOnAnotherThread(() -> database.transaction(() -> rids.set(insert(firstId, count))));
    return rids.get();
  }

  /** Runs {@code work} on another thread, waits for it and fails the test when it failed. */
  private static void runOnAnotherThread(final Runnable work) throws Exception {
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final Thread other = new Thread(() -> {
      try {
        work.run();
      } catch (final Throwable e) {
        failure.set(e);
      }
    });
    other.start();
    other.join();
    assertThat(failure.get()).isNull();
  }

  @Test
  void anInsertPastACommittedNeighbourDoesNotWalkEverySlot() throws Exception {
    createTypeWithRecords();

    database.begin();
    final List<RID> all = new ArrayList<>(insertNext(1));
    all.addAll(commitFromAnotherTransaction(OTHERS));

    final long before = bucket().getInsertSlotsReadForTesting();
    all.addAll(insertNext(INSERTS));
    final long slotsRead = bucket().getInsertSlotsReadForTesting() - before;
    database.commit();

    assertThat(slotsRead).as("slots read by %d inserts into a page another transaction committed to", INSERTS)
        .isLessThan(FEW_WALKS);
    verify(all);
  }

  @Test
  void anInsertNextToARunningTransactionDoesNotWalkEverySlot() throws Exception {
    createTypeWithRecords();

    final CountDownLatch inserted = new CountDownLatch(1);
    final CountDownLatch finish = new CountDownLatch(1);
    final List<RID> theirs = new ArrayList<>();
    final AtomicReference<Throwable> failure = new AtomicReference<>();

    database.begin();
    final List<RID> all = new ArrayList<>(insertNext(1));
    final int theirFirstId = nextId;
    nextId += OTHERS;
    final Thread other = new Thread(() -> {
      try {
        database.transaction(() -> {
          theirs.addAll(insert(theirFirstId, OTHERS));
          inserted.countDown();
          try {
            finish.await(60, TimeUnit.SECONDS);
          } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        }, false, 1);
      } catch (final Throwable e) {
        failure.set(e);
      } finally {
        inserted.countDown();
      }
    });
    other.start();
    final long slotsRead;
    try {
      assertThat(inserted.await(60, TimeUnit.SECONDS)).isTrue();
      final long before = bucket().getInsertSlotsReadForTesting();
      all.addAll(insertNext(INSERTS));
      slotsRead = bucket().getInsertSlotsReadForTesting() - before;
    } finally {
      finish.countDown();
      other.join();
    }
    database.commit();
    assertThat(failure.get()).isNull();
    all.addAll(theirs);

    assertThat(slotsRead).as("slots read by %d inserts into a page a running transaction inserts into", INSERTS)
        .isLessThan(FEW_WALKS);
    verify(all);
  }

  @Test
  void everyCommitIntoThePageMovesTheInsertsPastIt() throws Exception {
    createTypeWithRecords();

    // the committed page changes between the inserts: what is remembered of it has to follow
    database.begin();
    final List<RID> all = new ArrayList<>(insertNext(2));
    for (int round = 0; round < 5; round++) {
      all.addAll(commitFromAnotherTransaction(7));
      all.addAll(insertNext(5));
    }
    database.commit();

    verify(all);
  }

  @Test
  void theHolesSkippedForAnotherTransactionAreReusedOnceItRolledBack() throws Exception {
    createTypeWithRecords();

    database.begin();
    final List<RID> all = new ArrayList<>(insertNext(1));
    runOnAnotherThread(() -> {
      database.begin();
      try {
        assertThat(insert(-1_000, OTHERS)).hasSize(OTHERS);
      } finally {
        database.rollback();
      }
    });
    all.addAll(insertNext(20));
    database.commit();
    verify(all);

    all.addAll(commitFromAnotherTransaction(100));
    verify(all);
  }

  /*
   * Issue #15832: the page is measured before the slot is reserved. A transaction that committed into the page and gave its
   * reservations back between the two was seen by neither: the insert was handed the slot that commit had just used, and its
   * own commit was refused with a ConcurrentModificationException although nobody else wrote its record.
   */
  @Test
  void aCommitBetweenTheMeasureAndTheClaimDoesNotTakeTheSameSlot() throws Exception {
    createTypeWithRecords();

    final List<RID> theirs = new ArrayList<>();
    database.begin();
    final List<RID> all = new ArrayList<>(insertNextWhile(() -> theirs.addAll(commitFromAnotherTransaction(1))));
    database.commit();

    all.addAll(theirs);
    verify(all);
  }

  /** As above, with a transaction that has already measured the page as older than the committed one. */
  @Test
  void aSecondCommitBetweenTheMeasureAndTheClaimDoesNotTakeTheSameSlot() throws Exception {
    createTypeWithRecords();

    final List<RID> theirs = new ArrayList<>();
    database.begin();
    // pins the image of the page, without a reservation on it
    assertThat(database.iterateType("T", true).next().asDocument().modify().set("name", "pinned").save()).isNotNull();
    theirs.addAll(commitFromAnotherTransaction(1));
    final List<RID> all = new ArrayList<>(insertNextWhile(() -> theirs.addAll(commitFromAnotherTransaction(3))));
    all.addAll(insertNext(5));
    database.commit();

    all.addAll(theirs);
    verify(all);
  }

  /**
   * The same window on a hole left by a delete, while a third transaction holds the page: its reservations outlive the ones of the
   * commit that filled the hole, so the page counts as shared and the hole was confirmed free, before that commit.
   */
  @Test
  void aHoleFilledBetweenTheMeasureAndTheClaimIsNotFilledTwice() throws Exception {
    createTypeWithRecords();
    final RID hole = database.iterateType("T", true).next().getIdentity();

    final CountDownLatch inserted = new CountDownLatch(1);
    final CountDownLatch finish = new CountDownLatch(1);
    final List<RID> held = new ArrayList<>();
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final int heldId = nextId++;
    final Thread holder = new Thread(() -> {
      try {
        database.transaction(() -> {
          held.addAll(insert(heldId, 1));
          inserted.countDown();
          try {
            assertThat(finish.await(60, TimeUnit.SECONDS)).as("the page has to be held until the claim is over").isTrue();
          } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
          }
        }, false, 1);
      } catch (final Throwable e) {
        failure.set(e);
      } finally {
        inserted.countDown();
      }
    });
    holder.start();

    final List<RID> mine = new ArrayList<>();
    final List<RID> theirs = new ArrayList<>();
    try {
      assertThat(inserted.await(60, TimeUnit.SECONDS)).isTrue();
      database.transaction(() -> hole.asDocument().delete());

      database.begin();
      mine.addAll(insertNextWhile(() -> theirs.addAll(commitFromAnotherTransaction(1))));
      database.commit();
    } finally {
      finish.countDown();
      holder.join();
    }
    assertThat(failure.get()).isNull();

    assertThat(theirs).as("the commit in the window has to fill the hole, or this tests nothing").containsExactly(hole);
    assertThat(mine).doesNotContain(hole).doesNotContainAnyElementsOf(held);
    // scanned, not the counter the bucket keeps
    try (final ResultSet count = database.query("sql", "SELECT count(@rid) AS n FROM T")) {
      assertThat(count.next().<Long>getProperty("n")).isEqualTo(nextId - 1L);
    }
    checkDatabaseIntegrity();
  }

  /** Inserts one record, running {@code work} once after its page was measured and before its slot is reserved. */
  private List<RID> insertNextWhile(final Callable<?> work) throws Exception {
    final AtomicBoolean ran = new AtomicBoolean();
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    LocalBucket.insertClaimHookForTesting = () -> {
      // the inserts of the work reach this point too
      if (!ran.compareAndSet(false, true))
        return;
      try {
        work.call();
      } catch (final Throwable e) {
        failure.set(e);
      }
    };
    try {
      return insertNext(1);
    } finally {
      LocalBucket.insertClaimHookForTesting = null;
      assertThat(ran.get()).as("the insert has to claim a slot of an existing page").isTrue();
      assertThat(failure.get()).isNull();
    }
  }

  /** Every record has a position of its own, and holds what was written there. */
  private void verify(final List<RID> rids) {
    final Set<RID> distinct = new HashSet<>(rids);
    assertThat(distinct).hasSameSizeAs(rids);
    for (final RID rid : rids)
      assertThat(database.existsRecord(rid)).isTrue();

    final Set<Integer> ids = new HashSet<>();
    database.iterateType("T", true).forEachRemaining(r -> assertThat(ids.add(r.asDocument().getInteger("id"))).isTrue());
    assertThat(ids).hasSize(nextId);
    for (int id = 0; id < nextId; id++)
      assertThat(ids).contains(id);
    checkDatabaseIntegrity();
  }
}
