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
package com.arcadedb.database;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #4959: pins the DOCUMENTED isolation contract. ArcadeDB implements isolation with page-level MVCC
 * (optimistic write-write conflict detection on page versions) and performs no read-set validation. As a
 * consequence WRITE SKEW is possible under both READ_COMMITTED and REPEATABLE_READ: two transactions can each
 * read state the other is about to invalidate and both commit, because their write sets touch disjoint pages.
 * <p>
 * This is a legitimate, documented property of the engine (see {@link Database.TRANSACTION_ISOLATION_LEVEL}),
 * not a bug: this test exists so that any future change to the contract is a conscious one.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class TransactionIsolationContractTest extends TestHelper {

  private static final String TYPE_X = "IsolationAccountX";
  private static final String TYPE_Y = "IsolationAccountY";

  @Override
  protected void beginTest() {
    database.transaction(() -> {
      // Two separate types = two separate files/pages, so the two writers never conflict at the page level.
      database.getSchema().createDocumentType(TYPE_X);
      database.getSchema().createDocumentType(TYPE_Y);
      database.newDocument(TYPE_X).set("balance", 100).save();
      database.newDocument(TYPE_Y).set("balance", 100).save();
    });
  }

  @Test
  void writeSkewIsPossibleUnderReadCommitted() throws Exception {
    runWriteSkew(Database.TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED);
  }

  @Test
  void writeSkewIsPossibleUnderRepeatableRead() throws Exception {
    runWriteSkew(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
  }

  /**
   * Classic write skew: the invariant "balance(X) + balance(Y) >= 100" is checked by both transactions, each
   * withdraws 100 from a DIFFERENT account, and both commit. Any serial execution preserves the invariant; the
   * concurrent execution violates it because neither transaction's read set is validated at commit.
   */
  private void runWriteSkew(final Database.TRANSACTION_ISOLATION_LEVEL isolationLevel) throws Exception {
    final CyclicBarrier bothHaveRead = new CyclicBarrier(2);
    final AtomicReference<Throwable> failure = new AtomicReference<>();

    final Thread t1 = new Thread(() -> withdrawIfCovered(isolationLevel, TYPE_X, bothHaveRead, failure));
    final Thread t2 = new Thread(() -> withdrawIfCovered(isolationLevel, TYPE_Y, bothHaveRead, failure));
    t1.start();
    t2.start();
    t1.join();
    t2.join();

    assertThat(failure.get()).as("both transactions must commit without conflicts").isNull();

    database.begin();
    final int sum = getBalance(TYPE_X) + getBalance(TYPE_Y);
    database.commit();

    // 200 - 100 - 100: the invariant sum >= 100 is violated, pinning that write skew IS possible.
    assertThat(sum).as("write skew: both withdrawals committed despite the shared invariant").isEqualTo(0);
  }

  private void withdrawIfCovered(final Database.TRANSACTION_ISOLATION_LEVEL isolationLevel, final String accountType,
      final CyclicBarrier bothHaveRead, final AtomicReference<Throwable> failure) {
    try {
      database.begin(isolationLevel);

      // Read BOTH balances (the read set spans both accounts), then wait for the other transaction to have
      // read too, so neither can see the other's write.
      final int sum = getBalance(TYPE_X) + getBalance(TYPE_Y);
      bothHaveRead.await();

      if (sum - 100 >= 100) {
        final MutableDocument account = database.iterateType(accountType, false).next().asDocument().modify();
        account.set("balance", account.getInteger("balance") - 100);
        account.save();
      }
      database.commit();
    } catch (final Throwable e) {
      failure.compareAndSet(null, e);
      if (database.isTransactionActive())
        database.rollback();
    }
  }

  private int getBalance(final String type) {
    return database.iterateType(type, false).next().asDocument().getInteger("balance");
  }

  /*
   * Issue #12439: a {@code READ_COMMITTED} transaction that has read a record of a type keeps following the commits of other transactions
   * in its {@code count(*)} and in its scan of the type.
   */
  private void seedIndexedType() {
    database.command("sql", "CREATE DOCUMENT TYPE T");
    database.command("sql", "CREATE PROPERTY T.id INTEGER");
    database.command("sql", "CREATE INDEX ON T (id) UNIQUE");
    database.transaction(() -> {
      database.command("sql", "INSERT INTO T SET id = 1, v = 10");
      database.command("sql", "INSERT INTO T SET id = 2, v = 20");
    });
  }

  private void onAnotherThread(final Runnable work) throws InterruptedException {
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
    assertThat(failure.get()).as("the work of the other thread").isNull();
  }

  private long count() {
    try (final ResultSet rs = database.query("sql", "SELECT count(*) AS c FROM T")) {
      return ((Number) rs.next().getProperty("c")).longValue();
    }
  }

  private long scan() {
    try (final ResultSet rs = database.query("sql", "SELECT id FROM T")) {
      return rs.stream().count();
    }
  }

  private int valueOfFirst() {
    try (final ResultSet rs = database.query("sql", "SELECT v FROM T WHERE id = 1")) {
      return ((Number) rs.next().getProperty("v")).intValue();
    }
  }

  // Regression: #12439
  @Test
  void readCommittedFollowsCommitsAfterReadingARecord() throws InterruptedException {
    seedIndexedType();
    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED);
    try {
      assertThat(valueOfFirst()).isEqualTo(10);

      onAnotherThread(() -> database.transaction(() -> database.command("sql", "UPDATE T SET v = 99 WHERE id = 1")));
      assertThat(count()).isEqualTo(2);

      onAnotherThread(() -> database.transaction(() -> database.command("sql", "INSERT INTO T SET id = 3, v = 30")));

      assertThat(count()).as("the count follows the insert another transaction committed").isEqualTo(3);
      assertThat(scan()).as("the scan sees the row another transaction committed").isEqualTo(3);
      assertThat(valueOfFirst()).as("a second read sees the committed update").isEqualTo(99);
    } finally {
      database.commit();
    }
  }

  // Regression: #12439
  /** The same thread ran a {@code REPEATABLE_READ} transaction and read outside any transaction before (#12789). */
  @Test
  void readCommittedFollowsCommitsAfterARepeatableReadTransactionOnTheThread() throws InterruptedException {
    seedIndexedType();
    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    assertThat(count()).isEqualTo(2);
    assertThat(scan()).isEqualTo(2);
    database.commit();

    // READS OUTSIDE A TRANSACTION, ON THE CONTEXT THAT KEPT THE REPEATABLE_READ LEVEL
    assertThat(valueOfFirst()).isEqualTo(10);
    assertThat(scan()).isEqualTo(2);

    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED);
    try {
      assertThat(valueOfFirst()).isEqualTo(10);

      onAnotherThread(() -> database.transaction(() -> database.command("sql", "INSERT INTO T SET id = 3, v = 30")));

      assertThat(count()).isEqualTo(3);
      assertThat(scan()).isEqualTo(3);
    } finally {
      database.commit();
    }
  }

  /*
   * Issue #12789: the context of a thread keeps the isolation level of its last transaction, and a read outside any transaction pinned its
   * pages as a {@code REPEATABLE_READ} transaction does, for good. Scans of the thread stayed frozen, and so did the pages the next
   * transaction started from.
   */
  private static final String SCAN       = "SELECT count(*) AS c FROM T WHERE v >= 0";

  // LARGER THAN A PAGE: THE RECORD IS A CHAIN OF CHUNKS
  private static final int    BIG_CHARS  = 200 * 1024;

  private static final String BIG_BEFORE = "a".repeat(BIG_CHARS);

  private static final String BIG_AFTER  = "b".repeat(BIG_CHARS);

  private void loadScannedType() {
    database.command("sql", "CREATE DOCUMENT TYPE T");
    database.command("sql", "CREATE PROPERTY T.v LONG");
    insert("T", 0, 100);
  }

  private void insert(final String type, final int from, final int to) {
    database.transaction(() -> {
      for (int i = from; i < to; i++)
        database.newDocument(type).set("v", (long) i).save();
    });
  }

  /** Commits {@code records} more records of T from another thread. */
  private void insertFromAnotherThread(final int records) throws InterruptedException {
    onAnotherThread(() -> insert("T", 1_000, 1_000 + records));
  }

  private long countOutlives(final String sql) {
    try (final ResultSet rs = database.query("sql", sql)) {
      return ((Number) rs.next().getProperty("c")).longValue();
    }
  }

  private long rows(final String sql) {
    try (final ResultSet rs = database.query("sql", sql)) {
      long rows = 0;
      while (rs.hasNext()) {
        rs.next();
        rows++;
      }
      return rows;
    }
  }

  // Regression: #12789
  @Test
  void aScanOutsideATransactionSeesWhatOtherThreadsCommitAfterARepeatableReadTransaction() throws InterruptedException {
    loadScannedType();
    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    database.commit();

    assertThat(countOutlives(SCAN)).isEqualTo(100L);
    insertFromAnotherThread(50);
    assertThat(countOutlives(SCAN)).isEqualTo(150L);
    assertThat(countOutlives("SELECT count(*) AS c FROM T")).isEqualTo(150L);
  }

  // Regression: #12789
  @Test
  void theNextReadCommittedTransactionSeesWhatOtherThreadsCommitWhileItRuns() throws InterruptedException {
    loadScannedType();
    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    database.commit();
    assertThat(countOutlives(SCAN)).isEqualTo(100L);

    database.begin();
    try {
      assertThat(countOutlives("SELECT count(*) AS c FROM T")).isEqualTo(100L);
      insertFromAnotherThread(200);
      assertThat(countOutlives(SCAN)).isEqualTo(300L);
    } finally {
      database.rollback();
    }
  }

  // Regression: #12789
  @Test
  void aRepeatableReadTransactionStillReadsItsSnapshot() throws InterruptedException {
    loadScannedType();
    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      assertThat(countOutlives(SCAN)).isEqualTo(100L);
      insertFromAnotherThread(50);
      assertThat(countOutlives(SCAN)).isEqualTo(100L);
    } finally {
      database.rollback();
    }
    assertThat(countOutlives(SCAN)).isEqualTo(150L);
  }

  // Regression: #12789
  @Test
  void aRepeatableReadTransactionThatReadLeavesNothingPinnedWhenItCommits() throws InterruptedException {
    loadScannedType();
    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    assertThat(countOutlives(SCAN)).isEqualTo(100L);
    database.commit();

    insertFromAnotherThread(50);
    assertThat(countOutlives(SCAN)).isEqualTo(150L);
  }

  // Regression: #12789
  @Test
  void aRepeatableReadTransactionThatReadLeavesNothingPinnedWhenItRollsBack() throws InterruptedException {
    loadScannedType();
    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    assertThat(countOutlives(SCAN)).isEqualTo(100L);
    database.rollback();

    insertFromAnotherThread(50);
    assertThat(countOutlives(SCAN)).isEqualTo(150L);
  }

  // Regression: #12789
  @Test
  void anIndexedLookupOutsideATransactionSeesWhatOtherThreadsCommitAfterARepeatableReadTransaction() throws InterruptedException {
    loadScannedType();
    database.command("sql", "CREATE DOCUMENT TYPE I");
    database.command("sql", "CREATE PROPERTY I.v LONG");
    database.command("sql", "CREATE INDEX ON I (v) NOTUNIQUE");
    insert("I", 0, 100);

    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    database.commit();

    assertThat(rows("SELECT FROM I WHERE v = 5")).isEqualTo(1L);
    assertThat(rows("SELECT FROM I WHERE v = 1000")).isZero();
    onAnotherThread(() -> insert("I", 1_000, 1_001));
    assertThat(rows("SELECT FROM I WHERE v = 1000")).isEqualTo(1L);
    assertThat(rows("SELECT FROM I WHERE v >= 1000")).isEqualTo(1L);
  }

  // Regression: #12789
  @Test
  void aMultiPageRecordReadOutsideATransactionIsReadAgainAfterARepeatableReadTransaction() throws InterruptedException {
    loadScannedType();
    database.command("sql", "CREATE DOCUMENT TYPE Big");
    database.command("sql", "CREATE PROPERTY Big.v STRING");
    final RID[] rid = new RID[1];
    database.transaction(() -> rid[0] = database.newDocument("Big").set("v", BIG_BEFORE).save().getIdentity());

    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    database.commit();

    assertThat(bigValueOf(rid[0])).isEqualTo('a');
    onAnotherThread(() -> database.transaction(() -> database.lookupByRID(rid[0], true).asDocument().modify().set("v", BIG_AFTER).save()));
    assertThat(bigValueOf(rid[0])).isEqualTo('b');
  }

  /** The character the whole value of the record is made of, or '?' when it is not the one value the test wrote: a failure stays short. */
  private char bigValueOf(final RID rid) {
    final String value = database.lookupByRID(rid, true).asDocument().getString("v");
    if (value.equals(BIG_BEFORE))
      return 'a';
    return value.equals(BIG_AFTER) ? 'b' : '?';
  }
}
