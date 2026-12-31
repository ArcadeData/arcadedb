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
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

class TransactionCallbackTest extends TestHelper {

  @Test
  void callbackFiresAfterCommit() {
    final AtomicBoolean fired = new AtomicBoolean(false);

    database.begin();
    database.getSchema().createDocumentType("CallbackTest1");
    final TransactionContext tx = ((DatabaseInternal) database).getTransaction();
    tx.addAfterCommitCallback(() -> fired.set(true));
    database.commit();

    assertThat(fired.get()).isTrue();
  }

  @Test
  void callbackNotFiredOnRollback() {
    final AtomicBoolean fired = new AtomicBoolean(false);

    database.begin();
    final TransactionContext tx = ((DatabaseInternal) database).getTransaction();
    tx.addAfterCommitCallback(() -> fired.set(true));
    database.rollback();

    assertThat(fired.get()).isFalse();
  }

  @Test
  void multipleCallbacksFireInOrder() {
    final List<Integer> order = new ArrayList<>();

    database.begin();
    database.getSchema().createDocumentType("CallbackTest2");
    final TransactionContext tx = ((DatabaseInternal) database).getTransaction();
    tx.addAfterCommitCallback(() -> order.add(1));
    tx.addAfterCommitCallback(() -> order.add(2));
    tx.addAfterCommitCallback(() -> order.add(3));
    database.commit();

    assertThat(order).containsExactly(1, 2, 3);
  }

  @Test
  void callbackErrorDoesNotAffectCommit() {
    final AtomicInteger counter = new AtomicInteger(0);

    database.begin();
    database.getSchema().createDocumentType("CallbackTest3");
    final TransactionContext tx = ((DatabaseInternal) database).getTransaction();
    tx.addAfterCommitCallback(() -> counter.incrementAndGet());
    tx.addAfterCommitCallback(() -> { throw new RuntimeException("test error"); });
    tx.addAfterCommitCallback(() -> counter.incrementAndGet());
    database.commit();

    // All callbacks should have run despite the error in the second one
    assertThat(counter.get()).isEqualTo(2);
    // And the type should exist (commit succeeded)
    assertThat(database.getSchema().existsType("CallbackTest3")).isTrue();
  }

  /*
   * Issue #12251: {@link TransactionContext#deferCallbacks()} makes the end of a transaction hand back the callbacks it owes instead of
   * running them where it concludes, so the replication layer can run them once its commit has released the locks that a callback, a
   * transaction and a commit of its own, must not run under.
   */
  // Regression: #12251
  @Test
  void aCommitConcludedWhileDeferringIsCountedAndOwesBothKindsOfCallbackInOrder() {
    final List<String> events = new ArrayList<>();

    database.begin();
    final TransactionContext tx = ((DatabaseInternal) database).getTransaction();
    tx.addAfterCommitCallback(() -> events.add("after-commit"));
    tx.addAfterCompletionCallbackIfAbsent("issue12251", () -> events.add("after-completion"));
    final long commitCountBefore = tx.getCommitCount();

    tx.deferCallbacks();
    assertThat(tx.isDeferringCallbacks()).isTrue();
    assertThat(tx.commit1stPhase(true)).as("nothing to write").isNull();
    tx.concludeCommitWithoutPublishing();

    assertThat(events).as("nothing runs where the transaction concludes").isEmpty();
    assertThat(tx.getCommitCount()).isEqualTo(commitCountBefore + 1);
    assertThat(database.isTransactionActive()).isFalse();

    final Runnable owed = tx.takeDeferredCallbacks();

    assertThat(owed).isNotNull();
    assertThat(tx.isDeferringCallbacks()).as("taking what is owed ends the deferral").isFalse();
    assertThat(events).as("and nothing runs by taking them").isEmpty();

    owed.run();

    assertThat(events).containsExactly("after-commit", "after-completion");
    assertThat(tx.takeDeferredCallbacks()).as("what was taken is not owed a second time").isNull();
  }

  // Regression: #12251
  @Test
  void aTransactionWithNoCallbacksOwesNothing() {
    database.begin();
    final TransactionContext tx = ((DatabaseInternal) database).getTransaction();
    final long commitCountBefore = tx.getCommitCount();

    tx.deferCallbacks();
    assertThat(tx.commit1stPhase(true)).as("nothing to write").isNull();
    tx.concludeCommitWithoutPublishing();

    assertThat(tx.takeDeferredCallbacks()).isNull();
    assertThat(tx.getCommitCount()).isEqualTo(commitCountBefore + 1);
    assertThat(database.isTransactionActive()).isFalse();
  }

  // Regression: #12251
  /** Without the deferral the callbacks run where the transaction concludes, as they always did. */
  @Test
  void aTransactionConcludedWithoutDeferringRunsItsCallbacksAtOnce() {
    final List<String> events = new ArrayList<>();

    database.begin();
    final TransactionContext tx = ((DatabaseInternal) database).getTransaction();
    tx.addAfterCommitCallback(() -> events.add("after-commit"));
    tx.addAfterCompletionCallbackIfAbsent("issue12251", () -> events.add("after-completion"));

    assertThat(tx.isDeferringCallbacks()).isFalse();
    assertThat(tx.commit1stPhase(true)).as("nothing to write").isNull();
    tx.concludeCommitWithoutPublishing();

    assertThat(events).containsExactly("after-commit", "after-completion");
    assertThat(tx.takeDeferredCallbacks()).isNull();
  }

  // Regression: #12251
  /** A rollback owes the after-completion callbacks (#10687) and not the after-commit ones, and the deferral moves only their run. */
  @Test
  void aRollbackWhileDeferringOwesTheAfterCompletionCallbacksOnly() {
    final List<String> events = new ArrayList<>();

    database.begin();
    final TransactionContext tx = ((DatabaseInternal) database).getTransaction();
    tx.addAfterCommitCallback(() -> events.add("after-commit"));
    tx.addAfterCompletionCallbackIfAbsent("issue12251", () -> events.add("after-completion"));

    tx.deferCallbacks();
    tx.rollback();

    assertThat(events).isEmpty();
    final Runnable owed = tx.takeDeferredCallbacks();
    assertThat(owed).isNotNull();
    owed.run();
    assertThat(events).containsExactly("after-completion");
  }

  // Regression: #12251
  /** A driver that rolls back what it failed to commit ends one context twice: both are owed, in the order they ended. */
  @Test
  void aTransactionEndedTwiceWhileDeferringOwesBothInOrder() {
    final List<String> events = new ArrayList<>();

    database.begin();
    final TransactionContext tx = ((DatabaseInternal) database).getTransaction();
    tx.addAfterCompletionCallbackIfAbsent("first", () -> events.add("first"));
    tx.deferCallbacks();
    assertThat(tx.commit1stPhase(true)).as("nothing to write").isNull();
    tx.concludeCommitWithoutPublishing();

    database.begin();
    assertThat(((DatabaseInternal) database).getTransaction()).as("the context is reused").isSameAs(tx);
    tx.addAfterCompletionCallbackIfAbsent("second", () -> events.add("second"));
    tx.rollback();

    assertThat(events).isEmpty();
    final Runnable owed = tx.takeDeferredCallbacks();
    assertThat(owed).isNotNull();
    owed.run();
    assertThat(events).containsExactly("first", "second");
  }

  /*
   * Issue #12805: the after-completion callbacks of a transaction (#10687) run on a rollback only by the thread that carries the
   * transaction, so that the sweep of a dead thread's transaction does not run them on a thread in the middle of work of its own. A
   * transaction of a protocol session moves between threads, one per request, and the thread that carried it was always the one that
   * registered the callbacks: a rollback by the session's own client on another worker dropped them.
   * {@link TransactionContext#transferToCurrentThread()} hands them to the thread that carries the transaction now.
   */
  private static final String KEY = "issue12805";

  // Regression: #12805
  @Test
  void aRollbackByTheThreadTheTransactionWasTransferredToRunsTheCallbacks() throws Exception {
    final List<String> ranOn = new CopyOnWriteArrayList<>();
    final TransactionContext tx = beginOnWorker();
    onWorker("issue12805-register", () -> bound(tx, () -> registerCallback(tx, ranOn)));

    onWorker("issue12805-rollback", () -> bound(tx, () -> {
      tx.transferToCurrentThread();
      database.rollback();
    }));

    assertThat(tx.isActive()).isFalse();
    assertThat(ranOn).as("the thread carrying the transaction runs what its end owes").containsExactly("issue12805-rollback");
  }

  // Regression: #12805
  /**
   * A request that failed because its thread was interrupted rolls back with the flag set. The callbacks commit work of their own,
   * and a file channel used by a thread with the flag set is closed under it for every thread: they run with the flag cleared,
   * and the thread gets it back.
   */
  @Test
  void aRollbackByAnInterruptedCarrierRunsTheCallbacksWithTheFlagClearedAndHandsItBack() throws Exception {
    final List<Boolean> interruptedInCallback = new CopyOnWriteArrayList<>();
    final AtomicBoolean interruptedAfterRollback = new AtomicBoolean();
    final TransactionContext tx = beginOnWorker();
    onWorker("issue12805-register", () -> bound(tx,
        () -> assertThat(tx.addAfterCompletionCallbackIfAbsent(KEY,
            () -> interruptedInCallback.add(Thread.currentThread().isInterrupted()))).isTrue()));

    onWorker("issue12805-rollback", () -> bound(tx, () -> {
      tx.transferToCurrentThread();
      Thread.currentThread().interrupt();
      try {
        tx.rollback();
      } finally {
        // read and cleared: the thread ends here, and the cleanup of bound() must not run with it set
        interruptedAfterRollback.set(Thread.interrupted());
      }
    }));

    assertThat(tx.isActive()).isFalse();
    assertThat(interruptedInCallback).as("the callback runs with the flag cleared").containsExactly(false);
    assertThat(interruptedAfterRollback).as("the flag is handed back to the thread").isTrue();
  }

  // Regression: #12805
  /** What makes the difference: the rollback of a thread the transaction was not handed to still drops them. */
  @Test
  void aRollbackByAThreadTheTransactionWasNotTransferredToDropsTheCallbacks() throws Exception {
    final List<String> ranOn = new CopyOnWriteArrayList<>();
    final TransactionContext tx = beginOnWorker();
    onWorker("issue12805-register", () -> bound(tx, () -> registerCallback(tx, ranOn)));

    onWorker("issue12805-rollback", () -> bound(tx, () -> database.rollback()));

    assertThat(tx.isActive()).isFalse();
    assertThat(ranOn).isEmpty();
  }

  // Regression: #12805
  /** The sweep of a thread that died carrying the transaction, the callbacks handed to it, rolls it back and still drops them. */
  @Test
  void theSweepOfADeadCarrierStillDropsTheCallbacks() throws Exception {
    final List<String> ranOn = new CopyOnWriteArrayList<>();
    final TransactionContext tx = beginOnWorker();
    onWorker("issue12805-register", () -> bound(tx, () -> registerCallback(tx, ranOn)));

    // dies carrying the transaction, its context still registered
    final Thread carrier = new Thread(() -> {
      DatabaseContext.INSTANCE.init((DatabaseInternal) database, tx);
      tx.transferToCurrentThread();
    }, "issue12805-dead-carrier");
    carrier.start();
    carrier.join(10_000);
    assertThat(carrier.isAlive()).isFalse();

    DatabaseContext.cleanupDeadThreads();

    assertThat(DatabaseContext.isThreadRegistered(carrier.threadId())).isFalse();
    assertThat(tx.isActive()).as("the sweep rolled the abandoned transaction back").isFalse();
    assertThat(ranOn).as("on the sweeping thread, which has no business running them").isEmpty();
  }

  // Regression: #13430
  /**
   * The one that ends a transaction no thread carries any more (the timer that expires a session, the thread of another request)
   * must not run what the transaction owes, and must not drop it either: the rollback hands it back, to be run somewhere else.
   */
  @Test
  void aRollbackTakingTheOwedCallbacksHandsThemBackInsteadOfRunningOrDroppingThem() throws Exception {
    final List<String> ranOn = new CopyOnWriteArrayList<>();
    final TransactionContext tx = beginOnWorker();
    onWorker("issue13430-register", () -> bound(tx, () -> registerCallback(tx, ranOn)));

    final AtomicReference<Runnable> owed = new AtomicReference<>();
    onWorker("issue13430-rollback", () -> owed.set(tx.rollbackTakingOwedCallbacks()));

    assertThat(tx.isActive()).isFalse();
    assertThat(tx.isDeferringCallbacks()).as("the deferral ends with the rollback").isFalse();
    assertThat(ranOn).as("not run by the thread that rolled back").isEmpty();
    assertThat(owed.get()).as("handed back, not dropped").isNotNull();

    onWorker("issue13430-background", owed.get());
    assertThat(ranOn).containsExactly("issue13430-background");
  }

  // Regression: #13430
  @Test
  void aRollbackTakingTheOwedCallbacksOfATransactionThatOwesNoneHandsBackNothing() throws Exception {
    final TransactionContext tx = beginOnWorker();
    final AtomicReference<Runnable> owed = new AtomicReference<>(() -> {
    });
    onWorker("issue13430-rollback", () -> owed.set(tx.rollbackTakingOwedCallbacks()));

    assertThat(tx.isActive()).isFalse();
    assertThat(owed.get()).isNull();
  }

  private static void registerCallback(final TransactionContext tx, final List<String> ranOn) {
    assertThat(tx.addAfterCompletionCallbackIfAbsent(KEY, () -> ranOn.add(Thread.currentThread().getName()))).isTrue();
  }

  /** What an HTTP {@code /begin} does: a transaction begun on a worker and left without a thread until the next request. */
  private TransactionContext beginOnWorker() throws Exception {
    final AtomicReference<TransactionContext> tx = new AtomicReference<>();
    onWorker("issue12805-begin", () -> {
      final DatabaseInternal db = (DatabaseInternal) database;
      DatabaseContext.INSTANCE.init(db);
      try {
        db.begin();
        tx.set(db.getTransaction());
      } finally {
        DatabaseContext.INSTANCE.removeContext(db.getDatabasePath());
      }
    });
    return tx.get();
  }

  /** One request: the transaction bound to the current thread for the time of {@code work}. */
  private void bound(final TransactionContext tx, final Runnable work) {
    final DatabaseInternal db = (DatabaseInternal) database;
    DatabaseContext.INSTANCE.init(db, tx);
    try {
      work.run();
    } finally {
      DatabaseContext.INSTANCE.removeContext(db.getDatabasePath());
    }
  }

  private static void onWorker(final String name, final Runnable work) throws InterruptedException {
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final Thread worker = new Thread(() -> {
      try {
        work.run();
      } catch (final Throwable e) {
        failure.set(e);
      }
    }, name);
    worker.start();
    worker.join();
    assertThat(failure.get()).isNull();
  }
}
