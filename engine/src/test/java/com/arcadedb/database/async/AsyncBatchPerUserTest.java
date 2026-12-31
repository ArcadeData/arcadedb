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

import com.arcadedb.TestHelper;
import com.arcadedb.database.CallerUser;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.engine.Bucket;
import com.arcadedb.event.AfterRecordReadListener;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.security.SecurityDatabaseUser;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The open batch of an async worker holds the work of one user: it is committed before a task of another user runs.
 */
class AsyncBatchPerUserTest extends TestHelper {
  private static final int BUFFERED = 5;

  private final List<Exception> firstErrors  = new CopyOnWriteArrayList<>();
  private final List<Exception> secondErrors = new CopyOnWriteArrayList<>();
  private final AtomicInteger   commits      = new AtomicInteger();
  private final List<String>    ranAs        = new CopyOnWriteArrayList<>();

  @Override
  protected void beginTest() {
    database.getSchema().createDocumentType("Doc", 1);
    // every task on one worker, and no commit because a batch is full
    database.async().setParallelLevel(1);
    database.async().setCommitEvery(1_000);
  }

  @Override
  protected void endTest() {
    DatabaseAsyncExecutorImpl.TEST_BEFORE_BATCH_COMMIT_HOOK = null;
    bind(null);
  }

  @ParameterizedTest
  @ValueSource(strings = { "SELECT FROM NoSuchType", "ROLLBACK", "THIS IS NOT SQL", "INSERT INTO NoSuchType SET n = 1" })
  void aCommandThatEndsItsBatchLeavesTheWorkOfAnotherUser(final String statement) {
    bind("first");
    insert(BUFFERED);
    bind("second");
    database.async().command("sql", statement, collect(secondErrors));
    bind("first");
    insert(BUFFERED);
    waitCompletion();

    assertThat(secondErrors).hasSize("ROLLBACK".equals(statement) ? 0 : 1);
    assertThat(firstErrors).isEmpty();
    assertThat(count()).isEqualTo(2 * BUFFERED);
  }

  @Test
  void aTransactionLeftOpenIsCommittedWithTheBatch() {
    bind("first");
    insert(BUFFERED);
    database.async().command("sql", "BEGIN", collect(firstErrors));
    insert(BUFFERED);
    database.async().command("sql", "BEGIN", collect(firstErrors));
    insert(BUFFERED);
    bind("second");
    for (int i = 0; i < 4; i++)
      database.async().command("sql", "ROLLBACK", collect(secondErrors));
    waitCompletion();

    assertThat(firstErrors).isEmpty();
    assertThat(count()).isEqualTo(3 * BUFFERED);
  }

  /** A batch committed by the count leaves a level of the same user open under the new one, with nothing listed for it. */
  @Test
  void aTransactionLeftOpenUnderACommittedBatchIsCommittedToo() {
    database.async().setCommitEvery(BUFFERED + 1);
    bind("first");
    insert(BUFFERED);
    database.async().command("sql", "BEGIN", collect(firstErrors));
    bind("second");
    for (int i = 0; i < 3; i++)
      database.async().command("sql", "ROLLBACK", collect(secondErrors));
    waitCompletion();

    assertThat(count()).isEqualTo(BUFFERED);
  }

  @Test
  void recordTasksAndCommandsOfTwoUsersDoNotShareABatch() {
    bind("first");
    for (int i = 0; i < BUFFERED; i++)
      database.async().createRecord(database.newDocument("Doc").set("n", i), record -> {
      }, e -> firstErrors.add(new Exception(e)));
    bind("second");
    database.async().command("sql", "SELECT FROM NoSuchType", collect(secondErrors));
    bind(null);
    for (int i = 0; i < BUFFERED; i++)
      database.async().createRecord(database.newDocument("Doc").set("n", i), record -> {
      }, e -> firstErrors.add(new Exception(e)));
    bind("second");
    database.async().command("sql", "SELECT FROM NoSuchType", collect(secondErrors));
    waitCompletion();

    assertThat(secondErrors).hasSize(2);
    assertThat(firstErrors).isEmpty();
    assertThat(count()).isEqualTo(2 * BUFFERED);
  }

  @Test
  void theTasksOfOneUserStillShareABatch() {
    countCommits();
    for (int i = 0; i < BUFFERED; i++) {
      // another instance each time, as for the user of an API token
      bind("first");
      insert(1);
    }
    waitCompletion();
    assertThat(commits.get()).isEqualTo(1);

    commits.set(0);
    bind(null);
    insert(BUFFERED);
    waitCompletion();
    assertThat(commits.get()).as("with no user bound").isEqualTo(1);
    assertThat(count()).isEqualTo(2 * BUFFERED);
  }

  @Test
  void aConflictOfTheBatchIsRetriedBeforeTheOtherUserRuns() {
    failCommits(new ConcurrentModificationException("expected"), 1);
    bind("first");
    insert(BUFFERED);
    bind("second");
    database.async().command("sql", "INSERT INTO Doc SET n = 100", collect(secondErrors));
    waitCompletion();

    assertThat(firstErrors).isEmpty();
    assertThat(secondErrors).isEmpty();
    assertThat(count()).isEqualTo(BUFFERED + 1);
  }

  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  void aBatchThatCannotBeCommittedIsToldToItsOwnUserOnly(final boolean error) {
    failCommits(error ? new StackOverflowError("expected") : new IllegalStateException("expected"), 1);
    bind("first");
    insert(BUFFERED);
    bind("second");
    database.async().command("sql", "INSERT INTO Doc SET n = 100", collect(secondErrors));
    waitCompletion();

    assertThat(firstErrors).hasSize(BUFFERED);
    assertThat(secondErrors).isEmpty();
    assertThat(count()).isEqualTo(1);
  }

  /** The commit of a level opened by a BEGIN fails: the batch under it was told it failed, so none of it may be committed later. */
  @Test
  void aBatchWhoseInnerLevelCannotBeCommittedIsRolledBackAsAWhole() {
    bind("first");
    insert(BUFFERED);
    database.async().command("sql", "BEGIN", collect(firstErrors));
    ((DatabaseAsyncExecutorImpl) database.async()).scheduleTask(0, new DatabaseAsyncAbstractTask() {
      @Override
      public void execute(final DatabaseAsyncExecutorImpl.AsyncThread async, final DatabaseInternal database) {
        database.getTransaction().addBeforeCommitCallbackIfAbsent("expected", () -> {
          throw new IllegalStateException("expected");
        });
      }
    }, true, 0);
    bind("second");
    database.async().command("sql", "INSERT INTO Doc SET n = 100", collect(secondErrors));
    // each one commits a level the worker may still have open
    for (int i = 0; i < 3; i++)
      waitCompletion();

    assertThat(firstErrors).hasSizeGreaterThanOrEqualTo(BUFFERED);
    assertThat(secondErrors).isEmpty();
    assertThat(count()).isEqualTo(1);
  }

  @Test
  void whatATaskLeftForAfterTheCommitRunsWhenTheBatchChangedNothing() {
    final AtomicInteger ran = new AtomicInteger();
    bind("first");
    ((DatabaseAsyncExecutorImpl) database.async()).scheduleTask(0, new DatabaseAsyncAbstractTask() {
      @Override
      public void execute(final DatabaseAsyncExecutorImpl.AsyncThread async, final DatabaseInternal database) {
        database.getTransaction().addAfterCommitCallback(ran::incrementAndGet);
      }

      @Override
      public boolean writesToSharedBatch() {
        return false;
      }
    }, true, 0);
    bind("second");
    database.async().command("sql", "SELECT FROM Doc", collect(secondErrors));
    waitCompletion();

    assertThat(ran.get()).isEqualTo(1);
    assertThat(secondErrors).isEmpty();
  }

  @Test
  void aRecordNotCommittedYetIsReadByItsOwnBatchOnly() {
    final MutableDocument[] doc = new MutableDocument[1];
    database.transaction(() -> doc[0] = database.newDocument("Doc").set("n", 1).save());
    final AtomicInteger committedBefore = new AtomicInteger(-1);
    countCommits();

    bind("first");
    database.async().command("sql", "UPDATE Doc SET n = 2", collect(firstErrors));
    bind("second");
    database.async().command("sql", "SELECT FROM " + doc[0].getIdentity(), new AsyncResultsetCallback() {
      @Override
      public void onComplete(final ResultSet resultset) {
        committedBefore.set(commits.get());
      }
    });
    waitCompletion();

    assertThat(committedBefore.get()).isEqualTo(1);
  }

  /** An edge between two workers: the one of the destination adds it there and calls the callback, after the batch committed. */
  @Test
  void anEdgeBetweenTwoWorkersAndItsCallbackAreOfTheUserWhoSubmittedIt() {
    createGraph(2);
    final RID from = newVertexInSlot(0);
    final RID to = newVertexInSlot(1);
    final List<String> wiredAs = new CopyOnWriteArrayList<>();
    final AfterRecordReadListener listener = record -> {
      if (to.equals(record.getIdentity()) && Thread.currentThread() instanceof DatabaseAsyncExecutorImpl.AsyncThread)
        wiredAs.add(currentUser());
      return record;
    };
    database.getSchema().getType("V").getEvents().registerListener(listener);
    try {
      for (final String user : new String[] { "first", "second", null }) {
        bind(user);
        async().newEdge(from.asVertex(), "E", to, false, reportUser());
        waitCompletion();
      }
    } finally {
      database.getSchema().getType("V").getEvents().unregisterListener(listener);
    }

    assertThat(ranAs).containsExactly("first", "second", "nobody");
    assertThat(Set.copyOf(wiredAs)).containsExactlyInAnyOrder("first", "second", "nobody");
    assertThat(to.asVertex().countEdges(Vertex.DIRECTION.IN, "E")).isEqualTo(3);
  }

  /**
   * The batch of a user is committed right before the task of the next one, which here fills a batch of its own: the edges of both wait
   * to be handed over then.
   */
  @Test
  void theEdgesOfTwoUsersAreHandedOverApart() throws Exception {
    createGraph(2);
    database.async().setCommitEvery(2);
    final RID from = newVertexInSlot(0);
    final RID to = newVertexInSlot(1);
    final AtomicInteger errors = new AtomicInteger();
    database.async().onError((ErrorCallback) e -> errors.incrementAndGet());

    // the task that holds the worker is the first of the count, so every batch filled is one of "first", after one of "second"
    final CountDownLatch release = hold(0);
    final int turns = 5;
    for (int i = 0; i < turns; i++) {
      bind("first");
      async().newEdge(from.asVertex(), "E", to, false, (edge, createdSource, createdDestination) -> {
        ranAs.add(currentUser());
        throw new IllegalStateException("expected");
      });
      bind("second");
      async().newEdge(from.asVertex(), "E", to, false, writeAndReportUser());
    }
    release.countDown();
    waitCompletion();

    assertThat(count()).as("a callback that fails takes back what those of its own user wrote").isEqualTo(turns);
    assertThat(errors.get()).isEqualTo(turns);
    assertThat(ranAs).hasSize(2 * turns);
    assertThat(ranAs.stream().filter("first"::equals)).hasSize(turns);
    assertThat(ranAs.stream().filter("second"::equals)).hasSize(turns);
    assertThat(to.asVertex().countEdges(Vertex.DIRECTION.IN, "E")).isEqualTo(2 * turns);
  }

  /** Twins have the same identity and are wired apart, as they are of two users: one entry left in the source is one edge. */
  @Test
  void aTwinOfAnotherUserDeletedBeforeTheIncomingSidesAreWiredGetsNone() throws Exception {
    createGraph(2);
    database.getSchema().buildEdgeType().withName("L").withLightweight(true).create();
    final RID from = newVertexInSlot(0);
    final RID to = newVertexInSlot(1);

    final CountDownLatch release = hold(1);
    for (final String user : new String[] { "first", "second" }) {
      bind(user);
      async().newEdge(from.asVertex(), "L", to, true, reportUser());
    }
    bind(null);
    final DatabaseAsyncCompletion committed = new DatabaseAsyncCompletion();
    async().scheduleTask(0, committed, true, 0);
    assertThat(committed.waitCompletion(60_000)).isTrue();
    assertThat(from.asVertex().countEdges(Vertex.DIRECTION.OUT, "L")).isEqualTo(2);
    database.transaction(() -> from.asVertex().getEdges(Vertex.DIRECTION.OUT, "L").iterator().next().delete());
    release.countDown();
    waitCompletion();

    assertThat(from.asVertex().countEdges(Vertex.DIRECTION.OUT, "L")).isEqualTo(1);
    assertThat(to.asVertex().countEdges(Vertex.DIRECTION.IN, "L")).isEqualTo(1);
    assertThat(ranAs).as("a deleted edge is not reported").hasSize(1);
  }

  /** The worker of the destination left the pool meanwhile, so the one of the source does its part too, between two tasks. */
  @Test
  void whatACallbackWritesOnTheWorkerOfTheSourceIsNotInTheBatchOfAnotherUser() throws Exception {
    createGraph(2);
    final RID from = newVertexInSlot(0);
    final RID to = newVertexInSlot(1);

    bind("first");
    async().newEdge(from.asVertex(), "E", to, false, writeAndReportUser());
    final CountDownLatch release = hold(0);
    database.async().setParallelLevel(1);
    bind("second");
    database.async().command("sql", "INSERT INTO Doc SET n = 100", collect(secondErrors));
    database.async().command("sql", "SELECT FROM NoSuchType", collect(secondErrors));
    release.countDown();
    waitCompletion();

    assertThat(count()).isEqualTo(2);
    assertThat(ranAs).containsExactly("first");
    assertThat(secondErrors).hasSize(1);
    assertThat(to.asVertex().countEdges(Vertex.DIRECTION.IN, "E")).isEqualTo(1);
  }

  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  void theCallbacksOfTheLastBatchesRunAsTheirUsers(final boolean close) throws Exception {
    createGraph(2);
    final RID from = newVertexInSlot(0);
    final RID to = newVertexInSlot(1);

    final CountDownLatch release = hold(0);
    for (final String user : new String[] { "first", "second" }) {
      bind(user);
      async().newEdge(from.asVertex(), "E", to, false, writeAndReportUser());
    }
    release.countDown();
    bind(null);
    if (close)
      reopenDatabase();
    else
      ((DatabaseInternal) database).quiesceAsync().close();

    assertThat(ranAs).containsExactly("first", "second");
    assertThat(count()).isEqualTo(2);
    assertThat(database.lookupByRID(to, true).asVertex().countEdges(Vertex.DIRECTION.IN, "E")).isEqualTo(2);
  }

  /** The task that only wakes a worker up is nobody's work. */
  @Test
  void wakingUpAWorkerDoesNotEndItsBatch() throws Exception {
    createGraph(2);
    final RID from = newVertexInSlot(0);
    final RID to = newVertexInSlot(1);
    // ends the transaction every worker starts with
    waitCompletion();
    countCommits();

    bind("first");
    final CountDownLatch release = hold(1);
    async().newEdge(from.asVertex(), "E", to, false, writeAndReportUser());
    final DatabaseAsyncCompletion committed = new DatabaseAsyncCompletion();
    async().scheduleTask(0, committed, true, 0);
    assertThat(committed.waitCompletion(60_000)).isTrue();
    // the worker of the destination has the edge and the task that wakes it up, then this one
    async().scheduleTask(1, new DatabaseAsyncAbstractTask() {
      @Override
      public void execute(final DatabaseAsyncExecutorImpl.AsyncThread async, final DatabaseInternal database) {
        database.newDocument("Doc").save();
      }
    }, true, 0);
    release.countDown();
    waitCompletion();

    assertThat(count()).isEqualTo(2);
    assertThat(commits.get()).as("the batch of the edge, and one for all that followed").isEqualTo(2);
  }

  private void createGraph(final int workers) {
    database.getSchema().buildVertexType().withName("V").withTotalBuckets(4).create();
    database.getSchema().createEdgeType("E");
    database.async().setParallelLevel(workers);
  }

  private DatabaseAsyncExecutorImpl async() {
    return (DatabaseAsyncExecutorImpl) database.async();
  }

  private RID newVertexInSlot(final int slot) {
    for (final Bucket bucket : database.getSchema().getType("V").getBuckets(false))
      if (async().getSlot(bucket.getFileId()) == slot) {
        final RID[] created = new RID[1];
        database.transaction(() -> created[0] = database.newVertex("V").save(bucket.getName()).getIdentity());
        return created[0];
      }
    throw new AssertionError("no bucket of V is served by the worker " + slot);
  }

  /** Keeps a worker busy, as the user bound now, until the latch is released. */
  private CountDownLatch hold(final int slot) throws InterruptedException {
    final CountDownLatch held = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    async().scheduleTask(slot, new DatabaseAsyncAbstractTask() {
      @Override
      public void execute(final DatabaseAsyncExecutorImpl.AsyncThread async, final DatabaseInternal database) {
        held.countDown();
        try {
          release.await();
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }

      @Override
      public boolean requiresActiveTx() {
        return false;
      }

      @Override
      public boolean writesToSharedBatch() {
        return false;
      }
    }, true, 0);
    held.await();
    return release;
  }

  private NewEdgeCallback reportUser() {
    return (edge, createdSource, createdDestination) -> ranAs.add(currentUser());
  }

  private NewEdgeCallback writeAndReportUser() {
    return (edge, createdSource, createdDestination) -> {
      database.newDocument("Doc").save();
      ranAs.add(currentUser());
    };
  }

  private String currentUser() {
    final SecurityDatabaseUser user = CallerUser.current((DatabaseInternal) database);
    return user != null ? user.getName() : "nobody";
  }

  private void countCommits() {
    DatabaseAsyncExecutorImpl.TEST_BEFORE_BATCH_COMMIT_HOOK = n -> commits.incrementAndGet();
  }

  private void failCommits(final Throwable failure, final int times) {
    final AtomicInteger left = new AtomicInteger(times);
    DatabaseAsyncExecutorImpl.TEST_BEFORE_BATCH_COMMIT_HOOK = n -> {
      if (left.getAndDecrement() > 0) {
        if (failure instanceof final Error e)
          throw e;
        throw (RuntimeException) failure;
      }
    };
  }

  private void insert(final int count) {
    for (int i = 0; i < count; i++)
      database.async().command("sql", "INSERT INTO Doc SET n = ?", collect(firstErrors), i);
  }

  private void waitCompletion() {
    bind(null);
    assertThat(database.async().waitCompletion(60_000)).isTrue();
  }

  private long count() {
    final long[] count = new long[1];
    database.transaction(() -> count[0] = database.query("sql", "SELECT count(@rid) AS n FROM Doc").next().<Long>getProperty("n"));
    return count[0];
  }

  private void bind(final String user) {
    DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(user != null ? new AsyncTestUser(user) : null);
  }

  private static AsyncResultsetCallback collect(final List<Exception> errors) {
    return new AsyncResultsetCallback() {
      @Override
      public void onComplete(final ResultSet resultset) {
      }

      @Override
      public void onError(final Exception exception) {
        errors.add(exception);
      }
    };
  }
}
