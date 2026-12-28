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
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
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
