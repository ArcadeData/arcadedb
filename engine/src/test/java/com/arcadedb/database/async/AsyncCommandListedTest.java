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
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.DatabaseOperationException;
import com.arcadedb.exception.QueryTerminatedException;
import com.arcadedb.query.RunningQuery;
import com.arcadedb.query.RunningQueryRegistry;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * A command handed to the asynchronous executor by a statement that is listed in a {@link RunningQueryRegistry} is listed too,
 * under an entry of its own, from the moment it is queued to the moment the executor is done with it, and stops when that entry
 * is terminated.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
@Timeout(120)
class AsyncCommandListedTest extends TestHelper {
  private static final String USER        = "alice";
  /** Runs for ten minutes when it is left alone. */
  private static final String LONG_SCRIPT = "LET i = 0; WHILE ($i < 6000) { SLEEP 100; LET i = $i + 1; }";

  private final RunningQueryRegistry registry = new RunningQueryRegistry();

  /** What the callback of a command was told. */
  private static final class Outcome implements AsyncResultsetCallback {
    final CountDownLatch             told      = new CountDownLatch(1);
    final AtomicReference<Exception> failure   = new AtomicReference<>();
    volatile boolean                 completed;

    @Override
    public void onComplete(final ResultSet resultset) {
      completed = true;
      told.countDown();
    }

    @Override
    public void onError(final Exception exception) {
      failure.set(exception);
      told.countDown();
    }

    void await() throws InterruptedException {
      assertThat(told.await(60, TimeUnit.SECONDS)).as("the command is over").isTrue();
    }
  }

  @Override
  protected void beginTest() {
    database.getSchema().createDocumentType("Log");
    // One worker: a command submitted behind a long one is then queued for certain
    database.async().setParallelLevel(1);
  }

  @AfterEach
  void stopEverything() {
    DatabaseAsyncExecutorImpl.TEST_BEFORE_BATCH_COMMIT_HOOK = null;
    for (final RunningQuery query : registry.getRunning())
      query.terminate("test");
  }

  @Test
  void aCommandIsListedAfterItsRequestEndedAndStopsWhenItIsTerminated() throws Exception {
    final Outcome outcome = new Outcome();
    submitAs(USER, "sqlscript", LONG_SCRIPT, outcome);

    final RunningQuery entry = onlyEntry();
    assertThat(entry.getDatabase()).isEqualTo(database.getName());
    assertThat(entry.getUser()).isEqualTo(USER);
    assertThat(entry.getProtocol()).isEqualTo("http");
    assertThat(entry.getTag()).isEqualTo("nightly");
    assertThat(entry.getClientAddress()).isEqualTo("/127.0.0.1:4242");
    assertThat(entry.getLanguage()).isEqualTo("sqlscript");
    assertThat(entry.getText()).isEqualTo(LONG_SCRIPT);
    assertThat(entry.getSessionId()).as("the command does not run in the transaction session of the request").isNull();

    assertThat(entry.terminate("root")).isTrue();
    outcome.await();
    assertThat(outcome.failure.get()).isInstanceOf(QueryTerminatedException.class);
    assertThat(entry.awaitEnd(30_000)).isTrue();
    assertThat(entry.getOutcome()).isEqualTo(RunningQuery.Outcome.TERMINATED);
    assertThat(registry.size()).isZero();
  }

  @Test
  void aCypherQueryIsListedAndStopsWhenItIsTerminated() throws Exception {
    final Outcome outcome = new Outcome();
    final String cypher = "UNWIND range(1, 1000000) AS i UNWIND range(1, 1000000) AS j RETURN sum(sin(toFloat(i * j))) AS total";
    final AsyncResultsetCallback consumer = new AsyncResultsetCallback() {
      @Override
      public void onComplete(final ResultSet resultset) {
        while (resultset.hasNext())
          resultset.next();
        outcome.onComplete(resultset);
      }

      @Override
      public void onError(final Exception exception) {
        outcome.onError(exception);
      }
    };
    try (final RunningQuery ignored = request(USER)) {
      database.async().query("opencypher", cypher, consumer);
    }

    final RunningQuery entry = onlyEntry();
    assertThat(entry.getText()).isEqualTo(cypher);
    entry.terminate("root");
    outcome.await();
    assertThat(outcome.failure.get()).isInstanceOf(QueryTerminatedException.class);
    awaitNoEntry();
  }

  @Test
  void aCommandTerminatedWhileQueuedNeverRunsAndTheOnesBeforeItKeepTheirWrites() throws Exception {
    final CountDownLatch release = holdTheWorker();
    final Outcome kept = new Outcome();
    submitAs("bob", "sql", "INSERT INTO Log SET name = 'kept'", kept);
    final Outcome stopped = new Outcome();
    submitAs(USER, "sql", "INSERT INTO Log SET name = 'stopped'", stopped);
    assertThat(registry.getRunning()).extracting(RunningQuery::getUser).containsExactly("bob", USER);

    registry.getRunning().get(1).terminate("root");
    release.countDown();
    stopped.await();
    assertThat(database.async().waitCompletion(60_000)).isTrue();

    assertThat(stopped.completed).isFalse();
    assertThat(stopped.failure.get()).isInstanceOf(QueryTerminatedException.class);
    assertThat(kept.completed).isTrue();
    assertThat(kept.failure.get()).isNull();
    assertThat(names()).containsExactly("kept");
    assertThat(registry.size()).isZero();
  }

  /** A batch that is committed again after a conflict runs its commands again: the one that never ran is not one of them. */
  @Test
  void aCommandTerminatedWhileQueuedDoesNotRunWhenTheBatchIsReplayed() throws Exception {
    final CountDownLatch release = holdTheWorker();
    submitAs("bob", "sql", "INSERT INTO Log SET name = 'kept'", new Outcome());
    final Outcome stopped = new Outcome();
    submitAs(USER, "sql", "INSERT INTO Log SET name = 'stopped'", stopped);
    registry.getRunning().get(1).terminate("root");

    final AtomicReference<Boolean> conflicted = new AtomicReference<>(false);
    DatabaseAsyncExecutorImpl.TEST_BEFORE_BATCH_COMMIT_HOOK = callNumber -> {
      if (stopped.told.getCount() == 0 && conflicted.compareAndSet(false, true))
        throw new ConcurrentModificationException("a conflict made by the test");
    };
    release.countDown();
    stopped.await();
    assertThat(database.async().waitCompletion(60_000)).isTrue();

    assertThat(conflicted.get()).as("the batch was committed again").isTrue();
    assertThat(names()).containsExactly("kept");
  }

  @Test
  void theCommandsOfARemovedUserStopWhetherTheyRunOrWait() throws Exception {
    final Outcome running = new Outcome();
    submitAs(USER, "sqlscript", LONG_SCRIPT, running);
    final Outcome queued = new Outcome();
    submitAs(USER, "sql", "INSERT INTO Log SET name = 'queued'", queued);
    final Outcome other = new Outcome();
    submitAs("bob", "sql", "INSERT INTO Log SET name = 'other'", other);

    registry.setRemovedUsers(USER::equals);
    assertThat(registry.terminateStatementsOf(USER, System.nanoTime())).isEqualTo(2);
    running.await();
    queued.await();
    other.await();
    // Submitted by a request that was already on its way when the user was removed
    final Outcome late = new Outcome();
    submitAs(USER, "sql", "INSERT INTO Log SET name = 'late'", late);
    late.await();
    assertThat(database.async().waitCompletion(60_000)).isTrue();

    for (final Outcome outcome : List.of(running, queued, late)) {
      assertThat(outcome.completed).isFalse();
      assertThat(outcome.failure.get()).isInstanceOf(QueryTerminatedException.class).hasMessageContaining(RunningQueryRegistry.USER_REMOVAL);
    }
    assertThat(names()).containsExactly("other");
    assertThat(registry.size()).isZero();
  }

  @Test
  void theStatementsOfAUserCreatedAgainAreLeftAlone() {
    final long removedAt = System.nanoTime() - 1;
    try (final RunningQuery query = request(USER)) {
      assertThat(registry.terminateStatementsOf(USER, removedAt)).isZero();
      assertThat(query.isTerminated()).isFalse();
      assertThat(registry.terminateStatementsOf("bob", System.nanoTime())).isZero();
      assertThat(registry.terminateStatementsOf(USER, System.nanoTime())).isEqualTo(1);
      assertThat(query.isTerminated()).isTrue();
    }
  }

  /** A schema change runs on the pool of the asynchronous commands, not on a worker. */
  @Test
  void aSchemaChangeIsListedWhileItRunsAndStopsBeforeItsNextStatement() throws Exception {
    final Outcome outcome = new Outcome();
    submitAs(USER, "sqlscript", "CREATE DOCUMENT TYPE First; " + LONG_SCRIPT + " CREATE DOCUMENT TYPE Second;", outcome);
    final RunningQuery entry = onlyEntry();
    await().atMost(60, TimeUnit.SECONDS).until(() -> database.getSchema().existsType("First"));
    entry.terminate("root");
    outcome.await();
    awaitNoEntry();
    assertThat(outcome.failure.get()).isInstanceOf(QueryTerminatedException.class);
    assertThat(database.getSchema().existsType("Second")).isFalse();
  }

  @Test
  void aCommandTheExecutorRefusesIsNotLeftInTheList() {
    final DatabaseAsyncExecutor executor = database.async();
    ((DatabaseAsyncExecutorImpl) executor).close();
    try (final RunningQuery ignored = request(USER)) {
      assertThatThrownBy(() -> executor.command("sql", "INSERT INTO Log SET name = 'refused'", new Outcome())).isInstanceOf(
          DatabaseOperationException.class);
    }
    assertThat(registry.size()).isZero();
  }

  @Test
  void aCommandOfAnEmbeddedCallerIsNotListed() throws Exception {
    final CountDownLatch release = holdTheWorker();
    final Outcome outcome = new Outcome();
    database.async().command("sql", "INSERT INTO Log SET name = 'embedded'", outcome);
    assertThat(registry.size()).isZero();
    release.countDown();
    outcome.await();
    assertThat(database.async().waitCompletion(60_000)).isTrue();
    assertThat(names()).containsExactly("embedded");
  }

  private RunningQuery request(final String user) {
    return registry.register(database.getName(), user, "http", "AS-session", "nightly", new RunningQuery.Client(null, "/127.0.0.1:4242"));
  }

  /** Submits the command as a request does that is answered, and ends, right after. */
  private void submitAs(final String user, final String language, final String command, final Outcome outcome) {
    try (final RunningQuery ignored = request(user)) {
      database.async().command(language, command, outcome);
    }
  }

  /** Keeps the only worker busy until the returned latch is released. */
  private CountDownLatch holdTheWorker() {
    final CountDownLatch release = new CountDownLatch(1);
    database.async().transaction(() -> {
      try {
        release.await(60, TimeUnit.SECONDS);
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    });
    return release;
  }

  private RunningQuery onlyEntry() {
    final List<RunningQuery> running = registry.getRunning();
    assertThat(running).hasSize(1);
    return running.getFirst();
  }

  private void awaitNoEntry() {
    await().atMost(60, TimeUnit.SECONDS).until(() -> registry.size() == 0);
  }

  private List<String> names() {
    try (final ResultSet result = database.query("sql", "SELECT name FROM Log ORDER BY name")) {
      return result.stream().map(row -> row.<String>getProperty("name")).toList();
    }
  }
}
