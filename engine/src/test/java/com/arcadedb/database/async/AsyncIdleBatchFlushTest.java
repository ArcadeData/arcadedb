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
import com.arcadedb.query.sql.executor.ResultSet;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14681: a worker of the async executor keeps its writes in one batch transaction that commits when the batch fills
 * ({@code arcadedb.asyncTxBatchSize}, 10240 operations by default), when somebody waits for completion or when the database
 * closes. A caller that submits a few commands and never waits - the HTTP {@code POST /command} with
 * {@code awaitResponse=false} is exactly that - therefore saw them stay uncommitted and invisible for as long as nothing else
 * arrived, and lost them with a process that stopped without a clean close.
 * <p>
 * A worker that has had nothing to run for a while commits its open batch. A worker that is kept busy is not affected: it
 * keeps batching, which is what the batch is for.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class AsyncIdleBatchFlushTest extends TestHelper {
  private static final String TYPE = "Issue14681Doc";

  @Override
  protected void beginTest() {
    database.getSchema().createDocumentType(TYPE);
  }

  @Test
  void aSingleCommandThatNobodyWaitsForIsCommittedOnceTheWorkerIsIdle() {
    database.async().command("sql", "INSERT INTO " + TYPE + " SET x = 1", noCallback());

    // NO waitCompletion(), NO close: the only thing that can make the record visible to this thread is the worker committing
    Awaitility.await().atMost(Duration.ofSeconds(15)).pollInterval(Duration.ofMillis(100))
        .untilAsserted(() -> assertThat(countRecords()).isEqualTo(1));
  }

  @Test
  void everyBurstIsCommittedOnceTheWorkerGoesIdleAgain() {
    // The commit leaves no transaction open: the next burst has to begin its own on the same worker, and be committed in turn
    database.async().setParallelLevel(1);

    int total = 0;
    for (int burst = 0; burst < 3; burst++) {
      for (int i = 0; i < 5; i++)
        database.async().command("sql", "INSERT INTO " + TYPE + " SET burst = " + burst + ", i = " + i, noCallback());
      total += 5;

      final int expected = total;
      Awaitility.await().atMost(Duration.ofSeconds(15)).pollInterval(Duration.ofMillis(100))
          .untilAsserted(() -> assertThat(countRecords()).isEqualTo(expected));
    }
  }

  @Test
  void aBusyWorkerKeepsBatchingItsCommits() {
    database.async().setParallelLevel(1);
    final AtomicInteger commits = new AtomicInteger();
    database.async().onOk(commits::incrementAndGet);

    final int commands = 3000;
    for (int i = 0; i < commands; i++)
      database.async().command("sql", "INSERT INTO " + TYPE + " SET x = " + i, noCallback());

    database.async().waitCompletion();

    assertThat(countRecords()).isEqualTo(commands);
    // Committing per command would be 3000; a pause of the producer and the waitCompletion() marker are all this may cost
    assertThat(commits.get()).as("a worker that always has a next command to run must not commit once per command")
        .isLessThan(commands / 10);
  }

  @Test
  void theOkListenerHearsOfTheIdleCommit() {
    final AtomicInteger commits = new AtomicInteger();
    database.async().onOk(commits::incrementAndGet);

    database.async().command("sql", "INSERT INTO " + TYPE + " SET x = 1", noCallback());

    // onOk() is the durability signal of the batch: the idle commit is one of the points it is documented to fire at
    Awaitility.await().atMost(Duration.ofSeconds(15)).pollInterval(Duration.ofMillis(100))
        .untilAsserted(() -> assertThat(commits.get()).isPositive());
    assertThat(countRecords()).isEqualTo(1);
  }

  @Test
  void aFailedIdleCommitTellsTheCommandAndTheWorkerCarriesOn() {
    database.async().setParallelLevel(1);
    final AtomicInteger commandErrors = new AtomicInteger();
    final AtomicInteger executorErrors = new AtomicInteger();
    database.async().onError(e -> executorErrors.incrementAndGet());

    // A failure no retry can cure, on the first commit only
    final AtomicBoolean injected = new AtomicBoolean();
    DatabaseAsyncExecutorImpl.TEST_BEFORE_BATCH_COMMIT_HOOK = callNumber -> {
      if (injected.compareAndSet(false, true))
        throw new IllegalStateException("injected failure of the idle commit");
    };
    try {
      database.async().command("sql", "INSERT INTO " + TYPE + " SET x = 1", new AsyncResultsetCallback() {
        @Override
        public void onComplete(final ResultSet rs) {
        }

        @Override
        public void onError(final Exception exception) {
          commandErrors.incrementAndGet();
        }
      });

      // The command is told first and the executor-wide listener right after it, on the worker: wait for both
      Awaitility.await().atMost(Duration.ofSeconds(15)).pollInterval(Duration.ofMillis(100)).untilAsserted(() -> {
        assertThat(commandErrors.get()).as("the buffered command hears that its batch was abandoned").isEqualTo(1);
        assertThat(executorErrors.get()).as("and so does the executor-wide listener").isPositive();
      });
      assertThat(countRecords()).as("the abandoned batch was rolled back").isZero();

      // The worker survived the failure, and its next batch is committed in turn
      database.async().command("sql", "INSERT INTO " + TYPE + " SET x = 2", noCallback());
      Awaitility.await().atMost(Duration.ofSeconds(15)).pollInterval(Duration.ofMillis(100))
          .untilAsserted(() -> assertThat(countRecords()).isEqualTo(1));
    } finally {
      DatabaseAsyncExecutorImpl.TEST_BEFORE_BATCH_COMMIT_HOOK = null;
    }
    assertThat(commandErrors.get()).isEqualTo(1);
  }

  private static AsyncResultsetCallback noCallback() {
    return new AsyncResultsetCallback() {
      @Override
      public void onComplete(final ResultSet rs) {
      }

      @Override
      public void onError(final Exception exception) {
      }
    };
  }

  private int countRecords() {
    // A scan, not count(*): that one answers from a cached counter, which is not what is being checked
    try (final ResultSet rs = database.query("sql", "SELECT FROM " + TYPE)) {
      return (int) rs.stream().count();
    }
  }
}
