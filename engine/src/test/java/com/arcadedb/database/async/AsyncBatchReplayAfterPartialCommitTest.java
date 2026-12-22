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
import com.arcadedb.exception.TransactionException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntFunction;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A replay of the worker's batch must not run twice over what an earlier replay made durable (#14450).
 * <p>
 * The buffered UPDATE matches one row when it runs, so its BATCH 2 boundary never commits and it is buffered as replayable. By
 * the time the batch is replayed, two more rows match, so the replay publishes two rows at the boundary before the next
 * conflict. One more replay would add one to those two rows again. Every caller of {@code commitBatch()} reaches it.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class AsyncBatchReplayAfterPartialCommitTest extends TestHelper {

  /** The callers of {@code commitBatch()}. */
  enum Flush {
    /** The periodic {@code commitEvery} boundary. */
    PERIODIC_BOUNDARY,
    /** The flush of {@code waitCompletion()}. */
    WAIT_COMPLETION,
    /** The flush before an {@code async().transaction()} task. */
    ASYNC_TRANSACTION
  }

  /** The replay that published part of the batch then conflicts: the conflict is not passed on as one to retry. */
  @ParameterizedTest
  @EnumSource(Flush.class)
  @Timeout(60)
  void aReplayThatPublishedPartOfTheBatchIsNotReplayedAgain(final Flush flush) {
    final Exception error = replayThatPublishesPartOfTheBatch(flush,
        commit -> new ConcurrentModificationException("simulated conflict " + commit));
    assertThat(error).isInstanceOf(TransactionException.class);
  }

  /** The replay that published part of the batch then fails for good: its tasks are told just the same, of that failure. */
  @ParameterizedTest
  @EnumSource(Flush.class)
  @Timeout(60)
  void aReplayThatPublishedPartOfTheBatchAndFailedForGoodTellsItsTasks(final Flush flush) {
    final Exception error = replayThatPublishesPartOfTheBatch(flush,
        commit -> new DatabaseOperationException("simulated failure " + commit));
    assertThat(error).isInstanceOf(DatabaseOperationException.class).hasMessage("simulated failure 2");
  }

  /**
   * Buffers the UPDATE, conflicts on the first commit, and fails the commit of the replay that published part of the batch
   * with {@code replayFailure}.
   *
   * @return what the UPDATE's error callback was told
   */
  private Exception replayThatPublishesPartOfTheBatch(final Flush flush, final IntFunction<RuntimeException> replayFailure) {
    database.getSchema().createDocumentType("T");
    database.transaction(() -> database.newDocument("T").set("id", 1, "v", 0).save());

    database.async().setParallelLevel(1);
    database.async().setCommitEvery(flush == Flush.PERIODIC_BOUNDARY ? 1 : 1_000);

    final AtomicReference<Exception> commandError = new AtomicReference<>();
    final AtomicInteger executorErrors = new AtomicInteger();
    final AtomicInteger txOk = new AtomicInteger();
    final AtomicReference<Throwable> competitorFailure = new AtomicReference<>();
    database.async().onError(e -> executorErrors.incrementAndGet());

    final AtomicInteger commits = new AtomicInteger();
    DatabaseAsyncExecutorImpl.TEST_BEFORE_BATCH_COMMIT_HOOK = callNumber -> {
      final int commit = commits.incrementAndGet();
      if (commit == 1)
        insertTwoRowsFromAnotherThread(competitorFailure);
      // the first commit conflicts and the commit of the first replay fails, the rest go through
      if (commit == 1)
        throw new ConcurrentModificationException("simulated conflict " + commit);
      if (commit == 2)
        throw replayFailure.apply(commit);
    };
    try {
      database.async().command("sql", "UPDATE T SET v = v + 1 BATCH 2", new AsyncResultsetCallback() {
        @Override
        public void onComplete(final ResultSet resultset) {
        }

        @Override
        public void onError(final Exception exception) {
          commandError.set(exception);
        }
      });
      if (flush == Flush.ASYNC_TRANSACTION)
        database.async().transaction(() -> database.newDocument("T").set("id", 4, "v", 0).save(), 3, txOk::incrementAndGet, null);

      database.async().waitCompletion();
    } finally {
      DatabaseAsyncExecutorImpl.TEST_BEFORE_BATCH_COMMIT_HOOK = null;
    }

    assertThat(competitorFailure.get()).isNull();
    assertThat(commits.get()).as("one conflict, one replay that published part of the batch and failed, no more").isEqualTo(2);
    // the replay stopped after the boundary it crossed: two rows hold its +1 once, the third row's +1 was rolled back
    try (final ResultSet rs = database.query("sql", "select max(v) as m, sum(v) as s from T")) {
      final Result row = rs.next();
      assertThat(row.<Integer>getProperty("m")).isEqualTo(1);
      assertThat(row.<Number>getProperty("s").longValue()).isEqualTo(2L);
    }
    // the command is told its batch stopped part way, and the executor-wide callback too
    assertThat(commandError.get()).isNotNull();
    assertThat(executorErrors.get()).isEqualTo(1);
    // and a transaction queued behind the batch still runs
    if (flush == Flush.ASYNC_TRANSACTION)
      assertThat(txOk.get()).isEqualTo(1);
    return commandError.get();
  }

  /** Two more rows for the replay to match, committed by a thread that takes none of the worker's locks. */
  private void insertTwoRowsFromAnotherThread(final AtomicReference<Throwable> failure) {
    final Thread competitor = new Thread(() -> {
      try {
        database.transaction(() -> {
          database.newDocument("T").set("id", 2, "v", 0).save();
          database.newDocument("T").set("id", 3, "v", 0).save();
        });
      } catch (final Throwable e) {
        failure.set(e);
      }
    });
    competitor.start();
    try {
      // a hang detector only
      competitor.join(30_000);
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }
}
