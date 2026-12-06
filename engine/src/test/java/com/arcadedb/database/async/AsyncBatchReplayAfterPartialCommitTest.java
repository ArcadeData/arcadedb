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
import com.arcadedb.exception.TransactionException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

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

  @ParameterizedTest
  @EnumSource(Flush.class)
  @Timeout(60)
  void aReplayThatPublishedPartOfTheBatchIsNotReplayedAgain(final Flush flush) {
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
      // the first commit and the commit of the first replay conflict, the rest go through
      if (commit <= 2)
        throw new ConcurrentModificationException("simulated conflict " + commit);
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
    assertThat(commits.get()).as("one conflict, one replay that published part of the batch and conflicted, no more").isEqualTo(2);
    // the replay stopped after the boundary it crossed: two rows hold its +1 once, the third row's +1 was rolled back
    try (final ResultSet rs = database.query("sql", "select max(v) as m, sum(v) as s from T")) {
      final Result row = rs.next();
      assertThat(row.<Integer>getProperty("m")).isEqualTo(1);
      assertThat(row.<Number>getProperty("s").longValue()).isEqualTo(2L);
    }
    // the command is told its batch stopped part way, as a failure nobody should retry as is
    assertThat(commandError.get()).isInstanceOf(TransactionException.class);
    assertThat(executorErrors.get()).isEqualTo(1);
    // and a transaction queued behind the batch still runs
    if (flush == Flush.ASYNC_TRANSACTION)
      assertThat(txOk.get()).isEqualTo(1);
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
