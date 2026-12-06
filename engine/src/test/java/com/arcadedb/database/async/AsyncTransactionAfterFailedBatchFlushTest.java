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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.LocalDatabase;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.DatabaseOperationException;
import com.arcadedb.exception.TransactionException;
import com.arcadedb.index.Index;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * An {@code async().transaction()} task first commits the shared batch its worker holds. When that commit fails, the
 * failure belongs to the earlier tasks of the batch (they are told), and the transaction task itself must still run and
 * report: it used to be dropped, its block never executed and neither of its callbacks called. The index compaction task flushes
 * the batch the same way and was dropped the same way.
 */
class AsyncTransactionAfterFailedBatchFlushTest extends TestHelper {

  @Test
  @Timeout(60)
  void transactionBlockRunsWhenTheBatchCommittedBeforeItFails() throws Exception {
    database.getSchema().createDocumentType("T").createProperty("id", Type.INTEGER);
    database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "T", "id");

    database.async().setParallelLevel(1);

    final AtomicInteger createErrors = new AtomicInteger();
    final AtomicInteger executorErrors = new AtomicInteger();
    final AtomicInteger blockRuns = new AtomicInteger();
    final AtomicInteger txOk = new AtomicInteger();
    final AtomicInteger txErrors = new AtomicInteger();
    final AtomicReference<Throwable> competitorFailure = new AtomicReference<>();
    database.async().onError(e -> executorErrors.incrementAndGet());

    // The create is applied to the worker's batch. While its callback runs, another thread commits the same unique key,
    // so the batch can no longer be committed: what two workers inserting one key concurrently produce, deterministically.
    database.async().createRecord(database.newDocument("T").set("id", 1), record -> {
      final Thread competitor = new Thread(() -> {
        try {
          database.transaction(() -> database.newDocument("T").set("id", 1).save());
        } catch (final Throwable e) {
          competitorFailure.set(e);
        }
      });
      competitor.start();
      try {
        // a hang detector: a competitor that never ends leaves the key uncommitted, and the assertions below say so
        competitor.join(30_000);
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }, error -> createErrors.incrementAndGet());

    // queued behind the create, on the same worker
    database.async().transaction(() -> {
      blockRuns.incrementAndGet();
      database.newDocument("T").set("id", 2).save();
    }, 3, txOk::incrementAndGet, error -> txErrors.incrementAndGet());

    database.async().waitCompletion();

    assertThat(competitorFailure.get()).isNull();
    // the abandoned batch is reported to the create that was in it, and to the executor-wide callback, once
    assertThat(createErrors.get()).isEqualTo(1);
    assertThat(executorErrors.get()).isEqualTo(1);
    // the transaction was not part of that batch: it runs, and its submitter is told it committed
    assertThat(blockRuns.get()).isEqualTo(1);
    assertThat(txOk.get()).isEqualTo(1);
    assertThat(txErrors.get()).isZero();
    assertThat(database.lookupByKey("T", "id", 2).hasNext()).isTrue();
    // only the competitor's record of the abandoned batch's key is there
    // count(@rid) scans the records: countType() would answer from the bucket counter without looking at them
    assertThat(database.query("sql", "select count(@rid) as c from T").next().<Long>getProperty("c")).isEqualTo(2L);
  }

  /**
   * An {@link Error} out of that same flush is not an {@link Exception} the task can carry on after: it ends the task, as it
   * always did. It must still tell the transaction's own error callback, as the retry loop below it does for an Error of the
   * block (#9575): a caller that waits for completion and then asks the callback what failed would otherwise take a
   * transaction that never ran for one that committed.
   * <p>
   * The commit cannot raise one itself, {@code LocalDatabase.executeInReadLock()} wraps whatever is not a runtime exception
   * into a {@code DatabaseOperationException}. What reaches the Error branch is what runs right after a commit that went
   * through: the executor-wide ok callback, which the executor guards against an {@link Exception} only.
   */
  @Test
  @Timeout(60)
  void anErrorAfterTheFlushOfTheBatchStillReachesTheErrorCallbackOfTheTransaction() {
    database.getSchema().createDocumentType("T");

    database.async().setParallelLevel(1);

    final AtomicBoolean okFailed = new AtomicBoolean();
    final AtomicInteger executorErrors = new AtomicInteger();
    final AtomicInteger createErrors = new AtomicInteger();
    final AtomicInteger blockRuns = new AtomicInteger();
    final AtomicInteger txOk = new AtomicInteger();
    final AtomicReference<Throwable> txError = new AtomicReference<>();
    // the first durable commit of the worker is the flush the transaction below starts with: the callback fails that one only
    database.async().onOk(() -> {
      if (okFailed.compareAndSet(false, true))
        throw new AssertionError("simulated");
    });
    database.async().onError(e -> executorErrors.incrementAndGet());

    // a record in the worker's batch, so the transaction below has a batch to flush
    database.async().createRecord(database.newDocument("T").set("id", 1), record -> {
    }, error -> createErrors.incrementAndGet());

    // queued behind the create, on the same worker
    database.async().transaction(blockRuns::incrementAndGet, 3, txOk::incrementAndGet, txError::set);

    database.async().waitCompletion();

    assertThat(okFailed.get()).isTrue();
    // the Error ends the transaction task before its block: its submitter is told it did not run, and never that it did
    assertThat(blockRuns.get()).isZero();
    assertThat(txOk.get()).isZero();
    assertThat(txError.get()).isInstanceOf(AssertionError.class).hasMessage("simulated");
    // and the executor-wide callback hears of it once
    assertThat(executorErrors.get()).isEqualTo(1);
    // the flush itself went through before the callback failed: the create of that batch is durable and is not told otherwise
    assertThat(createErrors.get()).isZero();
    assertThat(database.query("sql", "select count(@rid) as c from T").next().<Long>getProperty("c")).isEqualTo(1L);
  }

  /**
   * The same Error out of the executor-wide ok callback, at the periodic commit boundary, where the worker answers it by
   * telling every task of the batch that the batch was abandoned. The commit went through before the callback ran, so those
   * writes are durable, and their tasks must not be told they were lost.
   */
  @Test
  @Timeout(60)
  void anErrorOfTheOkCallbackAfterADurableBoundaryCommitIsNotReportedAsAnAbandonedBatch() {
    database.getSchema().createDocumentType("T");

    database.async().setParallelLevel(1);
    database.async().setCommitEvery(2);

    final AtomicBoolean okFailed = new AtomicBoolean();
    final AtomicInteger executorErrors = new AtomicInteger();
    final AtomicInteger createErrors = new AtomicInteger();
    // the first durable commit of the worker is the boundary the second create reaches: the callback fails that one only
    database.async().onOk(() -> {
      if (okFailed.compareAndSet(false, true))
        throw new AssertionError("simulated");
    });
    database.async().onError(e -> executorErrors.incrementAndGet());

    for (int i = 0; i < 2; i++)
      database.async().createRecord(database.newDocument("T").set("id", i), record -> {
      }, error -> createErrors.incrementAndGet());

    database.async().waitCompletion();

    assertThat(okFailed.get()).isTrue();
    assertThat(executorErrors.get()).isEqualTo(1);
    assertThat(createErrors.get()).isZero();
    assertThat(database.query("sql", "select count(@rid) as c from T").next().<Long>getProperty("c")).isEqualTo(2L);
  }

  /**
   * The same, at the commit a change of the durability flags forces before the next task, which catches the Error itself.
   */
  @Test
  @Timeout(60)
  void anErrorOfTheOkCallbackAfterADurabilityBoundaryCommitIsNotReportedAsAnAbandonedBatch() throws Exception {
    database.getSchema().createDocumentType("T");

    database.async().setParallelLevel(1);
    database.async().setCommitEvery(1_000);

    final AtomicBoolean okFailed = new AtomicBoolean();
    final AtomicInteger executorErrors = new AtomicInteger();
    final AtomicInteger createErrors = new AtomicInteger();
    database.async().onOk(() -> {
      if (okFailed.compareAndSet(false, true))
        throw new AssertionError("simulated");
    });
    database.async().onError(e -> executorErrors.incrementAndGet());

    final CountDownLatch firstApplied = new CountDownLatch(1);
    database.async().createRecord(database.newDocument("T").set("id", 0), record -> firstApplied.countDown(),
        error -> createErrors.incrementAndGet());
    assertThat(firstApplied.await(30, TimeUnit.SECONDS)).isTrue();

    // the next task finds the batch stamped with the other flag, and commits it before it runs
    database.async().setTransactionUseWAL(!database.async().isTransactionUseWAL());
    database.async().createRecord(database.newDocument("T").set("id", 1), record -> {
    }, error -> createErrors.incrementAndGet());

    database.async().waitCompletion();

    assertThat(okFailed.get()).isTrue();
    assertThat(executorErrors.get()).isEqualTo(1);
    assertThat(createErrors.get()).isZero();
    assertThat(database.query("sql", "select count(@rid) as c from T").next().<Long>getProperty("c")).isEqualTo(2L);
  }

  /**
   * The flush is the same commit of the worker's batch as the periodic boundary, so a retryable conflict on it is retried by
   * replaying the buffered commands, as the boundary does, instead of abandoning the batch at the first conflict.
   * <p>
   * The conflict is a real one: while the buffered UPDATE's callback runs on the worker, another thread commits a change to the
   * same record, so the batch holds a stale image of it when the transaction task flushes it.
   */
  @Test
  @Timeout(60)
  void aConflictOnTheFlushIsRetriedByReplayingTheBufferedCommands() {
    database.getSchema().createDocumentType("T");
    database.transaction(() -> database.newDocument("T").set("id", 1, "v", 0, "w", 0).save());

    database.async().setParallelLevel(1);
    database.async().setCommitEvery(1_000);

    final AtomicInteger commandErrors = new AtomicInteger();
    final AtomicInteger executorErrors = new AtomicInteger();
    final AtomicInteger txOk = new AtomicInteger();
    final AtomicReference<Throwable> txError = new AtomicReference<>();
    final AtomicReference<Throwable> competitorFailure = new AtomicReference<>();
    database.async().onError(e -> executorErrors.incrementAndGet());

    database.async().command("sql", "UPDATE T SET v = v + 1 WHERE id = 1", new AsyncResultsetCallback() {
      @Override
      public void onComplete(final ResultSet resultset) {
        // called once, on the first execution: a replay does not call it again
        final Thread competitor = new Thread(() -> {
          try {
            database.transaction(() -> database.command("sql", "UPDATE T SET w = 1 WHERE id = 1"));
          } catch (final Throwable e) {
            competitorFailure.set(e);
          }
        });
        competitor.start();
        try {
          // the worker waits here for a thread that takes none of its locks: a hang detector only
          competitor.join(30_000);
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }

      @Override
      public void onError(final Exception exception) {
        commandErrors.incrementAndGet();
      }
    });

    // queued behind the update, on the same worker
    database.async().transaction(() -> database.newDocument("T").set("id", 2).save(), 3, txOk::incrementAndGet, txError::set);

    database.async().waitCompletion();

    assertThat(competitorFailure.get()).isNull();
    // the replayed update landed on top of the competitor's: nobody is told of a conflict the retry absorbed
    assertThat(commandErrors.get()).isZero();
    assertThat(executorErrors.get()).isZero();
    assertThat(txError.get()).isNull();
    assertThat(txOk.get()).isEqualTo(1);
    try (final ResultSet rs = database.query("sql", "select v, w from T where id = 1")) {
      final Result row = rs.next();
      assertThat(row.<Integer>getProperty("v")).isEqualTo(1);
      assertThat(row.<Integer>getProperty("w")).isEqualTo(1);
    }
    assertThat(database.query("sql", "select count(@rid) as c from T").next().<Long>getProperty("c")).isEqualTo(2L);
  }

  /**
   * A replay of the batch must not run twice over what an earlier replay made durable. The buffered UPDATE matched one row when
   * it ran, so its BATCH 2 boundary never committed and it was buffered as replayable. By the time the flush replays it, two
   * more rows match, so the replay publishes two rows at the boundary before the next conflict. Replaying once more would add
   * one to those two rows again.
   */
  @Test
  @Timeout(60)
  void aReplayThatPublishedPartOfTheBatchIsNotReplayedAgain() {
    database.getSchema().createDocumentType("T");
    database.transaction(() -> database.newDocument("T").set("id", 1, "v", 0).save());

    database.async().setParallelLevel(1);
    database.async().setCommitEvery(1_000);

    final AtomicReference<Exception> commandError = new AtomicReference<>();
    final AtomicInteger executorErrors = new AtomicInteger();
    final AtomicInteger txOk = new AtomicInteger();
    final AtomicReference<Throwable> competitorFailure = new AtomicReference<>();
    database.async().onError(e -> executorErrors.incrementAndGet());

    final AtomicInteger commits = new AtomicInteger();
    DatabaseAsyncExecutorImpl.TEST_BEFORE_BATCH_COMMIT_HOOK = callNumber -> {
      final int commit = commits.incrementAndGet();
      if (commit == 1) {
        // two more rows for the replay to match, committed by another thread, which takes none of the worker's locks
        final Thread competitor = new Thread(() -> {
          try {
            database.transaction(() -> {
              database.newDocument("T").set("id", 2, "v", 0).save();
              database.newDocument("T").set("id", 3, "v", 0).save();
            });
          } catch (final Throwable e) {
            competitorFailure.set(e);
          }
        });
        competitor.start();
        try {
          competitor.join(30_000);
        } catch (final InterruptedException e) {
          Thread.currentThread().interrupt();
        }
      }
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
      database.async().transaction(() -> database.newDocument("T").set("id", 4, "v", 0).save(), 3, txOk::incrementAndGet, null);

      database.async().waitCompletion();
    } finally {
      DatabaseAsyncExecutorImpl.TEST_BEFORE_BATCH_COMMIT_HOOK = null;
    }

    assertThat(competitorFailure.get()).isNull();
    // the replay stopped after the boundary it crossed: two rows hold its +1 once, the third row's +1 was rolled back
    try (final ResultSet rs = database.query("sql", "select max(v) as m, sum(v) as s from T")) {
      final Result row = rs.next();
      assertThat(row.<Integer>getProperty("m")).isEqualTo(1);
      assertThat(row.<Number>getProperty("s").longValue()).isEqualTo(2L);
    }
    // the command is told its batch stopped part way, as a failure nobody should retry as is
    assertThat(commandError.get()).isInstanceOf(TransactionException.class);
    assertThat(executorErrors.get()).isEqualTo(1);
    // and the transaction queued behind it still ran
    assertThat(txOk.get()).isEqualTo(1);
  }

  /**
   * The index compaction task flushes the worker's batch the same way before it compacts, and it was dropped the same way
   * when that flush failed. Worse than a dropped transaction: {@code DatabaseAsyncExecutorImpl.compact()} reserves the index
   * (AVAILABLE to COMPACTION_SCHEDULED) and only the compaction gives the reservation back, so the index never compacted
   * again until the database was reopened.
   */
  @Test
  @Timeout(60)
  void anIndexCompactionQueuedBehindAFailedFlushStillRunsAndHandsItsReservationBack() {
    database.getSchema().createDocumentType("T").createProperty("id", Type.INTEGER);
    final Index typeIndex = database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "T", "id");
    final IndexInternal index = ((TypeIndex) typeIndex).getIndexesOnBuckets()[0];
    final LocalDatabase local = (LocalDatabase) ((DatabaseInternal) database).getEmbedded();

    database.async().setParallelLevel(1);
    database.async().setCommitEvery(1_000);

    final AtomicInteger createErrors = new AtomicInteger();
    final AtomicInteger executorErrors = new AtomicInteger();
    database.async().onError(e -> executorErrors.incrementAndGet());
    final long compactionsBefore = local.indexCompactions.get();

    // a failure no retry absorbs, on the flush of the batch only: nothing else commits through the hook here
    DatabaseAsyncExecutorImpl.TEST_BEFORE_BATCH_COMMIT_HOOK = callNumber -> {
      throw new DatabaseOperationException("simulated failure of the flush");
    };
    try {
      database.async().createRecord(database.newDocument("T").set("id", 1), record -> {
      }, error -> createErrors.incrementAndGet());
      // queued behind the create, on the same worker, as the index's own after-commit hook schedules it
      ((DatabaseAsyncExecutorImpl) database.async()).compact(index);

      database.async().waitCompletion();
    } finally {
      DatabaseAsyncExecutorImpl.TEST_BEFORE_BATCH_COMMIT_HOOK = null;
    }

    // the abandoned batch is reported to the create that was in it, and to the executor-wide callback, once
    assertThat(createErrors.get()).isEqualTo(1);
    assertThat(executorErrors.get()).isEqualTo(1);
    // the compaction ran anyway
    assertThat(local.indexCompactions.get()).isEqualTo(compactionsBefore + 1);
    // and handed its reservation back: the next compaction can be scheduled
    assertThat(index.scheduleCompaction()).isTrue();
    index.setStatus(new IndexInternal.INDEX_STATUS[] { IndexInternal.INDEX_STATUS.COMPACTION_SCHEDULED },
        IndexInternal.INDEX_STATUS.AVAILABLE);
  }

  /** An Error out of that flush ends the compaction task before it compacts, and still hands the reservation back. */
  @Test
  @Timeout(60)
  void anErrorOnTheFlushBeforeAnIndexCompactionHandsItsReservationBack() {
    database.getSchema().createDocumentType("T").createProperty("id", Type.INTEGER);
    final Index typeIndex = database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "T", "id");
    final IndexInternal index = ((TypeIndex) typeIndex).getIndexesOnBuckets()[0];
    final LocalDatabase local = (LocalDatabase) ((DatabaseInternal) database).getEmbedded();

    database.async().setParallelLevel(1);
    database.async().setCommitEvery(1_000);

    final AtomicInteger createErrors = new AtomicInteger();
    final AtomicInteger executorErrors = new AtomicInteger();
    database.async().onError(e -> executorErrors.incrementAndGet());
    final long compactionsBefore = local.indexCompactions.get();

    DatabaseAsyncExecutorImpl.TEST_BEFORE_BATCH_COMMIT_HOOK = callNumber -> {
      throw new AssertionError("simulated");
    };
    try {
      database.async().createRecord(database.newDocument("T").set("id", 1), record -> {
      }, error -> createErrors.incrementAndGet());
      ((DatabaseAsyncExecutorImpl) database.async()).compact(index);

      database.async().waitCompletion();
    } finally {
      DatabaseAsyncExecutorImpl.TEST_BEFORE_BATCH_COMMIT_HOOK = null;
    }

    assertThat(createErrors.get()).isEqualTo(1);
    assertThat(executorErrors.get()).isEqualTo(1);
    // the Error ended the task before the compaction
    assertThat(local.indexCompactions.get()).isEqualTo(compactionsBefore);
    // but not with the index reserved for a compaction that is never going to run
    assertThat(index.scheduleCompaction()).isTrue();
    index.setStatus(new IndexInternal.INDEX_STATUS[] { IndexInternal.INDEX_STATUS.COMPACTION_SCHEDULED },
        IndexInternal.INDEX_STATUS.AVAILABLE);
  }
}
