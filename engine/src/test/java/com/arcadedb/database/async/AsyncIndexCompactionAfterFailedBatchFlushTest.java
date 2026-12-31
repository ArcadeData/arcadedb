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
import com.arcadedb.exception.DatabaseOperationException;
import com.arcadedb.index.Index;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntConsumer;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The index compaction task flushes the worker's batch before it compacts, and was dropped when that flush failed (#14450).
 * Worse than a dropped transaction: {@code DatabaseAsyncExecutorImpl.compact()} reserves the index (AVAILABLE to
 * COMPACTION_SCHEDULED) and only the compaction gives the reservation back, so the index never compacted again until the
 * database was reopened.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class AsyncIndexCompactionAfterFailedBatchFlushTest extends TestHelper {

  @Test
  @Timeout(60)
  void aCompactionQueuedBehindAFailedFlushStillRunsAndHandsItsReservationBack() {
    // a failure no retry absorbs
    final long compactions = compactBehindAFailedFlush(callNumber -> {
      throw new DatabaseOperationException("simulated failure of the flush");
    });
    assertThat(compactions).as("the compaction ran anyway").isEqualTo(1);
  }

  @Test
  @Timeout(60)
  void anErrorOnTheFlushEndsTheCompactionTaskAndStillHandsItsReservationBack() {
    final long compactions = compactBehindAFailedFlush(callNumber -> {
      throw new AssertionError("simulated");
    });
    assertThat(compactions).as("the Error ended the task before the compaction").isZero();
  }

  /**
   * Queues a compaction behind a create on one worker, fails the flush of that create's batch, and checks what holds either
   * way: the create and the executor-wide callback are told once, and the index can be reserved for a compaction again.
   *
   * @return how many compactions ran
   */
  private long compactBehindAFailedFlush(final IntConsumer failingFlush) {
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

    // only the flush of the batch commits through the hook here
    DatabaseAsyncExecutorImpl.TEST_BEFORE_BATCH_COMMIT_HOOK = failingFlush;
    try {
      database.async().createRecord(database.newDocument("T").set("id", 1), record -> {
      }, error -> createErrors.incrementAndGet());
      // queued behind the create, on the same worker, as the index's own after-commit hook schedules it
      ((DatabaseAsyncExecutorImpl) database.async()).compact(index);

      database.async().waitCompletion();
    } finally {
      DatabaseAsyncExecutorImpl.TEST_BEFORE_BATCH_COMMIT_HOOK = null;
    }

    assertThat(createErrors.get()).isEqualTo(1);
    assertThat(executorErrors.get()).isEqualTo(1);
    // the reservation was handed back: the next compaction can be scheduled
    assertThat(index.scheduleCompaction()).isTrue();
    index.setStatus(new IndexInternal.INDEX_STATUS[] { IndexInternal.INDEX_STATUS.COMPACTION_SCHEDULED },
        IndexInternal.INDEX_STATUS.AVAILABLE);
    return local.indexCompactions.get() - compactionsBefore;
  }
}
