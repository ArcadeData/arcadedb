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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The executor-wide ok callback is user code that the executor guards against an {@link Exception} only. An {@link Error} out of
 * it, after a commit of the worker's batch went through, reached the path that abandons the batch and told every task of it
 * that its write was lost, although it is durable (#14450).
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class AsyncOkCallbackErrorAfterDurableCommitTest extends TestHelper {
  private final AtomicBoolean okFailed       = new AtomicBoolean();
  private final AtomicInteger executorErrors = new AtomicInteger();
  private final AtomicInteger createErrors   = new AtomicInteger();

  @Override
  protected void beginTest() {
    database.getSchema().createDocumentType("T");
    database.async().setParallelLevel(1);
    // the callback fails the first durable commit of the worker only
    database.async().onOk(() -> {
      if (okFailed.compareAndSet(false, true))
        throw new AssertionError("simulated");
    });
    database.async().onError(e -> executorErrors.incrementAndGet());
  }

  /** At the periodic boundary, which the second create reaches. */
  @Test
  @Timeout(60)
  void atThePeriodicBoundary() {
    database.async().setCommitEvery(2);

    for (int i = 0; i < 2; i++)
      create(i);
    database.async().waitCompletion();

    assertDurableAndNotReportedAsLost(2);
  }

  /** At the commit a change of the durability flags forces before the next task, which catches the Error itself. */
  @Test
  @Timeout(60)
  void atADurabilityBoundary() throws Exception {
    database.async().setCommitEvery(1_000);

    final CountDownLatch firstApplied = new CountDownLatch(1);
    database.async().createRecord(database.newDocument("T").set("id", 0), record -> firstApplied.countDown(),
        error -> createErrors.incrementAndGet());
    assertThat(firstApplied.await(30, TimeUnit.SECONDS)).isTrue();

    // the next task finds the batch stamped with the other flag, and commits it before it runs
    database.async().setTransactionUseWAL(!database.async().isTransactionUseWAL());
    create(1);
    database.async().waitCompletion();

    assertDurableAndNotReportedAsLost(2);
  }

  private void create(final int id) {
    database.async().createRecord(database.newDocument("T").set("id", id), record -> {
    }, error -> createErrors.incrementAndGet());
  }

  private void assertDurableAndNotReportedAsLost(final long records) {
    assertThat(okFailed.get()).isTrue();
    assertThat(executorErrors.get()).isEqualTo(1);
    assertThat(createErrors.get()).isZero();
    // count(@rid) scans the records: countType() would answer from the bucket counter
    assertThat(database.query("sql", "select count(@rid) as c from T").next().<Long>getProperty("c")).isEqualTo(records);
  }
}
