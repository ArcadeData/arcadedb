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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.async.AsyncResultsetCallback;
import com.arcadedb.database.async.DatabaseAsyncExecutorImpl;
import com.arcadedb.engine.LocalBucket;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15574: the loops that read {@code arcadedb.txRetries} as the number of retries after the first run (the batch commit of
 * the asynchronous executor, the read of a multi-page record, the read of a multi-page record from the committed pages) were bounded
 * by {@code retry <= txRetries} and so ran zero times for a negative value: every async batch was abandoned without a single commit,
 * and no record larger than a page could be read. A negative value means no retry, so exactly one attempt, as for
 * {@code Database.transaction()} and the HA apply retry.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class NegativeTxRetriesSettingTest extends TestHelper {
  private static final String TYPE = "NegativeTxRetries";

  @ParameterizedTest
  @ValueSource(ints = { -1, -5, Integer.MIN_VALUE })
  void asyncBatchesAreCommitted(final int txRetries) {
    database.getSchema().createDocumentType(TYPE);
    database.getConfiguration().setValue(GlobalConfiguration.TX_RETRIES, txRetries);

    final AtomicInteger created = new AtomicInteger();
    final AtomicInteger commandsCompleted = new AtomicInteger();
    final AtomicInteger errors = new AtomicInteger();
    database.async().onError(e -> errors.incrementAndGet());
    // SMALL ENOUGH FOR THE PERIODIC BOUNDARY TO COMMIT SOME BATCHES, THE REST IS THE FLUSH OF waitCompletion()
    database.async().setCommitEvery(7);

    for (int i = 0; i < 50; i++)
      database.async().createRecord(database.newDocument(TYPE).set("seq", i), record -> created.incrementAndGet(),
          e -> errors.incrementAndGet());
    for (int i = 50; i < 100; i++)
      database.async().command("sql", "INSERT INTO " + TYPE + " SET seq = :seq", new AsyncResultsetCallback() {
        @Override
        public void onComplete(final ResultSet rs) {
          commandsCompleted.incrementAndGet();
        }

        @Override
        public void onError(final Exception e) {
          errors.incrementAndGet();
        }
      }, Map.of("seq", i));
    database.async().waitCompletion();

    assertThat(errors.get()).isZero();
    assertThat(created.get()).isEqualTo(50);
    assertThat(commandsCompleted.get()).isEqualTo(50);
    assertThat(database.query("sql", "SELECT count(@rid) AS c FROM " + TYPE).next().<Long>getProperty("c")).isEqualTo(100L);
  }

  @ParameterizedTest
  @ValueSource(ints = { -1, Integer.MIN_VALUE })
  void aFailingAsyncBatchCommitIsAttemptedOnceAndNotRetried(final int txRetries) {
    database.getSchema().createDocumentType(TYPE);
    database.getConfiguration().setValue(GlobalConfiguration.TX_RETRIES, txRetries);
    database.async().setParallelLevel(1);
    database.async().setCommitEvery(1_000);

    final AtomicInteger attempts = new AtomicInteger();
    final AtomicInteger errors = new AtomicInteger();
    DatabaseAsyncExecutorImpl.TEST_BEFORE_BATCH_COMMIT_HOOK = callNumber -> {
      attempts.incrementAndGet();
      throw new ConcurrentModificationException("always conflicting");
    };
    try {
      // ONE COMMAND, SO ONE BATCH WHATEVER FLUSHES IT (THE IDLE FLUSH OR waitCompletion()): TWO COULD BE SPLIT INTO TWO BATCHES BY A
      // STALL LONGER THAN THE IDLE FLUSH DELAY, EACH WITH ITS OWN ATTEMPT
      database.async().command("sql", "INSERT INTO " + TYPE + " SET seq = :seq", new AsyncResultsetCallback() {
        @Override
        public void onComplete(final ResultSet rs) {
        }

        @Override
        public void onError(final Exception e) {
          errors.incrementAndGet();
        }
      }, Map.of("seq", 0));
      database.async().waitCompletion();
    } finally {
      DatabaseAsyncExecutorImpl.TEST_BEFORE_BATCH_COMMIT_HOOK = null;
    }

    assertThat(attempts.get()).as("no retry, but the one run").isEqualTo(1);
    assertThat(errors.get()).as("the buffered command hears of the abandoned batch").isEqualTo(1);
    assertThat(database.countType(TYPE, true)).isZero();
  }

  @ParameterizedTest
  @ValueSource(ints = { -1, -5, Integer.MIN_VALUE })
  void aRecordLargerThanAPageIsReadBack(final int txRetries) {
    database.getSchema().createDocumentType(TYPE);
    database.getConfiguration().setValue(GlobalConfiguration.TX_RETRIES, txRetries);

    final String large = "x".repeat(300_000);
    final String larger = "y".repeat(500_000);

    final AtomicReference<RID> created = new AtomicReference<>();
    database.transaction(() -> created.set(database.newDocument(TYPE).set("text", large).save().getIdentity()));
    final RID rid = created.get();

    database.transaction(() -> assertThat(rid.asDocument(true).getString("text")).isEqualTo(large));

    // THE COMMITTED-PAGES READ (assembleCommitted) USES THE SAME BUDGET: IT ANSWERED A CONFLICT ON EVERY CALL
    final LocalBucket bucket = (LocalBucket) database.getSchema().getBucketById(rid.getBucketId());
    final Binary committed = bucket.getRecordFromCommittedPage(rid);
    assertThat(committed).isNotNull();
    assertThat(committed.size()).isGreaterThan(large.length());

    // AN UPDATE READS THE CHAIN TOO, AND A GROWN RECORD IS READ BACK WHOLE
    database.transaction(() -> rid.asDocument(true).modify().set("text", larger).save());
    database.transaction(() -> assertThat(rid.asDocument(true).getString("text")).isEqualTo(larger));
  }
}
