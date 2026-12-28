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

import com.arcadedb.TestHelper;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.schema.Schema;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A duplicated key is retried once (#4959), and the once is per key: a block that writes several keys (an upsert of a
 * batch) is raced on a different key by every attempt, and every attempt makes progress, so it must not give up
 * after the second attempt while it still has attempts left. A duplicate that repeats on the same key stays a genuine
 * one and is not retried again.
 */
@Timeout(value = 5, unit = TimeUnit.MINUTES) // hang detector for the racing thread, not a latency bound
class DuplicatedKeyRetryPerKeyTest extends TestHelper {

  @Override
  protected void beginTest() {
    database.transaction(() -> {
      database.getSchema().createVertexType("UpsertDoc").createProperty("k", Integer.class);
      database.getSchema().createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "UpsertDoc", "k");
    });
  }

  @Test
  void policyRetriesEachDuplicatedKeyOnce() {
    final TransactionRetryPolicy policy = TransactionRetryPolicy.onThisNode();

    assertThat(policy.mayRetry(new DuplicatedKeyException("idx", "[1]", null))).isTrue();
    assertThat(policy.mayRetry(new DuplicatedKeyException("idx", "[1]", null))).as("the same key again is a genuine duplicate").isFalse();
    assertThat(policy.mayRetry(new DuplicatedKeyException("idx", "[2]", null))).as("another key is a commit that raced the retry").isTrue();
    assertThat(policy.mayRetry(new DuplicatedKeyException("other", "[1]", null))).as("the same value on another index is another key").isTrue();
    assertThat(policy.mayRetry(new DuplicatedKeyException("idx", "[2]", null))).isFalse();
    assertThat(policy.mayRetry(new ConcurrentModificationException("conflict"))).isTrue();
  }

  @Test
  void sqlUpsertOfTwoKeysRacedOnDifferentKeysByEveryAttempt() throws Exception {
    final AtomicInteger attempts = new AtomicInteger();

    database.transaction(() -> {
      final int attempt = attempts.incrementAndGet();
      database.command("sql", "UPDATE UpsertDoc SET k = 1 UPSERT WHERE k = 1").close();
      database.command("sql", "UPDATE UpsertDoc SET k = 2 UPSERT WHERE k = 2").close();
      raceCommit(attempt == 1 ? 1 : attempt == 2 ? 2 : -1);
    }, false, 10);

    assertThat(attempts.get()).as("attempt 1 lost key 1, attempt 2 lost key 2, attempt 3 finds both").isEqualTo(3);
    assertOneRowPerKey(1, 2);
  }

  @Test
  void cypherUnwindMergeRacedOnDifferentKeysByEveryAttempt() throws Exception {
    final AtomicInteger attempts = new AtomicInteger();

    database.transaction(() -> {
      final int attempt = attempts.incrementAndGet();
      database.command("opencypher", "UNWIND $keys AS x MERGE (n:UpsertDoc {k: x})", Map.of("keys", List.of(1, 2, 3))).close();
      raceCommit(attempt == 1 ? 1 : attempt == 2 ? 2 : attempt == 3 ? 3 : -1);
    }, false, 10);

    assertThat(attempts.get()).isEqualTo(4);
    assertOneRowPerKey(1, 2, 3);
  }

  @Test
  void asyncTransactionRacedOnDifferentKeysByEveryAttempt() {
    final AtomicInteger attempts = new AtomicInteger();
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final AtomicInteger committed = new AtomicInteger();

    database.async().transaction(() -> {
      final int attempt = attempts.incrementAndGet();
      database.command("sql", "UPDATE UpsertDoc SET k = 1 UPSERT WHERE k = 1").close();
      database.command("sql", "UPDATE UpsertDoc SET k = 2 UPSERT WHERE k = 2").close();
      raceCommit(attempt == 1 ? 1 : attempt == 2 ? 2 : -1);
    }, 10, committed::incrementAndGet, failure::set);
    database.async().waitCompletion();

    assertThat(failure.get()).as("the async transaction raced on another key by every attempt").isNull();
    assertThat(committed.get()).isEqualTo(1);
    assertThat(attempts.get()).isEqualTo(3);
    assertOneRowPerKey(1, 2);
  }

  @Test
  void aGenuineDuplicateOfTwoKeysStillStopsAtTheSecondAttempt() {
    database.transaction(() -> {
      database.newVertex("UpsertDoc").set("k", 1).save();
      database.newVertex("UpsertDoc").set("k", 2).save();
    });

    final AtomicInteger attempts = new AtomicInteger();
    assertThatThrownBy(() -> database.transaction(() -> {
      attempts.incrementAndGet();
      database.newVertex("UpsertDoc").set("k", 1).save();
      database.newVertex("UpsertDoc").set("k", 2).save();
    }, false, 10)).isInstanceOf(DuplicatedKeyException.class);

    assertThat(attempts.get()).isEqualTo(2);
  }

  /** Commits, from another thread (another transaction), a vertex with {@code key}, the way a concurrent upsert would. */
  private void raceCommit(final int key) {
    if (key < 0)
      return;
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final Thread racer = new Thread(() -> {
      try {
        database.transaction(() -> database.newVertex("UpsertDoc").set("k", key).save());
      } catch (final Throwable t) {
        failure.set(t);
      }
    });
    racer.start();
    try {
      racer.join(TimeUnit.MINUTES.toMillis(1));
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
    assertThat(racer.isAlive()).as("the racing commit of k = %d ended", key).isFalse();
    assertThat(failure.get()).as("the racing commit of k = %d", key).isNull();
  }

  private void assertOneRowPerKey(final int... keys) {
    for (final int key : keys)
      assertThat(database.query("sql", "SELECT count(*) AS c FROM UpsertDoc WHERE k = ?", key).next().<Long>getProperty("c")).as("rows with k = %d", key).isEqualTo(1L);
    assertThat(database.countType("UpsertDoc", false)).isEqualTo(keys.length);
  }
}
