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
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.index.lsm.LegacyKeyIndexes;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The unique-key check of a commit reads the bucket index of every bucket of the type index. A REPEATABLE_READ transaction that had
 * read one of those indexes before (a lookup or a scan pins its pages) ran the check on the pinned copy of the page, which does not
 * hold a key another transaction committed into that bucket in the meantime: the transaction writes none of that index, so no page
 * version check refused the commit, and the key ended up on two records.
 */
class RepeatableReadUniqueKeyAcrossBucketsTest extends TestHelper {
  private static final long KEY = 19L;

  private void schema(final String indexKind) {
    database.command("sql", "CREATE DOCUMENT TYPE T BUCKETS 2");
    database.command("sql", "CREATE PROPERTY T.id LONG");
    database.command("sql", "CREATE INDEX ON T (id) " + indexKind);
    database.command("sql", "CREATE DOCUMENT TYPE U EXTENDS T");
    database.transaction(() -> {
      for (long i = 0; i < 10; i++)
        database.newDocument("T").set("id", i).save();
    });
  }

  private long count(final String sql) {
    try (final ResultSet rs = database.query("sql", sql)) {
      return ((Number) rs.next().getProperty("c")).longValue();
    }
  }

  private void commitFromAnotherThread(final String type, final String bucket) throws InterruptedException {
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final Thread other = new Thread(() -> {
      try {
        database.transaction(() -> database.newDocument(type).set("id", KEY).save(bucket));
      } catch (final Throwable e) {
        failure.set(e);
      }
    });
    other.start();
    other.join();
    assertThat(failure.get()).as("the commit of the other thread").isNull();
  }

  private void assertKeyHeldOnce() {
    assertThat(count("SELECT count(*) AS c FROM T WHERE id + 0 = " + KEY)).as("records holding the key, by scan").isEqualTo(1L);
    assertThat(count("SELECT count(*) AS c FROM T WHERE id = " + KEY)).as("records holding the key, by index").isEqualTo(1L);
  }

  private void insertAfterReadingTheIndex(final Database.TRANSACTION_ISOLATION_LEVEL level, final String ownType, final String ownBucket,
      final String otherType, final String otherBucket)
      throws InterruptedException {
    database.begin(level);
    try {
      // THE READ THAT PINS THE PAGES OF THE INDEX OF EVERY BUCKET
      assertThat(count("SELECT count(*) AS c FROM T WHERE id = 5")).isEqualTo(1L);
      database.newDocument(ownType).set("id", KEY).save(ownBucket);
      commitFromAnotherThread(otherType, otherBucket);
      assertThatThrownBy(() -> database.commit()).isInstanceOf(DuplicatedKeyException.class);
    } finally {
      if (database.isTransactionActive())
        database.rollback();
    }
  }

  @ParameterizedTest
  @ValueSource(strings = { "UNIQUE", "UNIQUE_HASH" })
  void aKeyCommittedIntoAnotherBucketIsADuplicateAtRepeatableRead(final String indexKind) throws InterruptedException {
    schema(indexKind);
    final List<String> buckets = database.getSchema().getType("T").getBuckets(false).stream().map(b -> b.getName()).toList();
    assertThat(buckets).hasSize(2);

    insertAfterReadingTheIndex(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ, "T", buckets.get(0), "T", buckets.get(1));

    assertKeyHeldOnce();
  }

  @ParameterizedTest
  @ValueSource(strings = { "UNIQUE", "UNIQUE_HASH" })
  void aKeyCommittedIntoAnotherBucketIsADuplicateAtReadCommitted(final String indexKind) throws InterruptedException {
    schema(indexKind);
    final List<String> buckets = database.getSchema().getType("T").getBuckets(false).stream().map(b -> b.getName()).toList();

    insertAfterReadingTheIndex(Database.TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED, "T", buckets.get(0), "T", buckets.get(1));

    assertKeyHeldOnce();
  }

  @ParameterizedTest
  @ValueSource(strings = { "UNIQUE", "UNIQUE_HASH" })
  void aKeyCommittedIntoTheSuperTypeIsADuplicateOfASubTypeInsertAtRepeatableRead(final String indexKind) throws InterruptedException {
    schema(indexKind);
    final String subTypeBucket = database.getSchema().getType("U").getBuckets(false).get(0).getName();
    final String superTypeBucket = database.getSchema().getType("T").getBuckets(false).get(0).getName();

    insertAfterReadingTheIndex(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ, "U", subTypeBucket, "T", superTypeBucket);

    assertKeyHeldOnce();
  }

  @Test
  void aKeyThatNoOtherTransactionCommittedIsStillInserted() {
    schema("UNIQUE");
    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    assertThat(count("SELECT count(*) AS c FROM T WHERE id = 5")).isEqualTo(1L);
    database.newDocument("T").set("id", KEY).save();
    database.commit();

    assertKeyHeldOnce();
  }

  /**
   * An index an older build wrote reads the record of every entry of a STRING that spells a number ("5.0"), to tell the holders of the
   * text from those of the number: the check of the commit loads those records, which a REPEATABLE_READ transaction reads from the
   * pages it pinned, where a record another transaction committed meanwhile is not.
   */
  @Test
  void aKeyOfAnOldIndexCommittedIntoAnotherBucketIsADuplicateWhenItsRecordPageIsPinned() throws Exception {
    database.command("sql", "CREATE VERTEX TYPE K BUCKETS 2");
    database.command("opencypher", "CREATE CONSTRAINT FOR (n:K) REQUIRE n.v IS UNIQUE");
    final List<String> buckets = database.getSchema().getType("K").getBuckets(false).stream().map(b -> b.getName()).toList();
    final RID[] seed = new RID[2];
    database.transaction(() -> {
      for (int i = 0; i < 2; i++)
        seed[i] = database.newVertex("K").set("v", "seed" + i).save(buckets.get(i)).getIdentity();
    });
    database.close();
    LegacyKeyIndexes.forgetCanonicalKeys(getDatabasePath());
    database = factory.open();

    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      // pins the page of the other bucket, where the other transaction will write
      assertThat(database.lookupByRID(seed[1], true)).isNotNull();
      database.newVertex("K").set("v", "5.0").save(buckets.get(0));

      final AtomicReference<Throwable> failure = new AtomicReference<>();
      final Thread other = new Thread(() -> {
        try {
          database.transaction(() -> database.newVertex("K").set("v", "5.0").save(buckets.get(1)));
        } catch (final Throwable e) {
          failure.set(e);
        }
      });
      other.start();
      other.join();
      assertThat(failure.get()).isNull();

      assertThatThrownBy(() -> database.commit()).isInstanceOf(DuplicatedKeyException.class);
    } finally {
      if (database.isTransactionActive())
        database.rollback();
    }
    assertThat(count("SELECT count(@rid) AS c FROM K WHERE v = '5.0'")).isEqualTo(1L);
  }
}
