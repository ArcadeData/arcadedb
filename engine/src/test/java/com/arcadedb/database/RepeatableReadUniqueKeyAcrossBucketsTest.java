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
import com.arcadedb.engine.Bucket;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.index.IndexInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.index.lsm.LegacyKeyIndexes;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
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
    commitFromAnotherThread(() -> database.newDocument(type).set("id", KEY).save(bucket));
  }

  /** Runs {@code work} in a transaction of another thread and returns once it has committed. */
  private void commitFromAnotherThread(final Runnable work) throws InterruptedException {
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final Thread other = new Thread(() -> {
      try {
        database.transaction(work::run);
      } catch (final Throwable e) {
        failure.set(e);
      }
    });
    other.start();
    other.join();
    assertThat(failure.get()).as("the commit of the other thread").isNull();
  }

  private List<String> bucketsOf(final String type) {
    return database.getSchema().getType(type).getBuckets(false).stream().map(Bucket::getName).toList();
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
    final List<String> buckets = bucketsOf("T");
    assertThat(buckets).hasSize(2);

    insertAfterReadingTheIndex(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ, "T", buckets.get(0), "T", buckets.get(1));

    assertKeyHeldOnce();
  }

  @ParameterizedTest
  @ValueSource(strings = { "UNIQUE", "UNIQUE_HASH" })
  void aKeyCommittedIntoAnotherBucketIsADuplicateAtReadCommitted(final String indexKind) throws InterruptedException {
    schema(indexKind);
    final List<String> buckets = bucketsOf("T");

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
   * No read of the application is needed: a client that asks for the unique check at the write (Bolt) reads the index of every bucket
   * there, which pins those pages just as a lookup does.
   */
  @ParameterizedTest
  @ValueSource(strings = { "UNIQUE", "UNIQUE_HASH" })
  void aKeyCommittedAfterTheEarlyCheckReadTheIndexIsADuplicate(final String indexKind) throws InterruptedException {
    schema(indexKind);
    final List<String> buckets = bucketsOf("T");

    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      ((DatabaseInternal) database).getTransaction().armEarlyUniqueCheck();
      database.newDocument("T").set("id", KEY).save(buckets.get(0));
      commitFromAnotherThread("T", buckets.get(1));
      assertThatThrownBy(() -> database.commit()).isInstanceOf(DuplicatedKeyException.class);
    } finally {
      if (database.isTransactionActive())
        database.rollback();
    }

    assertKeyHeldOnce();
  }

  @ParameterizedTest
  @ValueSource(strings = { "UNIQUE", "UNIQUE_HASH" })
  void aKeyCommittedIntoTheSameBucketIsReportedAsADuplicate(final String indexKind) throws InterruptedException {
    schema(indexKind);
    final String bucket = bucketsOf("T").get(0);

    insertAfterReadingTheIndex(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ, "T", bucket, "T", bucket);

    assertKeyHeldOnce();
  }

  /** The index writes of the commit go on the current pages too: another key put on the same index page is no conflict. */
  @ParameterizedTest
  @ValueSource(strings = { "UNIQUE", "UNIQUE_HASH" })
  void anotherKeyCommittedIntoTheSameIndexPageIsNoConflict(final String indexKind) throws InterruptedException {
    schema(indexKind);
    final String bucket = bucketsOf("T").get(0);

    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      assertThat(count("SELECT count(*) AS c FROM T WHERE id = 5")).isEqualTo(1L);
      database.newDocument("T").set("id", KEY).save(bucket);
      commitFromAnotherThread(() -> database.newDocument("T").set("id", KEY + 1).save(bucket));
      database.commit();
    } finally {
      if (database.isTransactionActive())
        database.rollback();
    }

    assertKeyHeldOnce();
    assertThat(count("SELECT count(*) AS c FROM T WHERE id = " + (KEY + 1))).isEqualTo(1L);
  }

  /** The other side of the same stale read: the check refused a key that no committed record holds any more. */
  @ParameterizedTest
  @ValueSource(strings = { "UNIQUE", "UNIQUE_HASH" })
  void aKeyAnotherTransactionFreedAfterTheReadCanBeTaken(final String indexKind) throws InterruptedException {
    schema(indexKind);
    final List<String> buckets = bucketsOf("T");
    database.transaction(() -> database.newDocument("T").set("id", KEY).save(buckets.get(1)));

    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      assertThat(count("SELECT count(@rid) AS c FROM T WHERE id = " + KEY)).isEqualTo(1L);
      database.newDocument("T").set("id", KEY).save(buckets.get(0));
      commitFromAnotherThread(() -> database.command("sql", "DELETE FROM bucket:" + buckets.get(1) + " WHERE id + 0 = " + KEY));
      database.commit();
    } finally {
      if (database.isTransactionActive())
        database.rollback();
    }

    assertKeyHeldOnce();
  }

  /** The commit ends the snapshot of its own transaction only: the next one of the thread pins what it reads again. */
  @Test
  void theNextTransactionOfTheThreadIsRepeatableAfterTheCheckEndedASnapshot() throws InterruptedException {
    schema("UNIQUE");
    final List<String> buckets = bucketsOf("T");

    // A COMMIT THAT PASSES THE CHECK, THEN ONE THE CHECK REFUSES
    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    database.newDocument("T").set("id", 100L).save(buckets.get(0));
    database.commit();
    assertReadsAreRepeatable();

    insertAfterReadingTheIndex(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ, "T", buckets.get(0), "T", buckets.get(1));
    assertReadsAreRepeatable();
  }

  private void assertReadsAreRepeatable() throws InterruptedException {
    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    try {
      final RID rid = database.query("sql", "SELECT FROM T WHERE id = 5").next().getIdentity().orElseThrow();
      final long before = count("SELECT ifnull(n, 0) AS c FROM " + rid);
      commitFromAnotherThread(() -> database.command("sql", "UPDATE " + rid + " SET n = " + (before + 1)));
      assertThat(count("SELECT ifnull(n, 0) AS c FROM " + rid)).isEqualTo(before);
    } finally {
      database.rollback();
    }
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
    final List<String> buckets = bucketsOf("K");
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

      commitFromAnotherThread(() -> database.newVertex("K").set("v", "5.0").save(buckets.get(1)));

      assertThatThrownBy(() -> database.commit()).isInstanceOf(DuplicatedKeyException.class);
    } finally {
      if (database.isTransactionActive())
        database.rollback();
    }
    assertThat(count("SELECT count(@rid) AS c FROM K WHERE v = '5.0'")).isEqualTo(1L);
  }

  /**
   * The same check when the holder sits on a record page this transaction wrote: its own copy of the page has no slot for a record
   * committed there since, and the holder of an old spelling is judged by its record alone. The other transaction stands in for a
   * node of an older build, the only writer of such an entry.
   */
  @ParameterizedTest
  @EnumSource(Database.TRANSACTION_ISOLATION_LEVEL.class)
  void aHolderOfAnOldSpellingOnARecordPageTheTransactionWroteIsADuplicate(final Database.TRANSACTION_ISOLATION_LEVEL level)
      throws Exception {
    database.command("sql", "CREATE VERTEX TYPE K BUCKETS 2");
    database.command("opencypher", "CREATE CONSTRAINT FOR (n:K) REQUIRE n.v IS UNIQUE");
    final List<String> buckets = bucketsOf("K");
    database.transaction(() -> {
      for (int i = 0; i < 2; i++)
        database.newVertex("K").set("v", "seed" + i).save(buckets.get(i));
    });
    database.close();
    LegacyKeyIndexes.forgetCanonicalKeys(getDatabasePath());
    database = factory.open();

    database.begin(level);
    try {
      // writes the record page of the other bucket, where the other transaction will write too
      database.newVertex("K").set("v", "mine").save(buckets.get(1));
      database.newVertex("K").set("v", 5.0).save(buckets.get(0));

      final RID[] holder = new RID[1];
      commitFromAnotherThread(() -> holder[0] = database.newVertex("K").set("v", 5.0).save(buckets.get(1)).getIdentity());
      commitFromAnotherThread(() -> {
        for (final IndexInternal bucketIndex : ((TypeIndex) database.getSchema().getIndexByName("K[v]")).getIndexesOnBuckets())
          if (bucketIndex.getAssociatedBucketId() == holder[0].getBucketId()) {
            bucketIndex.remove(new Object[] { 5.0 }, holder[0]);
            bucketIndex.put(new Object[] { "5.0" }, new RID[] { holder[0] });
          }
      });

      assertThatThrownBy(() -> database.commit()).isInstanceOf(DuplicatedKeyException.class);
    } finally {
      if (database.isTransactionActive())
        database.rollback();
    }
  }
}
