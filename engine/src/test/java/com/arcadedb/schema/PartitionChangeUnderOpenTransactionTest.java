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
package com.arcadedb.schema;

import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.event.BeforeRecordUpdateListener;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.security.SecurityDatabaseUser;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A change of the partitioning raises {@code needsRepartition} only when it finds a record, and the records another transaction has
 * created and not committed yet cannot be found (issue #16118). Once committed they sat in a bucket their key does not map to: the
 * lookups by key were pruned to another one and missed them, and the UNIQUE index admitted the key again.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class PartitionChangeUnderOpenTransactionTest extends TestHelper {
  private static final int RECORDS = 10;

  private final ExecutorService otherThread = Executors.newSingleThreadExecutor();

  @AfterEach
  void stopTheOtherThread() {
    otherThread.shutdownNow();
  }

  @Test
  void theStrategyChangesOnATypeThatLooksEmpty() throws Exception {
    createType(false);
    beginAndInsertOnTheOtherThread();
    partitionById();

    checkCommitIsRefusedAndTheRetryIsFound();
  }

  @Test
  void aBucketIsAddedToATypeThatLooksEmpty() throws Exception {
    createType(true);
    beginAndInsertOnTheOtherThread();
    database.command("sql", "ALTER TYPE T BUCKET +extra").close();

    checkCommitIsRefusedAndTheRetryIsFound();
  }

  @Test
  void aBucketIsDetachedFromATypeThatLooksEmpty() throws Exception {
    createType(true);
    beginAndInsertOnTheOtherThread();
    database.command("sql", "ALTER TYPE T BUCKET -T_0").close();

    checkCommitIsRefusedAndTheRetryIsFound();
  }

  /** Every record of the transaction is in the detached bucket, which belongs to no type at the commit. */
  @Test
  void theBucketOfTheRecordIsDetached() throws Exception {
    createType(true);
    onTheOtherThread(() -> {
      database.begin();
      // 3 buckets: the key 0 maps to the first one
      database.command("sql", "INSERT INTO T SET id = 0").close();
      return null;
    });
    database.command("sql", "ALTER TYPE T BUCKET -T_0").close();

    checkCommitIsRefused();
  }

  /** The transaction holds its records weakly when it does not read its own writes. */
  @Test
  void aTransactionThatDoesNotReadItsWritesIsCheckedToo() throws Exception {
    createType(false);
    database.setReadYourWrites(false);
    try {
      beginAndInsertOnTheOtherThread();
      partitionById();
      checkCommitIsRefused();
    } finally {
      database.setReadYourWrites(true);
    }
  }

  /** What the transaction put where the new strategy puts it is no reason to refuse it. */
  @Test
  void aTransactionWhoseRecordsAreInTheirBucketCommits() throws Exception {
    createType(false);
    onTheOtherThread(() -> {
      database.begin();
      // round-robin: the record that follows one of bucket n goes to bucket n + 1, where the key n + 1 maps to
      final int first = bucketIndexOf(100);
      database.rollback();
      database.begin();
      final int next = (first + 1) % 3;
      assertThat(bucketIndexOf(next)).isEqualTo(next);
      return null;
    });
    partitionById();

    onTheOtherThread(() -> {
      database.commit();
      return null;
    });
    assertThat(database.getSchema().getType("T").isNeedsRepartition()).isFalse();
    assertThat(database.countType("T", false)).isEqualTo(1);
  }

  /** Whoever creates a record may not read it: the check asks for no permission the create did not ask. */
  @Test
  void aUserThatCannotReadCommits() throws Exception {
    createType(false);
    onTheOtherThread(() -> {
      database.begin();
      final int first = bucketIndexOf(100);
      database.rollback();
      DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(new CreateOnlyUser());
      database.begin();
      bucketIndexOf((first + 1) % 3);
      return null;
    });
    partitionById();

    commitOnTheOtherThread();
    assertThat(database.countType("T", false)).isEqualTo(1);
  }

  /** A value assigned and never saved is not what the commit writes. */
  @Test
  void aValueThatWasNotSavedDoesNotCount() throws Exception {
    createType(false);
    onTheOtherThread(() -> {
      database.begin();
      final int first = bucketIndexOf(100);
      database.rollback();
      database.begin();
      final int next = (first + 1) % 3;
      final MutableDocument document = database.newDocument("T").set("id", next + 1);
      document.save();
      // Where the record is, but not where the key that was saved maps to
      document.set("id", next);
      return null;
    });
    partitionById();

    checkCommitIsRefused();
  }

  /** The other way round: the key saved is in its bucket, the one assigned later is not. */
  @Test
  void aValueThatWasNotSavedDoesNotRefuseTheCommit() throws Exception {
    createType(false);
    final int[] saved = new int[1];
    onTheOtherThread(() -> {
      database.begin();
      final int first = bucketIndexOf(100);
      database.rollback();
      database.begin();
      saved[0] = (first + 1) % 3;
      final MutableDocument document = database.newDocument("T").set("id", saved[0]);
      document.save();
      document.set("id", saved[0] + 1);
      return null;
    });
    partitionById();

    commitOnTheOtherThread();
    checkKey(saved[0]);
  }

  /** A commit let through because the flag is raised, and refused later on, does not hold up the rebuild. */
  @Test
  void aCommitThatFailsAfterItWasLetThroughDoesNotBlockTheRebuild() throws Exception {
    createType(false);
    insert(RECORDS);
    beginAndInsertOnTheOtherThread();
    // The key 5 of the open transaction is taken, so its commit fails on the UNIQUE index
    insert(5);
    partitionById();
    assertThatThrownBy(this::commitOnTheOtherThread).isInstanceOf(DuplicatedKeyException.class);

    database.command("sql", "REBUILD TYPE T WITH repartition = true").close();
    assertThat(database.getSchema().getType("T").isNeedsRepartition()).isFalse();
    checkKey(5);
    checkKey(RECORDS);
  }

  /** On a type with records the flag is raised, every lookup reads every bucket, and the transaction commits as it always did. */
  @Test
  void aPopulatedTypeRaisesTheFlagAndTheTransactionCommits() throws Exception {
    createType(false);
    insert(RECORDS);
    beginAndInsertOnTheOtherThread();
    partitionById();
    assertThat(database.getSchema().getType("T").isNeedsRepartition()).isTrue();

    onTheOtherThread(() -> {
      database.commit();
      return null;
    });

    checkKeys(RECORDS + 1);
  }

  /** The rebuild cannot see the records of the open transaction either, and it lowers the flag. */
  @Test
  void aRebuildLowersTheFlagUnderTheTransaction() throws Exception {
    createType(false);
    insert(RECORDS);
    beginAndInsertOnTheOtherThread();
    partitionById();
    database.command("sql", "REBUILD TYPE T WITH repartition = true").close();
    assertThat(database.getSchema().getType("T").isNeedsRepartition()).isFalse();

    checkCommitIsRefused();
    onTheOtherThread(() -> {
      insertAll();
      return null;
    });
    assertThat(database.getSchema().getType("T").isNeedsRepartition()).isFalse();
    checkKeys(RECORDS + 1);
  }

  /** The commit comes while the rebuild runs, with the flag still raised: the scan can have passed the bucket already. */
  @Test
  void aCommitDuringTheRebuildIsRefused() throws Exception {
    createType(false);
    // The three keys map to one bucket and the records are one in each: the one in its bucket is rewritten in place by the scan
    insert(RECORDS);
    insert(RECORDS + 3);
    insert(RECORDS + 6);
    beginAndInsertOnTheOtherThread();
    partitionById();

    final AtomicReference<Throwable> refusal = new AtomicReference<>();
    final boolean[] asked = { false };
    final BeforeRecordUpdateListener duringTheScan = record -> {
      if (!asked[0]) {
        asked[0] = true;
        try {
          commitOnTheOtherThread();
        } catch (final Throwable e) {
          refusal.set(e);
        }
      }
      return true;
    };
    database.getSchema().getType("T").getEvents().registerListener(duringTheScan);
    try {
      database.command("sql", "REBUILD TYPE T WITH repartition = true").close();
    } finally {
      database.getSchema().getType("T").getEvents().unregisterListener(duringTheScan);
    }

    assertThat(asked[0]).isTrue();
    assertThat(refusal.get()).isInstanceOf(ConcurrentModificationException.class);
    assertThat(database.getSchema().getType("T").isNeedsRepartition()).isFalse();
    checkKey(RECORDS);
  }

  /** A transaction that changes the partitioning under its own records raises the flag, and commits. */
  @Test
  void theTransactionThatChangesThePartitioningCommits() {
    createType(false);
    database.transaction(() -> {
      insertAll();
      partitionById();
    }, false, 1);

    assertThat(database.getSchema().getType("T").isNeedsRepartition()).isTrue();
    checkKeys(RECORDS);
  }

  @Test
  void anEmptyTypeKeepsItsPruning() {
    createType(true);
    database.command("sql", "ALTER TYPE T BUCKET +extra").close();
    database.command("sql", "ALTER TYPE T BUCKET -T_1").close();
    assertThat(database.getSchema().getType("T").isNeedsRepartition()).isFalse();

    database.transaction(this::insertAll, false, 1);
    assertThat(database.getSchema().getType("T").isNeedsRepartition()).isFalse();
    checkKeys(RECORDS);
  }

  private void createType(final boolean partitioned) {
    database.command("sql", "CREATE DOCUMENT TYPE T BUCKETS 3").close();
    database.command("sql", "CREATE PROPERTY T.id INTEGER").close();
    database.command("sql", "CREATE INDEX ON T (id) UNIQUE").close();
    if (partitioned)
      partitionById();
  }

  private void partitionById() {
    database.command("sql", "ALTER TYPE T BUCKETSELECTIONSTRATEGY `partitioned('id')`").close();
  }

  private void insert(final int id) {
    database.transaction(() -> database.command("sql", "INSERT INTO T SET id = ?", id).close());
  }

  /** Creates a record with the given key, and answers the position of its bucket in the type. */
  private int bucketIndexOf(final int id) {
    final int bucketId = database.newDocument("T").set("id", id).save().getIdentity().getBucketId();
    return database.getSchema().getType("T").getBucketIds(false).indexOf(bucketId);
  }

  private void insertAll() {
    final boolean own = !database.isTransactionActive();
    if (own)
      database.begin();
    // Backwards, so that a round-robin placement is not the partitioned one
    for (int i = RECORDS - 1; i >= 0; i--)
      database.command("sql", "INSERT INTO T SET id = ?", i).close();
    if (own)
      database.commit();
  }

  private void beginAndInsertOnTheOtherThread() throws Exception {
    onTheOtherThread(() -> {
      database.begin();
      insertAll();
      return null;
    });
  }

  private void commitOnTheOtherThread() throws Exception {
    onTheOtherThread(() -> {
      database.commit();
      return null;
    });
  }

  private void checkCommitIsRefused() {
    assertThatThrownBy(this::commitOnTheOtherThread).isInstanceOf(ConcurrentModificationException.class);
  }

  private void checkCommitIsRefusedAndTheRetryIsFound() throws Exception {
    assertThat(database.getSchema().getType("T").isNeedsRepartition()).isFalse();
    checkCommitIsRefused();
    assertThat(database.countType("T", false)).isZero();

    onTheOtherThread(() -> {
      insertAll();
      return null;
    });
    assertThat(database.getSchema().getType("T").isNeedsRepartition()).isFalse();
    checkKeys(RECORDS);
  }

  private void checkKeys(final int records) {
    assertThat(database.countType("T", false)).isEqualTo(records);
    for (int i = 0; i < records; i++)
      checkKey(i);
  }

  /** The key is found once, and refused a second time. */
  private void checkKey(final int id) {
    assertThat(database.query("sql", "SELECT FROM T WHERE id = ?", id).stream().count()).as("id %d", id).isEqualTo(1);
    assertThatThrownBy(() -> insert(id)).as("id %d", id).isInstanceOf(DuplicatedKeyException.class);
  }

  private void onTheOtherThread(final Callable<Void> work) throws Exception {
    try {
      otherThread.submit(work).get(60, TimeUnit.SECONDS);
    } catch (final ExecutionException e) {
      if (e.getCause() instanceof RuntimeException cause)
        throw cause;
      throw e;
    }
  }

  private static final class CreateOnlyUser implements SecurityDatabaseUser {
    @Override
    public String getName() {
      return "writer";
    }

    @Override
    public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
      return true;
    }

    @Override
    public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
      return access != ACCESS.READ_RECORD;
    }

    @Override
    public boolean requestAccessOnType(final String typeName, final ACCESS access) {
      return access != ACCESS.READ_RECORD;
    }

    @Override
    public long getResultSetLimit() {
      return -1L;
    }

    @Override
    public long getReadTimeout() {
      return -1L;
    }
  }
}
