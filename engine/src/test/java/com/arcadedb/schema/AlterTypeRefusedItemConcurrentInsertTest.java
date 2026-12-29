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
import com.arcadedb.database.bucketselectionstrategy.RoundRobinBucketSelectionStrategy;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.exception.DuplicatedKeyException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A refused {@code ALTER TYPE} takes back the items in front of the refused one (issue #16013). A record another thread created in
 * between was placed by the temporary strategy or by the temporary list of buckets, and the take-back lowered
 * {@code needsRepartition} over it: a lookup by key was pruned to a bucket the record was not in, and the UNIQUE index admitted the
 * key again.
 * <p>
 * The refused item is a strategy whose constructor runs the insert of the other thread, so the insert always falls between the
 * change and its take-back.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class AlterTypeRefusedItemConcurrentInsertTest extends TestHelper {
  private static final int RECORDS = 30;

  private static volatile Runnable betweenTheItems;

  private final ExecutorService otherThread = Executors.newSingleThreadExecutor();

  /** The strategy of the refused item: it cannot be created. */
  public static class RefusedStrategy extends RoundRobinBucketSelectionStrategy {
    public RefusedStrategy() {
      betweenTheItems.run();
      throw new IllegalStateException("refused");
    }
  }

  @AfterEach
  void stopTheOtherThread() {
    betweenTheItems = null;
    otherThread.shutdownNow();
  }

  @Test
  void aRecordCreatedWhileASuperTypeLentItsStrategyIsFound() throws Exception {
    createPartitionedType();
    refuseWhileInserting("SUPERTYPE +Q", false);
    checkEveryRecordIsFoundByKey();
  }

  @Test
  void aRecordCreatedWhileABucketWasDetachedIsFound() throws Exception {
    createPartitionedType();
    refuseWhileInserting("BUCKET -T_0", false);
    checkEveryRecordIsFoundByKey();
  }

  @Test
  void aRecordCreatedWhileABucketWasAddedIsFound() throws Exception {
    createPartitionedType();
    refuseWhileInserting("BUCKET +extra", false);
    checkEveryRecordIsFoundByKey();
  }

  @Test
  void aRecordCreatedWhileTheStrategyWasReplacedIsFound() throws Exception {
    createPartitionedType();
    refuseWhileInserting("BUCKETSELECTIONSTRATEGY `thread`", false);
    checkEveryRecordIsFoundByKey();
  }

  /** The bucket of a record is chosen when it is created, and the statement can be over before its transaction commits. */
  @Test
  void aRecordOfATransactionStillOpenAtTheTakeBackIsFound() throws Exception {
    createPartitionedType();
    refuseWhileInserting("SUPERTYPE +Q", true);
    checkEveryRecordIsFoundByKey();
  }

  /** A rename cannot run under the hold of the write lock the other items share: they run under it once the rename is done. */
  @Test
  void aRecordCreatedAfterTheRenameOfTheStatementIsFound() throws Exception {
    createPartitionedType();
    refuseWhileInserting("NAME Z, SUPERTYPE +Q", false);
    assertThat(database.getSchema().existsType("Z")).isFalse();
    checkEveryRecordIsFoundByKey();
  }

  /** An item in front of a rename is not under one hold with its take-back, so the insert goes in: the type asks for its repartition. */
  @Test
  void aRecordCreatedBeforeTheRenameOfTheStatementIsFound() throws Exception {
    createPartitionedType();
    refuseWhileInserting("SUPERTYPE +Q, NAME Z", false);
    assertThat(database.getSchema().existsType("Z")).isFalse();
    assertThat(database.getSchema().getType("T").isNeedsRepartition()).isTrue();
    checkKeys();

    database.command("sql", "REBUILD TYPE T WITH repartition = true").close();
    checkEveryRecordIsFoundByKey();
  }

  /** The flag another statement raised is not lowered by a take-back that raised nothing. */
  @Test
  void theFlagRaisedBeforeTheStatementStays() {
    createPartitionedType();
    betweenTheItems = () -> {
    };
    ((LocalDocumentType) database.getSchema().getType("T")).setNeedsRepartition(true);

    assertThatThrownBy(() -> alter("SUPERTYPE +Q")).isInstanceOf(CommandSQLParsingException.class);

    assertThat(database.getSchema().getType("T").isNeedsRepartition()).isTrue();
  }

  /** The frame of the statement is the write lock the async workers commit their batch under: they are quiesced before it. */
  @Test
  @Timeout(value = 50, unit = TimeUnit.SECONDS)
  void aStatementOfSeveralItemsDoesNotWaitForAnAsyncBatch() {
    createPartitionedType();
    database.command("sql", "CREATE PROPERTY Q.code INTEGER").close();
    database.command("sql", "CREATE INDEX ON Q (code) UNIQUE").close();
    database.command("sql", "CREATE DOCUMENT TYPE Other").close();
    database.async().setCommitEvery(1_000);
    database.async().createRecord(database.newDocument("Other").set("id", 1), null);

    database.command("sql", "ALTER TYPE T CUSTOM k = 1, SUPERTYPE +Q").close();

    database.async().waitCompletion();
    assertThat(database.getSchema().getType("T").getSuperTypes()).extracting(DocumentType::getName).containsExactly("Q");
    assertThat(database.getSchema().getType("T").getCustomValue("k")).isEqualTo(1);
    assertThat(database.countType("Other", false)).isEqualTo(1);
  }

  private void createPartitionedType() {
    database.command("sql", "CREATE DOCUMENT TYPE Q").close();
    database.command("sql", "ALTER TYPE Q BUCKETSELECTIONSTRATEGY `thread`").close();
    database.command("sql", "CREATE DOCUMENT TYPE T BUCKETS 3").close();
    database.command("sql", "CREATE PROPERTY T.id INTEGER").close();
    database.command("sql", "CREATE INDEX ON T (id) UNIQUE").close();
    database.command("sql", "ALTER TYPE T BUCKETSELECTIONSTRATEGY `partitioned('id')`").close();
    // The flag is raised only on a type that has records
    database.transaction(() -> database.command("sql", "INSERT INTO T SET id = ?", RECORDS).close());
    assertThat(database.getSchema().getType("T").isNeedsRepartition()).isFalse();
  }

  private void alter(final String firstItem) {
    database.command("sql", "ALTER TYPE T " + firstItem + ", BUCKETSELECTIONSTRATEGY `" + RefusedStrategy.class.getName() + "`").close();
  }

  private void refuseWhileInserting(final String firstItem, final boolean commitAfterTheStatement) throws Exception {
    final CountDownLatch created = new CountDownLatch(1);
    final CountDownLatch commit = new CountDownLatch(commitAfterTheStatement ? 1 : 0);
    final Future<?>[] insert = new Future<?>[1];

    // The statement can have renamed it meanwhile
    final DocumentType type = database.getSchema().getType("T");

    betweenTheItems = () -> {
      insert[0] = otherThread.submit(() -> {
        database.transaction(() -> {
          for (int i = 0; i < RECORDS; i++)
            insertUnderItsLiveName(type, i);
          created.countDown();
          try {
            commit.await();
          } catch (final InterruptedException e) {
            throw new IllegalStateException(e);
          }
        });
        return null;
      });
      try {
        // Expected to time out: the insert has to wait for the end of the statement
        if (commitAfterTheStatement)
          created.await(1, TimeUnit.SECONDS);
        else
          insert[0].get(1, TimeUnit.SECONDS);
      } catch (final TimeoutException e) {
        // the insert waits
      } catch (final Exception e) {
        throw new IllegalStateException(e);
      }
    };

    assertThatThrownBy(() -> alter(firstItem)).isInstanceOf(CommandSQLParsingException.class);
    commit.countDown();
    insert[0].get(60, TimeUnit.SECONDS);
  }

  /**
   * The name is read and used under one hold of the read lock. A rename runs under the write lock, so it cannot be taken back in
   * between and leave the insert with a name that no longer exists.
   */
  private void insertUnderItsLiveName(final DocumentType type, final int id) {
    database.executeInReadLock(() -> {
      database.command("sql", "INSERT INTO " + type.getName() + " SET id = ?", id).close();
      return null;
    });
  }

  private void checkEveryRecordIsFoundByKey() {
    final DocumentType t = database.getSchema().getType("T");
    assertThat(t.getBuckets(false)).hasSize(3);
    assertThat(t.getSuperTypes()).isEmpty();
    assertThat(t.getBucketSelectionStrategy().getName()).isEqualTo("partitioned");
    // No record was placed by what was taken back, so the lookups are pruned as before
    assertThat(t.isNeedsRepartition()).isFalse();
    checkKeys();
  }

  private void checkKeys() {
    for (int i = 0; i <= RECORDS; i++) {
      final int id = i;
      assertThat(database.query("sql", "SELECT FROM T WHERE id = ?", id).stream().count()).as("id %d", id).isEqualTo(1);
      assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "INSERT INTO T SET id = ?", id).close()))
          .as("id %d", id).isInstanceOf(DuplicatedKeyException.class);
    }
  }
}
