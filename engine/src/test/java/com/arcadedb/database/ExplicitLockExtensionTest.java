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
import com.arcadedb.engine.TransactionManager;
import com.arcadedb.utility.LockManager;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link TransactionContext#tryExtendExplicitLock}, the extension of a transaction's explicit lock to files it could not name
 * when it took the lock (issue #15542): it never waits for a file another transaction holds, gives back what it took when it
 * cannot have every file, and what it took is released with the rest of the lock.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class ExplicitLockExtensionTest extends TestHelper {
  private final Object otherTransaction = new Object();

  @Override
  protected void beginTest() {
    database.getSchema().createDocumentType("Locked");
    database.getSchema().createDocumentType("Joined", 1);
    database.getSchema().createBucket("first");
    database.getSchema().createBucket("second");
  }

  @Test
  void aTransactionWithNoExplicitLockHasNothingToExtend() {
    database.begin();
    try {
      assertThat(transaction().holdsExplicitLocks()).isFalse();
      assertThat(transaction().tryExtendExplicitLock(new int[] { fileId("first") })).isFalse();
      assertThat(isFree(fileId("first"))).as("nothing was taken").isTrue();
    } finally {
      database.rollback();
    }
  }

  @Test
  void theExtendedFilesAreHeldUntilTheCommitAndCoverItsWrites() {
    database.begin();
    database.acquireLock().type("Locked").lock();
    final int lockedBucket = database.getSchema().getType("Locked").getBuckets(false).getFirst().getFileId();
    final int joinedBucket = database.getSchema().getType("Joined").getBuckets(false).getFirst().getFileId();
    assertThat(transaction().holdsExplicitLockOn(joinedBucket)).isFalse();

    assertThat(transaction().tryExtendExplicitLock(new int[] { lockedBucket, joinedBucket, fileId("first") })).isTrue();
    assertThat(transaction().holdsExplicitLockOn(joinedBucket)).isTrue();
    assertThat(transaction().holdsExplicitLockOn(fileId("first"))).isTrue();
    assertThat(isFree(joinedBucket)).as("another transaction cannot have it").isFalse();

    database.newDocument("Locked").set("x", 1).save();
    database.newDocument("Joined").set("x", 2).save();
    database.commit();

    assertThat(database.countType("Joined", false)).as("the write into the joined file commits").isEqualTo(1);
    assertThat(isFree(joinedBucket)).as("released with the rest of the lock").isTrue();
    assertThat(isFree(fileId("first"))).isTrue();
    assertThat(isFree(lockedBucket)).isTrue();
  }

  @Test
  void aFileHeldElsewhereGivesBackWhatTheCallTookAndKeepsTheLockItHad() {
    final TransactionManager manager = ((DatabaseInternal) database).getTransactionManager();
    database.begin();
    try {
      database.acquireLock().type("Locked").lock();
      final int lockedBucket = database.getSchema().getType("Locked").getBuckets(false).getFirst().getFileId();

      assertThat(manager.tryLockFile(fileId("second"), 1_000, otherTransaction)).isEqualTo(LockManager.LOCK_STATUS.YES);
      try {
        assertThat(transaction().tryExtendExplicitLock(new int[] { fileId("first"), fileId("second") })).isFalse();
      } finally {
        manager.unlockFile(fileId("second"), otherTransaction);
      }

      assertThat(transaction().holdsExplicitLockOn(fileId("first"))).isFalse();
      assertThat(isFree(fileId("first"))).as("the file the call took is given back").isTrue();
      assertThat(transaction().holdsExplicitLockOn(lockedBucket)).as("the lock taken before is kept").isTrue();
      assertThat(isFree(lockedBucket)).isFalse();
    } finally {
      database.rollback();
    }
  }

  private TransactionContext transaction() {
    return ((DatabaseInternal) database).getTransaction();
  }

  private int fileId(final String bucketName) {
    return database.getSchema().getBucketByName(bucketName).getFileId();
  }

  /** Whether a transaction other than this one can take the file now: taken and given straight back. */
  private boolean isFree(final int fileId) {
    final TransactionManager manager = ((DatabaseInternal) database).getTransactionManager();
    if (manager.tryLockFile(fileId, 10, otherTransaction) != LockManager.LOCK_STATUS.YES)
      return false;
    manager.unlockFile(fileId, otherTransaction);
    return true;
  }
}
