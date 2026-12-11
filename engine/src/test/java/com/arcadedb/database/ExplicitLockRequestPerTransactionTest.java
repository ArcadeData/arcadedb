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
import com.arcadedb.exception.TransactionException;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * A {@code LOCK TYPE} / {@code acquireLock()} request names the types and buckets of ONE lock. The transaction context is reused by
 * every transaction of the thread, so a request kept on it carried the names of every earlier request into the next transaction:
 * {@code LOCK TYPE A} then locked the types an earlier script had locked as well, and the commit that must refuse a write to a type
 * the script never locked found it covered.
 */
class ExplicitLockRequestPerTransactionTest extends TestHelper {
  @Override
  protected void beginTest() {
    database.getSchema().createDocumentType("A");
    database.getSchema().createDocumentType("B");
  }

  @Test
  void lockOfAnEarlierTransactionDoesNotCoverTheWritesOfALaterOne() {
    database.begin();
    database.acquireLock().type("B").lock();
    database.newDocument("B").set("x", 1).save();
    database.commit();

    database.begin();
    database.acquireLock().type("A").lock();
    database.newDocument("B").set("x", 2).save();
    final Throwable refused = catchThrowable(database::commit);
    if (database.isTransactionActive())
      database.rollback();

    assertThat(refused).isInstanceOf(TransactionException.class).hasMessageContaining("not all the modified resources were locked");
    assertThat(database.countType("B", false)).isEqualTo(1);
  }

  @Test
  void aSecondLockOfARefusedTransactionDoesNotLeakItsTypesIntoTheNextOne() {
    database.begin();
    database.acquireLock().type("A").lock();
    final Throwable second = catchThrowable(() -> database.acquireLock().type("B").lock());
    database.rollback();
    assertThat(second).isInstanceOf(TransactionException.class).hasMessageContaining("already acquired");

    database.begin();
    database.acquireLock().type("A").lock();
    database.newDocument("B").set("x", 3).save();
    final Throwable refused = catchThrowable(database::commit);
    if (database.isTransactionActive())
      database.rollback();

    assertThat(refused).isInstanceOf(TransactionException.class).hasMessageContaining("not all the modified resources were locked");
    assertThat(database.countType("B", false)).isEqualTo(0);
  }

  @Test
  void sqlScriptsDoNotShareTheirLocks() {
    database.command("sqlscript", "BEGIN; LOCK TYPE B; INSERT INTO B SET x = 1; COMMIT;").close();

    final Throwable refused = catchThrowable(
        () -> database.command("sqlscript", "BEGIN; LOCK TYPE A; INSERT INTO B SET x = 2; COMMIT;").close());
    while (database.isTransactionActive())
      database.rollback();

    assertThat(refused).isInstanceOf(TransactionException.class).hasMessageContaining("not all the modified resources were locked");
    assertThat(database.countType("B", false)).isEqualTo(1);
  }

  @Test
  void aRequestCollectsOnlyTheFilesOfTheTypesItNames() {
    database.begin();
    final LocalTransactionExplicitLock first = (LocalTransactionExplicitLock) database.acquireLock().type("B");
    final LocalTransactionExplicitLock second = (LocalTransactionExplicitLock) database.acquireLock().type("A");
    database.rollback();

    assertThat(second).isNotSameAs(first);
    for (final int fileId : database.getSchema().getType("A").getBucketIds(false))
      assertThat(second.collectsFile(fileId)).isTrue();
    for (final int fileId : database.getSchema().getType("B").getBucketIds(false))
      assertThat(second.collectsFile(fileId)).isFalse();
  }

  @Test
  void aRequestThatWasNeverLockedDoesNotLeakIntoTheNextTransaction() {
    database.begin();
    database.acquireLock().type("B");
    database.rollback();

    database.begin();
    final LocalTransactionExplicitLock next = (LocalTransactionExplicitLock) database.acquireLock();
    database.rollback();

    for (final int fileId : database.getSchema().getType("B").getBucketIds(false))
      assertThat(next.collectsFile(fileId)).isFalse();
  }
}
