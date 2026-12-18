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
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.exception.TransactionException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A commit the transaction refuses before it starts (here: a statement failed after writing part of its records and could not be
 * taken back) leaves the transaction begun, for the caller to roll back. A NESTED transaction used to be dropped from the stack by
 * that failed commit without being rolled back: its explicit locks stayed held for good, and the {@code rollback()} the exception asks
 * for rolled back the enclosing transaction, with its work.
 */
class RefusedNestedCommitTest extends TestHelper {

  @BeforeEach
  void schemaWithoutSavepoints() {
    database.command("sql", "CREATE DOCUMENT TYPE T").close();
    database.command("sql", "CREATE PROPERTY T.id LONG").close();
    database.command("sql", "CREATE PROPERTY T.k INTEGER").close();
    database.command("sql", "CREATE INDEX ON T (k) UNIQUE").close();
    database.getConfiguration().setValue(GlobalConfiguration.TX_STATEMENT_SAVEPOINT_MAX_ENTRIES, 0);
  }

  @AfterEach
  void restoreSavepoints() {
    database.getConfiguration().setValue(GlobalConfiguration.TX_STATEMENT_SAVEPOINT_MAX_ENTRIES,
        GlobalConfiguration.TX_STATEMENT_SAVEPOINT_MAX_ENTRIES.getDefValue());
  }

  private List<Long> ids() {
    final List<Long> ids = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", "SELECT id FROM T ORDER BY id")) {
      while (rs.hasNext())
        ids.add(rs.next().<Number>getProperty("id").longValue());
    }
    return ids;
  }

  /** A statement that writes its first row and fails on its second: with no savepoint it leaves the transaction uncommittable. */
  private void failAfterWritingARow() {
    try {
      database.command("sql", "INSERT INTO T (id, k) VALUES (3, 3), (4, 3)").close();
    } catch (final DuplicatedKeyException e) {
      // THE TRANSACTION GOES ON, REFUSING ITS COMMIT
    }
  }

  @Test
  void theRollbackOfARefusedNestedCommitEndsOnlyThatTransaction() {
    database.begin();
    database.command("sql", "INSERT INTO T (id, k) VALUES (1, 1)").close();

    database.begin();
    assertThat(database.getNestedTransactions()).isEqualTo(2);
    database.command("sql", "INSERT INTO T (id, k) VALUES (2, 2)").close();
    failAfterWritingARow();
    assertThatThrownBy(() -> database.commit()).isInstanceOf(TransactionException.class).hasMessageContaining("cannot be committed");

    // STILL THE NESTED TRANSACTION, AS AFTER A REFUSED COMMIT OF AN OUTERMOST ONE
    assertThat(database.getNestedTransactions()).isEqualTo(2);
    assertThat(database.isTransactionActive()).isTrue();

    database.rollback();

    assertThat(database.getNestedTransactions()).isEqualTo(1);
    assertThat(database.isTransactionActive()).as("the enclosing transaction is still the caller's").isTrue();
    database.commit();

    assertThat(ids()).containsExactly(1L);
  }

  @Test
  void theExplicitLockOfARefusedNestedTransactionIsReleasedByItsRollback() throws InterruptedException {
    database.begin();
    database.begin();
    database.acquireLock().type("T").lock();
    failAfterWritingARow();
    assertThatThrownBy(() -> database.commit()).isInstanceOf(TransactionException.class).hasMessageContaining("cannot be committed");
    database.rollback();
    database.rollback();

    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final Thread other = new Thread(() -> {
      try {
        database.begin();
        ((DatabaseInternal) database).getTransaction().setCommitLockTimeout(1_000L);
        database.newDocument("T").set("id", 9L).set("k", 9).save();
        database.commit();
      } catch (final Throwable e) {
        failure.set(e);
        if (database.isTransactionActive())
          database.rollback();
      }
    });
    other.start();
    other.join();

    assertThat(failure.get()).as("a commit of another thread into the type the nested transaction had locked").isNull();
    assertThat(ids()).containsExactly(9L);
  }
}
