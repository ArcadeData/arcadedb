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
package com.arcadedb.query.sql.executor;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.CauseChain;
import com.arcadedb.exception.ErrorCategory;
import com.arcadedb.exception.ExplicitLockViolationException;
import com.arcadedb.exception.TransactionException;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A transaction that takes an explicit lock and then writes a type the lock did not name is refused at commit. It was a plain
 * TransactionException, which every protocol reported as a server error. It is the caller's mistake, as the other refusals of an
 * explicit lock are: the refusal is an {@link ExplicitLockViolationException}, still a {@link TransactionException} for the Java
 * callers that catch one, and classified as a client error.
 */
class ExplicitLockViolationTest extends TestHelper {
  private static final String MESSAGE = "Cannot commit transaction because not all the modified resources were locked: [B14955_0]";

  @Override
  public void beginTest() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE A14955 BUCKETS 1");
      database.command("sql", "CREATE DOCUMENT TYPE B14955 BUCKETS 1");
    });
  }

  // Regression: #14955
  @Test
  void scriptWritingATypeItDidNotLockIsAClientError() {
    assertThatThrownBy(() -> {
      try (final ResultSet rs = database.command("sqlscript", "BEGIN; LOCK TYPE A14955; INSERT INTO B14955 SET x = 1; COMMIT;")) {
        rs.stream().count();
      }
    })
        .satisfies(e -> {
          assertThat(CauseChain.find(e, ExplicitLockViolationException.class)).isInstanceOf(TransactionException.class).hasMessage(MESSAGE);
          assertThat(ErrorCategory.of(e)).isEqualTo(ErrorCategory.VALIDATION);
        });
    rollbackAll();
    assertThat(database.countType("B14955", false)).isZero();
  }

  // Regression: #14955
  @Test
  void javaApiWritingATypeItDidNotLockIsStillATransactionException() {
    database.begin();
    database.acquireLock().type("A14955").lock();
    database.newDocument("B14955").set("x", 1).save();

    assertThatThrownBy(() -> database.commit()).isInstanceOf(ExplicitLockViolationException.class)
        .isInstanceOf(TransactionException.class).hasMessage(MESSAGE);
    rollbackAll();
    assertThat(database.countType("B14955", false)).isZero();
  }

  // Regression: #14955
  /** The counter-case: a lock that names every type written still commits. */
  @Test
  void scriptLockingEveryWrittenTypeStillCommits() {
    try (final ResultSet rs = database.command("sqlscript", "BEGIN; LOCK TYPE A14955, B14955; INSERT INTO B14955 SET x = 1; COMMIT;")) {
      rs.stream().count();
    }
    assertThat(database.countType("B14955", false)).isEqualTo(1);
  }

  // Regression: #14955
  /** A plain TransactionException keeps its server-error classification: only the lock violation moved. */
  @Test
  void otherTransactionFailuresAreNotReclassified() {
    assertThat(ErrorCategory.of(new TransactionException("Transaction not begun"))).isEqualTo(ErrorCategory.SERVER);
  }

  private void rollbackAll() {
    while (database.isTransactionActive())
      database.rollback();
  }
}
