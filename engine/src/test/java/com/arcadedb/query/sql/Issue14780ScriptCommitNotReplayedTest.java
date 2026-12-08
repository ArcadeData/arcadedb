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
package com.arcadedb.query.sql;

import com.arcadedb.TestHelper;
import com.arcadedb.database.Document;
import com.arcadedb.database.TransactionRetryAndRollbackTest;
import com.arcadedb.event.BeforeRecordUpdateListener;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14780: a {@code BEGIN ... COMMIT} block nested in a script committed its writes, but the retry loops around the script did
 * not count that commit as published work, because the commit popped the context whose count moved. A conflict after the block
 * ran the whole script again and committed the block a second time: the retry of {@code Database.transaction()} (the HTTP and gRPC
 * auto-commit), and a {@code COMMIT RETRY} block holding the inner block, which also ran its {@code ELSE} over the durable half.
 */
class Issue14780ScriptCommitNotReplayedTest extends TestHelper {
  private final AtomicInteger              attempts = new AtomicInteger();
  // Fails every update of a Conflicted document: the conflict that comes after the block committed
  private final BeforeRecordUpdateListener conflict = record -> {
    if (record instanceof Document document && "Conflicted".equals(document.getTypeName())) {
      attempts.incrementAndGet();
      throw new ConcurrentModificationException("simulated conflict after the block committed");
    }
    return true;
  };

  @BeforeEach
  void createSchema() {
    database.getSchema().createDocumentType("L").createProperty("a", Type.INTEGER);
    database.getSchema().createDocumentType("Conflicted").createProperty("seq", Type.INTEGER);
    database.transaction(() -> database.newDocument("Conflicted").set("seq", 0).save());
    database.getEvents().registerListener(conflict);
  }

  @AfterEach
  void unregisterListener() {
    database.getEvents().unregisterListener(conflict);
  }

  @Test
  void theTransactionRetryDoesNotReplayAScriptWhoseBlockCommitted() {
    assertThatThrownBy(() -> database.transaction(() -> database.command("sqlscript",
        "BEGIN; INSERT INTO L SET a = 1; COMMIT; UPDATE Conflicted SET seq = seq + 1;"), true, 3))
        .satisfies(TransactionRetryAndRollbackTest::assertNotReplayable);

    assertThat(attempts.get()).as("the script must run once: its block is durable").isEqualTo(1);
    assertThat(values()).containsExactly(1);
  }

  @Test
  void aCommitRetryBlockWhoseInnerBlockCommittedIsNotRetried() {
    assertThatThrownBy(() -> database.command("sqlscript", """
        BEGIN;
        BEGIN; INSERT INTO L SET a = 1; COMMIT;
        UPDATE Conflicted SET seq = seq + 1;
        COMMIT RETRY 3 ELSE { INSERT INTO L SET a = 99; } AND CONTINUE;
        """)).satisfies(TransactionRetryAndRollbackTest::assertNotReplayable);

    assertThat(attempts.get()).as("the block must run once and its ELSE never").isEqualTo(1);
    assertThat(values()).containsExactly(1);
  }

  @Test
  void aCommitRetryBlockUnderACallerTransactionIsNotRetriedEither() {
    // The inner block's COMMIT sits two levels above the caller's transaction, which the COMMIT RETRY samples
    assertThatThrownBy(() -> database.transaction(() -> database.command("sqlscript", """
        BEGIN;
        BEGIN; INSERT INTO L SET a = 1; COMMIT;
        UPDATE Conflicted SET seq = seq + 1;
        COMMIT RETRY 3 ELSE { INSERT INTO L SET a = 99; } AND CONTINUE;
        """), true, 3)).satisfies(TransactionRetryAndRollbackTest::assertNotReplayable);

    assertThat(attempts.get()).isEqualTo(1);
    assertThat(values()).containsExactly(1);
  }

  @Test
  void aBlockThatWroteNothingKeepsTheScriptReplayable() {
    database.getEvents().unregisterListener(conflict);
    final AtomicInteger runs = new AtomicInteger();
    final BeforeRecordUpdateListener transientConflict = record -> {
      if (record instanceof Document document && "Conflicted".equals(document.getTypeName()) && runs.incrementAndGet() < 2)
        throw new ConcurrentModificationException("simulated transient conflict");
      return true;
    };
    database.getEvents().registerListener(transientConflict);
    try {
      database.transaction(() -> database.command("sqlscript", "BEGIN; COMMIT; UPDATE Conflicted SET seq = seq + 1;"), true, 3);
    } finally {
      database.getEvents().unregisterListener(transientConflict);
    }

    assertThat(runs.get()).as("nothing was durable, so the script was run again").isEqualTo(2);
  }

  private List<Integer> values() {
    final List<Integer> values = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", "SELECT a FROM L ORDER BY a")) {
      while (rs.hasNext())
        values.add(rs.next().<Integer>getProperty("a"));
    }
    return values;
  }
}
