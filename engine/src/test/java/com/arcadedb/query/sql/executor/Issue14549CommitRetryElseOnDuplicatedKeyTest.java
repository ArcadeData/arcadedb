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
import com.arcadedb.database.Identifiable;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.function.sql.SQLFunctionAbstract;
import com.arcadedb.query.sql.SQLQueryEngine;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression test for https://github.com/ArcadeData/arcadedb/issues/14549
 * <p>
 * {@code COMMIT RETRY n ELSE { ... } AND CONTINUE} runs the ELSE body on a duplicated key for every n. A duplicated key gets one
 * retry only, and with n >= 2 the block threw the duplicated key on the second attempt instead of running the ELSE body.
 * <p>
 * The block fails in its COMMIT, which ends the block's own transaction. The caller's transaction (a script runs inside one on
 * every server path) is what the ELSE body and the rest of the script run in, so it must survive the failed attempt with the work
 * done before the block.
 */
class Issue14549CommitRetryElseOnDuplicatedKeyTest extends TestHelper {
  private static final AtomicInteger ATTEMPTS = new AtomicInteger();

  /** Counts how many times the block body ran: a duplicated key is retried once, never more. */
  public static class SQLFunctionCountAttempt extends SQLFunctionAbstract {
    public static final String NAME = "issue14549CountAttempt";

    public SQLFunctionCountAttempt() {
      super(NAME);
    }

    @Override
    public Object execute(final Object self, final Identifiable currentRecord, final Object currentResult, final Object[] params,
        final CommandContext context) {
      return ATTEMPTS.incrementAndGet();
    }

    @Override
    public String getSyntax() {
      return NAME + "()";
    }

    @Override
    public Object getResult() {
      return null;
    }
  }

  @Override
  protected void beginTest() {
    ATTEMPTS.set(0);
    ((SQLQueryEngine) database.getQueryEngine("sql")).getFunctionFactory().register(new SQLFunctionCountAttempt());

    database.command("sql", "CREATE DOCUMENT TYPE T");
    database.command("sql", "CREATE PROPERTY T.k INTEGER");
    database.command("sql", "CREATE INDEX ON T (k) UNIQUE");
    database.command("sql", "CREATE DOCUMENT TYPE DLQ");
    database.transaction(() -> database.command("sql", "INSERT INTO T SET k = 1"));
  }

  @ParameterizedTest
  @ValueSource(ints = { 1, 2, 3 })
  void elseAndContinueRunsOnADuplicatedKey(final int retries) {
    script("BEGIN; INSERT INTO T SET k = 1; COMMIT RETRY " + retries + " ELSE { INSERT INTO DLQ SET n = " + retries
        + "; } AND CONTINUE; INSERT INTO T SET k = 100;");

    assertThat(database.countType("DLQ", false)).isEqualTo(1);
    assertThat(database.query("sql", "SELECT FROM T WHERE k = 100").stream().count()).isEqualTo(1);
  }

  @ParameterizedTest
  @ValueSource(ints = { 1, 2, 3 })
  void elseFailRunsTheElseBodyAndFails(final int retries) {
    // The caller handles the failure and goes on, so its transaction commits what the ELSE body wrote: the row is the proof that
    // the body ran, which the exception alone is not (it is the same one with or without the body)
    database.transaction(() -> assertThatThrownBy(() -> database.command("sqlscript",
        "BEGIN; INSERT INTO T SET k = 1; COMMIT RETRY " + retries + " ELSE { INSERT INTO DLQ SET n = " + retries + "; } AND FAIL;")
        .close()).isInstanceOf(DuplicatedKeyException.class));

    assertThat(database.countType("DLQ", false)).isEqualTo(1);
    assertThat(database.countType("T", false)).isEqualTo(1);
  }

  /** A duplicated key is retried once and no more, whatever n says: the block runs twice at most, and the ELSE body follows. */
  @ParameterizedTest
  @ValueSource(ints = { 1, 2, 3, 5 })
  void aDuplicatedKeyIsRetriedOnceOnly(final int retries) {
    script("BEGIN; SELECT issue14549CountAttempt(); INSERT INTO T SET k = 1; COMMIT RETRY " + retries
        + " ELSE { INSERT INTO DLQ SET n = " + retries + "; } AND CONTINUE;");

    assertThat(ATTEMPTS.get()).isEqualTo(Math.min(retries, 2));
    assertThat(database.countType("DLQ", false)).isEqualTo(1);
  }

  /**
   * The block's transaction ended in the failed COMMIT, so nothing of it is left to take back: the rollback after the attempt used to
   * reach the caller's transaction instead, and the work the caller did before the block was discarded with it.
   */
  @ParameterizedTest
  @ValueSource(ints = { 1, 2, 3 })
  void theWorkOfTheCallerSurvivesAFailedCommit(final int retries) {
    database.transaction(() -> {
      database.command("sql", "INSERT INTO T SET k = 50").close();

      database.command("sqlscript",
          "BEGIN; INSERT INTO T SET k = 1; COMMIT RETRY " + retries + " ELSE { INSERT INTO DLQ SET n = " + retries
              + "; } AND CONTINUE;").close();

      assertThat(database.isTransactionActive()).isTrue();
      assertThat(database.getNestedTransactions()).isEqualTo(1);
    });

    assertThat(database.query("sql", "SELECT FROM T WHERE k = 50").stream().count()).isEqualTo(1);
    assertThat(database.countType("DLQ", false)).isEqualTo(1);
  }

  @Test
  void withoutElseTheDuplicatedKeyIsStillThrown() {
    assertThatThrownBy(() -> script("BEGIN; INSERT INTO T SET k = 1; COMMIT RETRY 3;")).isInstanceOf(DuplicatedKeyException.class);
    assertThat(database.countType("T", false)).isEqualTo(1);
  }

  @Test
  void aBlockWithoutDuplicatedKeyStillCommits() {
    script("BEGIN; INSERT INTO T SET k = 2; COMMIT RETRY 3 ELSE { INSERT INTO DLQ SET n = 0; } AND CONTINUE;");

    assertThat(database.countType("DLQ", false)).isZero();
    assertThat(database.countType("T", false)).isEqualTo(2);
  }

  /** As the server runs a script: inside the request's transaction. */
  private void script(final String script) {
    database.transaction(() -> database.command("sqlscript", script).close());
  }
}
