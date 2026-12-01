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
import com.arcadedb.exception.DuplicatedKeyException;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression test for https://github.com/ArcadeData/arcadedb/issues/14549
 * <p>
 * {@code COMMIT RETRY n ELSE { ... } AND CONTINUE} runs the ELSE body on a duplicated key for every n. A duplicated key gets one
 * retry only, and with n >= 2 the block threw the duplicated key on the second attempt instead of running the ELSE body.
 */
class Issue14549CommitRetryElseOnDuplicatedKeyTest extends TestHelper {
  @Override
  protected void beginTest() {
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
    assertThatThrownBy(() -> script("BEGIN; INSERT INTO T SET k = 1; COMMIT RETRY " + retries + " ELSE { INSERT INTO DLQ SET n = "
        + retries + "; } AND FAIL;")).isInstanceOf(DuplicatedKeyException.class);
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
