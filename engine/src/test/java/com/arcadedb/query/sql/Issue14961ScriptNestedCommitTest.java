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
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression test for https://github.com/ArcadeData/arcadedb/issues/14961
 * <p>
 * A {@code COMMIT} or {@code ROLLBACK} with no {@code BEGIN} of its own in an {@code IF}, {@code FOREACH} or {@code WHILE} body ended
 * the transaction the caller ran the script in (the HTTP request's, or the application's own), so a later failure of the script
 * left the statements before it stored. It is refused when it is reached, as one at the top level is refused before the script
 * runs, and the caller's transaction is left as it was.
 */
class Issue14961ScriptNestedCommitTest extends TestHelper {

  @BeforeEach
  void createSchema() {
    database.command("sql", "CREATE DOCUMENT TYPE T");
  }

  @AfterEach
  void rollbackAll() {
    while (database.isTransactionActive())
      database.rollback();
  }

  @Test
  void aNestedCommitDoesNotCommitTheCallersTransaction() {
    database.begin();
    database.command("sql", "INSERT INTO T SET n = 0");
    assertRefused("INSERT INTO T SET n = 3; IF (1 = 1) { COMMIT; } INSERT INTO T SET n = 4;", "COMMIT");
    assertThat(database.isTransactionActive()).isTrue();
    assertThat(callerRowIsThere()).isTrue();
    database.rollback();
    assertThat(database.countType("T", false)).isZero();
  }

  @Test
  void aNestedCommitInAForeachDoesNotCommitTheCallersTransaction() {
    database.begin();
    assertRefused("INSERT INTO T SET n = 6; FOREACH ($i IN [1]) { COMMIT; }", "COMMIT");
    assertThat(database.isTransactionActive()).isTrue();
    database.rollback();
    assertThat(database.countType("T", false)).isZero();
  }

  @Test
  void aNestedRollbackDoesNotRollBackTheCallersTransaction() {
    database.begin();
    database.command("sql", "INSERT INTO T SET n = 0");
    assertRefused("INSERT INTO T SET n = 7; IF (1 = 1) { ROLLBACK; } INSERT INTO T SET n = 8;", "ROLLBACK");
    assertThat(database.isTransactionActive()).isTrue();
    assertThat(callerRowIsThere()).isTrue();
  }

  @Test
  void aNestedRollbackWithNoTransactionOpenIsRefused() {
    assertRefused("LET $i = 0; WHILE ($i < 1) { LET $i = $i + 1; ROLLBACK; }", "ROLLBACK");
  }

  @Test
  void aTopLevelCommitAfterANestedOneClosedTheBlockIsRefused() {
    // the nested COMMIT ends the script's own BEGIN; the top-level COMMIT then finds only the caller's transaction
    database.begin();
    assertRefused("BEGIN; INSERT INTO T SET n = 1; IF (1 = 1) { COMMIT; } COMMIT;", "COMMIT");
    assertThat(database.isTransactionActive()).isTrue();
  }

  @Test
  void aNestedBeginCommitStillWorksInsideTheCallersTransaction() {
    database.begin();
    run("IF (1 = 1) { BEGIN; INSERT INTO T SET n = 1; COMMIT; } FOREACH ($i IN [1]) { BEGIN; INSERT INTO T SET n = 2; ROLLBACK; }");
    assertThat(database.isTransactionActive()).isTrue();
    database.commit();
    assertThat(database.countType("T", false)).isEqualTo(1);
  }

  @Test
  void aPlainSqlCommitAndRollbackStillEndTheOpenTransaction() {
    database.begin();
    database.command("sql", "INSERT INTO T SET n = 1");
    database.command("sql", "COMMIT").close();
    assertThat(database.isTransactionActive()).isFalse();

    database.begin();
    database.command("sql", "INSERT INTO T SET n = 2");
    database.command("sql", "ROLLBACK").close();
    assertThat(database.isTransactionActive()).isFalse();
    assertThat(database.countType("T", false)).isEqualTo(1);
  }

  private boolean callerRowIsThere() {
    try (final ResultSet rs = database.query("sql", "SELECT FROM T WHERE n = 0")) {
      return rs.hasNext();
    }
  }

  private void run(final String script) {
    try (final ResultSet rs = database.command("sqlscript", script)) {
      rs.stream().count();
    }
  }

  private void assertRefused(final String script, final String statement) {
    assertThatThrownBy(() -> run(script)).isInstanceOf(CommandSQLParsingException.class)
        .hasMessageContaining("Found " + statement + " statement without a BEGIN");
  }
}
