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
import com.arcadedb.database.Identifiable;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14779: a script planned every top-level statement before the first one ran, so a statement after a schema change in the
 * same script was planned against the schema the script started from. It missed the rows of a sub type or a bucket created before
 * it, did not find a type created before it, and read an index dropped before it. Each statement is now planned when the script
 * reaches it, as the same statement sent on its own is.
 */
class Issue14779ScriptPlansEachStatementWhenReachedTest extends TestHelper {

  @BeforeEach
  void createSchema() {
    database.command("sql", "CREATE DOCUMENT TYPE T");
    database.command("sql", "CREATE PROPERTY T.k INTEGER");
    database.command("sql", "CREATE INDEX ON T (k) NOTUNIQUE");
    database.transaction(() -> database.command("sql", "INSERT INTO T SET k = 1"));
  }

  @Test
  void selectAfterCreatingASubTypeReadsItsRows() {
    assertThat(column("CREATE DOCUMENT TYPE TS EXTENDS T; INSERT INTO TS SET k = 9; SELECT k FROM T ORDER BY k;", "k"))
        .containsExactly(1, 9);
  }

  @Test
  void selectAfterAddingABucketToTheTypeReadsItsRows() {
    assertThat(column("CREATE BUCKET b2; ALTER TYPE T BUCKET +b2; INSERT INTO T BUCKET b2 SET k = 20; SELECT k FROM T ORDER BY k;",
        "k")).containsExactly(1, 20);
  }

  @Test
  void insertAndSelectOnATypeCreatedByTheScript() {
    assertThat(column("CREATE DOCUMENT TYPE X; INSERT INTO X SET a = 1; SELECT a FROM X;", "a")).containsExactly(1);
  }

  @Test
  void selectAfterDroppingTheIndexItWouldRead() {
    assertThat(column("DROP INDEX `T[k]`; SELECT k FROM T WHERE k = 1;", "k")).containsExactly(1);
  }

  @Test
  void updateAfterDroppingTheIndexItWouldRead() {
    assertThat(column("DROP INDEX `T[k]`; UPDATE T SET z = 1 WHERE k = 1; SELECT z FROM T WHERE k = 1;", "z")).containsExactly(1);
  }

  @Test
  void dropTypeAndCreateItAgain() {
    assertThat(column("DROP TYPE T UNSAFE; CREATE DOCUMENT TYPE T; INSERT INTO T SET k = 5; SELECT k FROM T;", "k")).containsExactly(5);
  }

  @Test
  void statementsOfABeginCommitBlock() {
    assertThat(column("CREATE DOCUMENT TYPE TS EXTENDS T; BEGIN; INSERT INTO TS SET k = 9; COMMIT; SELECT k FROM T ORDER BY k;", "k"))
        .containsExactly(1, 9);
    assertThat(column("CREATE DOCUMENT TYPE Y; BEGIN; INSERT INTO Y SET a = 2; COMMIT; SELECT a FROM Y;", "a")).containsExactly(2);
  }

  @Test
  void statementsOfACommitRetryBlock() {
    assertThat(column("CREATE DOCUMENT TYPE Y; BEGIN; INSERT INTO Y SET a = 3; COMMIT RETRY 3; SELECT a FROM Y;", "a"))
        .containsExactly(3);
  }

  @Test
  void statementsOfAnIfBody() {
    assertThat(column("IF (1 = 1) { CREATE DOCUMENT TYPE Y; INSERT INTO Y SET a = 4; SELECT a FROM Y; } RETURN 1;", "value"))
        .containsExactly(1);
    assertThat(column("SELECT a FROM Y", "a")).containsExactly(4);
  }

  @Test
  void statementsOfALoopBody() {
    assertThat(column("FOREACH ($i IN [1]) { CREATE DOCUMENT TYPE W; INSERT INTO W SET i = $i; SELECT FROM W; } SELECT i FROM W;", "i"))
        .containsExactly(1);
    assertThat(column(
        "LET $i = 0; WHILE ($i < 1) { CREATE DOCUMENT TYPE W2; INSERT INTO W2 SET i = $i; SELECT FROM W2; LET $i = $i + 1; } SELECT i FROM W2;",
        "i")).containsExactly(0);
  }

  @Test
  void aLoopBodyWithAPositionalParameterIsPlannedWhenReached() {
    // A WHILE body line with '?' is planned without the plan cache, now when the loop reaches it
    database.transaction(() -> database.command("sqlscript",
        "LET $i = 0; WHILE ($i < 2) { CREATE DOCUMENT TYPE P IF NOT EXISTS; INSERT INTO P SET a = ?; LET $i = $i + 1; }", 42).close());
    assertThat(column("SELECT a FROM P", "a")).containsExactly(42, 42);
  }

  @Test
  void aStatementAfterTheReturnIsNeverPlanned() {
    assertThat(column("SELECT 1 AS x; RETURN 2; SELECT FROM NoSuchType;", "value")).containsExactly(2);
  }

  @Test
  void aLetIsStillReadByTheStatementsAfterIt() {
    assertThat(column("LET $v = 1; SELECT k FROM T WHERE k = $v;", "k")).containsExactly(1);
  }

  @Test
  void everyVariableOfAMultiVariableLetIsReadAsAScriptVariable() {
    // Every variable of the LET is read by the statements after it, not only the first one (issue #14045)
    assertThat(column("LET $a = 0, $b = 1; SELECT k FROM T WHERE k = $b;", "k")).containsExactly(1);
    assertThat(column("LET $a = 1, $b = 2; INSERT INTO T SET k = $b; SELECT k FROM T ORDER BY k;", "k")).containsExactly(1, 2);
  }

  @Test
  void aStatementWhoseTargetIsARecordHeldByAVariable() {
    // Planned when the script reaches it, the UPDATE finds the record in $d already and targets it by its RID
    database.transaction(() -> {
      final Identifiable record;
      try (final ResultSet rs = database.query("sql", "SELECT FROM T WHERE k = 1")) {
        record = rs.next().toElement();
      }
      database.command("sqlscript", "LET $d = :d; UPDATE $d SET z = 3;", Map.of("d", record)).close();
    });
    assertThat(column("SELECT z FROM T WHERE k = 1", "z")).containsExactly(3);
  }

  @Test
  void aLetInsideACommitRetryBlockIsReadInsideTheBlockAndItsValueIsKeptAsBefore() {
    assertThat(column("BEGIN; LET $v = 1; INSERT INTO T SET k = $v + 10; COMMIT RETRY 3; SELECT k FROM T WHERE k = 11;", "k"))
        .containsExactly(11);
    // A variable the script declared before the block is assigned by the LET inside it, and read after it
    assertThat(column("LET $v = 0; BEGIN; LET $v = 7; COMMIT RETRY 3; RETURN $v;", "value")).containsExactly(7);
  }

  @Test
  void aCommitWithoutBeginStillRefusesTheScriptBeforeAnythingRuns() {
    assertThatThrownBy(() -> column("CREATE DOCUMENT TYPE Z; COMMIT;", "a")).isInstanceOf(CommandSQLParsingException.class);
    assertThat(database.getSchema().existsType("Z")).isFalse();

    assertThatThrownBy(() -> column("CREATE DOCUMENT TYPE Z; BEGIN; INSERT INTO T SET k = 2;", "a"))
        .isInstanceOf(CommandSQLParsingException.class);
    assertThat(database.getSchema().existsType("Z")).isFalse();
  }

  /** Runs the script in a transaction, as the HTTP and gRPC handlers do, and answers one column of what it returns. */
  private List<Object> column(final String script, final String property) {
    final List<Object> values = new ArrayList<>();
    database.transaction(() -> {
      try (final ResultSet rs = database.command("sqlscript", script)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          values.add(row.getProperty(property));
        }
      }
    });
    return values;
  }
}
