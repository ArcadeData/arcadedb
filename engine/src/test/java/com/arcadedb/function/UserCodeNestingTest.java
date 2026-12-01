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
package com.arcadedb.function;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * A function that calls itself, and a trigger that writes a record of its own type, ran until the thread stack was gone: the
 * function answered a raw {@code StackOverflowError} (HTTP 500 naming the Error), the trigger a failure whose message repeated the
 * failure of every level. The depth of user functions and triggers running inside one another is bounded now, and past the bound
 * the statement is refused with a client error.
 */
class UserCodeNestingTest extends TestHelper {
  @Override
  protected void beginTest() {
    database.getConfiguration().setValue("arcadedb.userCodeMaxNesting", 20);
  }

  @Test
  void aSqlFunctionThatCallsItselfIsRefused() {
    database.command("sql", "DEFINE FUNCTION f.rec \"SELECT `f.rec`(:n + 1) AS result\" PARAMETERS [n] LANGUAGE sql").close();

    final Throwable refused = catchThrowable(() -> {
      try (final ResultSet rs = database.query("sql", "SELECT `f.rec`(1) AS r")) {
        rs.next();
      }
    });

    assertThat(refused).isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining("nested 20 deep").hasMessageContaining("SQL function 'rec'");
  }

  @Test
  void aFunctionNestedWithinTheBoundStillRuns() {
    database.command("sql",
        "DEFINE FUNCTION f.fact \"SELECT (CASE WHEN :n <= 1 THEN 1 ELSE :n * `f.fact`(:n - 1) END) AS result\" PARAMETERS [n] LANGUAGE sql").close();

    try (final ResultSet rs = database.query("sql", "SELECT `f.fact`(10) AS r")) {
      assertThat(rs.next().<Number>getProperty("r").longValue()).isEqualTo(3628800L);
    }

    // the depth is released when a call ends or fails: the same call works again after a refused one
    final Throwable refused = catchThrowable(() -> database.query("sql", "SELECT `f.fact`(100) AS r").next());
    assertThat(refused).isInstanceOf(CommandSemanticException.class);
    try (final ResultSet rs = database.query("sql", "SELECT `f.fact`(10) AS r")) {
      assertThat(rs.next().<Number>getProperty("r").longValue()).isEqualTo(3628800L);
    }
  }

  @Test
  void aTriggerThatWritesARecordOfItsOwnTypeIsRefusedAndTheWriteRolledBack() {
    database.command("sql", "CREATE DOCUMENT TYPE Rec").close();
    database.command("sql", "CREATE TRIGGER rec1 AFTER CREATE ON TYPE Rec EXECUTE SQL 'INSERT INTO Rec SET x = $record.x + 1'").close();

    database.begin();
    final Throwable refused = catchThrowable(() -> database.command("sql", "INSERT INTO Rec SET x = 1").close());
    database.rollback();

    assertThat(refused).isInstanceOf(CommandSemanticException.class).hasMessageContaining("rec1");
    assertThat(database.countType("Rec", false)).isZero();
  }

  @Test
  void twoTriggersThatWriteToEachOthersTypesAreRefused() {
    database.command("sql", "CREATE DOCUMENT TYPE RA").close();
    database.command("sql", "CREATE DOCUMENT TYPE RB").close();
    database.command("sql", "CREATE TRIGGER ra AFTER CREATE ON TYPE RA EXECUTE SQL 'INSERT INTO RB SET x = 1'").close();
    database.command("sql", "CREATE TRIGGER rb AFTER CREATE ON TYPE RB EXECUTE SQL 'INSERT INTO RA SET x = 1'").close();

    database.begin();
    final Throwable refused = catchThrowable(() -> database.command("sql", "INSERT INTO RA SET x = 1").close());
    database.rollback();

    assertThat(refused).isInstanceOf(CommandSemanticException.class);
    assertThat(refused.getMessage()).doesNotContain("failed:");
    assertThat(database.countType("RA", false)).isZero();
    assertThat(database.countType("RB", false)).isZero();
  }

  @Test
  void aJavaScriptTriggerThatWritesARecordOfItsOwnTypeIsRefused() {
    database.command("sql", "CREATE DOCUMENT TYPE Jr").close();
    database.command("sql",
        "CREATE TRIGGER jr1 AFTER CREATE ON TYPE Jr EXECUTE JAVASCRIPT 'database.command(\"sql\", \"INSERT INTO Jr SET x = 1\")'").close();

    database.begin();
    final Throwable refused = catchThrowable(() -> database.command("sql", "INSERT INTO Jr SET x = 1").close());
    database.rollback();

    assertThat(refused).isInstanceOf(CommandSemanticException.class);
    assertThat(database.countType("Jr", false)).isZero();
  }

  @Test
  void aJavaScriptFunctionThatCallsItselfThroughTheDatabaseIsRefused() {
    database.command("sql",
        "DEFINE FUNCTION js.rec 'return database.query(\"sql\", \"SELECT `js.rec`(1) AS r\").next().getProperty(\"r\")' PARAMETERS [n] LANGUAGE js")
        .close();

    final Throwable refused = catchThrowable(() -> {
      try (final ResultSet rs = database.query("sql", "SELECT `js.rec`(1) AS r")) {
        rs.next();
      }
    });

    assertThat(refused).isInstanceOf(CommandSemanticException.class).hasMessageContaining("JavaScript function 'rec'");
  }

  @Test
  void aTriggerChainThatEndsStillRuns() {
    for (final String type : new String[] { "C1", "C2", "C3" })
      database.command("sql", "CREATE DOCUMENT TYPE " + type).close();
    database.command("sql", "CREATE TRIGGER t12 AFTER CREATE ON TYPE C1 EXECUTE SQL 'INSERT INTO C2 SET x = 1'").close();
    database.command("sql", "CREATE TRIGGER t23 AFTER CREATE ON TYPE C2 EXECUTE SQL 'INSERT INTO C3 SET x = 1'").close();

    database.transaction(() -> database.command("sql", "INSERT INTO C1 SET x = 1").close());

    assertThat(database.countType("C1", false)).isEqualTo(1);
    assertThat(database.countType("C2", false)).isEqualTo(1);
    assertThat(database.countType("C3", false)).isEqualTo(1);
  }
}
