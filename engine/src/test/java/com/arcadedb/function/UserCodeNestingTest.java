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
import com.arcadedb.database.Database;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.database.UserCodeNesting;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.function.sql.SQLFunctionAbstract;
import com.arcadedb.query.sql.SQLQueryEngine;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.trigger.JavaTrigger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * A function that calls itself, and a trigger that writes a record of its own type, ran until the thread stack was gone: the
 * function answered a raw {@code StackOverflowError} (HTTP 500 naming the Error), the trigger a failure whose message repeated the
 * failure of every level. The depth of user functions and triggers running inside one another is bounded now, and past the bound
 * the statement is refused with a client error.
 * <p>
 * The bound is lowered to 20 here to keep the recursions short; {@link UserCodeNestingDefaultLimitTest} runs the default on a small
 * thread stack.
 */
class UserCodeNestingTest extends TestHelper {
  /** Writes a record of the type it is a trigger of, which fires it again. */
  public static class SelfWritingJavaTrigger implements JavaTrigger {
    @Override
    public boolean execute(final Database database, final Record record, final Record oldRecord) {
      database.newDocument("Jv").set("x", 1).save();
      return true;
    }
  }

  /** Does nothing, for the BEFORE READ hook, which a trigger that is not nested lets through. */
  public static class AllowingJavaTrigger implements JavaTrigger {
    @Override
    public boolean execute(final Database database, final Record record, final Record oldRecord) {
      return true;
    }
  }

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

  /**
   * The body of an OpenCypher function runs as a query, which refuses a call to a user function (it is not idempotent), so an
   * OpenCypher function cannot call itself: it is the leaf of a chain. It still counts as a level of the chain it is called from.
   */
  @Test
  void anOpenCypherFunctionCalledFromAFunctionIsALevel() {
    database.command("sql", "DEFINE FUNCTION cy.leaf \"RETURN $x + 1 AS r\" PARAMETERS [x] LANGUAGE opencypher").close();
    database.command("sql", "DEFINE FUNCTION f.outer \"SELECT `cy.leaf`(:n) AS result\" PARAMETERS [n] LANGUAGE sql").close();

    // two levels: the SQL function, then the OpenCypher one
    database.getConfiguration().setValue("arcadedb.userCodeMaxNesting", 2);
    try (final ResultSet rs = database.query("sql", "SELECT `f.outer`(5) AS r")) {
      assertThat(rs.next().<Number>getProperty("r").longValue()).isEqualTo(6L);
    }

    database.getConfiguration().setValue("arcadedb.userCodeMaxNesting", 1);
    final Throwable refused = catchThrowable(() -> {
      try (final ResultSet rs = database.query("sql", "SELECT `f.outer`(5) AS r")) {
        rs.next();
      }
    });

    assertThat(refused).isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining("OpenCypher function 'leaf'").hasMessageContaining("nested 1 deep");
  }

  @Test
  void aFunctionNestedWithinTheBoundStillRuns() {
    database.command("sql",
        "DEFINE FUNCTION f.fact \"SELECT (CASE WHEN :n <= 1 THEN 1 ELSE :n * `f.fact`(:n - 1) END) AS result\" PARAMETERS [n] LANGUAGE sql").close();

    assertThat(factorialOf(10)).isEqualTo(3628800L);

    // the depth is released when a call ends or fails: the same call works again after a refused one
    final Throwable refused = catchThrowable(() -> factorialOf(100));
    assertThat(refused).isInstanceOf(CommandSemanticException.class);
    assertThat(factorialOf(10)).isEqualTo(3628800L);
  }

  @Test
  void aBoundOfZeroMeansNoLimit() {
    database.getConfiguration().setValue("arcadedb.userCodeMaxNesting", 0);
    database.command("sql",
        "DEFINE FUNCTION f.sum \"SELECT (CASE WHEN :n <= 0 THEN 0 ELSE :n + `f.sum`(:n - 1) END) AS result\" PARAMETERS [n] LANGUAGE sql").close();

    // 30 levels, past the bound of 20 of the other tests
    try (final ResultSet rs = database.query("sql", "SELECT `f.sum`(30) AS r")) {
      assertThat(rs.next().<Number>getProperty("r").longValue()).isEqualTo(465L);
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
    assertThat(refused.getMessage()).doesNotContain("failed:");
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

    // the refusal comes back out of the polyglot context as itself, not wrapped in a trigger failure once per level
    assertThat(refused).isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining("JavaScript trigger 'jr1'").hasMessageContaining("nested 20 deep");
    assertThat(refused.getMessage()).doesNotContain("failed:");
    assertThat(database.countType("Jr", false)).isZero();
  }

  @Test
  void aJavaTriggerThatWritesARecordOfItsOwnTypeIsRefused() {
    database.command("sql", "CREATE DOCUMENT TYPE Jv").close();
    database.command("sql", "CREATE TRIGGER jv1 AFTER CREATE ON TYPE Jv EXECUTE JAVA '" + SelfWritingJavaTrigger.class.getName() + "'")
        .close();

    database.begin();
    final Throwable refused = catchThrowable(() -> database.newDocument("Jv").set("x", 1).save());
    database.rollback();

    assertThat(refused).isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining("Java trigger 'jv1'").hasMessageContaining("nested 20 deep");
    assertThat(refused.getMessage()).doesNotContain("failed:");
    assertThat(database.countType("Jv", false)).isZero();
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

    // the refusal comes back out of the polyglot context as itself, not wrapped in a function failure once per level
    assertThat(refused).isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining("JavaScript function 'rec'").hasMessageContaining("nested 20 deep");
    assertThat(refused.getMessage()).doesNotContain("Error on execution");
  }

  @Test
  void aJavaScriptFunctionThatCallsItselfByNameIsRefusedAtTheBound() {
    database.command("sql", "DEFINE FUNCTION js.guest 'return n <= 0 ? 0 : 1 + guest(n - 1)' PARAMETERS [n] LANGUAGE js").close();

    final Throwable refused = catchThrowable(() -> {
      try (final ResultSet rs = database.query("sql", "SELECT `js.guest`(60) AS r")) {
        rs.next();
      }
    });

    assertThat(refused).isInstanceOf(CommandSemanticException.class)
        .hasMessageContaining("JavaScript function 'guest'").hasMessageContaining("nested 20 deep");

    // within the bound it runs, and the depth is back to zero for the next call
    for (int run = 0; run < 3; run++)
      try (final ResultSet rs = database.query("sql", "SELECT `js.guest`(15) AS r")) {
        assertThat(((Number) rs.next().getProperty("r")).intValue()).isEqualTo(15);
      }
  }

  @Test
  void aJavaScriptFunctionThatCallsAnotherByNameCountsALevelForEach() {
    database.command("sql", "DEFINE FUNCTION js.ping 'return n <= 0 ? 0 : 1 + pong(n - 1)' PARAMETERS [n] LANGUAGE js").close();
    database.command("sql", "DEFINE FUNCTION js.pong 'return n <= 0 ? 0 : 1 + ping(n - 1)' PARAMETERS [n] LANGUAGE js").close();

    assertThat(catchThrowable(() -> {
      try (final ResultSet rs = database.query("sql", "SELECT `js.ping`(60) AS r")) {
        rs.next();
      }
    })).isInstanceOf(CommandSemanticException.class).hasMessageContaining("nested 20 deep");
  }

  /**
   * A function that returns an object whose member calls the function again runs the call while the result is converted, after the
   * function returned. The refusal raised that deep is the host exception of a polyglot one, and the conversion tries a member twice
   * (as a hosted collection first, as a script object next): a refusal it swallowed on the first try made every level run the level
   * below it twice, so the work to reach the bound grew as two to the power of it.
   */
  @Test
  void aJavaScriptResultWhoseMemberCallsTheFunctionAgainIsRefusedAfterOneCallPerLevel() {
    final String probe = "usercodenesting_probe";
    final AtomicInteger calls = new AtomicInteger();
    final SQLQueryEngine sql = (SQLQueryEngine) database.getQueryEngine("sql");
    sql.getFunctionFactory().register(new SQLFunctionAbstract(probe) {
      @Override
      public Object execute(final Object self, final Identifiable currentRecord, final Object currentResult, final Object[] params,
          final CommandContext context) {
        return calls.incrementAndGet();
      }

      @Override
      public String getSyntax() {
        return probe + "()";
      }
    });
    try {
      database.getConfiguration().setValue("arcadedb.userCodeMaxNesting", 10);
      database.command("sql", "DEFINE FUNCTION js.lazy 'return { get v() { database.query(\"sql\", \"SELECT " + probe
          + "() AS p\").next(); return database.query(\"sql\", \"SELECT `js.lazy`(1) AS r\").next().getProperty(\"r\"); } }' PARAMETERS [n] LANGUAGE js")
          .close();

      final Throwable refused = catchThrowable(() -> {
        try (final ResultSet rs = database.query("sql", "SELECT `js.lazy`(1) AS r")) {
          rs.next();
        }
      });

      assertThat(refused).isInstanceOf(CommandSemanticException.class).hasMessageContaining("JavaScript function 'lazy'")
          .hasMessageContaining("nested 10 deep");
      // one read of the member per level, a few more where the conversion falls back, never one per path down to the bound
      assertThat(calls.get()).as("reads of the member made before the refusal reached the caller").isLessThanOrEqualTo(10 * 4);
    } finally {
      sql.getFunctionFactory().unregister(probe);
    }
  }

  /**
   * The BEFORE READ hook of a trigger is a way into user code of its own ({@code executeBeforeRead}): a trigger body that reads
   * a record of a type with a BEFORE READ trigger runs it one level deeper. A read made by that trigger itself fires nothing, so
   * the level is reached from a write trigger here, with the bound at 1. The body projects a property, because a
   * {@code SELECT FROM #rid} alone hands out the record without loading it, which fires no read event.
   */
  @ParameterizedTest
  @ValueSource(strings = { "SQL 'SELECT 1'", "JAVASCRIPT 'true'", "JAVA 'com.arcadedb.function.UserCodeNestingTest$AllowingJavaTrigger'" })
  void aBeforeReadTriggerRunInsideAnotherTriggerIsRefused(final String executor) {
    database.getConfiguration().setValue("arcadedb.userCodeMaxNesting", 1);
    database.command("sql", "CREATE DOCUMENT TYPE Src").close();
    database.command("sql", "CREATE DOCUMENT TYPE Tgt").close();
    final RID[] rid = new RID[1];
    database.transaction(() -> rid[0] = database.newDocument("Tgt").set("x", 1).save().getIdentity());
    database.command("sql", "CREATE TRIGGER reader BEFORE READ ON TYPE Tgt EXECUTE " + executor).close();
    database.command("sql", "CREATE TRIGGER writer AFTER CREATE ON TYPE Src EXECUTE SQL 'SELECT x FROM " + rid[0] + "'").close();

    database.begin();
    final Throwable refused = catchThrowable(() -> database.command("sql", "INSERT INTO Src SET x = 1").close());
    database.rollback();

    assertThat(refused).isInstanceOf(CommandSemanticException.class).hasMessageContaining("trigger 'reader'")
        .hasMessageContaining("nested 1 deep");
    assertThat(refused.getMessage()).doesNotContain("failed:");

    // the same read outside of any trigger is the outermost level, which is never refused
    database.transaction(() -> assertThat(database.lookupByRID(rid[0], true).asDocument().getInteger("x")).isEqualTo(1));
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

  /**
   * An {@code Error} raised in the {@code finally} of a thread at the end of its stack can skip the {@code exit} of a level. The
   * thread is a pooled worker that serves the next request: the level around the skipped one gives the depth back as it found
   * it, so the bound is not eaten away one skipped exit at a time.
   */
  @Test
  void aLevelWhoseExitNeverRanIsCorrectedByTheLevelAroundIt() {
    final int outer = UserCodeNesting.enter(database, "SQL function", "outer");
    try {
      // the exit of this one never runs
      assertThat(UserCodeNesting.enter(database, "SQL function", "skipped")).isEqualTo(outer + 1);
    } finally {
      UserCodeNesting.exit(outer);
    }

    final int next = UserCodeNesting.enter(database, "SQL function", "next");
    try {
      assertThat(next).as("the thread runs no level again").isEqualTo(outer);
    } finally {
      UserCodeNesting.exit(next);
    }
  }

  private long factorialOf(final int n) {
    try (final ResultSet rs = database.query("sql", "SELECT `f.fact`(" + n + ") AS r")) {
      return rs.next().<Number>getProperty("r").longValue();
    }
  }
}
