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

import com.arcadedb.exception.QueryNotIdempotentException;
import com.arcadedb.query.sql.antlr.SQLAntlrParser;
import com.arcadedb.query.sql.parser.Identifier;
import com.arcadedb.query.sql.parser.LetItem;
import com.arcadedb.query.sql.parser.LetStatement;
import com.arcadedb.query.sql.parser.Statement;
import com.arcadedb.TestHelper;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Identifiable;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.exception.ErrorCategory;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.query.QueryEngine;
import com.arcadedb.query.sql.SQLScriptQueryEngine;
import com.arcadedb.query.sql.parser.BinaryCompareOperator;
import com.arcadedb.query.sql.parser.BinaryCondition;
import com.arcadedb.query.sql.parser.BreakStatement;
import com.arcadedb.query.sql.parser.Expression;
import com.arcadedb.query.sql.parser.LtOperator;
import com.arcadedb.query.sql.parser.ReturnStatement;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for SQL scripts: a RETURN inside a loop or an IF ends the script, and the mistakes of the script author
 * (SLEEP, CONSOLE, LOCK, ordering two rows, COMMIT without BEGIN) are reported as user errors.
 *
 * Each nested class holds the regression tests of one GitHub issue, with the description of the bug on the class and the issue number above each test.
 */
class SqlScriptControlFlowTest {
  /**
   * Issue #11892: a FOREACH or WHILE whose body holds a RETURN, followed by another statement, failed with
   * NoSuchElementException. A RETURN executed inside the loop ends the script with its value; a loop that ends without
   * executing it lets the script go on to the next statement.
   */
  @Nested
  class LoopReturn extends TestHelper {

    @Override
    public void beginTest() {
      database.transaction(() -> database.command("sql", "CREATE DOCUMENT TYPE S"));
    }

    // Regression: #11892
    @Test
    void loopAsLastStatementStillReturns() {
      assertThat(values("FOREACH ($it IN [1,2]) { RETURN $it; }")).containsExactly(1);
    }

    // Regression: #11892
    @Test
    void returnInForEachEndsTheScript() {
      assertThat(values("FOREACH ($it IN [1,2]) { RETURN \"a\"; } RETURN \"b\";")).containsExactly("a");
    }

    // Regression: #11892
    @Test
    void returnOnALaterIterationEndsTheScript() {
      assertThat(values("FOREACH ($it IN [1,2,3]) { IF ($it = 2) { RETURN $it; } } RETURN 10;")).containsExactly(2);
    }

    // Regression: #11892
    @Test
    void forEachOverEmptyListGoesOn() {
      assertThat(values("FOREACH ($it IN []) { RETURN \"a\"; } RETURN \"b\";")).containsExactly("b");
    }

    // Regression: #11892
    @Test
    void returnInWhileEndsTheScript() {
      assertThat(values("LET $i = 0; WHILE ($i < 2) { LET $i = $i + 1; RETURN $i; } RETURN 99;")).containsExactly(1);
    }

    // Regression: #11892
    @Test
    void whileThatNeverRunsGoesOn() {
      assertThat(values("LET $i = 5; WHILE ($i < 2) { LET $i = $i + 1; RETURN $i; } RETURN 99;")).containsExactly(99);
    }

    // Regression: #11892
    @Test
    void returnInIfInsideForEachEndsTheScript() {
      assertThat(values("FOREACH ($it IN [1,2]) { IF (1 = 1) { RETURN 9; } } RETURN 10;")).containsExactly(9);
    }

    // Regression: #11892
    @Test
    void ifInsideForEachNotTakenGoesOn() {
      assertThat(values("FOREACH ($it IN [1,2]) { IF (1 = 2) { RETURN 9; } } RETURN 10;")).containsExactly(10);
    }

    // Regression: #11892
    @Test
    void returnInNestedForEachEndsTheScript() {
      assertThat(values("FOREACH ($it IN [1,2]) { FOREACH ($j IN [3]) { RETURN \"a\"; } } RETURN \"b\";")).containsExactly("a");
    }

    // Regression: #11892
    @Test
    void nestedForEachWithoutIterationsGoesOn() {
      assertThat(values("FOREACH ($it IN [1,2]) { FOREACH ($j IN []) { RETURN \"a\"; } } RETURN \"b\";")).containsExactly("b");
    }

    // Regression: #11892
    @Test
    void loopWithoutReturnGoesOn() {
      assertThat(values("FOREACH ($it IN [1,2]) { LET $z = 1; } RETURN \"b\";")).containsExactly("b");
    }

    // Regression: #11892
    @Test
    void nestedIfStillReturns() {
      assertThat(values("IF (1 = 1) { IF (2 = 2) { RETURN 7; } } RETURN 8;")).containsExactly(7);
    }

    // Regression: #11892
    @Test
    void nestedIfNotTakenInsideForEachGoesOn() {
      assertThat(values("FOREACH ($it IN [1,2]) { IF (1 = 1) { IF (1 = 2) { RETURN \"a\"; } } } RETURN \"b\";")).containsExactly("b");
    }

    // Regression: #11892
    @Test
    void nestedIfNotTakenInsideWhileGoesOn() {
      assertThat(values("LET $i = 0; WHILE ($i < 2) { LET $i = $i + 1; IF (1 = 1) { IF (1 = 2) { RETURN \"a\"; } } } RETURN \"b\";"))
          .containsExactly("b");
    }

    // Regression: #11892
    @Test
    void nestedIfNotTakenGoesOn() {
      assertThat(values("IF (1 = 1) { IF (1 = 2) { RETURN \"a\"; } } RETURN \"b\";")).containsExactly("b");
    }

    // Regression: #11892
    @Test
    void ifEndingWithAStatementThatIsNotAReturnGoesOn() {
      assertThat(values("IF (1 = 1) { IF (1 = 2) { RETURN \"a\"; } SELECT 9 AS v; } RETURN \"b\";")).containsExactly("b");
    }

    // Regression: #11892
    @Test
    void breakEndingAnIfInsideALoopIsNotAReturn() {
      assertThat(values("FOREACH ($it IN [1,2,3]) { IF ($it = 2) { IF (1 = 2) { RETURN \"a\"; } BREAK; } } RETURN \"b\";"))
          .containsExactly("b");
    }

    // Regression: #11892
    @Test
    void breakBeforeReturnLetsTheScriptGoOn() {
      assertThat(values("FOREACH ($it IN [1,2]) { BREAK; RETURN \"a\"; } RETURN \"b\";")).containsExactly("b");
    }

    // Regression: #11892
    @Test
    void statementsAfterAReturningLoopDoNotRun() {
      database.transaction(() -> assertThat(values(
          "FOREACH ($it IN [1,2]) { INSERT INTO S SET k = $it; RETURN \"a\"; } INSERT INTO S SET k = 99; RETURN \"b\";"))
          .containsExactly("a"));

      try (final ResultSet rs = database.query("sql", "SELECT k FROM S ORDER BY k")) {
        final List<Object> keys = new ArrayList<>();
        rs.forEachRemaining(r -> keys.add(r.getProperty("k")));
        assertThat(keys).containsExactly(1);
      }
    }

    // Regression: #11892
    @Test
    void statementsAfterALoopThatDidNotReturnRun() {
      database.transaction(() -> assertThat(values(
          "FOREACH ($it IN [1,2]) { INSERT INTO S SET k = $it; IF ($it = 5) { RETURN \"a\"; } } INSERT INTO S SET k = 99; RETURN \"b\";"))
          .containsExactly("b"));

      try (final ResultSet rs = database.query("sql", "SELECT k FROM S ORDER BY k")) {
        final List<Object> keys = new ArrayList<>();
        rs.forEachRemaining(r -> keys.add(r.getProperty("k")));
        assertThat(keys).containsExactly(1, 2, 99);
      }
    }

    // Mixed nesting of FOREACH, WHILE and IF: a RETURN has to be found at any depth and in either branch of an IF, or the line holding
    // it is drained and the script silently goes on to the next statement

    // Regression: #11892
    @Test
    void returnInWhileInsideForEachEndsTheScript() {
      assertThat(values("FOREACH ($it IN [1]) { WHILE (1 = 1) { RETURN \"a\"; } } RETURN \"b\";")).containsExactly("a");
    }

    // Regression: #11892
    @Test
    void whileThatNeverRunsInsideForEachGoesOn() {
      assertThat(values("FOREACH ($it IN [1,2]) { WHILE (1 = 2) { RETURN \"a\"; } } RETURN \"b\";")).containsExactly("b");
    }

    // Regression: #11892
    @Test
    void returnInWhileInsideIfInsideWhileEndsTheScript() {
      assertThat(values("LET $i = 0; WHILE ($i < 2) { LET $i = $i + 1; IF (1 = 1) { WHILE ($i < 5) { RETURN \"a\"; } } } RETURN \"b\";"))
          .containsExactly("a");
    }

    // Regression: #11892
    @Test
    void whileInsideIfInsideWhileNotTakenGoesOn() {
      assertThat(values("LET $i = 0; WHILE ($i < 2) { LET $i = $i + 1; IF (1 = 2) { WHILE ($i < 5) { RETURN \"a\"; } } } RETURN \"b\";"))
          .containsExactly("b");
    }

    // Regression: #11892
    @Test
    void returnInForEachInsideIfInsideForEachEndsTheScript() {
      assertThat(values("FOREACH ($it IN [1,2]) { IF (1 = 1) { FOREACH ($j IN [1]) { RETURN \"a\"; } } } RETURN \"b\";"))
          .containsExactly("a");
    }

    // Regression: #11892
    @Test
    void forEachInsideIfInsideForEachWithoutIterationsGoesOn() {
      assertThat(values("FOREACH ($it IN [1,2]) { IF (1 = 1) { FOREACH ($j IN []) { RETURN \"a\"; } } } RETURN \"b\";"))
          .containsExactly("b");
    }

    // Regression: #11892
    @Test
    void returnInForEachInsideIfEndsTheScript() {
      assertThat(values("IF (1 = 1) { FOREACH ($j IN [1]) { RETURN \"a\"; } } RETURN \"b\";")).containsExactly("a");
    }

    // Regression: #11892
    @Test
    void forEachInsideIfWithoutIterationsGoesOn() {
      assertThat(values("IF (1 = 1) { FOREACH ($j IN []) { RETURN \"a\"; } } RETURN \"b\";")).containsExactly("b");
    }

    // Regression: #11892
    @Test
    void returnInWhileInsideIfEndsTheScript() {
      assertThat(values("IF (1 = 1) { WHILE (1 = 1) { RETURN \"a\"; } } RETURN \"b\";")).containsExactly("a");
    }

    // Regression: #11892
    @Test
    void whileInsideIfThatNeverRunsGoesOn() {
      assertThat(values("IF (1 = 1) { WHILE (1 = 2) { RETURN \"a\"; } } RETURN \"b\";")).containsExactly("b");
    }

    // Regression: #11892
    @Test
    void ifWhoseLoopIsNotTakenGoesOn() {
      assertThat(values("IF (1 = 2) { FOREACH ($j IN [1]) { RETURN \"a\"; } } RETURN \"b\";")).containsExactly("b");
    }

    // Regression: #11892
    @Test
    void returnInTheElseBranchEndsTheScript() {
      assertThat(values("IF (1 = 2) { LET $a = 1; } ELSE { RETURN \"a\"; } RETURN \"b\";")).containsExactly("a");
    }

    // Regression: #11892
    @Test
    void elseBranchNotTakenGoesOn() {
      assertThat(values("IF (1 = 1) { LET $a = 1; } ELSE { RETURN \"a\"; } RETURN \"b\";")).containsExactly("b");
    }

    // Regression: #11892
    @Test
    void returnInTheElseBranchInsideForEachEndsTheScript() {
      assertThat(values("FOREACH ($it IN [1,2]) { IF (1 = 2) { LET $a = 1; } ELSE { RETURN \"a\"; } } RETURN \"b\";"))
          .containsExactly("a");
    }

    // Regression: #11892
    @Test
    void returnInALoopInTheElseBranchEndsTheScript() {
      assertThat(values("IF (1 = 2) { LET $a = 1; } ELSE { FOREACH ($j IN [1]) { RETURN \"a\"; } } RETURN \"b\";"))
          .containsExactly("a");
    }

    // Regression: #11892
    @Test
    void returnOnALaterPassOfANestedLoopEndsTheScript() {
      assertThat(values("FOREACH ($i IN [1,2]) { FOREACH ($j IN [1,2]) { IF ($i = 2 AND $j = 2) { RETURN $i * 10 + $j; } } } RETURN 0;"))
          .containsExactly(22);
    }

    // Regression: #11892
    @Test
    void returnOnALaterPassOfAnIfInsideNestedLoopsEndsTheScript() {
      assertThat(values(
          "FOREACH ($i IN [1,2]) { FOREACH ($j IN [1,2]) { IF ($i = 2) { IF ($j = 2) { RETURN $i * 10 + $j; } } } } RETURN 0;"))
          .containsExactly(22);
    }

    // Regression: #11892
    @Test
    void statementsAfterANestedReturnDoNotRun() {
      database.transaction(() -> assertThat(values(
          "FOREACH ($it IN [1,2]) { WHILE (1 = 1) { INSERT INTO S SET k = $it; RETURN \"a\"; } } INSERT INTO S SET k = 99; RETURN \"b\";"))
          .containsExactly("a"));

      try (final ResultSet rs = database.query("sql", "SELECT k FROM S ORDER BY k")) {
        final List<Object> keys = new ArrayList<>();
        rs.forEachRemaining(r -> keys.add(r.getProperty("k")));
        assertThat(keys).containsExactly(1);
      }
    }

    // Regression: #11892
    @Test
    void statementsAfterAnIfWithAReturningLoopRunWhenItDidNotReturn() {
      database.transaction(() -> assertThat(values(
          "IF (1 = 1) { FOREACH ($j IN [1,2]) { INSERT INTO S SET k = $j; IF ($j = 5) { RETURN \"a\"; } } } INSERT INTO S SET k = 99; RETURN \"b\";"))
          .containsExactly("b"));

      try (final ResultSet rs = database.query("sql", "SELECT k FROM S ORDER BY k")) {
        final List<Object> keys = new ArrayList<>();
        rs.forEachRemaining(r -> keys.add(r.getProperty("k")));
        assertThat(keys).containsExactly(1, 2, 99);
      }
    }

    // Regression: #11892
    @Test
    void aScriptPlanFindsAReturnWrittenOnAnyOfItsLines() {
      final CommandContext context = new BasicCommandContext();

      final ScriptExecutionPlan returnsOnTheSecondLine = new ScriptExecutionPlan(context);
      returnsOnTheSecondLine.chain(new SingleOpExecutionPlan(context, new BreakStatement()));
      returnsOnTheSecondLine.chain(new SingleOpExecutionPlan(context, new ReturnStatement()));
      assertThat(returnsOnTheSecondLine.containsReturn()).isTrue();

      final ScriptExecutionPlan noReturn = new ScriptExecutionPlan(context);
      noReturn.chain(new SingleOpExecutionPlan(context, new BreakStatement()));
      noReturn.chain(new SingleOpExecutionPlan(context, new BreakStatement()));
      assertThat(noReturn.containsReturn()).isFalse();
    }

    // Regression: #11892
    @Test
    void containsReturnReadsEveryBlockAtAnyDepth() {
      assertThat(containsReturn("RETURN 1")).isTrue();
      assertThat(containsReturn("LET $a = 1")).isFalse();
      assertThat(containsReturn("IF (1 = 1) { LET $a = 1; }")).isFalse();
      assertThat(containsReturn("IF (1 = 1) { LET $a = 1; } ELSE { RETURN 1; }")).isTrue();
      assertThat(containsReturn("FOREACH ($i IN [1]) { WHILE (1 = 1) { RETURN 1; } }")).isTrue();
      assertThat(containsReturn("WHILE (1 = 1) { IF (1 = 1) { FOREACH ($i IN [1]) { RETURN 1; } } }")).isTrue();
      assertThat(containsReturn("WHILE (1 = 1) { IF (1 = 1) { FOREACH ($i IN [1]) { LET $a = 1; } } }")).isFalse();
      assertThat(containsReturn("FOREACH ($i IN [1]) { IF (1 = 2) { LET $a = 1; } ELSE { WHILE (1 = 1) { RETURN 1; } } }")).isTrue();
    }

    private boolean containsReturn(final String statement) {
      return SQLScriptQueryEngine.parseScript(statement, (DatabaseInternal) database).getFirst().containsReturn();
    }

    private List<Object> values(final String script) {
      final List<Object> values = new ArrayList<>();
      try (final ResultSet rs = database.command("sqlscript", script)) {
        rs.forEachRemaining(r -> values.add(r.getProperty("value")));
      }
      return values;
    }
  }

  /**
   * Issue #11893: SQL script statements failed with a server error (NullPointerException, ClassCastException,
   * TransactionException, a plain CommandExecutionException) for a mistake in the script's own values or order. Each is now
   * refused with an exception every protocol reports as a client error.
   */
  @Nested
  class ScriptUserErrors extends TestHelper {

    @Override
    public void beginTest() {
      database.transaction(() -> {
        database.command("sql", "CREATE DOCUMENT TYPE S");
        database.command("sql", "INSERT INTO S SET k = 1");
      });
    }

    // Regression: #11893
    @Test
    void sleepOnNullIsATypeMismatch() {
      assertClientError("SLEEP $nothing;", TypeMismatchException.class, "Invalid value for SLEEP: null");
    }

    // Regression: #11893
    @Test
    void sleepOnAStringIsATypeMismatch() {
      assertClientError("SLEEP \"a\";", TypeMismatchException.class, "Invalid value for SLEEP: a");
    }

    // Regression: #11893
    @Test
    void sleepOnAListIsATypeMismatch() {
      assertClientError("LET $x = [1]; SLEEP $x;", TypeMismatchException.class, "SLEEP takes a number of milliseconds");
    }

    // Regression: #11893
    @Test
    void sleepOnANumberStillSleeps() {
      try (final ResultSet rs = database.command("sqlscript", "LET $x = 1; SLEEP $x; RETURN 5;")) {
        assertThat(rs.next().<Integer>getProperty("value")).isEqualTo(5);
      }
    }

    // Regression: #11893
    @Test
    void unknownConsoleLevelIsRefusedBeforeTheScriptRuns() {
      assertClientError("INSERT INTO S SET k = 2; CONSOLE.nope \"x\";", CommandSQLParsingException.class,
          "Unsupported CONSOLE level 'nope'");
      // refused at parse time: the INSERT before it did not run
      assertThat(database.countType("S", false)).isEqualTo(1);
    }

    // Regression: #11893
    @Test
    void knownConsoleLevelsStillWork() {
      for (final String level : new String[] { "log", "output", "error", "warn", "debug", "LOG" })
        try (final ResultSet rs = database.command("sqlscript", "CONSOLE." + level + " \"x\";")) {
          assertThat(rs.next().<String>getProperty("operation")).isEqualTo("console");
        }
    }

    // Regression: #11893
    @Test
    void lockAfterAModificationIsASemanticError() {
      database.begin();
      try {
        assertClientError("INSERT INTO S SET k = 2; LOCK TYPE S;", CommandSemanticException.class,
            "Explicit lock must be acquired before any modification");
      } finally {
        database.rollback();
      }
    }

    // Regression: #11893
    @Test
    void secondLockIsASemanticError() {
      database.begin();
      try {
        assertClientError("LOCK TYPE S; LOCK TYPE S;", CommandSemanticException.class, "Explicit lock already acquired");
      } finally {
        database.rollback();
      }
    }

    // Regression: #11893
    @Test
    void lockBeforeAnyModificationStillLocks() {
      database.begin();
      try {
        database.command("sqlscript", "LOCK TYPE S; INSERT INTO S SET k = 2;").close();
      } finally {
        database.rollback();
      }
    }

    // Regression: #11893
    @Test
    void lockAfterTheScriptEndedItsTransactionIsASemanticError() {
      // the script's own BEGIN ... COMMIT block ends its transaction, so the LOCK finds none: the script's order, as for a second LOCK
      assertClientError("BEGIN; COMMIT; LOCK TYPE S;", CommandSemanticException.class, "Transaction not begun");
    }

    // Regression: #11893
    @Test
    void lessThanBetweenRowsIsATypeMismatch() {
      assertClientError("LET $x = SELECT FROM S LIMIT 1; IF ($x[0] < $x[0]) { RETURN 1; }", TypeMismatchException.class,
          "Cannot compare a record with a record using '<'");
    }

    // Regression: #11893
    @Test
    void greaterOrEqualBetweenTwoRowsIsATypeMismatch() {
      // two different rows: GeOperator answers true for the very same instance on both sides before it compares anything
      database.transaction(() -> assertClientError(
          "INSERT INTO S SET k = 2; LET $x = SELECT FROM S ORDER BY k; IF ($x[0] >= $x[1]) { RETURN 1; }",
          TypeMismatchException.class, "using '>='"));
    }

    // Regression: #11893
    @Test
    void lessThanBetweenRowsInAWhereIsATypeMismatch() {
      assertThatThrownBy(() -> database.query("sql", "SELECT FROM S WHERE $current < $current").stream().count())
          .isInstanceOf(TypeMismatchException.class);
    }

    // Regression: #11893
    @Test
    void betweenTwoRowsIsATypeMismatch() {
      // x BETWEEN a AND b is x >= a AND x <= b, so it refuses rows as >= and <= do
      database.transaction(() -> assertClientError(
          "INSERT INTO S SET k = 2; LET $x = SELECT FROM S ORDER BY k; IF ($x[0] BETWEEN $x[1] AND $x[1]) { RETURN 1; }",
          TypeMismatchException.class, "using 'BETWEEN'"));
    }

    // Regression: #11893
    @Test
    void aClassCastExceptionOfAnOperatorWithNoOrderIsATypeMismatch() {
      final BinaryCondition condition = conditionOver(new LtOperator());
      assertThatThrownBy(() -> condition.evaluate((Identifiable) null, null)).isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("using '<'").hasCauseInstanceOf(ClassCastException.class);
    }

    // Regression: #11893
    @Test
    void aClassCastExceptionOfAnOperatorThatIsNoOrderingIsNotRelabelled() {
      // a ClassCastException out of = or LIKE is a fault of the engine, not a statement comparing what has no order
      final BinaryCondition condition = conditionOver(new FaultyOperator());
      assertThatThrownBy(() -> condition.evaluate((Identifiable) null, null)).isExactlyInstanceOf(ClassCastException.class)
          .hasMessage("a fault of the operator");
    }

    // Regression: #11893
    @Test
    void commitInsideAnIfWithoutABeginIsRefusedAsAtTheTopLevel() {
      assertClientError("IF (1 = 1) { COMMIT; }", CommandSQLParsingException.class, "Found COMMIT statement without a BEGIN");
    }

    // Regression: #11893
    @Test
    void commitInALoopWithoutABeginIsRefusedInsideTheCallersTransaction() {
      // the caller's transaction is not the script's to end: the first COMMIT is refused and leaves it open (issue #14961)
      database.begin();
      try {
        assertClientError("LET $i = 0; WHILE ($i < 2) { LET $i = $i + 1; COMMIT; }", CommandSQLParsingException.class,
            "Found COMMIT statement without a BEGIN");
        assertThat(database.isTransactionActive()).isTrue();
      } finally {
        rollbackAll();
      }
    }

    // Regression: #11893
    @Test
    void commitRetryInALoopWithoutABeginIsRefused() {
      assertClientError(
          "LET $i = 0; WHILE ($i < 2) { LET $i = $i + 1; COMMIT RETRY 3 ELSE { INSERT INTO S SET k = -9; } AND CONTINUE; }",
          CommandSQLParsingException.class, "Found COMMIT statement without a BEGIN");
    }

    // Regression: #11893
    @Test
    void beginAndCommitInsideALoopStillWork() {
      try (final ResultSet rs = database.command("sqlscript",
          "LET $i = 0; WHILE ($i < 2) { LET $i = $i + 1; BEGIN; INSERT INTO S SET k = 5; COMMIT; } RETURN 1;")) {
        rs.stream().count();
      }
      assertThat(database.countType("S", false)).isEqualTo(3);
      assertThat(database.isTransactionActive()).isFalse();
    }

    // Regression: #11893
    @Test
    void beginPastTheNestedTransactionLimitIsASemanticError() {
      try {
        assertClientError("LET $i = 0; WHILE ($i < 5) { LET $i = $i + 1; BEGIN; }", CommandSemanticException.class,
            "Exceeded number of 3 nested transactions");
      } finally {
        rollbackAll();
      }
    }

    /** A condition over two operands that have no order: one object each, which nothing can compare. */
    private static BinaryCondition conditionOver(final BinaryCompareOperator operator) {
      final BinaryCondition condition = new BinaryCondition();
      condition.left = new ObjectExpression();
      condition.right = new ObjectExpression();
      condition.operator = operator;
      return condition;
    }

    /** An operand that evaluates to a new plain object, whatever the record. */
    private static class ObjectExpression extends Expression {
      @Override
      public Object execute(final Identifiable currentRecord, final CommandContext context) {
        return new Object();
      }

      @Override
      public Object execute(final Result currentRecord, final CommandContext context) {
        return new Object();
      }
    }

    /** An operator that is not an ordering one and fails with a ClassCastException of its own. */
    private static class FaultyOperator implements BinaryCompareOperator {
      @Override
      public boolean execute(final DatabaseInternal database, final Object left, final Object right) {
        throw new ClassCastException("a fault of the operator");
      }

      @Override
      public BinaryCompareOperator copy() {
        return this;
      }

      @Override
      public boolean isLess() {
        return false;
      }

      @Override
      public boolean isGreater() {
        return false;
      }

      @Override
      public boolean isInclude() {
        return false;
      }
    }

    private void rollbackAll() {
      while (database.isTransactionActive())
        database.rollback();
    }

    private void assertClientError(final String script, final Class<? extends Throwable> type, final String message) {
      assertThatThrownBy(() -> {
        try (final ResultSet rs = database.command("sqlscript", script)) {
          rs.stream().count();
        }
      }).isInstanceOf(type).hasMessageContaining(message).satisfies(e -> assertThat(ErrorCategory.of(e))
          .isIn(ErrorCategory.VALIDATION, ErrorCategory.PARSING));
    }
  }

  /**
   * Issue #12797: a script groups the statements of a top-level {@code BEGIN} up to its {@code COMMIT} into one block, and
   * dropped every statement of a block that no {@code COMMIT} closed: a {@code BEGIN ... ROLLBACK} script and the statements after
   * its {@code ROLLBACK} ran nothing, and a forgotten {@code COMMIT} lost the writes without a word.
   */
  @Nested
  class UnclosedBegin extends TestHelper {

    @BeforeEach
    void createSchema() {
      database.command("sql", "CREATE DOCUMENT TYPE T");
    }

    private List<Integer> values() {
      final List<Integer> values = new ArrayList<>();
      try (final ResultSet rs = database.query("sql", "SELECT v FROM T ORDER BY v")) {
        while (rs.hasNext())
          values.add(rs.next().<Integer>getProperty("v"));
      }
      return values;
    }

    private Object lastValue(final String script) {
      Object last = null;
      try (final ResultSet rs = database.command("sqlscript", script)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          last = row.getProperty("value");
        }
      }
      return last;
    }

    // Regression: #12797
    @Test
    void statementsAfterAScriptRollbackRun() {
      assertThat(lastValue("BEGIN;\nINSERT INTO T SET v = 1;\nROLLBACK;\nRETURN 7;")).isEqualTo(7);
      assertThat(values()).isEmpty();
    }

    // Regression: #12797
    @Test
    void rollbackThenAnotherCommittedBlock() {
      assertThat(lastValue("BEGIN;\nINSERT INTO T SET v = 1;\nROLLBACK;\nBEGIN;\nINSERT INTO T SET v = 2;\nCOMMIT;\nRETURN 1;")).isEqualTo(1);
      assertThat(values()).containsExactly(2);
    }

    // Regression: #12797
    @Test
    void committedBlockThenRolledBackBlockThenReturn() {
      assertThat(lastValue("BEGIN;\nINSERT INTO T SET v = 1;\nCOMMIT;\nBEGIN;\nINSERT INTO T SET v = 2;\nROLLBACK;\nRETURN 'done';"))
          .isEqualTo("done");
      assertThat(values()).containsExactly(1);
    }

    // Regression: #12797
    @Test
    void queryInsideTheRolledBackBlockSeesItsWrites() {
      try (final ResultSet rs = database.command("sqlscript",
          "BEGIN;\nINSERT INTO T SET v = 1;\nLET $c = SELECT count(*) AS c FROM T;\nROLLBACK;\nRETURN $c[0].c;")) {
        assertThat(rs.hasNext()).isTrue();
        assertThat(rs.next().<Number>getProperty("value").longValue()).isEqualTo(1L);
      }
      assertThat(values()).isEmpty();
    }

    // Regression: #12797
    @Test
    void aBeginNoCommitOrRollbackClosesIsRefused() {
      assertThatThrownBy(() -> database.command("sqlscript", "BEGIN;\nINSERT INTO T SET v = 1;"))
          .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("BEGIN");
      assertThatThrownBy(() -> database.command("sqlscript", "BEGIN;\nINSERT INTO T SET v = 1;\nBEGIN;\nINSERT INTO T SET v = 2;\nCOMMIT;"))
          .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("BEGIN");
      assertThat(values()).isEmpty();
    }

    // Regression: #12797
    @Test
    void commitBlocksStillRun() {
      assertThat(lastValue("BEGIN;\nINSERT INTO T SET v = 1;\nCOMMIT;\nRETURN 5;")).isEqualTo(5);
      assertThat(lastValue("BEGIN;\nINSERT INTO T SET v = 2;\nCOMMIT RETRY 2;\nRETURN 6;")).isEqualTo(6);
      assertThat(values()).containsExactly(1, 2);
    }

    // Regression: #12797
    @Test
    void aStatementAfterARollbackInsideABlockRunsOutsideAnyBlock() {
      // The ROLLBACK ends the transaction, so the COMMIT that follows has no BEGIN left to close and the script is refused whole
      assertThatThrownBy(() -> database.command("sqlscript",
          "BEGIN;\nINSERT INTO T SET v = 1;\nROLLBACK;\nINSERT INTO T SET v = 2;\nCOMMIT;"))
          .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("COMMIT statement without a BEGIN");
      assertThat(values()).isEmpty();
    }

    // Regression: #12797
    @Test
    void aRollbackClosesOnlyTheInnermostOfNestedBlocks() {
      // The ROLLBACK closes the inner BEGIN, so the COMMIT closes the outer one and the whole script is planned
      lastValue("BEGIN;\nBEGIN;\nINSERT INTO T SET v = 1;\nROLLBACK;\nCOMMIT;");
      assertThat(values()).isEmpty();
      // Closed by the ROLLBACK and the COMMIT, the nested block is not an unclosed BEGIN: only the missing outer closer is refused
      assertThatThrownBy(() -> database.command("sqlscript", "BEGIN;\nBEGIN;\nINSERT INTO T SET v = 1;\nROLLBACK;"))
          .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("BEGIN statement without a COMMIT or ROLLBACK");
      assertThat(values()).isEmpty();
    }

    // Regression: #12797
    @Test
    void aSecondRollbackAfterTheBlockIsClosedIsRefused() {
      // The second ROLLBACK has no BEGIN left to close: it is refused, as a COMMIT there is (issues #14548 and #14961)
      assertThatThrownBy(() -> database.command("sqlscript", "BEGIN;\nINSERT INTO T SET v = 1;\nROLLBACK;\nROLLBACK;"))
          .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("ROLLBACK statement without a BEGIN");
      assertThat(values()).isEmpty();
    }

    // Regression: #12797
    @Test
    void aRollbackClosedBlockIsNotAScriptHandlingItsOwnFailures() {
      final QueryEngine script = database.getQueryEngine("sqlscript");
      // The INSERT between the rolled back block and the retry block is outside any block
      assertThat(script.handlesItsOwnFailures(
          "BEGIN; INSERT INTO T SET v = 1; ROLLBACK; INSERT INTO T SET v = 2; BEGIN; INSERT INTO T SET v = 3; COMMIT RETRY 2;")).isFalse();
      // Every write is inside a block, the first closed by a ROLLBACK and the second a retry block
      assertThat(script.handlesItsOwnFailures(
          "BEGIN; INSERT INTO T SET v = 1; ROLLBACK; BEGIN; INSERT INTO T SET v = 3; COMMIT RETRY 2;")).isTrue();
      // A write after a ROLLBACK is outside any block even when no retry block follows
      assertThat(script.handlesItsOwnFailures("BEGIN; INSERT INTO T SET v = 1; ROLLBACK; INSERT INTO T SET v = 2;")).isFalse();
    }
  }

  /**
   * Issue #14548: a top-level {@code ROLLBACK} with no {@code BEGIN} was planned as a plain statement, while a {@code COMMIT} there
   * is refused. It rolled back the script's own transaction, and the statements after it committed one by one, so a statement that
   * failed later no longer took back the ones before it. It is now refused before any statement runs.
   */
  @Nested
  class RollbackWithoutBegin extends TestHelper {

    @BeforeEach
    void createSchema() {
      database.command("sql", "CREATE DOCUMENT TYPE T");
      database.command("sql", "CREATE PROPERTY T.a INTEGER (MAX 10)");
    }

    // Regression: #14548
    @Test
    void aRollbackWithoutBeginIsRefusedAndNothingIsStored() {
      assertThatThrownBy(() -> database.command("sqlscript", "INSERT INTO T SET v = 1;\nROLLBACK;\nINSERT INTO T SET v = 2;"))
          .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("ROLLBACK statement without a BEGIN");
      assertThat(database.countType("T", false)).isZero();
    }

    // Regression: #14548
    @Test
    void aLeadingRollbackDoesNotBreakTheScriptAtomicity() {
      // The statements after the ROLLBACK used to commit one by one: the failing INSERT left the one before it stored
      assertThatThrownBy(() -> database.command("sqlscript", "ROLLBACK;\nINSERT INTO T SET v = 8;\nINSERT INTO T SET v = 9, a = 99;"))
          .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("ROLLBACK statement without a BEGIN");
      assertThatThrownBy(
          () -> database.command("sqlscript", "INSERT INTO T SET v = 5;\nROLLBACK;\nINSERT INTO T SET v = 6;\nINSERT INTO T SET v = 7, a = 99;"))
          .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("ROLLBACK statement without a BEGIN");
      assertThat(database.countType("T", false)).isZero();
    }

    // Regression: #14548
    @Test
    void aCommitWithoutBeginIsStillRefused() {
      assertThatThrownBy(() -> database.command("sqlscript", "INSERT INTO T SET v = 1;\nCOMMIT;"))
          .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("COMMIT statement without a BEGIN");
      assertThat(database.countType("T", false)).isZero();
    }

    // Regression: #14548
    @Test
    void beginRollbackStillWorks() {
      database.command("sqlscript", "BEGIN;\nINSERT INTO T SET v = 1;\nROLLBACK;\nBEGIN;\nINSERT INTO T SET v = 2;\nCOMMIT;").close();
      assertThat(database.countType("T", false)).isEqualTo(1);
    }
  }

  /**
   * Issue #14961: a {@code COMMIT} or {@code ROLLBACK} with no {@code BEGIN} of its own in an {@code IF}, {@code FOREACH} or
   * {@code WHILE} body ended the transaction the caller ran the script in (the HTTP request's, or the application's own), so a later
   * failure of the script left the statements before it stored. It is refused when it is reached, as one at the top level is refused
   * before the script runs, and the caller's transaction is left as it was.
   */
  @Nested
  class NestedCommitWithoutBegin extends TestHelper {

    @BeforeEach
    void createSchema() {
      database.command("sql", "CREATE DOCUMENT TYPE T");
    }

    @AfterEach
    void rollbackAll() {
      while (database.isTransactionActive())
        database.rollback();
    }

    // Regression: #14961
    @Test
    void aNestedCommitDoesNotCommitTheCallersTransaction() {
      database.begin();
      database.command("sql", "INSERT INTO T SET n = 0");
      assertRefused("INSERT INTO T SET n = 3; IF (1 = 1) { COMMIT; } INSERT INTO T SET n = 4;", "COMMIT");
      assertThat(database.isTransactionActive()).isTrue();
      assertThat(callerRowIsThere()).isTrue();
      database.rollback();
      assertThat(storedRows()).isZero();
    }

    // Regression: #14961
    @Test
    void aNestedCommitInAForeachDoesNotCommitTheCallersTransaction() {
      database.begin();
      assertRefused("INSERT INTO T SET n = 6; FOREACH ($i IN [1]) { COMMIT; }", "COMMIT");
      assertThat(database.isTransactionActive()).isTrue();
      database.rollback();
      assertThat(storedRows()).isZero();
    }

    // Regression: #14961
    @Test
    void aNestedCommitInsideDatabaseTransactionDoesNotCommitIt() {
      // the embedding application's own transaction: the refusal rolls it back whole, nothing of the script is stored
      assertThatThrownBy(() -> database.transaction(() -> run("INSERT INTO T SET n = 1; IF (1 = 1) { COMMIT; } INSERT INTO T SET n = 2;")))
          .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("Found COMMIT statement without a BEGIN");
      assertThat(database.isTransactionActive()).isFalse();
      assertThat(storedRows()).isZero();
    }

    // Regression: #14961
    @Test
    void aNestedRollbackDoesNotRollBackTheCallersTransaction() {
      database.begin();
      database.command("sql", "INSERT INTO T SET n = 0");
      assertRefused("INSERT INTO T SET n = 7; IF (1 = 1) { ROLLBACK; } INSERT INTO T SET n = 8;", "ROLLBACK");
      assertThat(database.isTransactionActive()).isTrue();
      assertThat(callerRowIsThere()).isTrue();
    }

    // Regression: #14961
    @Test
    void aNestedRollbackWithNoTransactionOpenIsRefused() {
      assertRefused("LET $i = 0; WHILE ($i < 1) { LET $i = $i + 1; ROLLBACK; }", "ROLLBACK");
    }

    // Regression: #14961
    @Test
    void aTopLevelCommitAfterANestedOneClosedTheBlockIsRefused() {
      // the nested COMMIT ends the script's own BEGIN; the top-level COMMIT then finds only the caller's transaction
      database.begin();
      assertRefused("BEGIN; INSERT INTO T SET n = 1; IF (1 = 1) { COMMIT; } COMMIT;", "COMMIT");
      assertThat(database.isTransactionActive()).isTrue();
    }

    // Regression: #14961
    @Test
    void aNestedBeginCommitStillWorksInsideTheCallersTransaction() {
      database.begin();
      run("IF (1 = 1) { BEGIN; INSERT INTO T SET n = 1; COMMIT; } FOREACH ($i IN [1]) { BEGIN; INSERT INTO T SET n = 2; ROLLBACK; }");
      assertThat(database.isTransactionActive()).isTrue();
      database.commit();
      assertThat(storedRows()).isEqualTo(1);
    }

    // Regression: #14961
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
      assertThat(storedRows()).isEqualTo(1);
    }

    private boolean callerRowIsThere() {
      try (final ResultSet rs = database.query("sql", "SELECT FROM T WHERE n = 0")) {
        return rs.hasNext();
      }
    }

    /** Scanned, not the cached bucket counter that count(*) answers. */
    private long storedRows() {
      try (final ResultSet rs = database.query("sql", "SELECT count(@rid) AS c FROM T")) {
        return rs.next().<Number>getProperty("c").longValue();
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

  /**
   * A SQL script's {@code LET} assigns more than one variable ({@code LET $a = 1, $b = 2}), but only the first assignment was kept:
   * the second variable stayed undefined and every read of it answered null.
   */
  @Nested
  class MultiItemLet extends TestHelper {
    @BeforeEach
    void createSchema() {
      database.command("sql", "CREATE DOCUMENT TYPE T");
      database.command("sql", "CREATE PROPERTY T.n INTEGER");
    }

    // Regression: #14045
    @Test
    void everyVariableOfTheLetIsAssigned() {
      assertThat(valueOf("LET $a = 1, $b = 2; SELECT $b AS v;")).isEqualTo(2);
      assertThat(valueOf("LET $a = 1, $b = 2; SELECT $a AS v;")).isEqualTo(1);
      assertThat(valueOf("LET $a = 1, $b = 2; SELECT $a + $b AS v;")).isEqualTo(3);
    }

    // Regression: #14045
    @Test
    void threeVariablesAreAssigned() {
      assertThat(valueOf("LET $a = 1, $b = 2, $c = 3; SELECT $c AS v;")).isEqualTo(3);
      assertThat(valueOf("LET $a = 1, $b = 2, $c = 3; SELECT $a + $b + $c AS v;")).isEqualTo(6);
    }

    // Regression: #14045
    @Test
    void theLaterVariablesCanBeUsedByTheFollowingStatements() {
      database.transaction(() -> database.command("sqlscript", "LET $a = 1, $b = 2; INSERT INTO T SET n = $b;"));
      try (final ResultSet rs = database.query("sql", "SELECT n FROM T")) {
        assertThat(rs.next().<Integer>getProperty("n")).isEqualTo(2);
      }
      assertThat(valueOf("LET $a = 1, $b = $a + 1; SELECT $b AS v;")).isEqualTo(2);
    }

    // Regression: #14045
    @Test
    void aSingleVariableLetStillWorks() {
      assertThat(valueOf("LET $a = 1; SELECT $a AS v;")).isEqualTo(1);
    }

    // Regression: #14045
    @Test
    void aLaterItemCanBeAStatement() {
      database.transaction(() -> database.command("sql", "INSERT INTO T SET n = 42"));

      // parenthesized or bare, the later item answers what the same assignment answers in a LET of its own
      final Object alone = valueOf("LET $b = (SELECT n FROM T); SELECT $b.n AS v;");
      assertThat(alone).isEqualTo(List.of(42));
      assertThat(valueOf("LET $a = 1, $b = (SELECT n FROM T); SELECT $b.n AS v;")).isEqualTo(alone);
      assertThat(valueOf("LET $a = 1, $b = SELECT n FROM T; SELECT $b.n AS v;")).isEqualTo(alone);
      assertThat(valueOf("LET $a = 1, $b = (SELECT n FROM T), $c = 3; SELECT $a + $c AS v;")).isEqualTo(4);
    }

    // Regression: #14045
    @Test
    void aLaterItemThatWritesIsStillAWrite() {
      final String script = "LET $a = 1, $b = (INSERT INTO T SET n = 7);";

      // the read-only gate reaches the later items: the script is no query
      assertThat(database.getQueryEngine("sqlscript").analyze(script).isIdempotent()).isFalse();
      assertThatThrownBy(() -> database.query("sqlscript", script)).isInstanceOf(QueryNotIdempotentException.class);
      assertThat(countOfT()).isZero();

      database.transaction(() -> database.command("sqlscript", script));
      assertThat(countOfT()).isEqualTo(1);
    }

    // Regression: #14045
    @Test
    void theLetPrintsAndCopiesEveryItem() {
      final SQLAntlrParser parser = new SQLAntlrParser(database);
      for (final String text : new String[] { "LET $a = 1, $b = 2", "LET $a = 1, $b = 2, $c = $a + $b", "LET $a = 1, $b = (SELECT n FROM T)",
          "LET $a = (SELECT n FROM T), $b = 2" }) {
        final LetStatement let = (LetStatement) parser.parseScript(text).getFirst();
        assertThat(let.toString()).isEqualTo(text);

        final LetStatement copy = let.copy();
        assertThat(copy).isNotSameAs(let).isEqualTo(let).hasSameHashCodeAs(let);
        assertThat(copy.additionalItems).hasSameSizeAs(let.additionalItems);
        assertThat(copy.toString()).isEqualTo(text);

        // what it prints parses back into the same statement
        assertThat(parser.parseScript(let.toString()).getFirst()).isEqualTo(let);
      }

      final Statement two = parser.parseScript("LET $a = 1, $b = 2").getFirst();
      assertThat(two).isNotEqualTo(parser.parseScript("LET $a = 1").getFirst());
      assertThat(two).isNotEqualTo(parser.parseScript("LET $a = 1, $b = 3").getFirst());
      assertThat(((LetStatement) two).getVariableNames()).containsExactly("$a", "$b");
    }

    // Regression: #14045
    @Test
    void aStatementThatOtherItemsFollowIsPrintedInParentheses() {
      // bare, the comma after the statement would read as part of it when the text is parsed again
      final SQLAntlrParser parser = new SQLAntlrParser(database);
      final LetStatement alone = new LetStatement();
      alone.variableName = new Identifier("$a");
      alone.statement = parser.parse("SELECT n FROM T");
      assertThat(alone.toString()).isEqualTo("LET $a = SELECT n FROM T");

      final LetStatement followed = alone.copy();
      final LetItem item = new LetItem();
      item.setVarName(new Identifier("$b"));
      item.setExpression(parser.parseExpression("2"));
      followed.additionalItems.add(item);
      assertThat(followed.toString()).isEqualTo("LET $a = (SELECT n FROM T), $b = 2");
      assertThat(((LetStatement) parser.parseScript(followed.toString()).getFirst()).getVariableNames()).containsExactly("$a", "$b");
    }

    private long countOfT() {
      try (final ResultSet rs = database.query("sql", "SELECT count(*) AS c FROM T")) {
        return rs.next().<Long>getProperty("c");
      }
    }

    private Object valueOf(final String script) {
      try (final ResultSet rs = database.query("sqlscript", script)) {
        final Result row = rs.next();
        return row.getProperty("v");
      }
    }
  }
}
