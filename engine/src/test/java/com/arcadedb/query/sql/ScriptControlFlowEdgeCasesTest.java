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
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Three edges of the script control flow the documentation states: a bare RETURN answers an empty result, BREAK exits the innermost
 * FOREACH or WHILE (so one outside any loop is the script's mistake), and a FOREACH variable does not take the value of a variable of
 * the same name outside the loop away once the loop ran out of items (a BREAK keeps the item it stopped on, as it always did).
 */
class ScriptControlFlowEdgeCasesTest extends TestHelper {
  private List<Result> run(final String script) {
    final List<Result> rows = new ArrayList<>();
    try (final ResultSet rs = database.command("sqlscript", script)) {
      while (rs.hasNext())
        rows.add(rs.next());
    }
    return rows;
  }

  @Test
  void aBareReturnAnswersAnEmptyResultAndReturnNullAnswersTheRowHoldingNull() {
    assertThat(run("RETURN")).isEmpty();
    assertThat(run("IF (true) { RETURN } RETURN 1")).isEmpty();

    final List<Result> rows = run("RETURN null");
    assertThat(rows).hasSize(1);
    assertThat(rows.getFirst().<Object>getProperty("value")).isNull();
    assertThat(run("RETURN 5").getFirst().<Integer>getProperty("value")).isEqualTo(5);
  }

  @Test
  void breakOutsideALoopIsRefusedBeforeTheScriptRuns() {
    assertThatThrownBy(() -> run("BREAK;")).isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("BREAK");
    assertThatThrownBy(() -> run("IF (true) { BREAK; } RETURN 1")).isInstanceOf(CommandSQLParsingException.class)
        .hasMessageContaining("BREAK");

    assertThat(run("LET $s = 0; FOREACH ($i IN [1,2,3]) { IF ($i = 3) { BREAK; } LET $s = $s + $i; } RETURN $s").getFirst()
        .<Integer>getProperty("value")).isEqualTo(3);
    assertThat(run("LET $s = 0; WHILE (true) { LET $s = $s + 1; IF ($s >= 4) { BREAK; } } RETURN $s").getFirst()
        .<Integer>getProperty("value")).isEqualTo(4);
  }

  @Test
  void breakInACommitRetryElseBlockOutsideALoopIsRefused() {
    database.command("sql", "CREATE DOCUMENT TYPE BreakElse");
    assertThatThrownBy(() -> run("BEGIN; INSERT INTO BreakElse SET v = 1; COMMIT RETRY 3 ELSE { BREAK; } RETURN 1"))
        .isInstanceOf(CommandSQLParsingException.class).hasMessageContaining("BREAK");
    assertThat(database.query("sql", "SELECT FROM BreakElse").hasNext()).isFalse();
  }

  @Test
  void breakInsideALoopNestedInABlockIsAccepted() {
    assertThat(run("LET $s = 0; FOREACH ($i IN [1,2,3]) { IF (true) { IF ($i = 2) { BREAK; } } LET $s = $s + $i; } RETURN $s")
        .getFirst().<Integer>getProperty("value")).isEqualTo(1);
    assertThat(run("LET $s = 0; IF (true) { WHILE (true) { LET $s = $s + 1; IF ($s >= 2) { BREAK; } } } RETURN $s").getFirst()
        .<Integer>getProperty("value")).isEqualTo(2);
  }

  @Test
  void aForeachVariableDoesNotTakeAwayAVariableOfTheSameNameOutsideTheLoop() {
    assertThat(run("LET $i = 100; FOREACH ($i IN [1,2,3]) { LET $z = 1 } RETURN $i").getFirst().<Integer>getProperty("value"))
        .isEqualTo(100);

    // A loop with no variable of that name before it leaves none behind once it ran out of items
    final List<Result> rows = run("FOREACH ($i IN [1,2,3]) { LET $z = 1 } RETURN $i");
    assertThat(rows).hasSize(1);
    assertThat(rows.getFirst().<Object>getProperty("value")).isNull();
  }

  @Test
  void aForeachVariableStoppedByBreakKeepsTheItemItStoppedOn() {
    // The search loop: the variable read after a BREAK is the item the loop stopped on, as it was before issue #14409
    assertThat(run("FOREACH ($x IN [1,2,3]) { IF ($x = 2) { BREAK; } } RETURN $x").getFirst().<Integer>getProperty("value"))
        .isEqualTo(2);
    assertThat(run("LET $i = 100; FOREACH ($i IN [1,2,3]) { IF ($i = 2) { BREAK; } } RETURN $i").getFirst()
        .<Integer>getProperty("value")).isEqualTo(2);
  }

  @Test
  void aForeachInsideABlockDoesNotCopyTheOuterVariableIntoTheBlock() {
    // The value outside the loop belongs to the script, not to the IF the loop runs in: a copy left in the IF would take the LET that
    // follows the loop, and the script would never see it
    assertThat(run("LET $i = 100; IF (true) { FOREACH ($i IN [1,2,3]) { LET $z = 1 } LET $i = 7; } RETURN $i").getFirst()
        .<Integer>getProperty("value")).isEqualTo(7);
  }

  @Test
  void aForeachOverTheNameOfADatabaseGlobalVariableDoesNotPinItsValueInTheScript() {
    final DatabaseInternal internal = (DatabaseInternal) database;
    internal.setGlobalVariable("g14409", 100);
    try {
      assertThat(run("FOREACH ($g14409 IN [1,2,3]) { LET $z = 1 } RETURN $g14409").getFirst().<Integer>getProperty("value"))
          .isEqualTo(100);
      // After the loop $g14409 is still read from the database, not from a copy of what it held when the loop started, that a later
      // change of the global variable would never reach
      final Map<String, Object> scriptVariables = run("FOREACH ($g14409 IN [1,2,3]) { LET $z = 1 } RETURN $CONTEXT").getFirst()
          .getProperty("value");
      assertThat(scriptVariables).doesNotContainKey("g14409");
    } finally {
      internal.setGlobalVariable("g14409", null);
    }
  }
}
