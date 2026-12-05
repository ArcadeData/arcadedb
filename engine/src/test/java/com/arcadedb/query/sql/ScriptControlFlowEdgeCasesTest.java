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
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Three edges of the script control flow the documentation states: a bare RETURN answers an empty result, BREAK exits the innermost
 * FOREACH or WHILE (so one outside any loop is the script's mistake), and a FOREACH variable does not take the value of a variable of
 * the same name outside the loop away.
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
  void aForeachVariableDoesNotTakeAwayAVariableOfTheSameNameOutsideTheLoop() {
    assertThat(run("LET $i = 100; FOREACH ($i IN [1,2,3]) { LET $z = 1 } RETURN $i").getFirst().<Integer>getProperty("value"))
        .isEqualTo(100);
    assertThat(run("LET $i = 100; FOREACH ($i IN [1,2,3]) { IF ($i = 2) { BREAK; } } RETURN $i").getFirst()
        .<Integer>getProperty("value")).isEqualTo(100);
  }
}
