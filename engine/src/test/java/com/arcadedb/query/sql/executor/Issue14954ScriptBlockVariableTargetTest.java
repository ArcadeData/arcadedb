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
import com.arcadedb.exception.CommandExecutionException;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14954: a statement inside a FOREACH or IF body is planned when the body runs, so a variable that holds one
 * record is already set. UPDATE $r, DELETE FROM $r and SELECT FROM $r looked such a variable up as a type named "$r".
 * A variable set before planning must resolve to the same records a variable unset at plan time does.
 */
class Issue14954ScriptBlockVariableTargetTest extends TestHelper {

  @Override
  public void beginTest() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE T");
      database.command("sql", "CREATE PROPERTY T.n INTEGER");
      database.command("sql", "INSERT INTO T SET n = 1");
      database.command("sql", "INSERT INTO T SET n = 2");
    });
  }

  @Test
  void updateLoopVariable() {
    script("LET t = SELECT FROM T ORDER BY n; FOREACH ($r IN $t) { UPDATE $r SET n = n + 10; }");
    assertThat(values()).containsExactly(11, 12);
  }

  @Test
  void deleteLoopVariable() {
    script("LET t = SELECT FROM T ORDER BY n; FOREACH ($r IN $t) { DELETE FROM $r; }");
    assertThat(values()).isEmpty();
  }

  @Test
  void selectFromLoopVariable() {
    assertThat(script(
        "LET t = SELECT FROM T ORDER BY n; LET s = 0; FOREACH ($r IN $t) { LET q = SELECT n FROM $r; LET s = $s + $q[0].n; } RETURN $s"))
        .containsExactly(3);
  }

  @Test
  void updateInsideIf() {
    script("LET t = SELECT FROM T ORDER BY n; LET r = $t[0]; IF (1 = 1) { UPDATE $r SET n = 7; }");
    assertThat(values()).containsExactly(2, 7);
  }

  @Test
  void projectionIsRefusedInsideABlockAsAtTopLevel() {
    // A projection row has no record to write to (issue #10336): refused the same way wherever the statement is planned
    assertThatThrownBy(() -> script("LET p = SELECT 1 AS n; IF (1 = 1) { UPDATE $p SET n = 99; }"))
        .isInstanceOf(CommandExecutionException.class).hasMessageContaining(ConvertToUpdatableResultStep.NOT_A_RECORD);
    assertThatThrownBy(() -> script("LET p = SELECT 1 AS n; UPDATE $p SET n = 99;"))
        .isInstanceOf(CommandExecutionException.class).hasMessageContaining(ConvertToUpdatableResultStep.NOT_A_RECORD);
    assertThat(values()).containsExactly(1, 2);
  }

  @Test
  void mapUpdatesNothingInsideABlockAsAtTopLevel() {
    script("LET m = {'n': 1}; IF (1 = 1) { UPDATE $m SET n = 99; }");
    script("LET m = {'n': 1}; UPDATE $m SET n = 99;");
    assertThat(values()).containsExactly(1, 2);
  }

  @Test
  void listWithoutRecordsUpdatesNothingInsideABlockAsAtTopLevel() {
    script("LET l = [1, 2]; IF (1 = 1) { UPDATE $l SET n = 99; }");
    script("LET l = [1, 2]; UPDATE $l SET n = 99;");
    assertThat(values()).containsExactly(1, 2);
  }

  @Test
  void typeNameVariableStillSelectsTheType() {
    assertThat(script("LET x = 'T'; IF (1 = 1) { LET q = SELECT count(*) AS c FROM $x; RETURN $q[0].c; }")).containsExactly(2L);
  }

  private List<Object> script(final String text) {
    final List<Object> values = new ArrayList<>();
    database.transaction(() -> {
      try (final ResultSet rs = database.command("sqlscript", text)) {
        rs.forEachRemaining(r -> values.add(r.getProperty("value")));
      }
    });
    return values;
  }

  private List<Integer> values() {
    final List<Integer> result = new ArrayList<>();
    database.query("sql", "SELECT n FROM T ORDER BY n").forEachRemaining(r -> result.add(r.<Integer>getProperty("n")));
    return result;
  }
}
