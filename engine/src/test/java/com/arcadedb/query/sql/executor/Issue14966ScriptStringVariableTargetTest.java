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
import com.arcadedb.exception.SchemaException;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14966: a top-level statement of a SQL script is planned before the script runs, so FROM $x is resolved at run
 * time by FetchFromVariableStep, which dropped a String. A type name or a RID string must select the same records at
 * top level as inside an IF block, where the variable is already set when the statement is planned.
 */
class Issue14966ScriptStringVariableTargetTest extends TestHelper {

  @Override
  public void beginTest() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE T");
      database.command("sql", "CREATE DOCUMENT TYPE TS EXTENDS T");
      database.command("sql", "INSERT INTO T SET n = 1");
      database.command("sql", "INSERT INTO TS SET n = 2");
    });
  }

  @Test
  void typeNameSelectsTheTypePolymorphically() {
    assertThat(script("LET x = 'T'; SELECT count(*) AS c FROM $x")).containsExactly(2L);
    assertThat(script("LET x = 'T'; IF (1 = 1) { LET q = SELECT count(*) AS c FROM $x; RETURN $q[0].c; }")).containsExactly(2L);
  }

  @Test
  void typeNameWithWhere() {
    assertThat(script("LET x = 'T'; SELECT n AS c FROM $x WHERE n = 2")).containsExactly(2);
  }

  @Test
  void ridString() {
    assertThat(script("LET t = SELECT FROM T WHERE n = 1; LET x = $t[0].@rid.asString(); SELECT n AS c FROM $x")).containsExactly(1);
  }

  @Test
  void ridStringsInAList() {
    assertThat(script(
        "LET t = SELECT FROM T ORDER BY n; LET x = [$t[0].@rid.asString(), $t[1].@rid.asString()]; SELECT n AS c FROM $x ORDER BY n"))
        .containsExactly(1, 2);
  }

  @Test
  void updateAndDeleteByTypeName() {
    script("LET x = 'TS'; UPDATE $x SET n = n + 10;");
    assertThat(values()).containsExactly(1, 12);

    script("LET x = 'TS'; DELETE FROM $x;");
    assertThat(values()).containsExactly(1);
  }

  @Test
  void lightweightEdgeTypeNameReadsTheEdges() {
    database.transaction(() -> {
      database.command("sql", "CREATE VERTEX TYPE V");
      database.command("sql", "CREATE EDGE TYPE L LIGHTWEIGHT");
      database.command("sql", "CREATE VERTEX V SET k = 1");
      database.command("sql", "CREATE VERTEX V SET k = 2");
      database.command("sql", "CREATE EDGE L FROM (SELECT FROM V WHERE k = 1) TO (SELECT FROM V WHERE k = 2)");
    });
    assertThat(script("LET x = 'L'; SELECT count(*) AS c FROM $x")).containsExactly(1L);
  }

  @Test
  void unknownTypeNameFailsAsInsideABlock() {
    assertThatThrownBy(() -> script("LET x = 'Nope'; IF (1 = 1) { LET q = SELECT FROM $x; RETURN $q; }"))
        .isInstanceOf(SchemaException.class);
    assertThatThrownBy(() -> script("LET x = 'Nope'; SELECT FROM $x")).isInstanceOf(SchemaException.class);
    // a name read as a variable again must not resolve itself forever
    assertThatThrownBy(() -> script("LET x = '$x'; SELECT FROM $x")).isInstanceOf(SchemaException.class);
  }

  @Test
  void malformedRidStringFailsAsInsideABlock() {
    assertThatThrownBy(() -> script("LET x = '#abc'; IF (1 = 1) { LET q = SELECT FROM $x; RETURN $q; }"))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("#abc");
    assertThatThrownBy(() -> script("LET x = '#abc'; SELECT FROM $x")).isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("#abc");
  }

  @Test
  void stringWithModifierSelectsNothingAsInsideABlock() {
    assertThat(script("LET x = ['T']; IF (1 = 1) { LET q = SELECT n AS c FROM $x[0]; RETURN $q.c; }")).isEmpty();
    assertThat(script("LET x = ['T']; SELECT n AS c FROM $x[0]")).isEmpty();
  }

  @Test
  void traverseKeepsIgnoringAString() {
    // TRAVERSE resolves its variable target when it runs, top level or not, and never read a String as a type or a RID
    assertThat(script("LET x = 'T'; TRAVERSE out() FROM $x")).isEmpty();
  }

  @Test
  void limitStopsTheTypeScanEarly() {
    database.transaction(() -> {
      for (int i = 0; i < 500; i++)
        database.command("sql", "INSERT INTO T SET n = ?", 100 + i);
    });
    assertThat(script("LET x = 'T'; SELECT n AS c FROM $x LIMIT 1")).hasSize(1);
    // the scan is released and the next statements read the type whole
    assertThat(script("LET x = 'T'; SELECT n AS c FROM $x LIMIT 1; SELECT count(*) AS c FROM $x")).containsExactly(502L);
  }

  @Test
  void closeReleasesTheTypeScan() {
    database.transaction(() -> {
      final BasicCommandContext context = new BasicCommandContext();
      context.setDatabase(database);
      context.setVariable("x", "T");

      final FetchFromVariableStep step = new FetchFromVariableStep("$x", null, true, context);
      final ResultSet first = step.syncPull(context, 1);
      assertThat(first.hasNext()).isTrue();
      first.next();

      // closed with the scan still open, as a LIMIT or a failure leaves it: the plan of the scan is closed with the step
      step.close();
      assertThat(step.syncPull(context, 1).hasNext()).isFalse();
      // and closing again is harmless
      step.close();
      assertThat(step.syncPull(context, 1).hasNext()).isFalse();
    });
  }

  private List<Object> script(final String text) {
    final List<Object> values = new ArrayList<>();
    database.transaction(() -> {
      try (final ResultSet rs = database.command("sqlscript", text)) {
        rs.forEachRemaining(r -> values.add(r.hasProperty("c") ? r.getProperty("c") : r.getProperty("value")));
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
