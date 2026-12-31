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
import com.arcadedb.exception.SchemaException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A script variable used as the target of a statement ({@code FROM $x}, {@code UPDATE $x}, {@code DELETE FROM $x}): what it
 * selects when it holds projection rows, a record, or a type name or RID as a string.
 */
class ScriptVariableTargetTest {

  /**
   * {@code SELECT ... FROM $a} kept only the RID of each item of {@code $a} and loaded the record again. A projection row without
   * {@code @rid} was dropped, and a projection row with {@code @rid} lost its computed columns. The same held for
   * {@code FROM $parent.$current} in a LET subquery over a projection.
   */
  @Nested
  class ProjectionRowTarget extends TestHelper {
    @Override
    protected void beginTest() {
      database.transaction(() -> {
        database.command("sql", "CREATE DOCUMENT TYPE T");
        database.command("sql", "INSERT INTO T SET k = 1, i = 2");
        database.command("sql", "INSERT INTO T SET k = 2, i = 3");
      });
    }

    // Regression: #14674
    @Test
    void projectionRowsAreReadAsTheyAre() {
      assertThat(rows(script("LET a = SELECT k, i * 10 AS z FROM T; SELECT k, z FROM $a ORDER BY k"))).containsExactly("1:20", "2:30");
      assertThat(rows(script("LET a = SELECT @rid, k, i * 10 AS z FROM T; SELECT k, z FROM $a ORDER BY k"))).containsExactly("1:20",
          "2:30");
      // a record row with a projected value keeps the value
      assertThat(rows(script("LET a = SELECT *, i * 10 AS z FROM T; SELECT k, z FROM $a ORDER BY k"))).containsExactly("1:20", "2:30");
      try (final ResultSet rs = script("LET a = SELECT k, i * 10 AS z FROM T; SELECT count(*) AS c FROM $a")) {
        assertThat(rs.next().<Number>getProperty("c").longValue()).isEqualTo(2L);
      }
    }

    // Regression: #14674
    @Test
    void parentCurrentOverAProjection() {
      assertThat(letZ("SELECT k, $c AS c FROM (SELECT k, i * 10 AS z FROM T) LET $c = (SELECT z FROM $parent.$current) ORDER BY k"))
          .containsExactly(20, 30);
      assertThat(
          letZ("SELECT k, $c AS c FROM (SELECT @rid, k, i * 10 AS z FROM T) LET $c = (SELECT z FROM $parent.$current) ORDER BY k"))
          .containsExactly(20, 30);
    }

    // Regression: #14674
    @Test
    void letVariableKnownWhenPlanned() {
      try (final ResultSet rs = database.query("sql",
          "SELECT k, $b AS b FROM T LET $a = (SELECT k, i * 10 AS z FROM T ORDER BY k), $b = (SELECT z FROM $a) WHERE k = 1")) {
        final List<Result> b = rs.next().getProperty("b");
        assertThat(b).hasSize(2);
        assertThat(b.getFirst().<Integer>getProperty("z")).isEqualTo(20);
      }
    }

    // Regression: #14674
    @Test
    void recordsAreStillLoaded() {
      // a variable of records, or of rows that only name a record by its @rid, still reads the stored record
      try (final ResultSet rs = script("LET a = SELECT FROM T; SELECT FROM $a ORDER BY k")) {
        final Result first = rs.next();
        assertThat(first.isElement()).isTrue();
        assertThat(first.<Integer>getProperty("i")).isEqualTo(2);
      }
      assertThat(rows(script("LET a = SELECT @rid FROM T; SELECT k, i AS z FROM $a ORDER BY k"))).containsExactly("1:2", "2:3");
    }

    // Regression: #14674
    @Test
    void writesToAProjectionWithRid() {
      database.transaction(() -> database.command("sqlscript", "LET x = SELECT @rid, k FROM T WHERE k = 2; UPDATE $x SET i = 7;"));
      try (final ResultSet rs = database.query("sql", "SELECT i FROM T WHERE k = 2")) {
        assertThat(rs.next().<Integer>getProperty("i")).isEqualTo(7);
      }
      database.transaction(() -> database.command("sqlscript", "LET x = SELECT @rid, k FROM T WHERE k = 1; DELETE FROM $x;"));
      assertThat(database.countType("T", true)).isEqualTo(1L);
    }

    // Regression: #14674
    @Test
    void writesToAProjectionWithoutRidAreRefused() {
      // a projection row without @rid names no record: the write is refused as over a subquery target, never a silent count 0
      assertThatThrownBy(() -> database.transaction(
          () -> database.command("sqlscript", "LET x = SELECT k, i * 10 AS z FROM T; UPDATE $x SET i = 7;").close()))
          .isInstanceOf(CommandExecutionException.class).hasMessageContaining("Cannot write to a row");
      assertThatThrownBy(() -> database.transaction(
          () -> database.command("sqlscript", "LET x = SELECT k, i * 10 AS z FROM T; DELETE FROM $x;").close()))
          .isInstanceOf(CommandExecutionException.class).hasMessageContaining("Cannot write to a row");
      assertThat(database.countType("T", true)).isEqualTo(2L);
      try (final ResultSet rs = database.query("sql", "SELECT i FROM T WHERE k = 2")) {
        assertThat(rs.next().<Integer>getProperty("i")).isEqualTo(3);
      }
    }

    // Regression: #14674
    @Test
    void aProjectionWithRidIsReadAsTheRowNotAsTheRecord() {
      // the row is read as the subquery reads it: a column the projection did not hold is null, not the stored value
      assertThat(rows(script("LET a = SELECT @rid, k FROM T; SELECT k, i AS z FROM $a ORDER BY k"))).containsExactly("1:null",
          "2:null");
      assertThat(rows(database.query("sql", "SELECT k, i AS z FROM (SELECT @rid, k FROM T) ORDER BY k"))).containsExactly("1:null",
          "2:null");
      // an excluded column stays excluded, as over the subquery
      assertThat(rows(script("LET a = SELECT *, !i FROM T; SELECT k, i AS z FROM $a ORDER BY k"))).containsExactly("1:null",
          "2:null");
      assertThat(rows(database.query("sql", "SELECT k, i AS z FROM (SELECT *, !i FROM T) ORDER BY k"))).containsExactly("1:null",
          "2:null");
    }

    // Regression: #14674
    @Test
    void mixedAndNestedCollections() {
      // records are loaded, projection rows are kept, each item on its own
      assertThat(rows(script(
          "LET r = SELECT FROM T WHERE k = 1; LET p = SELECT k, i * 10 AS z FROM T WHERE k = 2; LET a = [$r, $p]; "
              + "SELECT k, z FROM $a ORDER BY k"))).containsExactly("1:null", "2:30");
      assertThat(rows(script("LET p = SELECT k, i * 10 AS z FROM T; LET a = [$p]; SELECT k, z FROM $a ORDER BY k"))).containsExactly(
          "1:20", "2:30");
    }

    // Regression: #14674
    @Test
    void variableWithAModifier() {
      assertThat(rows(script("LET a = SELECT k, i * 10 AS z FROM T ORDER BY k; SELECT k, z FROM $a[1]"))).containsExactly("2:30");
      try (final ResultSet rs = database.query("sql",
          "SELECT k, $b AS b FROM T LET $a = (SELECT k, i * 10 AS z FROM T ORDER BY k), $b = (SELECT z FROM $a[0]) WHERE k = 1")) {
        final List<Result> b = rs.next().getProperty("b");
        assertThat(b).hasSize(1);
        assertThat(b.getFirst().<Integer>getProperty("z")).isEqualTo(20);
      }
    }

    // Regression: #14674
    @Test
    void theVariableRowsAreNotChangedByTheSelect() {
      // a per-record LET of the SELECT writes on the row it reads: it must be a row of its own, not the one $a holds
      try (final ResultSet rs = script("LET a = SELECT k FROM T; LET b = SELECT k, $q AS q FROM $a LET $q = k * 2; "
          + "SELECT k, $q AS q FROM $a ORDER BY k")) {
        while (rs.hasNext())
          assertThat(rs.next().<Object>getProperty("q")).isNull();
      }
      // nor the outer row a $parent.$current subquery reads
      try (final ResultSet rs = database.query("sql",
          "SELECT k, $d AS d FROM (SELECT k, i * 10 AS z FROM T) LET $c = (SELECT z FROM $parent.$current LET $d = 99)")) {
        int count = 0;
        while (rs.hasNext()) {
          assertThat(rs.next().<Object>getProperty("d")).isNull();
          count++;
        }
        assertThat(count).isEqualTo(2);
      }
    }

    // Regression: #14674
    @Test
    void traverseStillReadsRecords() {
      try (final ResultSet rs = script("LET a = SELECT k, i * 10 AS z FROM T; TRAVERSE out() FROM $a")) {
        assertThat(rs.hasNext()).isFalse();
      }
      try (final ResultSet rs = script("LET a = SELECT @rid, k FROM T; TRAVERSE out() FROM $a")) {
        int count = 0;
        while (rs.hasNext()) {
          assertThat(rs.next().isElement()).isTrue();
          count++;
        }
        assertThat(count).isEqualTo(2);
      }
    }

    private ResultSet script(final String script) {
      return database.command("sqlscript", script);
    }

    private static List<String> rows(final ResultSet rs) {
      final List<String> rows = new ArrayList<>();
      try (rs) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          rows.add(row.getProperty("k") + ":" + row.getProperty("z"));
        }
      }
      return rows;
    }

    private List<Integer> letZ(final String query) {
      final List<Integer> values = new ArrayList<>();
      try (final ResultSet rs = database.query("sql", query)) {
        while (rs.hasNext()) {
          final List<Result> c = rs.next().getProperty("c");
          assertThat(c).hasSize(1);
          values.add(c.getFirst().<Integer>getProperty("z"));
        }
      }
      return values;
    }
  }

  /**
   * A statement inside a FOREACH or IF body is planned when the body runs, so a variable that holds one record is already set.
   * UPDATE $r, DELETE FROM $r and SELECT FROM $r looked such a variable up as a type named "$r". A variable set before planning
   * must resolve to the same records a variable unset at plan time does.
   */
  @Nested
  class RecordVariableInBlock extends TestHelper {
    @Override
    public void beginTest() {
      database.transaction(() -> {
        database.command("sql", "CREATE DOCUMENT TYPE T");
        database.command("sql", "CREATE PROPERTY T.n INTEGER");
        database.command("sql", "INSERT INTO T SET n = 1");
        database.command("sql", "INSERT INTO T SET n = 2");
      });
    }

    // Regression: #14954
    @Test
    void updateLoopVariable() {
      script("LET t = SELECT FROM T ORDER BY n; FOREACH ($r IN $t) { UPDATE $r SET n = n + 10; }");
      assertThat(values()).containsExactly(11, 12);
    }

    // Regression: #14954
    @Test
    void deleteLoopVariable() {
      script("LET t = SELECT FROM T ORDER BY n; FOREACH ($r IN $t) { DELETE FROM $r; }");
      assertThat(values()).isEmpty();
    }

    // Regression: #14954
    @Test
    void selectFromLoopVariable() {
      assertThat(script(
          "LET t = SELECT FROM T ORDER BY n; LET s = 0; FOREACH ($r IN $t) { LET q = SELECT n FROM $r; LET s = $s + $q[0].n; } RETURN $s"))
          .containsExactly(3);
    }

    // Regression: #14954
    @Test
    void updateInsideIf() {
      script("LET t = SELECT FROM T ORDER BY n; LET r = $t[0]; IF (1 = 1) { UPDATE $r SET n = 7; }");
      assertThat(values()).containsExactly(2, 7);
    }

    // Regression: #14954
    @Test
    void projectionIsRefusedInsideABlockAsAtTopLevel() {
      // A projection row has no record to write to (issue #10336): refused the same way wherever the statement is planned
      assertThatThrownBy(() -> script("LET p = SELECT 1 AS n; IF (1 = 1) { UPDATE $p SET n = 99; }"))
          .isInstanceOf(CommandExecutionException.class).hasMessageContaining(ConvertToUpdatableResultStep.NOT_A_RECORD);
      assertThatThrownBy(() -> script("LET p = SELECT 1 AS n; UPDATE $p SET n = 99;"))
          .isInstanceOf(CommandExecutionException.class).hasMessageContaining(ConvertToUpdatableResultStep.NOT_A_RECORD);
      assertThat(values()).containsExactly(1, 2);
    }

    // Regression: #14954
    @Test
    void mapUpdatesNothingInsideABlockAsAtTopLevel() {
      script("LET m = {'n': 1}; IF (1 = 1) { UPDATE $m SET n = 99; }");
      script("LET m = {'n': 1}; UPDATE $m SET n = 99;");
      assertThat(values()).containsExactly(1, 2);
    }

    // Regression: #14954
    @Test
    void listWithoutRecordsUpdatesNothingInsideABlockAsAtTopLevel() {
      script("LET l = [1, 2]; IF (1 = 1) { UPDATE $l SET n = 99; }");
      script("LET l = [1, 2]; UPDATE $l SET n = 99;");
      assertThat(values()).containsExactly(1, 2);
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

  /**
   * A top-level statement of a SQL script is planned before the script runs, so FROM $x is resolved at run time by
   * FetchFromVariableStep, which dropped a String. A type name or a RID string must select the same records at top level as inside
   * an IF block, where the variable is already set when the statement is planned.
   */
  @Nested
  class StringVariable extends TestHelper {
    @Override
    public void beginTest() {
      database.transaction(() -> {
        database.command("sql", "CREATE DOCUMENT TYPE T");
        database.command("sql", "CREATE DOCUMENT TYPE TS EXTENDS T");
        database.command("sql", "INSERT INTO T SET n = 1");
        database.command("sql", "INSERT INTO TS SET n = 2");
      });
    }

    // Regression: #14966, #14954
    @Test
    void typeNameSelectsTheTypePolymorphically() {
      assertThat(script("LET x = 'T'; SELECT count(*) AS c FROM $x")).containsExactly(2L);
      assertThat(script("LET x = 'T'; IF (1 = 1) { LET q = SELECT count(*) AS c FROM $x; RETURN $q[0].c; }")).containsExactly(2L);
    }

    // Regression: #14966
    @Test
    void typeNameWithWhere() {
      assertThat(script("LET x = 'T'; SELECT n AS c FROM $x WHERE n = 2")).containsExactly(2);
    }

    // Regression: #14966
    @Test
    void ridString() {
      assertThat(script("LET t = SELECT FROM T WHERE n = 1; LET x = $t[0].@rid.asString(); SELECT n AS c FROM $x")).containsExactly(1);
    }

    // Regression: #14966
    @Test
    void ridStringsInAList() {
      assertThat(script(
          "LET t = SELECT FROM T ORDER BY n; LET x = [$t[0].@rid.asString(), $t[1].@rid.asString()]; SELECT n AS c FROM $x ORDER BY n"))
          .containsExactly(1, 2);
    }

    // Regression: #14966
    @Test
    void updateAndDeleteByTypeName() {
      script("LET x = 'TS'; UPDATE $x SET n = n + 10;");
      assertThat(values()).containsExactly(1, 12);

      script("LET x = 'TS'; DELETE FROM $x;");
      assertThat(values()).containsExactly(1);
    }

    // Regression: #14966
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

    // Regression: #14966
    @Test
    void unknownTypeNameFailsAsInsideABlock() {
      assertThatThrownBy(() -> script("LET x = 'Nope'; IF (1 = 1) { LET q = SELECT FROM $x; RETURN $q; }"))
          .isInstanceOf(SchemaException.class);
      assertThatThrownBy(() -> script("LET x = 'Nope'; SELECT FROM $x")).isInstanceOf(SchemaException.class);
      // a name read as a variable again must not resolve itself forever
      assertThatThrownBy(() -> script("LET x = '$x'; SELECT FROM $x")).isInstanceOf(SchemaException.class);
    }

    // Regression: #14966
    @Test
    void malformedRidStringFailsAsInsideABlock() {
      assertThatThrownBy(() -> script("LET x = '#abc'; IF (1 = 1) { LET q = SELECT FROM $x; RETURN $q; }"))
          .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("#abc");
      assertThatThrownBy(() -> script("LET x = '#abc'; SELECT FROM $x")).isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("#abc");
    }

    // Regression: #14966
    @Test
    void stringWithModifierSelectsNothingAsInsideABlock() {
      assertThat(script("LET x = ['T']; IF (1 = 1) { LET q = SELECT n AS c FROM $x[0]; RETURN $q.c; }")).isEmpty();
      assertThat(script("LET x = ['T']; SELECT n AS c FROM $x[0]")).isEmpty();
    }

    // Regression: #14966
    @Test
    void traverseKeepsIgnoringAString() {
      // TRAVERSE resolves its variable target when it runs, top level or not, and never read a String as a type or a RID
      assertThat(script("LET x = 'T'; TRAVERSE out() FROM $x")).isEmpty();
    }

    // Regression: #14966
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

    // Regression: #14966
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
}
