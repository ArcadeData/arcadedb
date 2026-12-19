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
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * When a SQL script plans its statements, and what a statement planned before the script runs may read.
 */
class ScriptStatementPlanningTest {

  /**
   * A script planned each statement before its LET statements ran, so {@code LIMIT $y} read null while the statement was planned.
   * The filter and index sub-plans read the LIMIT then without a guard and refused the statement with "Invalid value for LIMIT:
   * null. LIMIT takes a number".
   */
  @Nested
  class LimitFromLetVariable extends TestHelper {
    @Override
    protected void beginTest() {
      database.transaction(() -> {
        database.command("sql", "CREATE DOCUMENT TYPE T");
        database.command("sql", "CREATE DOCUMENT TYPE I");
        database.command("sql", "CREATE PROPERTY I.k INTEGER");
        database.command("sql", "CREATE INDEX ON I (k) NOTUNIQUE");
        database.command("sql", "CREATE VERTEX TYPE V");
        for (int k = 1; k <= 4; k++) {
          database.command("sql", "INSERT INTO T SET k = ?", k);
          database.command("sql", "INSERT INTO I SET k = ?", k);
          database.command("sql", "CREATE VERTEX V SET k = ?", k);
        }
      });
    }

    // Regression: #14675
    /**
     * The other statements a script plans before its LET statements run read their LIMIT while they are planned too: MATCH, TRAVERSE
     * and UPDATE refused {@code LIMIT $y} the same way.
     */
    @Test
    void limitFromLetOnMatch() {
      assertThat(keys("LET y = 2; MATCH {type: V, as: v, where: (k > 1)} RETURN v.k AS k LIMIT $y")).hasSize(2);
      assertThat(keys("LET y = 2; MATCH {type: V, as: v, where: (k > 1)} RETURN $elements LIMIT $y")).hasSize(2);
    }

    // Regression: #14675
    @Test
    void limitFromLetOnTraverse() {
      assertThat(keys("LET y = 2; TRAVERSE out() FROM (SELECT FROM V WHERE k > 1) LIMIT $y")).hasSize(2);
    }

    // Regression: #14675
    @Test
    void limitFromLetOnUpdate() {
      database.transaction(() -> {
        try (final ResultSet updated = database.command("sqlscript", "LET y = 2; UPDATE T SET u = true WHERE k > 1 LIMIT $y")) {
          assertThat(updated.next().<Number>getProperty("count").intValue()).isEqualTo(2);
        }
      });
      assertThat(keys("SELECT k FROM T WHERE u = true")).hasSize(2);
    }

    // Regression: #14675
    /** A DELETE whose WHERE holds a $parent sub-query reads its records first, bounded by the LIMIT it reads while planned. */
    @Test
    void limitFromLetOnDeleteWithCorrelatedSubQuery() {
      database.transaction(() -> {
        try (final ResultSet deleted = database.command("sqlscript",
            "LET y = 1; DELETE FROM T WHERE (SELECT count(*) AS c FROM T WHERE k < $parent.$current.k).c[0] < 2 LIMIT $y")) {
          assertThat(deleted.next().<Number>getProperty("count").intValue()).isEqualTo(1);
        }
      });
      assertThat(keys("SELECT k FROM T")).hasSize(3);
    }

    // Regression: #14675
    @Test
    void limitFromLetWithFilter() {
      assertThat(keys("LET y = 2; SELECT k FROM T WHERE k > 1 LIMIT $y")).hasSize(2);
      assertThat(keys("LET y = 2; SELECT k FROM T WHERE k > 1 ORDER BY k LIMIT $y")).containsExactly(2, 3);
      assertThat(keys("LET y = 2; SELECT k FROM T WHERE k > 1 GROUP BY k ORDER BY k LIMIT $y")).containsExactly(2, 3);
      assertThat(keys("LET y = 2; LET r = SELECT k FROM T WHERE k > 1 ORDER BY k LIMIT $y; SELECT k FROM T WHERE k > 1 LIMIT $y; RETURN $r"))
          .containsExactly(2, 3);
    }

    // Regression: #14675
    @Test
    void limitFromLetWithIndexedFilter() {
      assertThat(keys("LET y = 2; SELECT k FROM I WHERE k > 1 ORDER BY k LIMIT $y")).containsExactly(2, 3);
      assertThat(keys("LET y = 1; SELECT k FROM I WHERE k = 3 OR k = 4 LIMIT $y")).hasSize(1);
    }

    // Regression: #14675
    @Test
    void limitWithoutFilterAndSkipStillWork() {
      assertThat(keys("LET y = 2; SELECT k FROM T LIMIT $y")).hasSize(2);
      assertThat(keys("LET y = 2; SELECT k FROM T WHERE k > 1 ORDER BY k SKIP $y")).containsExactly(4);
      assertThat(keys("SELECT k FROM T WHERE k > 1 ORDER BY k LIMIT 1")).containsExactly(2);
    }

    // Regression: #14675
    /** The planner only stops asking for the value: a LIMIT that is not a number when the statement runs is still refused. */
    @Test
    void limitThatIsNotANumberIsStillRefusedAtRunTime() {
      assertThatThrownBy(() -> keys("LET y = 'x'; SELECT k FROM T WHERE k > 1 LIMIT $y"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("Invalid value for LIMIT: x");
      assertThatThrownBy(() -> keys("LET y = 'x'; MATCH {type: V, as: v} RETURN v.k AS k LIMIT $y"))
          .isInstanceOf(TypeMismatchException.class)
          .hasMessageContaining("Invalid value for LIMIT: x");
    }

    private List<Integer> keys(final String script) {
      final List<Integer> keys = new ArrayList<>();
      try (final ResultSet rs = database.command("sqlscript", script)) {
        while (rs.hasNext())
          keys.add(rs.next().<Number>getProperty("k").intValue());
      }
      return keys;
    }
  }

  /**
   * A script planned every top-level statement before the first one ran, so a statement after a schema change in the same script was
   * planned against the schema the script started from. It missed the rows of a sub type or a bucket created before it, did not find
   * a type created before it, and read an index dropped before it. Each statement is now planned when the script reaches it, as the
   * same statement sent on its own is.
   */
  @Nested
  class PlannedWhenReached extends TestHelper {
    @BeforeEach
    void createSchema() {
      database.command("sql", "CREATE DOCUMENT TYPE T");
      database.command("sql", "CREATE PROPERTY T.k INTEGER");
      database.command("sql", "CREATE INDEX ON T (k) NOTUNIQUE");
      database.transaction(() -> database.command("sql", "INSERT INTO T SET k = 1"));
    }

    // Regression: #14779
    @Test
    void selectAfterCreatingASubTypeReadsItsRows() {
      assertThat(column("CREATE DOCUMENT TYPE TS EXTENDS T; INSERT INTO TS SET k = 9; SELECT k FROM T ORDER BY k;", "k"))
          .containsExactly(1, 9);
    }

    // Regression: #14779
    @Test
    void selectAfterAddingABucketToTheTypeReadsItsRows() {
      assertThat(column("CREATE BUCKET b2; ALTER TYPE T BUCKET +b2; INSERT INTO T BUCKET b2 SET k = 20; SELECT k FROM T ORDER BY k;",
          "k")).containsExactly(1, 20);
    }

    // Regression: #14779
    @Test
    void insertAndSelectOnATypeCreatedByTheScript() {
      assertThat(column("CREATE DOCUMENT TYPE X; INSERT INTO X SET a = 1; SELECT a FROM X;", "a")).containsExactly(1);
    }

    // Regression: #15426. UPDATE and DELETE have planners of their own, which resolve the target type as the SELECT one does
    @Test
    void selectUpdateAndDeleteOnAVertexTypeCreatedByTheScript() {
      final String prefix = "CREATE VERTEX TYPE %1$s; CREATE PROPERTY %1$s.v INTEGER; CREATE VERTEX %1$s SET v = 1; ";

      assertThat(column(prefix.formatted("V_SEL") + "SELECT v FROM V_SEL;", "v")).containsExactly(1);

      assertThat(column(prefix.formatted("V_UPD") + "UPDATE V_UPD SET v = 2 WHERE v = 1;", "count")).containsExactly(1L);
      assertThat(column("SELECT v FROM V_UPD", "v")).containsExactly(2);

      assertThat(column(prefix.formatted("V_DEL") + "DELETE FROM V_DEL WHERE v = 1;", "count")).containsExactly(1L);
      assertThat(column("SELECT count() AS c FROM V_DEL", "c")).containsExactly(0L);
    }

    // Regression: #14779
    @Test
    void selectAfterDroppingTheIndexItWouldRead() {
      assertThat(column("DROP INDEX `T[k]`; SELECT k FROM T WHERE k = 1;", "k")).containsExactly(1);
    }

    // Regression: #14779
    @Test
    void updateAfterDroppingTheIndexItWouldRead() {
      assertThat(column("DROP INDEX `T[k]`; UPDATE T SET z = 1 WHERE k = 1; SELECT z FROM T WHERE k = 1;", "z")).containsExactly(1);
    }

    // Regression: #14779
    @Test
    void dropTypeAndCreateItAgain() {
      assertThat(column("DROP TYPE T UNSAFE; CREATE DOCUMENT TYPE T; INSERT INTO T SET k = 5; SELECT k FROM T;", "k")).containsExactly(5);
    }

    // Regression: #14779
    @Test
    void statementsOfABeginCommitBlock() {
      assertThat(column("CREATE DOCUMENT TYPE TS EXTENDS T; BEGIN; INSERT INTO TS SET k = 9; COMMIT; SELECT k FROM T ORDER BY k;", "k"))
          .containsExactly(1, 9);
      assertThat(column("CREATE DOCUMENT TYPE Y; BEGIN; INSERT INTO Y SET a = 2; COMMIT; SELECT a FROM Y;", "a")).containsExactly(2);
    }

    // Regression: #14779
    @Test
    void statementsOfACommitRetryBlock() {
      assertThat(column("CREATE DOCUMENT TYPE Y; BEGIN; INSERT INTO Y SET a = 3; COMMIT RETRY 3; SELECT a FROM Y;", "a"))
          .containsExactly(3);
    }

    // Regression: #14779
    @Test
    void statementsOfAnIfBody() {
      assertThat(column("IF (1 = 1) { CREATE DOCUMENT TYPE Y; INSERT INTO Y SET a = 4; SELECT a FROM Y; } RETURN 1;", "value"))
          .containsExactly(1);
      assertThat(column("SELECT a FROM Y", "a")).containsExactly(4);
    }

    // Regression: #14779
    @Test
    void statementsOfALoopBody() {
      assertThat(column("FOREACH ($i IN [1]) { CREATE DOCUMENT TYPE W; INSERT INTO W SET i = $i; SELECT FROM W; } SELECT i FROM W;", "i"))
          .containsExactly(1);
      assertThat(column(
          "LET $i = 0; WHILE ($i < 1) { CREATE DOCUMENT TYPE W2; INSERT INTO W2 SET i = $i; SELECT FROM W2; LET $i = $i + 1; } SELECT i FROM W2;",
          "i")).containsExactly(0);
    }

    // Regression: #14779
    @Test
    void aLoopBodyWithAPositionalParameterIsPlannedWhenReached() {
      // A WHILE body line with '?' is planned without the plan cache, now when the loop reaches it
      database.transaction(() -> database.command("sqlscript",
          "LET $i = 0; WHILE ($i < 2) { CREATE DOCUMENT TYPE P IF NOT EXISTS; INSERT INTO P SET a = ?; LET $i = $i + 1; }", 42).close());
      assertThat(column("SELECT a FROM P", "a")).containsExactly(42, 42);
    }

    // Regression: #14779
    @Test
    void aStatementAfterTheReturnIsNeverPlanned() {
      assertThat(column("SELECT 1 AS x; RETURN 2; SELECT FROM NoSuchType;", "value")).containsExactly(2);
    }

    // Regression: #14779
    @Test
    void aLetIsStillReadByTheStatementsAfterIt() {
      assertThat(column("LET $v = 1; SELECT k FROM T WHERE k = $v;", "k")).containsExactly(1);
    }

    // Regression: #14779
    @Test
    void everyVariableOfAMultiVariableLetIsReadAsAScriptVariable() {
      // Every variable of the LET is read by the statements after it, not only the first one (issue #14045)
      assertThat(column("LET $a = 0, $b = 1; SELECT k FROM T WHERE k = $b;", "k")).containsExactly(1);
      assertThat(column("LET $a = 1, $b = 2; INSERT INTO T SET k = $b; SELECT k FROM T ORDER BY k;", "k")).containsExactly(1, 2);
    }

    // Regression: #14779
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

    // Regression: #14779
    @Test
    void aLetInsideACommitRetryBlockIsReadInsideTheBlockAndItsValueIsKeptAsBefore() {
      assertThat(column("BEGIN; LET $v = 1; INSERT INTO T SET k = $v + 10; COMMIT RETRY 3; SELECT k FROM T WHERE k = 11;", "k"))
          .containsExactly(11);
      // A variable the script declared before the block is assigned by the LET inside it, and read after it
      assertThat(column("LET $v = 0; BEGIN; LET $v = 7; COMMIT RETRY 3; RETURN $v;", "value")).containsExactly(7);
    }

    // Regression: #14779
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
}
