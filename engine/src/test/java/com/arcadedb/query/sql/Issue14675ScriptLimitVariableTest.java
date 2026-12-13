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
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression test for #14675: a script plans each statement before its LET statements run, so {@code LIMIT $y} reads null while
 * the statement is planned. The filter and index sub-plans read the LIMIT then without a guard and refused the statement with
 * "Invalid value for LIMIT: null. LIMIT takes a number".
 */
class Issue14675ScriptLimitVariableTest extends TestHelper {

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

  /**
   * The other statements a script plans before its LET statements run read their LIMIT while they are planned too: MATCH, TRAVERSE
   * and UPDATE refused {@code LIMIT $y} the same way.
   */
  @Test
  void limitFromLetOnMatch() {
    assertThat(keys("LET y = 2; MATCH {type: V, as: v, where: (k > 1)} RETURN v.k AS k LIMIT $y")).hasSize(2);
    assertThat(keys("LET y = 2; MATCH {type: V, as: v, where: (k > 1)} RETURN $elements LIMIT $y")).hasSize(2);
  }

  @Test
  void limitFromLetOnTraverse() {
    assertThat(keys("LET y = 2; TRAVERSE out() FROM (SELECT FROM V WHERE k > 1) LIMIT $y")).hasSize(2);
  }

  @Test
  void limitFromLetOnUpdate() {
    database.transaction(() -> {
      try (final ResultSet updated = database.command("sqlscript", "LET y = 2; UPDATE T SET u = true WHERE k > 1 LIMIT $y")) {
        assertThat(updated.next().<Number>getProperty("count").intValue()).isEqualTo(2);
      }
    });
    assertThat(keys("SELECT k FROM T WHERE u = true")).hasSize(2);
  }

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

  @Test
  void limitFromLetWithFilter() {
    assertThat(keys("LET y = 2; SELECT k FROM T WHERE k > 1 LIMIT $y")).hasSize(2);
    assertThat(keys("LET y = 2; SELECT k FROM T WHERE k > 1 ORDER BY k LIMIT $y")).containsExactly(2, 3);
    assertThat(keys("LET y = 2; SELECT k FROM T WHERE k > 1 GROUP BY k ORDER BY k LIMIT $y")).containsExactly(2, 3);
    assertThat(keys("LET y = 2; LET r = SELECT k FROM T WHERE k > 1 ORDER BY k LIMIT $y; SELECT k FROM T WHERE k > 1 LIMIT $y; RETURN $r"))
        .containsExactly(2, 3);
  }

  @Test
  void limitFromLetWithIndexedFilter() {
    assertThat(keys("LET y = 2; SELECT k FROM I WHERE k > 1 ORDER BY k LIMIT $y")).containsExactly(2, 3);
    assertThat(keys("LET y = 1; SELECT k FROM I WHERE k = 3 OR k = 4 LIMIT $y")).hasSize(1);
  }

  @Test
  void limitWithoutFilterAndSkipStillWork() {
    assertThat(keys("LET y = 2; SELECT k FROM T LIMIT $y")).hasSize(2);
    assertThat(keys("LET y = 2; SELECT k FROM T WHERE k > 1 ORDER BY k SKIP $y")).containsExactly(4);
    assertThat(keys("SELECT k FROM T WHERE k > 1 ORDER BY k LIMIT 1")).containsExactly(2);
  }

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
