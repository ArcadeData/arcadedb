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
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for #14674: {@code SELECT ... FROM $a} kept only the RID of each item of {@code $a} and loaded the record again.
 * A projection row without {@code @rid} was dropped, and a projection row with {@code @rid} lost its computed columns. The same
 * held for {@code FROM $parent.$current} in a LET subquery over a projection.
 */
class Issue14674SelectFromVariableProjectionTest extends TestHelper {

  @Override
  protected void beginTest() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE T");
      database.command("sql", "INSERT INTO T SET k = 1, i = 2");
      database.command("sql", "INSERT INTO T SET k = 2, i = 3");
    });
  }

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

  @Test
  void parentCurrentOverAProjection() {
    assertThat(letZ("SELECT k, $c AS c FROM (SELECT k, i * 10 AS z FROM T) LET $c = (SELECT z FROM $parent.$current) ORDER BY k"))
        .containsExactly(20, 30);
    assertThat(
        letZ("SELECT k, $c AS c FROM (SELECT @rid, k, i * 10 AS z FROM T) LET $c = (SELECT z FROM $parent.$current) ORDER BY k"))
        .containsExactly(20, 30);
  }

  @Test
  void letVariableKnownWhenPlanned() {
    try (final ResultSet rs = database.query("sql",
        "SELECT k, $b AS b FROM T LET $a = (SELECT k, i * 10 AS z FROM T ORDER BY k), $b = (SELECT z FROM $a) WHERE k = 1")) {
      final List<Result> b = rs.next().getProperty("b");
      assertThat(b).hasSize(2);
      assertThat(b.getFirst().<Integer>getProperty("z")).isEqualTo(20);
    }
  }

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

  @Test
  void writesToAProjectionWithRid() {
    database.transaction(() -> database.command("sqlscript", "LET x = SELECT @rid, k FROM T WHERE k = 2; UPDATE $x SET i = 7;"));
    try (final ResultSet rs = database.query("sql", "SELECT i FROM T WHERE k = 2")) {
      assertThat(rs.next().<Integer>getProperty("i")).isEqualTo(7);
    }
    database.transaction(() -> database.command("sqlscript", "LET x = SELECT @rid, k FROM T WHERE k = 1; DELETE FROM $x;"));
    assertThat(database.countType("T", true)).isEqualTo(1L);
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
