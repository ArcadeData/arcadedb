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
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The square bracket filter {@code l[<condition>]} kept no item of a list of plain values, because the condition answered false
 * for anything that is not a record or a map. A plain item is {@code @this}, as in {@code CONTAINS (<condition>)}.
 */
class BracketFilterTest extends TestHelper {

  @BeforeEach
  void createData() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE M");
      database.command("sql", "INSERT INTO M SET id = 1, l = ['x','y'], n = [1,2,3], b = [true,false], d = [{'n':1},{'n':2}], "
          + "nest = [[1,2],[3]], mix = [{'n':1},'x'], nul = ['x', null], m = {'k':'v'}, "
          + "dt = [date('2020-01-01','yyyy-MM-dd'), date('2024-01-01','yyyy-MM-dd')]");
    });
  }

  // Regression: #14967
  @Test
  void filtersAListOfPlainValuesOnThis() {
    assertThat(value("SELECT l[@this = 'x'] AS r FROM M")).isEqualTo(List.of("x"));
    assertThat(value("SELECT l[@this LIKE 'y%'] AS r FROM M")).isEqualTo(List.of("y"));
    assertThat(value("SELECT n[@this > 1] AS r FROM M")).isEqualTo(List.of(2, 3));
    assertThat(value("SELECT b[@this = true] AS r FROM M")).isEqualTo(List.of(true));
    assertThat(value("SELECT dt[@this > date('2022-01-01','yyyy-MM-dd')].size() AS r FROM M")).isEqualTo(1);
    assertThat(value("SELECT nest[@this.size() = 2] AS r FROM M")).isEqualTo(List.of(List.of(1, 2)));
    assertThat(value("SELECT nul[@this IS NULL].size() AS r FROM M")).isEqualTo(1);
    assertThat(value("SELECT ['a','b','c'][@this <> 'b'] AS r")).isEqualTo(List.of("a", "c"));
  }

  // Regression: #14967
  @Test
  void filtersASetAnArrayAndASubQueryColumn() {
    assertThat(value("SELECT l.asSet()[@this = 'y'] AS r FROM M")).isEqualTo(List.of("y"));
    assertThat(value("SELECT r[@this = 'x'] AS r FROM (SELECT l AS r FROM M)")).isEqualTo(List.of("x"));
    try (final ResultSet rs = database.query("sql", "SELECT :a[@this > 1] AS r", Map.of("a", new int[] { 1, 2, 3 }))) {
      assertThat((Object) rs.next().getProperty("r")).isEqualTo(List.of(2, 3));
    }
  }

  // Regression: #14967
  @Test
  void filtersInWhereAndInUpdate() {
    try (final ResultSet rs = database.query("sql", "SELECT id FROM M WHERE l[@this = 'y'].size() = 1")) {
      assertThat(rs.hasNext()).isTrue();
      assertThat(rs.next().<Integer>getProperty("id")).isEqualTo(1);
      assertThat(rs.hasNext()).isFalse();
    }
    try (final ResultSet rs = database.query("sql", "SELECT id FROM M WHERE l[@this = 'z'].size() > 0")) {
      assertThat(rs.hasNext()).isFalse();
    }
    database.transaction(() -> database.command("sql", "UPDATE M REMOVE l = l[@this = 'x']"));
    assertThat(value("SELECT l AS r FROM M")).isEqualTo(List.of("y"));
  }

  // Regression: #14967
  @Test
  void keepsRecordFilterAndIndexAccessUnchanged() {
    assertThat(value("SELECT d[n = 1].n AS r FROM M")).isEqualTo(List.of(1));
    assertThat(value("SELECT mix[n = 1].size() AS r FROM M")).isEqualTo(1);
    assertThat(value("SELECT mix[@this = 'x'] AS r FROM M")).isEqualTo(List.of("x"));
    // a plain item has no property, so a condition on a property reads null there, as CONTAINS (<condition>) reads it
    assertThat(value("SELECT mix[n IS NULL] AS r FROM M")).isEqualTo(List.of("x"));
    try (final ResultSet rs = database.query("sql", "SELECT id FROM M WHERE l CONTAINS (n IS NULL)")) {
      assertThat(rs.hasNext()).isTrue();
    }
    assertThat(value("SELECT l[0] AS r FROM M")).isEqualTo("x");
    assertThat(value("SELECT l[0..1] AS r FROM M")).isEqualTo(List.of("x"));
    assertThat(value("SELECT m['k'] AS r FROM M")).isEqualTo("v");
  }

  private Object value(final String sql) {
    try (final ResultSet rs = database.query("sql", sql)) {
      final Result row = rs.next();
      return row.getProperty("r");
    }
  }
}
