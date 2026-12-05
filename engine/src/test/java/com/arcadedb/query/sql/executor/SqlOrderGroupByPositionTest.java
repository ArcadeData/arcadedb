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
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied, see the License for the specific language governing permissions and
 * limitations under the License.
 *
 * SPDX-FileCopyrightText: 2021-present Arcade Data Ltd (info@arcadedata.com)
 * SPDX-License-Identifier: Apache-2.0
 */
package com.arcadedb.query.sql.executor;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.CommandExecutionException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * An integer literal in ORDER BY or GROUP BY is a position in the select list, as in SQL-92. It was a constant key: {@code ORDER BY 1}
 * returned the rows in storage order and {@code GROUP BY 1} put every row in one group, silently, for every BI tool, ORM and dbt model
 * that writes {@code GROUP BY 1 ORDER BY 1}.
 */
class SqlOrderGroupByPositionTest extends TestHelper {

  @BeforeEach
  void load() {
    database.getSchema().createDocumentType("T");
    database.transaction(() -> {
      database.newDocument("T").set("id", 0).set("a", 3).set("b", "x").save();
      database.newDocument("T").set("id", 1).set("a", 1).set("b", "y").save();
      database.newDocument("T").set("id", 2).set("a", 2).set("b", "z").save();
      database.newDocument("T").set("id", 3).set("b", "w").save();
      database.newDocument("T").set("id", 4).set("a", 1).set("b", "v").save();
      database.newDocument("T").set("id", 5).set("a", 2).set("b", "u").save();
    });
  }

  private List<List<Object>> rows(final String sql, final String... columns) {
    final List<List<Object>> out = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", sql)) {
      while (rs.hasNext()) {
        final Result r = rs.next();
        final List<Object> row = new ArrayList<>();
        for (final String c : columns) {
          final Object v = r.<Object>getProperty(c);
          // INTEGER, LONG and the widths an aggregate answers compare as one number
          row.add(v instanceof Number n && !(v instanceof Double) ? (Object) n.longValue() : v);
        }
        out.add(row);
      }
    }
    return out;
  }

  @Test
  void orderByPositionSortsByThatColumn() {
    assertThat(rows("select a, b from T order by 1, 2", "a", "b")).containsExactly(
        java.util.Arrays.asList(null, "w"), List.of(1L, "v"), List.of(1L, "y"), List.of(2L, "u"), List.of(2L, "z"), List.of(3L, "x"));
    assertThat(rows("select a, b from T order by 2 desc", "b")).extracting(r -> r.get(0))
        .containsExactly("z", "y", "x", "w", "v", "u");
    assertThat(rows("select a, b from T order by 1 desc, 2", "a", "b")).containsExactly(
        List.of(3L, "x"), List.of(2L, "u"), List.of(2L, "z"), List.of(1L, "v"), List.of(1L, "y"), java.util.Arrays.asList(null, "w"));
  }

  @Test
  void orderByPositionAnswersWhatOrderByTheColumnNameAnswers() {
    assertThat(rows("select b, a from T order by 2, 1", "b", "a")).isEqualTo(rows("select b, a from T order by a, b", "b", "a"));
    assertThat(rows("select a as x, b as y from T order by 2 desc", "x", "y")).isEqualTo(rows("select a as x, b as y from T order by y desc", "x", "y"));
  }

  @Test
  void groupByPositionGroupsByThatColumn() {
    assertThat(rows("select a, count(*) as c from T group by 1 order by 1", "a", "c")).containsExactly(
        java.util.Arrays.asList(null, 1L), List.of(1L, 2L), List.of(2L, 2L), List.of(3L, 1L));
    assertThat(rows("select a, b, count(*) as c from T group by 1, 2 order by 1, 2", "a", "b", "c")).hasSize(6);
  }

  @Test
  void anExpressionColumnAndAnAggregateOrderedByPosition() {
    assertThat(rows("select a % 2 as k, count(*) as c from T group by 1 order by 2 desc, 1", "k", "c")).containsExactly(
        List.of(1L, 3L), List.of(0L, 2L), java.util.Arrays.asList(null, 1L));
    assertThat(rows("select a, sum(id) as s from T group by 1 order by 2 desc", "a", "s")).containsExactly(
        List.of(2L, 7L), List.of(1L, 5L), java.util.Arrays.asList(null, 3L), List.of(3L, 0L));
    assertThat(rows("select a + 1, count(*) as c from T group by 1 order by 1", "c")).extracting(r -> r.get(0))
        .containsExactly(1L, 2L, 2L, 1L);
  }

  @Test
  void aDistinctAndASubqueryHonourThePosition() {
    assertThat(rows("select distinct a from T order by 1 desc", "a")).extracting(r -> r.get(0))
        .containsExactly(3L, 2L, 1L, null);
    assertThat(rows("select x from (select a as x from T where a is not null order by 1 limit 2)", "x")).extracting(r -> r.get(0))
        .containsExactly(1L, 1L);
  }

  @Test
  void theSameStatementAnswersTheSameTwice() {
    final String sql = "select a, count(*) as c from T group by 1 order by 2 desc, 1";
    assertThat(rows(sql, "a", "c")).isEqualTo(rows(sql, "a", "c")).hasSize(4);
  }

  @Test
  void aPositionOutsideTheSelectListIsRefused() {
    assertThatThrownBy(() -> rows("select a, b from T order by 3", "a")).isInstanceOf(CommandExecutionException.class)
        .hasMessageContaining("ORDER BY position 3").hasMessageContaining("2 columns");
    assertThatThrownBy(() -> rows("select a, b from T order by 0", "a")).isInstanceOf(CommandExecutionException.class)
        .hasMessageContaining("ORDER BY position 0");
    assertThatThrownBy(() -> rows("select a, count(*) from T group by 5", "a")).isInstanceOf(CommandExecutionException.class)
        .hasMessageContaining("GROUP BY position 5");
  }

  @Test
  void aPositionWithoutAnExplicitSelectListIsRefused() {
    assertThatThrownBy(() -> rows("select from T order by 1", "a")).isInstanceOf(CommandExecutionException.class)
        .hasMessageContaining("explicit select list");
    assertThatThrownBy(() -> rows("select * from T order by 1", "a")).isInstanceOf(CommandExecutionException.class)
        .hasMessageContaining("explicit select list");
  }

  @Test
  void aGroupByPositionOfAnAggregateIsRefused() {
    assertThatThrownBy(() -> rows("select count(*) as c from T group by 1", "c")).isInstanceOf(CommandExecutionException.class)
        .hasMessageContaining("aggregate");
  }
}
