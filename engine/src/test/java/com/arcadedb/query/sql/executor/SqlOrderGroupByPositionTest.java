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
import com.arcadedb.database.RID;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * An integer literal in ORDER BY or GROUP BY is a position in the select list, as in SQL-92. It was a constant key: {@code ORDER BY 1}
 * returned the rows in storage order and {@code GROUP BY 1} put every row in one group, silently, for every BI tool, ORM and dbt model
 * that writes {@code GROUP BY 1 ORDER BY 1} (issue #14590).
 */
class SqlOrderGroupByPositionTest extends TestHelper {

  @BeforeEach
  void load() {
    database.getSchema().createDocumentType("T");
    database.transaction(() -> {
      database.newDocument("T").set("id", 0).set("a", 3).set("b", "x").set("e", Map.of("k", 5)).save();
      database.newDocument("T").set("id", 1).set("a", 1).set("b", "y").set("e", Map.of("k", 1)).save();
      database.newDocument("T").set("id", 2).set("a", 2).set("b", "z").set("e", Map.of("k", 4)).save();
      database.newDocument("T").set("id", 3).set("b", "w").set("e", Map.of("k", 0)).save();
      database.newDocument("T").set("id", 4).set("a", 1).set("b", "v").set("e", Map.of("k", 3)).save();
      database.newDocument("T").set("id", 5).set("a", 2).set("b", "u").set("e", Map.of("k", 2)).save();
    });
  }

  private List<List<Object>> rows(final String sql, final String... columns) {
    return rowsOf(database.query("sql", sql), columns);
  }

  private static List<List<Object>> rowsOf(final ResultSet resultSet, final String... columns) {
    final List<List<Object>> out = new ArrayList<>();
    try (final ResultSet rs = resultSet) {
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

  private List<Object> column(final String sql, final String column) {
    final List<Object> out = new ArrayList<>();
    for (final List<Object> row : rows(sql, column))
      out.add(row.getFirst());
    return out;
  }

  @Test
  void orderByPositionSortsByThatColumn() {
    assertThat(rows("select a, b from T order by 1, 2", "a", "b")).containsExactly(
        Arrays.asList(null, "w"), List.of(1L, "v"), List.of(1L, "y"), List.of(2L, "u"), List.of(2L, "z"), List.of(3L, "x"));
    assertThat(column("select a, b from T order by 2 desc", "b")).containsExactly("z", "y", "x", "w", "v", "u");
    assertThat(rows("select a, b from T order by 1 desc, 2", "a", "b")).containsExactly(
        List.of(3L, "x"), List.of(2L, "u"), List.of(2L, "z"), List.of(1L, "v"), List.of(1L, "y"), Arrays.asList(null, "w"));
  }

  @Test
  void orderByPositionAnswersWhatOrderByTheColumnNameAnswers() {
    assertThat(rows("select b, a from T order by 2, 1", "b", "a")).isEqualTo(rows("select b, a from T order by a, b", "b", "a"));
    assertThat(rows("select a as x, b as y from T order by 2 desc", "x", "y")).isEqualTo(
        rows("select a as x, b as y from T order by y desc", "x", "y"));
  }

  /** The column a position names is the one the projection writes, also under a generated alias. */
  @Test
  void aFunctionCallAndANestedPropertyWithoutAliasAreSortedByTheirColumn() {
    assertThat(column("select e.k, id from T order by 1", "id")).containsExactly(3L, 1L, 5L, 4L, 2L, 0L);
    assertThat(column("select e.k, id from T order by 1 desc", "id")).containsExactly(0L, 2L, 4L, 5L, 1L, 3L);
    assertThat(column("select b, max(id) from T group by 1 order by 2 desc", "b")).containsExactly("u", "v", "w", "z", "y", "x");
    assertThat(column("select b, abs(id - 10) from T order by 2", "b")).containsExactly("u", "v", "w", "z", "y", "x");
  }

  /** {@code @rid} and {@code @type} are read as record attributes, as {@code ORDER BY @rid} is. */
  @Test
  void aRecordAttributeColumnIsSortedLikeTheAttribute() {
    // the RIDs in descending order, whatever buckets the records went to
    final List<RID> rids = new ArrayList<>();
    for (final List<Object> row : rows("select @rid from T", "@rid"))
      rids.add((RID) row.getFirst());
    rids.sort(Comparator.reverseOrder());

    assertThat(column("select @rid, b from T order by 1 desc", "@rid")).isEqualTo(rids);
    assertThat(column("select @rid as r, b from T order by 1 desc", "r")).isEqualTo(rids);
    assertThat(column("select b, @rid from T order by 2 desc", "b")).isEqualTo(column("select b, @rid from T order by @rid desc", "b"));
    assertThat(column("select @type, b from T order by 1, 2", "b")).containsExactly("u", "v", "w", "x", "y", "z");
  }

  /** An index on the property may serve the sort, and must give the order the position asks for, with and without a LIMIT. */
  @Test
  void anIndexedColumnOrderedByPosition() {
    final DocumentType type = database.getSchema().getType("T");
    type.createProperty("id", Type.INTEGER);
    type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "id");

    assertThat(column("select id, b from T order by 1 desc", "id")).containsExactly(5L, 4L, 3L, 2L, 1L, 0L);
    assertThat(column("select id, b from T order by 1 desc limit 2", "id")).containsExactly(5L, 4L);
    assertThat(column("select id, b from T order by 1 limit 3", "id")).containsExactly(0L, 1L, 2L);
    assertThat(column("select b, id from T where id > 1 order by 2 desc", "id")).containsExactly(5L, 4L, 3L, 2L);
    // the position is the projected column, not the indexed property that shares the alias
    assertThat(column("select b as id from T order by 1", "id")).containsExactly("u", "v", "w", "x", "y", "z");
  }

  @Test
  void groupByPositionGroupsByThatColumn() {
    assertThat(rows("select a, count(*) as c from T group by 1 order by 1", "a", "c")).containsExactly(
        Arrays.asList(null, 1L), List.of(1L, 2L), List.of(2L, 2L), List.of(3L, 1L));
    assertThat(rows("select a, b, count(*) as c from T group by 1, 2 order by 1, 2", "a", "b", "c")).hasSize(6);
  }

  @Test
  void anExpressionColumnAndAnAggregateOrderedByPosition() {
    assertThat(rows("select a % 2 as k, count(*) as c from T group by 1 order by 2 desc, 1", "k", "c")).containsExactly(
        List.of(1L, 3L), List.of(0L, 2L), Arrays.asList(null, 1L));
    assertThat(rows("select a, sum(id) as s from T group by 1 order by 2 desc", "a", "s")).containsExactly(
        List.of(2L, 7L), List.of(1L, 5L), Arrays.asList(null, 3L), List.of(3L, 0L));
    assertThat(column("select a + 1, count(*) as c from T group by 1 order by 1", "c")).containsExactly(1L, 2L, 2L, 1L);
  }

  @Test
  void aDistinctAndASubqueryHonourThePosition() {
    assertThat(column("select distinct a from T order by 1 desc", "a")).containsExactly(3L, 2L, 1L, null);
    assertThat(column("select x from (select a as x from T where a is not null order by 1 limit 2)", "x")).containsExactly(1L, 1L);
  }

  @Test
  void theSameStatementAnswersTheSameTwice() {
    final String sql = "select a, count(*) as c from T group by 1 order by 2 desc, 1";
    assertThat(rows(sql, "a", "c")).isEqualTo(rows(sql, "a", "c")).hasSize(4);
  }

  /** The cached statement keeps what was written: a parameterized statement answers each execution by its own arguments. */
  @Test
  void aParameterizedStatementReusedFromTheCache() {
    final String sql = "select id, b from T where id >= ? order by 2 desc";
    assertThat(rowsOf(database.query("sql", sql, 0), "b")).hasSize(6).first().isEqualTo(List.of("z"));
    assertThat(rowsOf(database.query("sql", sql, 3), "b")).containsExactly(List.of("w"), List.of("v"), List.of("u"));
    assertThat(rowsOf(database.query("sql", sql, 0), "id")).extracting(r -> r.getFirst()).containsExactly(2L, 1L, 0L, 3L, 4L, 5L);
  }

  /** Only a bare integer literal is a position: a parameter, a parenthesized or a computed number stay constant keys. */
  @Test
  void onlyABareIntegerIsAPosition() {
    assertThat(rowsOf(database.query("sql", "select a, b from T order by ?", 7), "b")).hasSize(6);
    assertThat(rows("select a, b from T order by (1)", "b")).hasSize(6);
    assertThat(rows("select a, b from T order by 1 + 1", "b")).hasSize(6);
    assertThat(rows("select a, b from T order by 'b'", "b")).hasSize(6);
  }

  /** A negative position is outside the list, as PostgreSQL answers {@code ORDER BY -1}. */
  @Test
  void aNegativePositionIsRefused() {
    assertThatThrownBy(() -> rows("select a, b from T order by -1", "a")).isInstanceOf(CommandExecutionException.class)
        .hasMessageContaining("ORDER BY position -1");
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
    assertThatThrownBy(() -> rows("select *, a from T order by 2", "a")).isInstanceOf(CommandExecutionException.class)
        .hasMessageContaining("explicit select list");
    // the row merges the record's properties with the other columns: no position is countable, the first one included
    assertThatThrownBy(() -> rows("select a, * from T order by 1", "a")).isInstanceOf(CommandExecutionException.class)
        .hasMessageContaining("explicit select list");
    assertThatThrownBy(() -> rows("select a, *, count(*) from T group by 1", "a")).isInstanceOf(CommandExecutionException.class)
        .hasMessageContaining("explicit select list");
    // only exclusions is every property but those
    assertThatThrownBy(() -> rows("select !id from T order by 1", "a")).isInstanceOf(CommandExecutionException.class)
        .hasMessageContaining("explicit select list");
  }

  /** An excluded item ({@code !name}) writes no column, so it is not counted. */
  @Test
  void anExcludedItemIsNotAPosition() {
    assertThat(column("select !id, b, a from T order by 1 desc", "b")).containsExactly("z", "y", "x", "w", "v", "u");
    assertThat(column("select b, !id, a from T order by 2 desc, 1", "b")).containsExactly("x", "u", "z", "v", "y", "w");
    assertThatThrownBy(() -> rows("select b, !id from T order by 2", "b")).isInstanceOf(CommandExecutionException.class)
        .hasMessageContaining("1 columns");
  }

  /** An expand() returns the expanded records, which have no column the position could name. */
  @Test
  void aPositionOfAnExpandIsRefused() {
    assertThatThrownBy(() -> rows("select expand(e) from T order by 1", "k")).isInstanceOf(CommandExecutionException.class)
        .hasMessageContaining("expand()");
  }

  @Test
  void aGroupByPositionOfAnAggregateIsRefused() {
    assertThatThrownBy(() -> rows("select count(*) as c from T group by 1", "c")).isInstanceOf(CommandExecutionException.class)
        .hasMessageContaining("aggregate");
  }

  /** MATCH RETURN shares the rule: its RETURN is the select list. */
  @Test
  void aMatchReturnHonoursThePosition() {
    database.getSchema().createVertexType("V");
    database.transaction(() -> {
      for (int i = 0; i < 6; i++)
        database.newVertex("V").set("n", i).set("g", i % 3).save();
    });
    assertThat(column("match {type: V, as: v} return v.n as n, v.g as g order by 1 desc", "n")).containsExactly(5L, 4L, 3L, 2L, 1L, 0L);
    assertThat(column("match {type: V, as: v} return v.g as g, v.n as n order by 1, 2 desc", "n")).containsExactly(3L, 0L, 4L, 1L, 5L, 2L);
    assertThat(rows("match {type: V, as: v} return v.g as g, count(*) as c group by 1 order by 1", "g", "c")).containsExactly(
        List.of(0L, 2L), List.of(1L, 2L), List.of(2L, 2L));
    assertThatThrownBy(() -> rows("match {type: V, as: v} return v.n as n order by 2", "n")).isInstanceOf(CommandExecutionException.class)
        .hasMessageContaining("ORDER BY position 2");
    assertThatThrownBy(() -> rows("match {type: V, as: v} return $elements order by 1", "n")).isInstanceOf(
        CommandExecutionException.class).hasMessageContaining("explicit select list");
  }
}
