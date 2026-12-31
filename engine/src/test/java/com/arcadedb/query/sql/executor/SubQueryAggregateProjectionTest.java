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
import com.arcadedb.exception.ArcadeDBException;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13378: an uncorrelated inline sub-query combined with an aggregate in one projection item
 * ({@code sum(id) * (SELECT max(id) AS m FROM U)[0].m}) was refused with "Cannot mix aggregate and single record attribute
 * values in the same projection". The planner lifts such a sub-query into a global LET (#13179), so its value is one constant per
 * execution and can be combined with an aggregate. A sub-query lifted into a per-record LET (it reads {@code $parent} or a
 * per-record LET variable) is a per-record value and stays refused.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class SubQueryAggregateProjectionTest extends TestHelper {
  private static final int    N      = 120;
  private static final String MAX_ID = "(SELECT max(id) AS m FROM U)[0].m";

  @Override
  protected void beginTest() {
    database.getSchema().createDocumentType("T").createProperty("id", Type.INTEGER).createIndex(Schema.INDEX_TYPE.LSM_TREE, true);
    database.getSchema().createDocumentType("U");
    database.transaction(() -> {
      for (int i = 0; i < N; i++) {
        database.newDocument("T").set("id", i).set("g", i % 7).save();
        database.newDocument("U").set("id", i).set("g", i % 5).save();
      }
    });
  }

  private List<Result> run(final String sql) {
    final List<Result> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", sql)) {
      while (rs.hasNext())
        rows.add(rs.next());
    }
    return rows;
  }

  private static long sumOfGroup(final int g) {
    long sum = 0;
    for (int i = 0; i < N; i++)
      if (i % 7 == g)
        sum += i;
    return sum;
  }

  @Test
  void anAggregateTimesAnUncorrelatedSubQueryPerGroup() {
    final List<Result> rows = run("SELECT g, sum(id) * " + MAX_ID + " AS s FROM T GROUP BY g ORDER BY g");
    assertThat(rows).hasSize(7);
    for (final Result row : rows) {
      final int g = row.getProperty("g");
      assertThat(row.<Number>getProperty("s").longValue()).isEqualTo(sumOfGroup(g) * (N - 1));
    }
  }

  @Test
  void aParenthesizedAggregateAndSubQueryPerGroup() {
    final List<Result> rows = run("SELECT g, (sum(id) + " + MAX_ID + ") * 2 AS s FROM T GROUP BY g ORDER BY g");
    assertThat(rows).hasSize(7);
    for (final Result row : rows) {
      final int g = row.getProperty("g");
      assertThat(row.<Number>getProperty("s").longValue()).isEqualTo((sumOfGroup(g) + N - 1) * 2);
    }
  }

  @Test
  void anAggregateAndAnUncorrelatedSubQueryWithoutGroupBy() {
    final long total = (long) N * (N - 1) / 2;

    final List<Result> rows = run("SELECT sum(id) * " + MAX_ID + " AS s FROM T");
    assertThat(rows).hasSize(1);
    assertThat(rows.getFirst().<Number>getProperty("s").longValue()).isEqualTo(total * (N - 1));

    final List<Result> left = run("SELECT " + MAX_ID + " - count(*) AS s FROM T");
    assertThat(left).hasSize(1);
    assertThat(left.getFirst().<Number>getProperty("s").longValue()).isEqualTo(-1L);
  }

  @Test
  void aSubQueryCorrelatedThroughParentIsStillRefused() {
    assertThatThrownBy(
        () -> run("SELECT g, sum(id) * (SELECT max(id) AS m FROM U WHERE id < $parent.$current.id)[0].m AS s FROM T GROUP BY g"))
        .isInstanceOf(ArcadeDBException.class)
        .hasMessageContaining("Cannot mix aggregate");
  }

  @Test
  void aSubQueryReadingAPerRecordLetIsStillRefused() {
    assertThatThrownBy(() -> run("SELECT g, sum(id) * (SELECT max(id) AS m FROM U WHERE id < $a)[0].m AS s FROM T LET $a = id GROUP BY g"))
        .isInstanceOf(ArcadeDBException.class)
        .hasMessageContaining("Cannot mix aggregate");
  }

  @Test
  void aLiftedSubQueryAsAnIndexedRangeBoundReadsItsValue() {
    // the sub-query is now early calculated, so the index on T.id may serve the range: its bounds are read once the LET ran
    final List<Result> between = run("SELECT id FROM T WHERE id BETWEEN " + MAX_ID + " - 2 AND " + MAX_ID + " ORDER BY id");
    final List<Object> ids = new ArrayList<>();
    for (final Result row : between)
      ids.add(row.getProperty("id"));
    assertThat(ids).containsExactly(N - 3, N - 2, N - 1);

    final List<Result> max = run("SELECT max(id) AS m FROM T WHERE id < " + MAX_ID + " - 10");
    assertThat(max).hasSize(1);
    assertThat(max.getFirst().<Integer>getProperty("m")).isEqualTo(N - 12);

    final List<Result> min = run("SELECT min(id) AS m FROM T WHERE id > " + MAX_ID + " - 10");
    assertThat(min).hasSize(1);
    assertThat(min.getFirst().<Integer>getProperty("m")).isEqualTo(N - 10);
  }

  @Test
  void aCorrelatedSubQueryAsARangeBoundStillAnswersPerRow() {
    // T rows whose id lies between the U.g of the same id and 2 more: the bound differs per row
    final List<Result> rows = run(
        "SELECT id FROM T WHERE id BETWEEN (SELECT g AS m FROM U WHERE id = $parent.$current.id)[0].m AND 2 ORDER BY id");
    final List<Object> ids = new ArrayList<>();
    for (final Result row : rows)
      ids.add(row.getProperty("id"));
    assertThat(ids).containsExactly(0, 1, 2);
  }

  @Test
  void anInSubQueryReadingAPerRecordLetStillAnswersPerRow() {
    // the lifted sub-query is a per-record LET: the index on T.id must not be looked up with it before the row computed it
    final List<Result> rows = run("SELECT id FROM T LET $a = g WHERE id IN (SELECT id FROM U WHERE g = $a) ORDER BY id");
    final List<Object> expected = new ArrayList<>();
    for (int i = 0; i < N; i++)
      if (i % 5 == i % 7)
        expected.add(i);
    final List<Object> ids = new ArrayList<>();
    for (final Result row : rows)
      ids.add(row.getProperty("id"));
    assertThat(ids).isEqualTo(expected);
  }

  // Issue #15401: the explicit LET form. A LET variable the planner moves into the global LET holds one value per execution, as
  // the lifted sub-query of #13378 does, so it can be combined with an aggregate in one projection item.

  @Test
  void anAggregateTimesAGlobalLetQueryPerGroup() {
    final String sql = "SELECT g, sum(id) * $x[0].m AS s FROM T LET $x = (SELECT max(id) AS m FROM U) GROUP BY g ORDER BY g";
    // twice: the second execution is answered by the cached plan
    for (int run = 0; run < 2; run++) {
      final List<Result> rows = run(sql);
      assertThat(rows).hasSize(7);
      for (final Result row : rows) {
        final int g = row.getProperty("g");
        assertThat(row.<Number>getProperty("s").longValue()).isEqualTo(sumOfGroup(g) * (N - 1));
      }
    }
  }

  @Test
  void anAggregateTimesAGlobalLetLiteralPerGroup() {
    final List<Result> rows = run("SELECT g, sum(id) * $x AS s FROM T LET $x = 3 GROUP BY g ORDER BY g");
    assertThat(rows).hasSize(7);
    for (final Result row : rows) {
      final int g = row.getProperty("g");
      assertThat(row.<Number>getProperty("s").longValue()).isEqualTo(sumOfGroup(g) * 3);
    }
  }

  @Test
  void aParenthesizedAggregateAndGlobalLetPerGroup() {
    final List<Result> rows = run(
        "SELECT g, (sum(id) + $x[0].m) * 2 AS s FROM T LET $x = (SELECT max(id) AS m FROM U) GROUP BY g ORDER BY g");
    assertThat(rows).hasSize(7);
    for (final Result row : rows) {
      final int g = row.getProperty("g");
      assertThat(row.<Number>getProperty("s").longValue()).isEqualTo((sumOfGroup(g) + N - 1) * 2);
    }
  }

  @Test
  void anAggregateAndAGlobalLetWithoutGroupBy() {
    final long total = (long) N * (N - 1) / 2;

    final List<Result> rows = run("SELECT sum(id) * $x[0].m AS s FROM T LET $x = (SELECT max(id) AS m FROM U)");
    assertThat(rows).hasSize(1);
    assertThat(rows.getFirst().<Number>getProperty("s").longValue()).isEqualTo(total * (N - 1));

    final List<Result> left = run("SELECT $x - count(*) AS s FROM T LET $x = 5");
    assertThat(left).hasSize(1);
    assertThat(left.getFirst().<Number>getProperty("s").longValue()).isEqualTo(5L - N);
  }

  @Test
  void aGlobalLetReadingAnotherGlobalLetIsGlobalToo() {
    // $y reads only $x, which is global: $y is one value per execution as well
    final List<Result> rows = run(
        "SELECT g, sum(id) * $y AS s FROM T LET $x = (SELECT max(id) AS m FROM U), $y = $x[0].m * 2 GROUP BY g ORDER BY g");
    assertThat(rows).hasSize(7);
    for (final Result row : rows) {
      final int g = row.getProperty("g");
      assertThat(row.<Number>getProperty("s").longValue()).isEqualTo(sumOfGroup(g) * (N - 1) * 2);
    }

    // and a per-record LET reading it still sees its value on every row
    final List<Result> perRow = run("SELECT id, $z AS z FROM T LET $x = 10, $y = $x * 2, $z = id + $y WHERE id < 3 ORDER BY id");
    assertThat(perRow).hasSize(3);
    for (final Result row : perRow)
      assertThat(row.<Number>getProperty("z").intValue()).isEqualTo(row.<Integer>getProperty("id") + 20);
  }

  @Test
  void aLetReadingTheRowIsStillRefused() {
    assertThatThrownBy(() -> run("SELECT g, sum(id) * $x AS s FROM T LET $x = id GROUP BY g"))
        .isInstanceOf(ArcadeDBException.class)
        .hasMessageContaining("Cannot mix aggregate");
  }

  @Test
  void aLetReadingAPerRecordLetIsStillRefused() {
    assertThatThrownBy(() -> run("SELECT g, sum(id) * $y AS s FROM T LET $x = id, $y = $x * 2 GROUP BY g"))
        .isInstanceOf(ArcadeDBException.class)
        .hasMessageContaining("Cannot mix aggregate");
  }

  @Test
  void aLetQueryCorrelatedThroughParentIsStillRefused() {
    assertThatThrownBy(
        () -> run("SELECT g, sum(id) * $x[0].m AS s FROM T LET $x = (SELECT max(id) AS m FROM U WHERE id < $parent.$current.id) GROUP BY g"))
        .isInstanceOf(ArcadeDBException.class)
        .hasMessageContaining("Cannot mix aggregate");
  }

  @Test
  void aLetQueryReadingAPerRecordLetIsStillRefused() {
    assertThatThrownBy(
        () -> run("SELECT g, sum(id) * $x[0].m AS s FROM T LET $a = id, $x = (SELECT max(id) AS m FROM U WHERE id < $a) GROUP BY g"))
        .isInstanceOf(ArcadeDBException.class)
        .hasMessageContaining("Cannot mix aggregate");
  }
}
