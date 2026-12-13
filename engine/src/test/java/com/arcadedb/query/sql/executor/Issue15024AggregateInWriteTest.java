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
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for https://github.com/ArcadeData/arcadedb/issues/15024
 * <p>
 * An aggregate outside an aggregation (an INSERT or UPDATE SET value) answered its per-row step, which for median(),
 * percentile(), variance(), stddev() and concat() only accumulates, so null was stored. It now answers what the same call
 * answers in a SELECT without FROM.
 */
class Issue15024AggregateInWriteTest extends TestHelper {
  @Override
  protected void beginTest() {
    database.transaction(() -> database.command("sql", "CREATE DOCUMENT TYPE D"));
  }

  @Test
  void anAggregateInAWriteStoresTheValueSelectWithoutFromAnswers() {
    assertThat(insert("median([1, 2, 3])")).isEqualTo(2.0);
    assertThat(insert("percentile([1, 2, 3], 0.5)")).isEqualTo(2.0);
    // the SAMPLE variance and standard deviation of 1, 2, 3: sum((x - 2)^2) / (n - 1) = 2 / 2
    assertThat(insert("variance([1, 2, 3])")).isEqualTo(1.0);
    assertThat(insert("stddev([1, 2, 3])")).isEqualTo(1.0);
    assertThat(insert("concat('a')")).isEqualTo("a");

    // the five above stored null; the others already stored their value and must keep storing the same one
    for (final String function : List.of("median([1, 2, 3])", "percentile([1, 2, 3], 0.5, 1.0)", "variance([1, 2, 3])",
        "stddev([1, 2, 3])", "concat('a')", "sum(5)", "sum(1, 2)", "count(*)", "avg([1, 2, 3])", "min([3, 1])", "max(3, 1)",
        "mode([1, 1, 2])", "list(1)")) {
      final Object selected = select(function);
      assertThat(selected).as("SELECT " + function).isNotNull();
      assertThat(insert(function)).as("INSERT " + function).isEqualTo(selected);
    }
  }

  @Test
  void anAggregateInAnUpdateStoresItsValue() {
    database.transaction(() -> {
      database.command("sql", "INSERT INTO D SET id = 1").close();
      database.command("sql", "UPDATE D SET w = median([4, 5, 6])").close();
    });
    try (final ResultSet rs = database.query("sql", "SELECT w FROM D WHERE id = 1")) {
      assertThat(rs.next().<Object>getProperty("w")).isEqualTo(5.0);
    }
  }

  @Test
  void anAggregateOutsideAnAggregationInAReadAnswersItsValue() {
    database.transaction(() -> database.command("sql", "INSERT INTO D SET id = 1").close());

    // the same evaluation path, reached by a per-row LET and by a condition, answered null as well
    try (final ResultSet rs = database.query("sql", "SELECT $m AS m FROM D LET $m = median([1, 2, 3])")) {
      assertThat(rs.next().<Object>getProperty("m")).isEqualTo(2.0);
    }
    try (final ResultSet rs = database.query("sql", "SELECT id FROM D WHERE percentile([1, 2, 3], 0.5) = 2")) {
      assertThat(rs.hasNext()).isTrue();
      assertThat(rs.next().<Integer>getProperty("id")).isEqualTo(1);
    }
  }

  private Object select(final String function) {
    try (final ResultSet rs = database.query("sql", "SELECT " + function + " AS v")) {
      return rs.next().getProperty("v");
    }
  }

  private Object insert(final String function) {
    final Object[] stored = new Object[1];
    database.transaction(() -> {
      try (final ResultSet rs = database.command("sql", "INSERT INTO D SET v = " + function)) {
        stored[0] = rs.next().getProperty("v");
      }
    });
    return stored[0];
  }
}
