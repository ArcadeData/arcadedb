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
package com.arcadedb.function.sql.math;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for issue #14871: {@code min()} and {@code max()} with one argument whose text mentions {@code $current}
 * were not aggregated, so the query returned one row per record. A LET expression stays per record.
 */
class SQLFunctionMinMaxCurrentAggregateTest extends TestHelper {

  @BeforeEach
  void createData() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE P");
      database.command("sql", "CREATE DOCUMENT TYPE C");
      database.command("sql", "INSERT INTO P CONTENT [{\"k\":1,\"a\":5,\"g\":\"a\"},{\"k\":2,\"a\":1,\"g\":\"a\"},{\"k\":3,\"a\":7,\"g\":\"b\"}]");
      database.command("sql", "INSERT INTO C CONTENT [{\"pk\":1},{\"pk\":1},{\"pk\":3}]");
    });
  }

  @Test
  void maxOfCurrentIsOneRow() {
    assertThat(column("SELECT max($current.k) AS m FROM P", "m")).containsExactly(3L);
  }

  @Test
  void minOfCurrentIsOneRow() {
    assertThat(column("SELECT min($current.k) AS m FROM P", "m")).containsExactly(1L);
  }

  @Test
  void maxOfCorrelatedSubqueryIsOneRow() {
    assertThat(column("SELECT max((SELECT count(*) AS n FROM C WHERE pk = $parent.$current.k)[0].n) AS m FROM P", "m"))
        .containsExactly(2L);
    assertThat(column("SELECT min((SELECT count(*) AS n FROM C WHERE pk = $parent.$current.k)[0].n) AS m FROM P", "m"))
        .containsExactly(0L);
  }

  @Test
  void groupByAggregatesPerGroup() {
    assertThat(column("SELECT g, max($current.k) AS m FROM P GROUP BY g ORDER BY g", "m")).containsExactly(2L, 3L);
    assertThat(column("SELECT g, min($current.k) AS m FROM P GROUP BY g ORDER BY g", "m")).containsExactly(1L, 3L);
  }

  @Test
  void whereStaysPerRecord() {
    assertThat(column("SELECT k FROM P WHERE min($current.a) > 4 ORDER BY k", "k")).containsExactly(1L, 3L);
    assertThat(column("SELECT k FROM P WHERE max($current.a) < 6 ORDER BY k", "k")).containsExactly(1L, 2L);
  }

  @Test
  void multiArgumentFormStaysPerRecord() {
    assertThat(column("SELECT k, max($current.k, $current.a) AS m FROM P ORDER BY k", "m")).containsExactly(5L, 2L, 7L);
    assertThat(column("SELECT k, min($current.k, $current.a) AS m FROM P ORDER BY k", "m")).containsExactly(1L, 1L, 3L);
  }

  @Test
  void letStaysPerRecord() {
    assertThat(column("SELECT k, $m AS m FROM P LET $m = max($current.k) ORDER BY k", "m")).containsExactly(1L, 2L, 3L);
    assertThat(column("SELECT k, $m AS m FROM P LET $m = min($current.a) ORDER BY k", "m")).containsExactly(5L, 1L, 7L);
    assertThat(column("SELECT k, $m AS m FROM P LET $m = max($current.k, $current.a) ORDER BY k", "m")).containsExactly(5L, 2L, 7L);
    assertThat(column("SELECT k, $m AS m FROM P LET $m = min($current.k, $current.a) ORDER BY k", "m")).containsExactly(1L, 1L, 3L);
  }

  @Test
  void aggregateOverLetVariable() {
    assertThat(column("SELECT max($x) AS m FROM P LET $x = $current.a", "m")).containsExactly(7L);
  }

  /** The values of one column, numbers widened to long so the assertions do not depend on the stored width. */
  private List<Object> column(final String query, final String property) {
    final List<Object> values = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", query)) {
      while (rs.hasNext()) {
        final Object value = rs.next().getProperty(property);
        values.add(value instanceof Number number ? number.longValue() : value);
      }
    }
    return values;
  }
}
