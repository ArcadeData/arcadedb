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
package com.arcadedb.query.opencypher;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.ResultSet;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression test for https://github.com/ArcadeData/arcadedb/issues/14543
 * <p>
 * An ORDER BY key that is an expression over a projected aggregate, or that spells the aggregate in another letter case,
 * sorts on the group's aggregate, as Neo4j does. It used to leave the rows in group order. An aggregate the projection does
 * not compute on its own is refused, as Neo4j refuses it.
 */
class Issue14543OrderByAggregateExpressionTest extends TestHelper {
  // k = 0 has one row, k = 1 has three
  private static final String GROUPS = "UNWIND [2, 1, 1, 1] AS x WITH x % 2 AS k, x ";

  @ParameterizedTest
  @ValueSource(strings = { "count(*) + 0 DESC", "-count(*)", "count(*) * -1", "COUNT(*) DESC", "Count(*) DESC",
      "CASE WHEN count(*) > 1 THEN 0 ELSE 1 END", "c + 0 DESC" })
  void returnSortsOnTheGroupCount(final String key) {
    assertThat(keys(GROUPS + "RETURN k, count(*) AS c ORDER BY " + key)).containsExactly(1L, 0L);
    assertThat(keys(GROUPS + "RETURN k, count(*) AS c ORDER BY " + key + " LIMIT 1")).containsExactly(1L);
  }

  @ParameterizedTest
  @ValueSource(strings = { "count(*) + 0 DESC", "COUNT(*) DESC", "-count(*)" })
  void withSortsOnTheGroupCount(final String key) {
    assertThat(keys(GROUPS + "WITH k, count(*) AS c ORDER BY " + key + " LIMIT 1 RETURN k")).containsExactly(1L);
  }

  @Test
  void aGroupingKeyPlusAnAggregateSorts() {
    // sums: k = 0 -> 2, k = 1 -> 3; k + sum: 2 and 4
    assertThat(keys(GROUPS + "RETURN k, sum(x) AS s ORDER BY k + SUM(x) DESC")).containsExactly(1L, 0L);
    assertThat(keys(GROUPS + "RETURN k, sum(x) AS s ORDER BY -(k + sum(x))")).containsExactly(1L, 0L);
  }

  @Test
  void aKeyThatIsAWholeProjectedExpressionStillWorks() {
    assertThat(keys(GROUPS + "RETURN k, count(*) + 1 AS c1 ORDER BY count(*) + 1 DESC")).containsExactly(1L, 0L);
  }

  @ParameterizedTest
  @ValueSource(strings = { "RETURN k, count(*) AS c ORDER BY sum(x)", "RETURN k, count(*) AS c ORDER BY sum(x) + 0",
      "RETURN k, count(*) AS c ORDER BY max(k)", "WITH k, count(*) AS c ORDER BY sum(x) + 0 RETURN k",
      "WITH k, count(*) AS c ORDER BY sum(x) RETURN k", "RETURN k, count(DISTINCT x) AS c ORDER BY count(x)" })
  void anUnprojectedAggregateIsRefused(final String tail) {
    assertThatThrownBy(() -> keys(GROUPS + tail)).hasStackTraceContaining("Aggregation in ORDER BY is not projected");
  }

  private List<Object> keys(final String cypher) {
    final List<Object> keys = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", cypher)) {
      while (rs.hasNext()) {
        final Number k = rs.next().getProperty("k");
        keys.add(k == null ? null : k.longValue());
      }
    }
    return keys;
  }
}
