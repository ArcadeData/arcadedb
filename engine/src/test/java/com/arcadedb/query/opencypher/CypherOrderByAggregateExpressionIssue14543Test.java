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
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression test for https://github.com/ArcadeData/arcadedb/issues/14543: in an aggregating RETURN or WITH, an ORDER BY key
 * that is an expression over a projected aggregate ({@code count(*) + 0}, {@code -count(*)}), or that spells the aggregate in
 * another letter case ({@code COUNT(*)} against {@code count(*)}), sorts on the value of the group, as Neo4j does. The rows used
 * to keep their group order, so a LIMIT answered the wrong group. An aggregate that no projection item computes on its own is
 * refused, as Neo4j refuses it, where it used to be accepted and not sort.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CypherOrderByAggregateExpressionIssue14543Test extends TestHelper {
  // k = 0 has one row (x = 2), k = 1 has three (x = 1); the groups arrive in the order k = 0, k = 1
  private static final String GROUPS = "UNWIND [2, 1, 1, 1] AS x ";

  private List<Long> keys(final String query) {
    final List<Long> keys = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query)) {
      while (rs.hasNext())
        keys.add(((Number) rs.next().getProperty("k")).longValue());
    }
    return keys;
  }

  @Test
  void anExpressionOverAProjectedAggregateSorts() {
    for (final String key : List.of("count(*) DESC", "c + 0 DESC", "count(*) + 0 DESC", "-count(*)", "count(*) * -1",
        "COUNT(*) DESC", "Count(*) + 0 DESC", "CASE WHEN count(*) > 1 THEN 0 ELSE 1 END", "toFloat(count(*)) DESC")) {
      assertThat(keys(GROUPS + "RETURN x % 2 AS k, count(*) AS c ORDER BY " + key)).as(key).containsExactly(1L, 0L);
      assertThat(keys(GROUPS + "RETURN x % 2 AS k, count(*) AS c ORDER BY " + key + " LIMIT 1")).as(key).containsExactly(1L);
      assertThat(keys(GROUPS + "WITH x % 2 AS k, count(*) AS c ORDER BY " + key + " LIMIT 1 RETURN k")).as(key)
          .containsExactly(1L);
    }
  }

  /** A grouping key next to the aggregate (TCK ReturnOrderBy6 [1]-[3]). sum(x): k = 0 -> 2, k = 1 -> 3. */
  @Test
  void aGroupingKeyNextToTheAggregateSorts() {
    assertThat(keys(GROUPS + "WITH x % 2 AS k, x RETURN k, sum(x) AS s ORDER BY k + sum(x) DESC")).containsExactly(1L, 0L);
    assertThat(keys(GROUPS + "WITH x % 2 AS k, x RETURN k, sum(x) AS s ORDER BY -(k + SUM(x))")).containsExactly(1L, 0L);
    assertThat(keys(GROUPS + "WITH x % 2 AS k, x RETURN k, max(x) AS m, count(*) AS c ORDER BY max(x) - count(*)"))
        .containsExactly(1L, 0L);
  }

  @Test
  void aKeyThatRepeatsAWholeProjectedExpressionStillSorts() {
    assertThat(keys(GROUPS + "RETURN x % 2 AS k, count(*) + 1 AS c1 ORDER BY count(*) + 1 DESC")).containsExactly(1L, 0L);
  }

  @Test
  void anUnprojectedAggregateIsRefused() {
    for (final String tail : List.of("RETURN x % 2 AS k, count(*) AS c ORDER BY sum(x)",
        "RETURN x % 2 AS k, count(*) AS c ORDER BY sum(x) DESC",
        "RETURN x % 2 AS k, count(*) AS c ORDER BY sum(x) + 0",
        "RETURN x % 2 AS k, count(*) AS c ORDER BY count(DISTINCT x)",
        "WITH x % 2 AS k, count(*) AS c ORDER BY sum(x) + 0 RETURN k",
        "WITH x % 2 AS k, count(*) AS c ORDER BY sum(x) RETURN k"))
      assertThatThrownBy(() -> keys(GROUPS + tail)).as(tail).isInstanceOf(CommandSemanticException.class)
          .hasMessageContaining("Aggregation in ORDER BY is not projected");
  }
}
