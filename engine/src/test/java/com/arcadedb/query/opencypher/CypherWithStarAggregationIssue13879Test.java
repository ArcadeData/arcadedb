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
 * SPDX-FileCopyrightText: © 2021-present Arcade Data Ltd (info@arcadedata.com)
 * SPDX-License-Identifier: Apache-2.0
 */
package com.arcadedb.query.opencypher;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13879: {@code WITH *, count(*) AS c} did not expand the star, which was then read as a variable called {@code *} (null),
 * so the aggregation grouped by nothing and answered one row for the whole input. The star stands for the variables in scope, which
 * are the grouping keys (Neo4j), as for {@code RETURN *, count(*)}.
 */
class CypherWithStarAggregationIssue13879Test extends TestHelper {

  @BeforeEach
  void load() {
    database.transaction(() -> database.command("opencypher", "CREATE (:Item {k: 1}), (:Item {k: 2}), (:Item {k: 3})").close());
  }

  @Test
  void countGroupsByTheVariablesInScope() {
    assertThat(rows("MATCH (b:Item) WITH *, count(*) AS c RETURN b.k AS k, c ORDER BY k")).containsExactly(List.of(1L, 1L),
        List.of(2L, 1L), List.of(3L, 1L));
  }

  @Test
  void otherAggregatesGroupByTheVariablesInScope() {
    assertThat(rows("MATCH (b:Item) WITH *, sum(b.k) AS s RETURN b.k AS k, s ORDER BY k")).containsExactly(List.of(1L, 1L),
        List.of(2L, 2L), List.of(3L, 3L));
    assertThat(rows("MATCH (b:Item) WITH *, collect(b.k) AS l RETURN b.k AS k, size(l) AS n ORDER BY k")).containsExactly(
        List.of(1L, 1L), List.of(2L, 1L), List.of(3L, 1L));
  }

  @Test
  void aWhereAfterTheAggregatingWithSeesTheGroups() {
    assertThat(rows("MATCH (b:Item) WITH *, count(*) AS c WHERE c > 0 RETURN b.k AS k, c ORDER BY k")).hasSize(3);
  }

  @Test
  void theStarStandsForAllTheVariablesAfterAnEarlierWith() {
    assertThat(rows("MATCH (b:Item) WITH b.k AS x WITH *, count(*) AS c RETURN x, c ORDER BY x")).containsExactly(List.of(1L, 1L),
        List.of(2L, 1L), List.of(3L, 1L));
    assertThat(rows("MATCH (a:Item), (b:Item) WITH *, count(*) AS c RETURN a.k AS a, b.k AS b, c ORDER BY a, b LIMIT 2"))
        .containsExactly(List.of(1L, 1L, 1L), List.of(1L, 2L, 1L));
  }

  @Test
  void whatWorkedBeforeStillAnswersTheSame() {
    assertThat(rows("MATCH (b:Item) RETURN b.k AS k, count(*) AS c ORDER BY k")).hasSize(3);
    assertThat(rows("MATCH (b:Item) WITH b, count(*) AS c RETURN b.k AS k, c ORDER BY k")).hasSize(3);
    assertThat(rows("MATCH (b:Item) WITH *, b.k AS kk, count(*) AS c RETURN kk, c ORDER BY kk")).hasSize(3);
    assertThat(rows("MATCH (b:Item) WITH * RETURN count(*) AS c")).containsExactly(List.of(3L));
    assertThat(rows("MATCH (b:Item) WITH count(*) AS c RETURN c")).containsExactly(List.of(3L));
  }

  /** The rows as lists of the column values, numbers as longs. */
  private List<List<Object>> rows(final String query) {
    final List<List<Object>> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        final List<Object> values = new ArrayList<>();
        for (final String name : row.getPropertyNames()) {
          final Object value = row.getProperty(name);
          values.add(value instanceof Number n && !(value instanceof Double) ? n.longValue() : value);
        }
        rows.add(values);
      }
    }
    return rows;
  }
}
