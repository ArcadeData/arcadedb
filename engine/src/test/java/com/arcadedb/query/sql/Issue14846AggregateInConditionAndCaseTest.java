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
 * Issue #14846: an aggregate inside a parenthesised condition ({@code (count(*) = 3)}, {@code IS NULL}, {@code IN},
 * {@code CONTAINS}, {@code BETWEEN}, {@code AND}/{@code OR}/{@code NOT}) or inside a {@code CASE} was not aggregated: the
 * condition was evaluated per record and the CASE answered null. Each query must answer what the same expression answers
 * over the aggregate computed first in a subquery.
 */
class Issue14846AggregateInConditionAndCaseTest extends TestHelper {
  @Override
  protected void beginTest() {
    database.command("sql", "CREATE DOCUMENT TYPE T");
    database.command("sql", "CREATE DOCUMENT TYPE Empty");
    database.transaction(() -> database.command("sql",
        "INSERT INTO T CONTENT [{\"g\":\"a\",\"v\":3},{\"g\":\"a\",\"v\":4},{\"g\":\"b\",\"v\":10},{\"g\":\"c\",\"v\":null}]"));
  }

  @Test
  void aConditionOverAnAggregateIsEvaluatedPerGroup() {
    assertThat(column("SELECT g, (sum(v) > 5) AS r FROM T GROUP BY g ORDER BY g")).containsExactly(true, true, null);
    assertThat(column("SELECT g, (count(*) = 2) AS r FROM T GROUP BY g ORDER BY g")).containsExactly(true, false, false);
    assertThat(column("SELECT g, (sum(v) IS NULL) AS r FROM T GROUP BY g ORDER BY g")).containsExactly(false, false, true);
    assertThat(column("SELECT g, (sum(v) IS NOT NULL) AS r FROM T GROUP BY g ORDER BY g")).containsExactly(true, true, false);
    assertThat(column("SELECT g, (4 IN list(v)) AS r FROM T GROUP BY g ORDER BY g")).containsExactly(true, false, null);
    assertThat(column("SELECT g, (sum(v) IN [7, 10]) AS r FROM T GROUP BY g ORDER BY g")).containsExactly(true, true, null);
    assertThat(column("SELECT g, (list(v) CONTAINS 4) AS r FROM T GROUP BY g ORDER BY g")).containsExactly(true, false, false);
    assertThat(column("SELECT g, (sum(v) BETWEEN 6 AND 8) AS r FROM T GROUP BY g ORDER BY g")).containsExactly(true, false, null);
    assertThat(column("SELECT g, (sum(v) > 5 AND count(*) = 2) AS r FROM T GROUP BY g ORDER BY g")).containsExactly(true, false, false);
    assertThat(column("SELECT g, (sum(v) > 8 OR count(*) = 2) AS r FROM T GROUP BY g ORDER BY g")).containsExactly(true, true, null);
    assertThat(column("SELECT g, (NOT (count(*) = 2)) AS r FROM T GROUP BY g ORDER BY g")).containsExactly(false, true, true);
    assertThat(column("SELECT g, if((count(*) = 2), 'y', 'n') AS r FROM T GROUP BY g ORDER BY g")).containsExactly("y", "n", "n");
    // a group key beside the aggregate reads the projected key
    assertThat(column("SELECT g, (count(*) = 2 AND g = 'a') AS r FROM T GROUP BY g ORDER BY g")).containsExactly(true, false, false);
  }

  @Test
  void aCaseOverAnAggregateIsEvaluatedPerGroup() {
    assertThat(column("SELECT g, CASE WHEN sum(v) > 5 THEN 'big' ELSE 'small' END AS r FROM T GROUP BY g ORDER BY g"))
        .containsExactly("big", "big", "small");
    assertThat(column("SELECT g, CASE count(*) WHEN 2 THEN 'two' ELSE 'other' END AS r FROM T GROUP BY g ORDER BY g"))
        .containsExactly("two", "other", "other");
    assertThat(column("SELECT g, CASE WHEN true THEN sum(v) END AS r FROM T GROUP BY g ORDER BY g")).containsExactly(7, 10, null);
    assertThat(column("SELECT g, CASE WHEN false THEN 0 ELSE max(v) END AS r FROM T GROUP BY g ORDER BY g")).containsExactly(4, 10, null);
    assertThat(column("SELECT g, CASE WHEN count(*) = 2 THEN 1 ELSE 0 END + 1 AS r FROM T GROUP BY g ORDER BY g"))
        .containsExactly(2, 1, 1);
    assertThat(column("SELECT g, if((count(*) = 2), 1, 0) + 1 AS r FROM T GROUP BY g ORDER BY g")).containsExactly(2, 1, 1);
  }

  @Test
  void anAggregateInsideTheArgumentOfAnAggregateIsStillConditionalAggregation() {
    assertThat(column("SELECT g, sum(CASE WHEN v > 3 THEN 1 ELSE 0 END) AS r FROM T GROUP BY g ORDER BY g")).containsExactly(1, 1, 0);
    assertThat(column("SELECT g, sum(if((v > 3), 1, 0)) AS r FROM T GROUP BY g ORDER BY g")).containsExactly(1, 1, null);
  }

  @Test
  void withoutGroupByTheConditionMakesOneRow() {
    assertThat(column("SELECT (count(*) = 4) AS r FROM T")).containsExactly(true);
    assertThat(column("SELECT count(*) AS c, (count(*) = 4) AS r FROM T")).containsExactly(true);
    assertThat(column("SELECT CASE WHEN count(*) = 4 THEN 'y' ELSE 'n' END AS r FROM T")).containsExactly("y");
    assertThat(column("SELECT CASE count(*) WHEN 4 THEN 'y' ELSE 'n' END AS r FROM T")).containsExactly("y");
    assertThat(column("SELECT (count(*) = 0) AS r FROM Empty")).containsExactly(true);
    // a function call or a CASE over count(*) is not the bare count(*) the type's record count answers
    assertThat(column("SELECT if(true, count(*) + 100, 0) AS r FROM T")).containsExactly(104);
    assertThat(column("SELECT [count(*), 1].size() AS r FROM T")).containsExactly(2);
    // while the bare count(*) still takes it
    try (final ResultSet rs = database.query("sql", "SELECT count(*) AS r FROM T")) {
      assertThat(rs.getExecutionPlan().get().prettyPrint(0, 2)).contains("CALCULATE USERTYPE SIZE");
      assertThat(rs.next().<Long>getProperty("r")).isEqualTo(4L);
    }
  }

  @Test
  void anOrderByOnAConditionOverAnAggregateSortsTheGroups() {
    assertThat(column("SELECT g AS r, sum(v) AS s FROM T GROUP BY g ORDER BY (count(*) = 2) DESC, g DESC"))
        .containsExactly("a", "c", "b");
  }

  @Test
  void matchReturnAggregatesTheConditionAndTheCase() {
    assertThat(column("MATCH {type: T, as: t} RETURN (count(*) = 4) AS r")).containsExactly(true);
    assertThat(column("MATCH {type: T, as: t} RETURN count(*) AS c, CASE WHEN count(*) = 4 THEN 'y' ELSE 'n' END AS r"))
        .containsExactly("y");
  }

  /** Runs the query twice, so a split that changed the parsed statement shows up on the cached plan of the second run. */
  private List<Object> column(final String sql) {
    final List<Object> first = runColumn(sql);
    assertThat(runColumn(sql)).as(sql).isEqualTo(first);
    return first;
  }

  private List<Object> runColumn(final String sql) {
    final List<Object> values = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", sql)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        final Object value = row.getProperty("r");
        values.add(value instanceof Number n && !(value instanceof Double) ? n.intValue() : value);
      }
    }
    return values;
  }
}
