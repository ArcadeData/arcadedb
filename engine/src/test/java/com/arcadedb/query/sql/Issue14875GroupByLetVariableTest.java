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

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14875: a GROUP BY on a per-record LET variable grouped right, but the projected key answered the LET value of the last
 * record read for every group, because the projection evaluated after the aggregation resolved {@code $x} from the context variable
 * before the column of the aggregated row.
 */
class Issue14875GroupByLetVariableTest extends TestHelper {

  @BeforeEach
  void createData() {
    database.command("sql", "CREATE DOCUMENT TYPE P");
    database.transaction(
        () -> database.command("sql", "INSERT INTO P CONTENT [{\"k\":1,\"g\":\"a\"},{\"k\":2,\"g\":\"a\"},{\"k\":3,\"g\":\"b\"}]"));
  }

  @Test
  void letKeyAlone() {
    assertThat(column("SELECT $x FROM P LET $x = g GROUP BY $x", "$x")).containsExactlyInAnyOrder("a", "b");
  }

  @Test
  void letKeyWithAggregate() {
    final Map<Object, Object> counts = new HashMap<>();
    try (final ResultSet rs = database.query("sql", "SELECT $x, count(*) AS c FROM P LET $x = g GROUP BY $x")) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        counts.put(row.getProperty("$x"), row.getProperty("c"));
      }
    }
    assertThat(counts).containsExactlyInAnyOrderEntriesOf(Map.of("a", 2L, "b", 1L));
  }

  @Test
  void letKeyOfFunctionIsPerRecord() {
    assertThat(column("SELECT $m FROM P LET $m = max(k) GROUP BY $m", "$m")).containsExactlyInAnyOrder(1, 2, 3);
  }

  @Test
  void orderByLetKey() {
    assertThat(column("SELECT $x, count(*) AS c FROM P LET $x = g GROUP BY $x ORDER BY $x DESC", "$x")).containsExactly("b", "a");
    assertThat(column("SELECT $x FROM P LET $x = g GROUP BY $x ORDER BY $x", "$x")).containsExactly("a", "b");
  }

  @Test
  void aliasedLetKeyStillGroups() {
    assertThat(column("SELECT $x AS key, count(*) AS c FROM P LET $x = g GROUP BY $x ORDER BY key", "key")).containsExactly("a", "b");
  }

  @Test
  void twoLetKeysKeepTheirOwnValues() {
    final List<String> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("sql",
        "SELECT $x, $y, count(*) AS c FROM P LET $x = g, $y = k % 2 GROUP BY $x, $y ORDER BY $x, $y")) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        rows.add(row.getProperty("$x") + "/" + row.getProperty("$y") + "=" + row.getProperty("c"));
      }
    }
    assertThat(rows).containsExactly("a/0=1", "a/1=1", "b/1=1");
  }

  @Test
  void letKeyMixedWithAPropertyKey() {
    final List<String> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", "SELECT $x, k, count(*) AS c FROM P LET $x = g GROUP BY $x, k ORDER BY k")) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        rows.add(row.getProperty("$x") + "/" + row.getProperty("k") + "=" + row.getProperty("c"));
      }
    }
    assertThat(rows).containsExactly("a/1=1", "a/2=1", "b/3=1");
  }

  @Test
  void propertyAliasedAsDollarName() {
    assertThat(column("SELECT g AS $y, count(*) AS c FROM P GROUP BY g ORDER BY $y", "$y")).containsExactly("a", "b");
  }

  @Test
  void groupByTheDollarAliasOfAProperty() {
    // GROUP BY $y NAMES THE PROJECTION ALIAS, NOT A CONTEXT VARIABLE: IT MUST GROUP ON THE CARRIED COLUMN, NOT ON AN UNSET $y
    final Map<Object, Object> counts = new HashMap<>();
    try (final ResultSet rs = database.query("sql", "SELECT g AS $y, count(*) AS c FROM P GROUP BY $y")) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        counts.put(row.getProperty("$y"), row.getProperty("c"));
      }
    }
    assertThat(counts).containsExactlyInAnyOrderEntriesOf(Map.of("a", 2L, "b", 1L));
  }

  @Test
  void projectionAliasTakesPrecedenceOverTheCarriedExpression() {
    // GROUP BY g NAMES THE PROJECTION "k AS g", NOT THE SOURCE PROPERTY g CARRIED FOR $y
    final List<String> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", "SELECT k AS g, g AS $y, count(*) AS c FROM P GROUP BY g ORDER BY g")) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        rows.add(row.getProperty("g") + "/" + row.getProperty("$y") + "=" + row.getProperty("c"));
      }
    }
    assertThat(rows).containsExactly("1/a=1", "2/a=1", "3/b=1");
  }

  @Test
  void groupByReusesTheCarriedLetKey() {
    // THE GROUP BY KEY IS THE CARRIED COLUMN: $x IS NOT EVALUATED A SECOND TIME PER RECORD UNDER A GROUP BY ALIAS OF ITS OWN
    try (final ResultSet rs = database.command("sql", "EXPLAIN SELECT $x, count(*) AS c FROM P LET $x = g GROUP BY $x")) {
      final String plan = rs.next().getProperty("executionPlanAsString");
      assertThat(plan).contains("LET_KEY").doesNotContain("GROUP_BY_ALIAS");
    }
  }

  private List<Object> column(final String sql, final String name) {
    final List<Object> values = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", sql)) {
      while (rs.hasNext())
        values.add(rs.next().getProperty(name));
    }
    return values;
  }
}
