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
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14775: an ORDER BY over several keys of a composite index, answered in the index order under a range on the
 * leading key, put the rows whose trailing key is null first ascending and last descending, where openCypher sorts null
 * last ascending and first descending, so the LIMIT returned other rows. The range excludes a null leading key only: the
 * index order is taken for the trailing keys only when none of them can be null.
 */
class Issue14775CompositeIndexOrderNullsTest extends TestHelper {

  @Override
  protected void beginTest() {
    for (final String type : new String[] { "T", "O", "M" }) {
      database.command("sql", "CREATE VERTEX TYPE " + type);
      database.command("sql", "CREATE PROPERTY " + type + ".a INTEGER");
      database.command("sql", "CREATE PROPERTY " + type + ".b STRING");
      database.command("sql", "CREATE PROPERTY " + type + ".c INTEGER");
    }
    database.transaction(() -> {
      for (final String type : new String[] { "T", "O" }) {
        database.command("sql", "INSERT INTO " + type + " SET a = 1, b = 'x', c = 1");
        database.command("sql", "INSERT INTO " + type + " SET a = 1, b = null, c = 1");
        database.command("sql", "INSERT INTO " + type + " SET a = 1, b = 'x', c = null");
        database.command("sql", "INSERT INTO " + type + " SET a = 2, b = 'y', c = 2");
      }
      for (int i = 0; i < 4; i++)
        database.command("sql", "INSERT INTO M SET a = ?, b = ?, c = ?", 1 + i % 2, "v" + (3 - i), i);
    });
    database.command("sql", "CREATE INDEX ON T (a, b, c) NOTUNIQUE");
    database.command("sql", "ALTER PROPERTY M.b MANDATORY true");
    database.command("sql", "ALTER PROPERTY M.b NOTNULL true");
    database.command("sql", "CREATE INDEX ON M (a, b, c) NOTUNIQUE");
  }

  @Test
  void aNullTrailingKeySortsLastAscending() {
    sameAsWithoutTheIndex("MATCH (n:%s) WHERE n.a >= 1 RETURN n.a AS a, n.b AS b ORDER BY n.a, n.b LIMIT 1", "a", "b");
    assertThat(rows("MATCH (n:T) WHERE n.a >= 1 RETURN n.a AS a, n.b AS b ORDER BY n.a, n.b LIMIT 1", "a", "b"))
        .containsExactly(List.of(1, "x"));
  }

  @Test
  void aNullTrailingKeySortsFirstDescending() {
    sameAsWithoutTheIndex("MATCH (n:%s) WHERE n.a >= 1 RETURN n.a AS a, n.b AS b ORDER BY n.a DESC, n.b DESC LIMIT 2", "a", "b");
    assertThat(rows("MATCH (n:T) WHERE n.a >= 1 RETURN n.a AS a, n.b AS b ORDER BY n.a DESC, n.b DESC LIMIT 2", "a", "b"))
        .containsExactly(List.of(2, "y"), Arrays.asList(1, null));
  }

  @Test
  void theOrderByOfAWithSortsNullLastToo() {
    sameAsWithoutTheIndex("MATCH (n:%s) WHERE n.a >= 1 WITH n ORDER BY n.a, n.b LIMIT 1 RETURN n.a AS a, n.b AS b", "a", "b");
  }

  @Test
  void aThirdKeyThatCanBeNullSortsLast() {
    sameAsWithoutTheIndex(
        "MATCH (n:%s) WHERE n.a > 0 AND n.b IS NOT NULL RETURN n.a AS a, n.b AS b, n.c AS c ORDER BY n.a, n.b, n.c LIMIT 2",
        "a", "b", "c");
    assertThat(explain("MATCH (n:T) WHERE n.a > 0 AND n.b IS NOT NULL RETURN n.c AS c ORDER BY n.a, n.b, n.c LIMIT 2"))
        .doesNotContain("index order");
  }

  @Test
  void theIndexOrderIsKeptWhenNoTrailingKeyCanBeNull() {
    final String excluded = "MATCH (n:%s) WHERE n.a >= 1 AND n.b IS NOT NULL RETURN n.a AS a, n.b AS b ORDER BY n.a, n.b LIMIT 2";
    sameAsWithoutTheIndex(excluded, "a", "b");
    assertThat(explain(excluded.formatted("T"))).contains("index order");

    final String leadingOnly = "MATCH (n:T) WHERE n.a >= 1 RETURN n.a AS a ORDER BY n.a LIMIT 2";
    assertThat(explain(leadingOnly)).contains("index order");

    final String mandatory = "MATCH (n:M) WHERE n.a >= 1 RETURN n.a AS a, n.b AS b ORDER BY n.a DESC, n.b DESC LIMIT 3";
    assertThat(explain(mandatory)).contains("index order");
    assertThat(rows(mandatory, "a", "b")).containsExactly(List.of(2, "v2"), List.of(2, "v0"), List.of(1, "v3"));
  }

  private void sameAsWithoutTheIndex(final String query, final String... columns) {
    assertThat(rows(query.formatted("T"), columns)).isEqualTo(rows(query.formatted("O"), columns));
  }

  private List<List<Object>> rows(final String query, final String... columns) {
    final List<List<Object>> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        final List<Object> values = new ArrayList<>();
        for (final String column : columns)
          values.add(row.getProperty(column));
        rows.add(values);
      }
    }
    return rows;
  }

  private String explain(final String query) {
    try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query)) {
      return rs.getExecutionPlan().get().prettyPrint(0, 2);
    }
  }
}
