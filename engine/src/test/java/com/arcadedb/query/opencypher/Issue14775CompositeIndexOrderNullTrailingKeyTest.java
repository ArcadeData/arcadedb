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
import com.arcadedb.schema.Type;
import com.arcadedb.schema.VertexType;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for issue #14775: {@code ORDER BY a, b LIMIT n} answered from a composite index {@code (a, b, c)} under a
 * range on {@code a} put the rows whose {@code b} is null first ascending and last descending, where openCypher sorts null
 * last ascending and first descending.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue14775CompositeIndexOrderNullTrailingKeyTest extends TestHelper {
  @Override
  protected void beginTest() {
    for (final String name : new String[] { "T", "O", "M" }) {
      final VertexType type = database.getSchema().createVertexType(name);
      type.createProperty("a", Type.INTEGER);
      type.createProperty("b", Type.STRING);
      type.createProperty("c", Type.INTEGER);
    }
    database.transaction(() -> {
      for (final String name : new String[] { "T", "O" }) {
        database.command("sql", "INSERT INTO " + name + " SET a = 1, b = 'x', c = 1").close();
        database.command("sql", "INSERT INTO " + name + " SET a = 1, b = null, c = 1").close();
        database.command("sql", "INSERT INTO " + name + " SET a = 1, b = 'x', c = null").close();
        database.command("sql", "INSERT INTO " + name + " SET a = 2, b = 'y', c = 2").close();
      }
      database.command("sql", "INSERT INTO M SET a = 1, b = 'x', c = 2").close();
      database.command("sql", "INSERT INTO M SET a = 1, b = 'w', c = 1").close();
      database.command("sql", "INSERT INTO M SET a = 2, b = 'y', c = 2").close();
    });
    database.command("sql", "CREATE INDEX ON T (a, b, c) NOTUNIQUE").close();
    // every vertex holds every key: the index order is the openCypher order
    database.command("sql", "ALTER PROPERTY M.b MANDATORY true").close();
    database.command("sql", "ALTER PROPERTY M.b NOTNULL true").close();
    database.command("sql", "CREATE INDEX ON M (a, b, c) NOTUNIQUE").close();
  }

  @Test
  void aNullTrailingKeySortsLastAscendingAndFirstDescending() {
    // the rows are compared on the ORDER BY items only (c is not returned, so it reads null): rows that tie on them may come in any order
    assertSameAsUnindexed("MATCH (n:%s) WHERE n.a >= 1 RETURN n.a AS a, n.b AS b ORDER BY n.a, n.b LIMIT 1");
    assertSameAsUnindexed("MATCH (n:%s) WHERE n.a >= 1 RETURN n.a AS a, n.b AS b ORDER BY n.a DESC, n.b DESC LIMIT 2");
    assertSameAsUnindexed("MATCH (n:%s) WHERE n.a >= 1 WITH n ORDER BY n.a, n.b LIMIT 1 RETURN n.a AS a, n.b AS b");
    assertSameAsUnindexed(
        "MATCH (n:%s) WHERE n.a > 0 AND n.b IS NOT NULL RETURN n.a AS a, n.b AS b, n.c AS c ORDER BY n.a, n.b, n.c LIMIT 2");

    assertThat(rows("MATCH (n:T) WHERE n.a >= 1 RETURN n.a AS a, n.b AS b ORDER BY n.a, n.b LIMIT 1")).containsExactly("1|x|null");
  }

  @Test
  void theIndexStillAnswersTheOrderWhenNoTrailingKeyCanBeNull() {
    final String query = "MATCH (n:M) WHERE n.a >= 1 RETURN n.a AS a, n.b AS b ORDER BY n.a, n.b LIMIT 2";
    try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query)) {
      assertThat(rs.getExecutionPlan().get().prettyPrint(0, 2)).contains("index order");
    }
    final List<String> found = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        found.add(row.getProperty("a") + "|" + row.getProperty("b"));
      }
    }
    assertThat(found).containsExactly("1|w", "1|x");
  }

  @Test
  void theIndexStillAnswersTheOrderWhenTheWhereExcludesTheNullTrailingKeys() {
    final String query = "MATCH (n:%s) WHERE n.a >= 1 AND n.b IS NOT NULL RETURN n.a AS a, n.b AS b, n.c AS c ORDER BY n.a DESC, n.b DESC LIMIT 2";
    try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query.formatted("T"))) {
      assertThat(rs.getExecutionPlan().get().prettyPrint(0, 2)).contains("index order");
    }
    // the two rows (1, 'x') tie on the ORDER BY: either may come second
    final List<String> found = rows(query.formatted("T"));
    assertThat(found).hasSize(2);
    assertThat(found.getFirst()).isEqualTo("2|y|2");
    assertThat(found.get(1)).startsWith("1|x|");
  }

  private void assertSameAsUnindexed(final String template) {
    assertThat(rows(template.formatted("T"))).as(template).isEqualTo(rows(template.formatted("O")));
  }

  private List<String> rows(final String cypher) {
    final List<String> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", cypher)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        rows.add(row.getProperty("a") + "|" + row.getProperty("b") + "|" + row.getProperty("c"));
      }
    }
    return rows;
  }
}
