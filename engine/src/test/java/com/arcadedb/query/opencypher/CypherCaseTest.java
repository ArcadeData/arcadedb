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

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Test CASE expressions in Cypher queries.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class CypherCaseTest {
  private Database database;

  @BeforeEach
  void setup() {
    database = new DatabaseFactory("./target/databases/cyphercase").create();

    database.transaction(() -> {
      // Create schema
      database.getSchema().createVertexType("Person");

      // Create test data with different ages
      database.newVertex("Person").set("name", "Alice").set("age", 15).save();
      database.newVertex("Person").set("name", "Bob").set("age", 25).save();
      database.newVertex("Person").set("name", "Charlie").set("age", 45).save();
      database.newVertex("Person").set("name", "Dave").set("age", 70).save();

      // Create person with status
      database.newVertex("Person").set("name", "Eve").set("status", "active").save();
      database.newVertex("Person").set("name", "Frank").set("status", "inactive").save();
    });
  }

  @AfterEach
  void teardown() {
    if (database != null) {
      database.drop();
    }
  }

  @Test
  void simpleCaseWithMultipleConditions() {
    // Simple CASE: CASE WHEN condition THEN result
    final ResultSet results = database.query("opencypher",
        """
        MATCH (p:Person) RETURN p.name, \
        CASE \
          WHEN p.age < 18 THEN 'minor' \
          WHEN p.age < 65 THEN 'adult' \
          ELSE 'senior' \
        END as category \
        ORDER BY p.name""");

    int count = 0;
    while (results.hasNext()) {
      final Result result = results.next();
      final String name = result.getProperty("p.name");
      final String category = (String) result.getProperty("category");

      switch (name) {
        case "Alice":
          assertThat(category).isEqualTo("minor");
          break;
        case "Bob":
        case "Charlie":
          assertThat(category).isEqualTo("adult");
          break;
        case "Dave":
          assertThat(category).isEqualTo("senior");
          break;
      }
      count++;
    }
    assertThat((int) count).isGreaterThanOrEqualTo(4);
  }

  @Test
  void simpleCaseWithoutElse() {
    // CASE without ELSE clause should return null for non-matching cases
    final ResultSet results = database.query("opencypher",
        """
        MATCH (p:Person) WHERE p.name = 'Alice' RETURN p.name, \
        CASE \
          WHEN p.age < 10 THEN 'child' \
          WHEN p.age < 13 THEN 'preteen' \
        END as category""");

    assertThat((boolean) results.hasNext()).isTrue();
    final Result result = results.next();
    assertThat((Object) result.getProperty("category")).isNull(); // Alice is 15, doesn't match
  }

  @Test
  void extendedCaseExpression() {
    // Extended CASE: CASE expression WHEN value THEN result
    final ResultSet results = database.query("opencypher",
        """
        MATCH (p:Person) WHERE p.status IS NOT NULL RETURN p.name, \
        CASE p.status \
          WHEN 'active' THEN 1 \
          WHEN 'inactive' THEN 0 \
          ELSE -1 \
        END as statusCode \
        ORDER BY p.name""");

    int count = 0;
    while (results.hasNext()) {
      final Result result = results.next();
      final String name = result.getProperty("p.name");
      final Object statusCodeObj = result.getProperty("statusCode");
      final int statusCode = ((Number) statusCodeObj).intValue();

      if ("Eve".equals(name)) {
        assertThat(statusCode).isEqualTo(1);
      } else if ("Frank".equals(name)) {
        assertThat(statusCode).isEqualTo(0);
      }
      count++;
    }
    assertThat((int) count).isEqualTo(2);
  }

  @Test
  void caseInWhereClause() {
    // Use CASE expression in WHERE clause
    final ResultSet results = database.query("opencypher",
        """
        MATCH (p:Person) \
        WHERE CASE WHEN p.age < 18 THEN 'minor' ELSE 'adult' END = 'adult' \
        RETURN p.name ORDER BY p.name""");

    int count = 0;
    while (results.hasNext()) {
      final Result result = results.next();
      final String name = result.getProperty("p.name");
      // Should only return people with age >= 18
      assertThat(name).isIn("Bob", "Charlie", "Dave", "Eve", "Frank");
      count++;
    }
    assertThat((int) count).isGreaterThanOrEqualTo(3);
  }

  @Test
  void caseWithNullHandling() {
    // Test CASE with null values
    database.transaction(() ->
      database.newVertex("Person").set("name", "NoAge").save());

    final ResultSet results = database.query("opencypher",
        """
        MATCH (p:Person) WHERE p.name = 'NoAge' RETURN p.name, \
        CASE \
          WHEN p.age IS NULL THEN 'unknown' \
          WHEN p.age < 18 THEN 'minor' \
          ELSE 'adult' \
        END as category""");

    assertThat((boolean) results.hasNext()).isTrue();
    final Result result = results.next();
    assertThat((Object) result.getProperty("category")).isEqualTo("unknown");
  }

  /**
   * Regression test for issue #3858:
   * Aggregation with CASE statement should not create implicit GROUP BY on variables inside the CASE.
   * When all RETURN items are aggregations, a single row must be returned.
   */
  @Test
  void aggregationWithCaseNoImplicitGroupBy() {
    // Both count(loc) and sum(CASE...) are aggregations — no grouping keys exist.
    // Expected: single row {total: 3, pa: 2}
    final ResultSet results = database.query("opencypher",
        """
        UNWIND [{state: 'NY'}, {state: 'PA'}, {state: 'PA'}] AS loc \
        RETURN count(loc) AS total, sum(CASE WHEN loc.state = 'PA' THEN 1 ELSE 0 END) AS pa""");

    assertThat((boolean) results.hasNext()).isTrue();
    final Result result = results.next();
    assertThat(((Number) result.getProperty("total")).longValue()).isEqualTo(3L);
    assertThat(((Number) result.getProperty("pa")).longValue()).isEqualTo(2L);
    assertThat((boolean) results.hasNext()).isFalse();
  }

  /**
   * Regression test for issue #3858 (variant):
   * When RETURN has both aggregations and a non-aggregated grouping key,
   * the CASE arguments must not act as additional grouping keys.
   */
  @Test
  void aggregationWithCaseAndGroupByKey() {
    // category is the real grouping key; sum(CASE...) must aggregate per category, not per loc.state
    final ResultSet results = database.query("opencypher",
        """
        UNWIND [{state: 'NY', cat: 'A'}, {state: 'PA', cat: 'A'}, {state: 'PA', cat: 'B'}] AS loc \
        RETURN loc.cat AS category, sum(CASE WHEN loc.state = 'PA' THEN 1 ELSE 0 END) AS pa \
        ORDER BY category""");

    assertThat((boolean) results.hasNext()).isTrue();
    final Result rowA = results.next();
    assertThat((Object) rowA.getProperty("category")).isEqualTo("A");
    assertThat(((Number) rowA.getProperty("pa")).longValue()).isEqualTo(1L);

    assertThat((boolean) results.hasNext()).isTrue();
    final Result rowB = results.next();
    assertThat((Object) rowB.getProperty("category")).isEqualTo("B");
    assertThat(((Number) rowB.getProperty("pa")).longValue()).isEqualTo(1L);

    assertThat((boolean) results.hasNext()).isFalse();
  }

  @Test
  void nestedCaseExpressions() {
    // Nested CASE expressions
    final ResultSet results = database.query("opencypher",
        """
        MATCH (p:Person) WHERE p.name = 'Bob' RETURN p.name, \
        CASE \
          WHEN p.age < 18 THEN 'minor' \
          ELSE CASE \
            WHEN p.age < 30 THEN 'young adult' \
            WHEN p.age < 65 THEN 'adult' \
            ELSE 'senior' \
          END \
        END as category""");

    assertThat((boolean) results.hasNext()).isTrue();
    final Result result = results.next();
    assertThat((Object) result.getProperty("category")).isEqualTo("young adult"); // Bob is 25
  }

  /**
   * Issue #5083: simple CASE (CASE expr WHEN value) with numeric operands in a WHERE clause returned
   * no rows because the WHEN equality used strict Java {@code Object.equals()}, which fails when the
   * property and the literal are different numeric boxed types (e.g. Integer vs Long).
   */
  @Test
  void simpleCaseNumericWhenInWhereClause() {
    database.transaction(() -> {
      database.getSchema().createVertexType("BugNode");
      database.newVertex("BugNode").set("id", 1).set("val", 10).save();
      database.newVertex("BugNode").set("id", 2).set("val", 50).save();
      database.newVertex("BugNode").set("id", 3).set("val", 30).save();
      database.newVertex("BugNode").set("id", 4).set("val", 10).save();
    });

    final ResultSet results = database.query("opencypher",
        """
        MATCH (n:BugNode) \
        WHERE CASE n.val \
                WHEN 10 THEN 'low' \
                WHEN 50 THEN 'high' \
                ELSE 'mid' \
              END = 'low' \
        RETURN n.id AS id, n.val AS val \
        ORDER BY id""");

    int count = 0;
    while (results.hasNext()) {
      final Result result = results.next();
      final int id = ((Number) result.getProperty("id")).intValue();
      assertThat(id).isIn(1, 4);
      count++;
    }
    assertThat(count).isEqualTo(2);
  }

  /**
   * Issue #5083: the extended CASE WHEN equality must also fold numeric types when producing a value
   * (not only when used as a WHERE predicate).
   */
  @Test
  void simpleCaseNumericWhenReturnsValue() {
    database.transaction(() -> {
      database.getSchema().createVertexType("BugNode2");
      database.newVertex("BugNode2").set("id", 1).set("val", 10L).save();
    });

    final ResultSet results = database.query("opencypher",
        """
        MATCH (n:BugNode2) RETURN \
        CASE n.val \
          WHEN 10 THEN 'low' \
          WHEN 50 THEN 'high' \
          ELSE 'mid' \
        END AS bucket""");

    assertThat((boolean) results.hasNext()).isTrue();
    assertThat((Object) results.next().getProperty("bucket")).isEqualTo("low");
  }

  // Regression: #8996
  @Test
  void simpleCaseMatchesListAndMapLiterals() {
    database.transaction(() -> database.command("opencypher",
        "CREATE (:N {id: 1, tags: []}), (:N {id: 2, tags: ['a']}), (:N {id: 3, tags: ['a', 'b']})"));
    assertThat(column("MATCH (n:N) RETURN CASE n.tags WHEN [] THEN 'empty' WHEN ['a'] THEN 'just a' ELSE 'other' END AS v ORDER BY n.id",
        "v")).containsExactly("empty", "just a", "other");
    assertThat(column("RETURN CASE [1, 2] WHEN [1, 2] THEN 'match' ELSE 'no match' END AS v", "v")).containsExactly("match");
    assertThat(column("RETURN CASE {k: 1} WHEN {k: 1} THEN 'match' ELSE 'no match' END AS v", "v")).containsExactly("match");
    assertThat(column("RETURN CASE [1, 2] WHEN [1, 3] THEN 'match' ELSE 'no match' END AS v", "v")).containsExactly("no match");
  }

  // Regression: #8996
  @Test
  void simpleCaseSupportsSeveralWhenValues() {
    assertThat(column("UNWIND [1, 2, 3, 4] AS x RETURN CASE x WHEN 1, 2 THEN 'low' WHEN 3 THEN 'three' ELSE 'other' END AS v", "v"))
        .containsExactly("low", "low", "three", "other");
  }

  // Regression: #8996
  @Test
  void simpleCaseComparisonForms() {
    assertThat(column("UNWIND [1, null] AS v RETURN CASE v WHEN IS NULL THEN 'n' ELSE 'v' END AS r", "r")).containsExactly("v", "n");
    assertThat(column("UNWIND [1, null] AS v RETURN CASE v WHEN IS NOT NULL THEN 'v' ELSE 'n' END AS r", "r")).containsExactly("v", "n");
    assertThat(column("UNWIND [1, 7, -3] AS v RETURN CASE v WHEN > 5 THEN 'big' WHEN < 0 THEN 'neg' ELSE 'mid' END AS r", "r"))
        .containsExactly("mid", "big", "neg");
    assertThat(column("UNWIND [1, 7, -3] AS v RETURN CASE v WHEN > 5, < 0 THEN 'out' ELSE 'in' END AS r", "r"))
        .containsExactly("in", "out", "out");
    assertThat(column("UNWIND ['a b', 'x'] AS v RETURN CASE v WHEN = 'a b' THEN 'hit' ELSE 'miss' END AS r", "r"))
        .containsExactly("hit", "miss");
    assertThat(column("UNWIND ['a bc', 'xbc', 'zz'] AS v RETURN CASE v WHEN STARTS WITH 'a b' THEN 'hit' WHEN ENDS WITH 'bc' THEN 'end' ELSE 'miss' END AS r", "r"))
        .containsExactly("hit", "end", "miss");
  }

  // Regression: #8996
  @Test
  void comparisonFormCaseEvaluatesItsOperandOnce() {
    // a non-deterministic operand must be one value for every WHEN: with three re-evaluations the three
    // thresholds below would not partition [0,1) and some rows would fall through to 'none'
    assertThat(column("UNWIND range(1, 300) AS i RETURN CASE rand() WHEN < 0.3 THEN 'a' WHEN >= 0.3 THEN 'b' ELSE 'none' END AS r", "r"))
        .doesNotContain("none");
    // an aggregate operand is computed once and compared by every WHEN
    assertThat(column("UNWIND range(1, 10) AS i RETURN CASE count(*) WHEN > 20 THEN 'big' WHEN > 5 THEN 'mid' ELSE 'small' END AS r", "r"))
        .containsExactly("mid");
    assertThat(column("UNWIND [1, 2] AS v WITH v RETURN CASE v WHEN > 1 THEN 'x' ELSE 'y' END AS r", "r")).containsExactly("y", "x");
  }

  // Regression: #8996
  @Test
  void nestedComparisonFormCaseKeepsEachOperand() {
    assertThat(column("UNWIND [0, 3, 9] AS v RETURN CASE v WHEN > 1 THEN CASE v * 2 WHEN > 10 THEN 'huge' ELSE 'mid' END ELSE 'low' END AS r", "r"))
        .containsExactly("low", "mid", "huge");
    assertThat(column("UNWIND [1, 6] AS v RETURN CASE v WHEN > CASE v WHEN > 5 THEN 100 ELSE 0 END THEN 'gt' ELSE 'le' END AS r", "r"))
        .containsExactly("gt", "le");
  }

  private List<Object> column(final String query, final String column, final Object... params) {
    final List<Object> out = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query, params)) {
      while (rs.hasNext()) {
        final Result r = rs.next();
        out.add(r.getProperty(column));
      }
    }
    return out;
  }
}
