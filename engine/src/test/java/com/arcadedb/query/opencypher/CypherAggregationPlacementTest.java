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
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Where an aggregating function may be written: in the arguments of a CALL and the WHERE of its YIELD, in an UNWIND and in the
 * ORDER BY of an aggregating projection.
 */
class CypherAggregationPlacementTest {
  // Regression: #14304
  /**
   * Regression test for https://github.com/ArcadeData/arcadedb/issues/14304: an aggregating function in the arguments of a
   * procedure CALL, or in the {@code WHERE} after its {@code YIELD}, is refused before the statement runs, as Neo4j refuses it
   * (openCypher TCK Call1 [16]). The aggregate used to be evaluated over a single row, and the call answered rows that read as a
   * result.
   *
   * @author lvca (l.garulli@arcadedata.com)
   */
  @Nested
  class CallArguments extends TestHelper {
    @Override
    protected void beginTest() {
      database.getSchema().createVertexType("P");
      database.transaction(() -> database.command("opencypher", "CREATE (:P {id: 1}), (:P {id: 2})"));
    }

    private List<Result> rows(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        return rs.stream().toList();
      }
    }

    @Test
    void anAggregateInTheArgumentsOfACallIsRefused() {
      for (final String query : List.of(
          "CALL apoc.text.join(['a'], toString(count(*))) YIELD value RETURN value",
          "MATCH (n:P) CALL apoc.text.join(['a'], toString(count(n))) YIELD value RETURN value",
          "UNWIND [1, 2] AS i CALL apoc.text.join([toString(sum(i))], ',') YIELD value RETURN value",
          "CALL apoc.text.join(['a'], toString(count(*)))"))
        assertThatThrownBy(() -> rows(query)).as(query).isInstanceOf(CommandParsingException.class)
            .hasMessageContaining("InvalidAggregation");
    }

    @Test
    void anAggregateInTheWhereOfAYieldIsRefused() {
      for (final String query : List.of(
          "UNWIND [1, 2] AS i CALL db.labels() YIELD label WHERE count(label) > 0 RETURN label",
          "CALL db.labels() YIELD label WHERE size(collect(label)) > 0 RETURN label"))
        assertThatThrownBy(() -> rows(query)).as(query).isInstanceOf(CommandParsingException.class)
            .hasMessageContaining("InvalidAggregation");
    }

    /** What the refusal asks for: the aggregate in a WITH before the CALL. A subquery expression stays legal in an argument. */
    @Test
    void anAggregateInAPrecedingWithIsAccepted() {
      assertThat(rows("MATCH (n:P) WITH count(n) AS c CALL apoc.text.join(['a', toString(c)], '-') YIELD value RETURN value"))
          .extracting(r -> r.getProperty("value")).containsExactly("a-2");
      assertThat(rows("CALL apoc.text.join(['a', toString(COUNT { MATCH (n:P) RETURN n })], '-') YIELD value RETURN value"))
          .extracting(r -> r.getProperty("value")).containsExactly("a-2");
      assertThat(rows("CALL db.labels() YIELD label WHERE label = 'P' RETURN label")).extracting(r -> r.getProperty("label"))
          .containsExactly("P");
    }
  }

  // Regression: #14327
  /**
   * Regression test for https://github.com/ArcadeData/arcadedb/issues/14327: an aggregate in the expression of an UNWIND is refused
   * before the statement runs, as Neo4j refuses it. It used to be evaluated once per row, as if each row were alone, so
   * {@code UNWIND collect(n.id) AS m} silently answered no row and {@code UNWIND [count(*)] AS x} answered 1 for every row.
   *
   * @author lvca (l.garulli@arcadedata.com)
   */
  @Nested
  class Unwind extends TestHelper {
    @Override
    protected void beginTest() {
      database.getSchema().createVertexType("P");
      database.transaction(() -> database.command("opencypher", "CREATE (:P {id: 1}), (:P {id: 2}), (:P {id: 3})"));
    }

    private List<Result> rows(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        return rs.stream().toList();
      }
    }

    @Test
    void anAggregateInTheUnwindExpressionIsRefused() {
      for (final String expression : List.of("count(*)", "collect(n)", "collect(n.id)", "sum(n.id)", "[count(*)][0]",
          "CASE WHEN count(*) > 0 THEN 1 END", "count(*) + 1", "abs(count(*))", "size(collect(n))", "count(DISTINCT n)",
          "max(n.id) + 1", "{k: count(*)}.k", "count(*) > 0", "toString(count(*))", "[x IN collect(n.id) | x]")) {
        for (final String query : List.of("MATCH (n:P) UNWIND " + expression + " AS x RETURN x",
            "MATCH (n:P) UNWIND [" + expression + "] AS x RETURN x"))
          assertThatThrownBy(() -> rows(query)).as(query).isInstanceOf(CommandParsingException.class)
              .hasMessageContaining("InvalidAggregation");
      }
    }

    /** The UNWIND of a subquery body, of a COLLECT body and of a UNION branch is checked as well. */
    @Test
    void anAggregateInANestedUnwindIsRefused() {
      for (final String query : List.of("MATCH (n:P) CALL (n) { UNWIND collect(n.id) AS m RETURN m } RETURN m",
          "MATCH (n:P) RETURN COLLECT { UNWIND [count(*)] AS x RETURN x } AS l",
          "MATCH (n:P) RETURN n.id AS x UNION MATCH (n:P) UNWIND collect(n.id) AS x RETURN x"))
        assertThatThrownBy(() -> rows(query)).as(query).isInstanceOf(CommandParsingException.class)
            .hasMessageContaining("InvalidAggregation");
    }

    /** What the refusal asks for, a subquery expression and a list of non-aggregates keep working. */
    @Test
    void theLegalFormsAreAccepted() {
      assertThat(rows("MATCH (n:P) WITH collect(n.id) AS ids UNWIND ids AS m RETURN m ORDER BY m"))
          .extracting(r -> ((Number) r.getProperty("m")).intValue()).containsExactly(1, 2, 3);
      assertThat(rows("MATCH (n:P) UNWIND COLLECT { MATCH (m:P) RETURN m.id } AS x RETURN n.id, x")).hasSize(9);
      assertThat(rows("MATCH (n:P) UNWIND [x IN [1, 2] | x * n.id] AS y RETURN y")).hasSize(6);
    }
  }

  // Regression: #14543
  /**
   * Regression test for https://github.com/ArcadeData/arcadedb/issues/14543: in an aggregating RETURN or WITH, an ORDER BY key
   * that is an expression over a projected aggregate ({@code count(*) + 0}, {@code -count(*)}), or that spells the aggregate in
   * another letter case ({@code COUNT(*)} against {@code count(*)}), sorts on the value of the group, as Neo4j does. The rows used
   * to keep their group order, so a LIMIT answered the wrong group. An aggregate that no projection item computes on its own is
   * refused, as Neo4j refuses it, where it used to be accepted and not sort.
   *
   * @author lvca (l.garulli@arcadedata.com)
   */
  @Nested
  class OrderByExpression extends TestHelper {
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
}
