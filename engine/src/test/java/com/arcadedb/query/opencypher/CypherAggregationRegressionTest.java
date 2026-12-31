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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.exception.ArithmeticErrorException;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.serializer.BinaryComparator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for what makes a RETURN or WITH item an aggregation: an aggregate under a boolean operator, inside a map,
 * reduce(), a list slice or a CASE, aggregating maps reading a variable that is not a grouping key, and a non-aggregating CASE
 * used as a grouping key, and min()/max()/percentiles over integers beyond 2^53 compared by value; an aggregate nested in
 * another one in every position the semantic validation walks, and sum() of integers beyond the 64-bit range.
 *
 * Each nested class holds the regression tests of one GitHub issue, with the description of the bug on the class and the issue number above each test.
 */
class CypherAggregationRegressionTest {
  /**
   * Regression tests for #11597: a RETURN or WITH item whose aggregate sits under AND, OR, XOR, NOT, IS NULL,
   * IS NOT NULL, IN, STARTS WITH, ENDS WITH, CONTAINS or =~ was taken for a grouping key: {@code RETURN 2 IN collect(n.x)}
   * gave one row per input row, each evaluated on that row alone, and no row at all over an empty input. With no grouping
   * key an aggregation answers exactly one row.
   */
  @Nested
  class AggregateInsideBoolean extends TestHelper {

    @Override
    protected void beginTest() {
      database.transaction(() -> database.command("opencypher",
          "CREATE (:A {x: 1, s: 'a', g: 1}), (:A {x: 2, s: 'b', g: 1}), (:A {x: 3, s: 'c', g: 2})"));
    }

    // Regression: #11597
    @Test
    void anAggregateUnderABooleanOperatorAggregatesTheWholeInput() {
      final Object[][] cases = {
          { "MATCH (n:A) RETURN 2 IN collect(n.x) AS c", true },
          { "MATCH (n:A) RETURN 9 IN collect(n.x) AS c", false },
          { "MATCH (n:A) RETURN max(n.x) IS NULL AS c", false },
          { "MATCH (n:A) RETURN head(collect(n.x)) IS NOT NULL AS c", true },
          { "MATCH (n:A) RETURN count(n) > 0 AND true AS c", true },
          { "MATCH (n:A) RETURN count(n) > 5 OR false AS c", false },
          { "MATCH (n:A) RETURN count(n) = 3 XOR false AS c", true },
          { "MATCH (n:A) RETURN NOT (count(n) > 0) AS c", false },
          { "MATCH (n:A) RETURN count(n) > 0 AND min(n.x) = 1 AS c", true },
          { "MATCH (n:A) RETURN max(n.s) STARTS WITH 'c' AS c", true },
          { "MATCH (n:A) RETURN min(n.s) ENDS WITH 'a' AS c", true },
          { "MATCH (n:A) RETURN max(n.s) CONTAINS 'b' AS c", false },
          { "MATCH (n:A) RETURN max(n.s) =~ 'c' AS c", true },
          { "MATCH (n:A) WITH 2 IN collect(n.x) AS c RETURN c", true },
          { "MATCH (n:A) WITH count(n) > 0 AND true AS c RETURN c", true },
          { "MATCH (n:Nope) RETURN max(n.x) IS NULL AS c", true },
          { "MATCH (n:Nope) RETURN 2 IN collect(n.x) AS c", false },
          { "MATCH (n:Nope) RETURN NOT (count(n) > 0) AS c", true } };
      for (final Object[] testCase : cases)
        assertThat(values((String) testCase[0], "c")).as((String) testCase[0]).containsExactly(testCase[1]);
    }

    // Regression: #11597
    @Test
    void anAggregateUnderABooleanOperatorAggregatesEachGroup() {
      assertThat(rows("MATCH (n:A) RETURN n.g AS g, 2 IN collect(n.x) AS c ORDER BY g")).containsExactly("1:true", "2:false");
      assertThat(rows("MATCH (n:A) RETURN n.g AS g, count(n) > 1 AND true AS c ORDER BY g")).containsExactly("1:true", "2:false");
      assertThat(rows("MATCH (n:A) RETURN n.g AS g, max(n.s) STARTS WITH 'c' AS c ORDER BY g"))
          .containsExactly("1:false", "2:true");
      assertThat(rows("MATCH (n:A) WITH n.g AS g, NOT (count(n) > 1) AS c RETURN g, c ORDER BY g"))
          .containsExactly("1:false", "2:true");
    }

    private List<Object> values(final String query, final String column) {
      final List<Object> out = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          out.add(rs.next().getProperty(column));
      }
      return out;
    }

    private List<String> rows(final String query) {
      final List<String> out = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext()) {
          final Result r = rs.next();
          out.add(r.<Number>getProperty("g").longValue() + ":" + r.getProperty("c"));
        }
      }
      return out;
    }
  }

  /**
   * Regression tests for #11770: an aggregate inside a map projection, inside a map literal entry (wrapped in another
   * expression), inside reduce() (wrapped in another expression), inside the bounds of a list slice or under a chained
   * property access was not treated as an aggregation: the item became a grouping key evaluated once per input row, or (a map projection) the
   * column vanished from the row. With no grouping key an aggregation answers exactly one row.
   */
  @Nested
  class AggregateInsideMapAndReduce extends TestHelper {

    @Override
    protected void beginTest() {
      database.transaction(() -> database.command("opencypher", """
          CREATE (:P {v: 1, g: 1}), (:P {v: 2, g: 1}), (:P {v: 3, g: 2}),
                 (a:Person {name: 'a'})-[:KNOWS]->(:Person {name: 'b'}), (a)-[:KNOWS]->(:Person {name: 'c'})"""));
    }

    // Regression: #11770
    @Test
    void anAggregateNestedInAMapLiteralEntryAggregatesTheWholeInput() {
      assertThat(values("MATCH (n:P) RETURN {c: size(collect(n.v))} AS m", "m")).containsExactly(Map.of("c", 3L));
      assertThat(values("MATCH (n:P) RETURN {c: count(*) > 0} AS m", "m")).containsExactly(Map.of("c", true));
      assertThat(values("MATCH (n:P) RETURN {c: toString(count(*))} AS m", "m")).containsExactly(Map.of("c", "3"));
      assertThat(values("MATCH (n:P) RETURN {c: NOT count(*) = 0} AS m", "m")).containsExactly(Map.of("c", true));
      assertThat(values("MATCH (n:P) WITH {c: size(collect(n.v))} AS m RETURN m", "m")).containsExactly(Map.of("c", 3L));
      // An empty input still answers the one aggregate row
      assertThat(values("MATCH (n:P) WHERE n.v > 99 RETURN {c: size(collect(n.v))} AS m", "m")).containsExactly(Map.of("c", 0L));
    }

    // Regression: #11770
    @Test
    void anAggregateNestedInReduceAggregatesTheWholeInput() {
      assertThat(values("MATCH (n:P) RETURN reduce(s = 0, x IN tail(collect(n.v)) | s + x) AS r", "r")).containsExactly(5L);
      assertThat(values("MATCH (n:P) RETURN reduce(s = count(*), x IN [1, 2] | s + x) AS r", "r")).containsExactly(6L);
      assertThat(values("MATCH (n:P) WITH reduce(s = 0, x IN tail(collect(n.v)) | s + x) AS r RETURN r", "r")).containsExactly(5L);
      // allReduce() shares the shape: the aggregate nested in the list operand
      assertThat(values("MATCH (n:P) RETURN allReduce(s = 0, x IN tail(collect(n.v)) | s + x, s < 10) AS r", "r")).containsExactly(true);
      assertThat(values("MATCH (n:P) RETURN allReduce(s = 0, x IN tail(collect(n.v)) | s + x, s < 3) AS r", "r")).containsExactly(false);
    }

    // Regression: #11770
    @Test
    void anAggregateInAMapProjectionIsProjected() {
      assertThat(values("MATCH (p:Person)-[:KNOWS]->(f) RETURN p{.name, n: count(f)} AS m", "m"))
          .containsExactly(Map.of("name", "a", "n", 2L));
      assertThat(values("MATCH (p:Person)-[:KNOWS]->(f) RETURN p{.name, n: size(collect(f.name))} AS m", "m"))
          .containsExactly(Map.of("name", "a", "n", 2L));

      final List<Object> friends = values("MATCH (p:Person)-[:KNOWS]->(f) RETURN p{.name, friends: collect(f.name)} AS m", "m");
      assertThat(friends).hasSize(1);
      assertThat(((Map<?, ?>) friends.getFirst()).get("name")).isEqualTo("a");
      assertThat((List<Object>) ((Map<?, ?>) friends.getFirst()).get("friends")).containsExactlyInAnyOrder("b", "c");

      final List<Object> viaWith = values(
          "MATCH (p:Person)-[:KNOWS]->(f) WITH p{.name, friends: collect(f.name)} AS m RETURN m", "m");
      assertThat(viaWith).hasSize(1);
      assertThat((List<Object>) ((Map<?, ?>) viaWith.getFirst()).get("friends")).containsExactlyInAnyOrder("b", "c");
    }

    // Regression: #11770
    @Test
    void anAggregateInsideAMapOrReduceAggregatesEachGroup() {
      assertThat(rows("MATCH (n:P) RETURN n.g AS g, {c: size(collect(n.v))} AS c ORDER BY g")).containsExactly("1:{c=2}", "2:{c=1}");
      assertThat(rows("MATCH (n:P) RETURN n.g AS g, reduce(s = 0, x IN tail(collect(n.v)) | s + x) AS c ORDER BY g"))
          .containsExactly("1:2", "2:0");
    }

    // Regression: #11770
    @Test
    void anAggregateInsideOtherCompositeNodesAggregatesTheWholeInput() {
      final Object[][] cases = {
          // list slice bounds
          { "MATCH (n:P) RETURN [10, 20, 30, 40][0..count(*)] AS c", List.of(10L, 20L, 30L) },
          // chained property access over an aggregate
          { "MATCH (n:P) RETURN collect({v: n.v})[0].v + count(*) AS c", 4L } };
      for (final Object[] testCase : cases)
        assertThat(values((String) testCase[0], "c")).as((String) testCase[0]).containsExactly(testCase[1]);
    }

    private List<Object> values(final String query, final String column) {
      final List<Object> out = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          out.add(rs.next().getProperty(column));
      }
      return out;
    }

    private List<String> rows(final String query) {
      final List<String> out = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext()) {
          final Result r = rs.next();
          out.add(r.<Number>getProperty("g").longValue() + ":" + r.getProperty("c"));
        }
      }
      return out;
    }
  }

  /**
   * Issue #12316: an aggregating map literal or map projection reading a variable that is not a grouping key folded every
   * input row into one group and read that variable from an arbitrary row.
   * <ul>
   *   <li>a map projection groups by its own variable, as Neo4j does ({@code RETURN p{.name, n: count(f)}}: one row per p);</li>
   *   <li>a map literal, a list, a {@code CASE} or a {@code reduce()} reading a non-grouping variable is ambiguous, as the
   *   arithmetic form already was (Neo4j 42I18);</li>
   *   <li>an aggregate inside a pattern comprehension is refused, as in a list comprehension.</li>
   * </ul>
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class AggregatingMapGrouping extends TestHelper {

    @Override
    protected void beginTest() {
      database.transaction(() -> database.command("opencypher", """
          CREATE (a:Person {name:'a', age: 30})-[:KNOWS]->(:Person {name:'b', age: 1}), (a)-[:KNOWS]->(:Person {name:'c', age: 2}),
                 (d:Person {name:'d', age: 40})-[:KNOWS]->(:Person {name:'e', age: 3})"""));
    }

    // Regression: #12316
    @Test
    void aMapProjectionGroupsByItsVariable() {
      assertThat(values("MATCH (p:Person)-[:KNOWS]->(f) RETURN p{.name, n: count(f)} AS m ORDER BY m.name", "m"))
          .containsExactly(Map.of("name", "a", "n", 2L), Map.of("name", "d", "n", 1L));

      assertThat(values("MATCH (p:Person)-[:KNOWS]->(f) WITH p{.name, n: count(f)} AS m RETURN m ORDER BY m.name", "m"))
          .containsExactly(Map.of("name", "a", "n", 2L), Map.of("name", "d", "n", 1L));

      // The projection's own entries may read its variable in any shape: it is single-valued per group
      assertThat(values("MATCH (p:Person)-[:KNOWS]->(f) RETURN p{up: toUpper(p.name), n: count(f) + p.age} AS m ORDER BY m.up",
          "m")).containsExactly(Map.of("up", "A", "n", 32L), Map.of("up", "D", "n", 41L));

      // Nested under a map literal or a function, the projection still groups
      assertThat(values("MATCH (p:Person)-[:KNOWS]->(f) RETURN {who: p{.name, n: count(f)}} AS m ORDER BY m.who.name", "m"))
          .containsExactly(Map.of("who", Map.of("name", "a", "n", 2L)), Map.of("who", Map.of("name", "d", "n", 1L)));

      // As the initial value of a reduce(), the projection still groups
      assertThat(values("MATCH (p:Person)-[:KNOWS]->(f) RETURN 0 AS k, reduce(m = p{.name, n: count(f)}, x IN [] | m) AS m ORDER BY m.name",
          "m")).containsExactly(Map.of("name", "a", "n", 2L), Map.of("name", "d", "n", 1L));
      // Under an index, a slice or a chained property access, the projection still groups
      assertThat(values("MATCH (p:Person)-[:KNOWS]->(f) RETURN [p{.name, n: count(f)}][0] AS m ORDER BY m.name", "m"))
          .containsExactly(Map.of("name", "a", "n", 2L), Map.of("name", "d", "n", 1L));
      assertThat(values("MATCH (p:Person)-[:KNOWS]->(f) RETURN p{.name, n: count(f)}.n AS m ORDER BY m", "m"))
          .containsExactly(1L, 2L);

      final List<Object> friends = values("MATCH (p:Person)-[:KNOWS]->(f) RETURN p{.name, friends: collect(f.name)} AS m ORDER BY m.name",
          "m");
      assertThat(friends).hasSize(2);
      assertThat((List<Object>) ((Map<?, ?>) friends.get(0)).get("friends")).containsExactlyInAnyOrder("b", "c");
      assertThat((List<Object>) ((Map<?, ?>) friends.get(1)).get("friends")).containsExactly("e");
    }

    // Regression: #12316
    @Test
    void aMapProjectionNextToItsVariableOrOtherKeysGroupsOnce() {
      // Projected bare as well: still one group per p, and the hidden key is not added twice
      final List<Map<String, Object>> rows = rowMaps("MATCH (p:Person)-[:KNOWS]->(f) RETURN p.name AS name, p{n: count(f)} AS m ORDER BY name");
      assertThat(rows).hasSize(2);
      assertThat(rows.get(0)).containsEntry("name", "a").containsEntry("m", Map.of("n", 2L));
      assertThat(rows.get(1)).containsEntry("name", "d").containsEntry("m", Map.of("n", 1L));
      // The hidden grouping key never reaches the row
      assertThat(rows.get(0).keySet()).containsExactlyInAnyOrder("name", "m");

      assertThat(rowMaps("MATCH (p:Person)-[:KNOWS]->(f) RETURN p, p{n: count(f)} AS m")).hasSize(2);

      // A map projection with no aggregate in it groups nothing
      assertThat(values("MATCH (p:Person)-[:KNOWS]->(f) RETURN count(f) AS c", "c")).containsExactly(3L);
    }

    // Regression: #12316
    @Test
    void aMapLiteralReadingANonGroupingVariableIsAmbiguous() {
      assertAmbiguous("MATCH (p:Person)-[:KNOWS]->(f) RETURN {name: p.name, n: count(f)} AS m");
      assertAmbiguous("MATCH (p:Person)-[:KNOWS]->(f) WITH {name: p.name, n: count(f)} AS m RETURN m");
      // The arithmetic form was already refused
      assertAmbiguous("MATCH (p:Person)-[:KNOWS]->(f) RETURN p.name + count(f) AS m");
      // A list, a CASE, a reduce() reading a non-grouping variable
      assertAmbiguous("MATCH (p:Person)-[:KNOWS]->(f) RETURN [p.name, count(f)] AS m");
      assertAmbiguous("MATCH (p:Person)-[:KNOWS]->(f) RETURN CASE WHEN p.age > 35 THEN count(f) ELSE 0 END AS m");
      assertAmbiguous("MATCH (p:Person)-[:KNOWS]->(f) RETURN reduce(s = count(f), x IN [p.age] | s + x) AS m");
      // A map projection entry reading another variable that is not a grouping key
      assertAmbiguous("MATCH (p:Person)-[:KNOWS]->(f) RETURN p{.name, other: f.name, n: count(*)} AS m");
      // Another property of a variable whose property is the key is not a key (Neo4j 42I18)
      assertAmbiguous("MATCH (p:Person)-[:KNOWS]->(f) RETURN p.name, {old: p.age > 35, n: count(f)} AS m");
      // A scalar function or a predicate mixing a non-grouping property with an aggregate
      assertAmbiguous("MATCH (p:Person)-[:KNOWS]->(f) RETURN {age: coalesce(p.age, count(f))} AS m");
      assertAmbiguous("MATCH (p:Person)-[:KNOWS]->(f) RETURN coalesce(p.age, count(f)) AS m");
      assertAmbiguous("MATCH (p:Person)-[:KNOWS]->(f) RETURN p.name AS k, {isB: f.name IN ['b'], n: count(f)} AS m");
      // A logical operator over a non-grouping value, next to an aggregate or wrapping one
      assertAmbiguous("UNWIND [{v: true}, {v: false}] AS p RETURN {v: p.v AND true, n: count(*)} AS m");
      assertAmbiguous("UNWIND [{v: true}, {v: false}] AS p RETURN p.v OR count(*) > 0 AS m");
      // Only the exact property projected is a key: p.v varies within the group of p.k
      assertAmbiguous("UNWIND [{k: 1, v: 10}, {k: 1, v: 20}] AS p RETURN p.k AS k, {v: p.v, n: count(*)} AS m");
      assertAmbiguous("UNWIND [{k: 1, v: 10}, {k: 1, v: 20}] AS p RETURN p.k, p.v + count(*) AS m");
      // An output alias is not the incoming variable it shadows
      assertAmbiguous("UNWIND [{k: 1, v: 'a'}, {k: 1, v: 'b'}] AS p RETURN p.k AS p, {v: toUpper(p.v), n: count(*)} AS m");
      // A list next to an aggregate reading a non-grouping variable: group by it first
      assertAmbiguous("MATCH (p:Person)-[:KNOWS]->(f) RETURN collect(f) + [p] AS m");
      // The error names the variable and the way out
      assertThatThrownBy(() -> values("MATCH (p:Person)-[:KNOWS]->(f) RETURN collect(f) + [p] AS m", "m"))
          .hasMessageContaining("'p', which is not a grouping key").hasMessageContaining("WITH p, collect(...)");
      assertThat(values("MATCH (p:Person)-[:KNOWS]->(f) WITH p, collect(f) AS fs RETURN size(fs + [p]) AS m ORDER BY m", "m"))
          .containsExactly(2L, 3L);
    }

    // Regression: #12316
    @Test
    void aMapLiteralOverGroupingKeysIsAccepted() {
      assertThat(values("MATCH (p:Person)-[:KNOWS]->(f) RETURN p.name AS k, {name: p.name, n: count(f)} AS m ORDER BY k", "m"))
          .containsExactly(Map.of("name", "a", "n", 2L), Map.of("name", "d", "n", 1L));
      // A grouping-key property inside a larger expression (TCK Return6 [6])
      assertThat(values("MATCH (p:Person)-[:KNOWS]->(f) RETURN p.name AS k, {isA: p.name = 'a', n: count(f)} AS m ORDER BY k", "m"))
          .containsExactly(Map.of("isA", true, "n", 2L), Map.of("isA", false, "n", 1L));
      // A complex expression over a variable projected as itself is single-valued per group
      assertThat(values("MATCH (p:Person)-[:KNOWS]->(f) RETURN p, {up: toUpper(p.name), n: count(f)} AS m ORDER BY m.up", "m"))
          .containsExactly(Map.of("up", "A", "n", 2L), Map.of("up", "D", "n", 1L));
      assertThat(values("MATCH (p:Person)-[:KNOWS]->(f) RETURN p, p.age * 2 + count(f) AS m ORDER BY m", "m"))
          .containsExactly(62L, 81L);
      // Constants and the names reduce() binds are not grouping questions
      assertThat(values("MATCH (p:Person)-[:KNOWS]->(f) RETURN {n: count(f), k: 'x'} AS m", "m")).containsExactly(Map.of("n", 3L, "k", "x"));
      assertThat(values("MATCH (p:Person)-[:KNOWS]->(f) RETURN reduce(s = count(f), x IN [1, 2] | s + x) AS m", "m"))
          .containsExactly(6L);
    }

    // Regression: #12316
    @Test
    void anAggregateInAPatternComprehensionIsRefused() {
      assertThatThrownBy(() -> values("MATCH (n:Person) RETURN [(n)-[:KNOWS]->(x) | count(*)] AS m", "m"))
          .hasMessageContaining("pattern comprehension");
      assertThatThrownBy(() -> values("MATCH (n:Person) RETURN [x IN [1, 2] | count(*)] AS m", "m"))
          .hasMessageContaining("list comprehension");
      // An aggregate wrapped in a function inside a list comprehension is still one
      assertThatThrownBy(() -> values("MATCH (n:Person) RETURN [x IN [1, 2] | toString(count(*))] AS m", "m"))
          .hasMessageContaining("list comprehension");
    }

    private void assertAmbiguous(final String query) {
      assertThatThrownBy(() -> values(query, "m")).as(query).hasMessageContaining("AmbiguousAggregationExpression");
    }

    private List<Object> values(final String query, final String column) {
      final List<Object> values = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          values.add(rs.next().getProperty(column));
      }
      return values;
    }

    private List<Map<String, Object>> rowMaps(final String query) {
      final List<Map<String, Object>> rows = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          rows.add(rs.next().toMap());
      }
      return rows;
    }
  }

  /**
   * Regression test for issue #5206: a non-aggregating CASE expression used as a grouping key beside
   * count() in the same RETURN clause must be evaluated per input row, like any other grouping key,
   * matching openCypher / Neo4j semantics. ArcadeDB returned the ELSE value (0) instead of the value
   * produced by every input row (1).
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class CaseGroupingKey {
    private Database database;

    @BeforeEach
    void setUp() {
      database = new DatabaseFactory("./target/databases/testopencypher-case5206").create();
      database.transaction(() -> database.command("opencypher",
          "CREATE (a:A {v:1}), (a)-[:R {w:10}]->(:B {v:2}), (a)-[:R {w:20}]->(:B {v:3})"));
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    // Regression: #5206
    @Test
    void caseGroupingKeyBesideCount() {
      final ResultSet rs = database.query("opencypher",
          "PROFILE MATCH (a:A)-[:R]->(b) RETURN a.v AS av, CASE WHEN b.v > 1 THEN 1 ELSE 0 END AS flag, count(b) AS cnt");
      assertThat(rs.hasNext()).isTrue();
      final Result row = rs.next();
      assertThat(((Number) row.getProperty("av")).intValue()).isEqualTo(1);
      assertThat(((Number) row.getProperty("flag")).intValue()).isEqualTo(1);
      assertThat(((Number) row.getProperty("cnt")).intValue()).isEqualTo(2);
      assertThat(rs.hasNext()).isFalse();
      // A grouping key referencing the counted variable must NOT use the count-edges fast path
      assertThat(rs.getExecutionPlan().get().prettyPrint(0, 2)).doesNotContain("COUNT EDGES RETURN");
    }

    // Regression: #5206
    @Test
    void caseGroupingKeySplitsGroups() {
      // b.v = 2 -> flag 0, b.v = 3 -> flag 1: two distinct groups, one row each
      final ResultSet rs = database.query("opencypher",
          "MATCH (a:A)-[:R]->(b) RETURN CASE WHEN b.v > 2 THEN 1 ELSE 0 END AS flag, count(b) AS cnt ORDER BY flag");
      assertThat(rs.hasNext()).isTrue();
      Result row = rs.next();
      assertThat(((Number) row.getProperty("flag")).intValue()).isEqualTo(0);
      assertThat(((Number) row.getProperty("cnt")).intValue()).isEqualTo(1);
      assertThat(rs.hasNext()).isTrue();
      row = rs.next();
      assertThat(((Number) row.getProperty("flag")).intValue()).isEqualTo(1);
      assertThat(((Number) row.getProperty("cnt")).intValue()).isEqualTo(1);
      assertThat(rs.hasNext()).isFalse();
    }

    // Regression: #5206
    @Test
    void caseGroupingKeyInWith() {
      final ResultSet rs = database.query("opencypher",
          "MATCH (a:A)-[:R]->(b) WITH a.v AS av, CASE WHEN b.v > 1 THEN 1 ELSE 0 END AS flag, b "
              + "RETURN av, flag, count(b) AS cnt");
      assertThat(rs.hasNext()).isTrue();
      final Result row = rs.next();
      assertThat(((Number) row.getProperty("av")).intValue()).isEqualTo(1);
      assertThat(((Number) row.getProperty("flag")).intValue()).isEqualTo(1);
      assertThat(((Number) row.getProperty("cnt")).intValue()).isEqualTo(2);
      assertThat(rs.hasNext()).isFalse();
    }

    // Regression: #5206
    @Test
    void countStarGroupedByCountedVariable() {
      // Same guard hole with count(*): the check was skipped entirely, so grouping on the
      // counted/target variable was evaluated on the anchor row where b is unbound
      final ResultSet rs = database.query("opencypher",
          "MATCH (a:A)-[:R]->(b) RETURN b.v AS bv, count(*) AS cnt ORDER BY bv");
      assertThat(rs.hasNext()).isTrue();
      Result row = rs.next();
      assertThat(((Number) row.getProperty("bv")).intValue()).isEqualTo(2);
      assertThat(((Number) row.getProperty("cnt")).intValue()).isEqualTo(1);
      assertThat(rs.hasNext()).isTrue();
      row = rs.next();
      assertThat(((Number) row.getProperty("bv")).intValue()).isEqualTo(3);
      assertThat(((Number) row.getProperty("cnt")).intValue()).isEqualTo(1);
      assertThat(rs.hasNext()).isFalse();
    }

    // Regression: #5206
    @Test
    void countGroupedByRelationshipProperty() {
      // A named relationship variable in the grouping key also slipped through the old
      // text-based guard, evaluating to null on the anchor row
      final ResultSet rs = database.query("opencypher",
          "MATCH (a:A)-[r:R]->(b) RETURN r.w AS w, count(b) AS cnt ORDER BY w");
      assertThat(rs.hasNext()).isTrue();
      Result row = rs.next();
      assertThat(((Number) row.getProperty("w")).intValue()).isEqualTo(10);
      assertThat(((Number) row.getProperty("cnt")).intValue()).isEqualTo(1);
      assertThat(rs.hasNext()).isTrue();
      row = rs.next();
      assertThat(((Number) row.getProperty("w")).intValue()).isEqualTo(20);
      assertThat(((Number) row.getProperty("cnt")).intValue()).isEqualTo(1);
      assertThat(rs.hasNext()).isFalse();
    }

    // Regression: #5206
    @Test
    void anchorOnlyGroupingStillCorrect() {
      // The valid fast-path shape must keep returning correct results and keep the optimization
      final ResultSet rs = database.query("opencypher",
          "PROFILE MATCH (a:A)-[:R]->(b) RETURN a.v AS av, count(b) AS cnt");
      assertThat(rs.hasNext()).isTrue();
      final Result row = rs.next();
      assertThat(((Number) row.getProperty("av")).intValue()).isEqualTo(1);
      assertThat(((Number) row.getProperty("cnt")).intValue()).isEqualTo(2);
      assertThat(rs.hasNext()).isFalse();
      assertThat(rs.getExecutionPlan().get().prettyPrint(0, 2)).contains("COUNT EDGES RETURN");
    }

    // Regression: #5206
    @Test
    void caseOnAnchorVariableGroupingKey() {
      // A CASE that references only the anchor variable is safe for the fast path and must
      // still produce correct per-group values
      final ResultSet rs = database.query("opencypher",
          "MATCH (a:A)-[:R]->(b) RETURN CASE WHEN a.v > 0 THEN 1 ELSE 0 END AS flag, count(b) AS cnt");
      assertThat(rs.hasNext()).isTrue();
      final Result row = rs.next();
      assertThat(((Number) row.getProperty("flag")).intValue()).isEqualTo(1);
      assertThat(((Number) row.getProperty("cnt")).intValue()).isEqualTo(2);
      assertThat(rs.hasNext()).isFalse();
    }

    // Regression: #5206
    @Test
    void caseWithoutAggregationStillPerRow() {
      final ResultSet rs = database.query("opencypher",
          "MATCH (a:A)-[:R]->(b) RETURN b.v AS bv, CASE WHEN b.v > 1 THEN 1 ELSE 0 END AS flag ORDER BY bv");
      assertThat(rs.hasNext()).isTrue();
      Result row = rs.next();
      assertThat(((Number) row.getProperty("bv")).intValue()).isEqualTo(2);
      assertThat(((Number) row.getProperty("flag")).intValue()).isEqualTo(1);
      row = rs.next();
      assertThat(((Number) row.getProperty("bv")).intValue()).isEqualTo(3);
      assertThat(((Number) row.getProperty("flag")).intValue()).isEqualTo(1);
      assertThat(rs.hasNext()).isFalse();
    }
  }

  /**
   * Regression test for issue #5220: an aggregation function (sum/avg/min/max/collect) wrapped inside a
   * CASE expression must accumulate over all input rows, not return the value produced by the first row.
   * ArcadeDB returned the aggregation evaluated against a single representative row (the first one)
   * instead of the pre-computed aggregated value, because the override-aware evaluator did not route
   * through CaseExpression's branches. Neo4j returns the fully accumulated value.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class CaseWrappedAggregation {
    private Database database;

    @BeforeEach
    void setUp() {
      database = new DatabaseFactory("./target/databases/testopencypher-case5220").create();
      database.transaction(() -> database.command("opencypher",
          "CREATE (r:Root {id:1}), (r)-[:R]->(:V {v:2}), (r)-[:R]->(:V {v:10})"));
    }

    @AfterEach
    void tearDown() {
      if (database != null) {
        database.drop();
        database = null;
      }
    }

    // Regression: #5220
    @Test
    void unwindSumWrappedInCase() {
      final ResultSet rs = database.query("opencypher",
          "UNWIND [2, 10] AS v RETURN sum(v) AS bare, CASE WHEN true THEN sum(v) ELSE 0 END AS wrapped");
      assertThat(rs.hasNext()).isTrue();
      final Result row = rs.next();
      assertThat(((Number) row.getProperty("bare")).intValue()).isEqualTo(12);
      assertThat(((Number) row.getProperty("wrapped")).intValue()).isEqualTo(12);
      assertThat(rs.hasNext()).isFalse();
    }

    // Regression: #5220
    @Test
    void unwindSumWrappedInCaseReversedOrder() {
      final ResultSet rs = database.query("opencypher",
          "UNWIND [10, 2] AS v RETURN sum(v) AS bare, CASE WHEN true THEN sum(v) ELSE 0 END AS wrapped");
      assertThat(rs.hasNext()).isTrue();
      final Result row = rs.next();
      assertThat(((Number) row.getProperty("bare")).intValue()).isEqualTo(12);
      assertThat(((Number) row.getProperty("wrapped")).intValue()).isEqualTo(12);
      assertThat(rs.hasNext()).isFalse();
    }

    // Regression: #5220
    @Test
    void graphSumWrappedInCase() {
      final ResultSet rs = database.query("opencypher",
          "MATCH (:Root {id:1})-[:R]->(b) RETURN sum(b.v) AS bare, CASE WHEN true THEN sum(b.v) ELSE 0 END AS wrapped");
      assertThat(rs.hasNext()).isTrue();
      final Result row = rs.next();
      assertThat(((Number) row.getProperty("bare")).intValue()).isEqualTo(12);
      assertThat(((Number) row.getProperty("wrapped")).intValue()).isEqualTo(12);
      assertThat(rs.hasNext()).isFalse();
    }

    // Regression: #5220
    @Test
    void caseFalseBranchSelectsElse() {
      // When the WHEN condition is false, the ELSE branch is used; the wrapped aggregation must not run.
      final ResultSet rs = database.query("opencypher",
          "UNWIND [2, 10] AS v RETURN CASE WHEN false THEN sum(v) ELSE -1 END AS wrapped");
      assertThat(rs.hasNext()).isTrue();
      final Result row = rs.next();
      assertThat(((Number) row.getProperty("wrapped")).intValue()).isEqualTo(-1);
      assertThat(rs.hasNext()).isFalse();
    }

    // Regression: #5220
    @Test
    void otherAggregatesWrappedInCase() {
      final ResultSet rs = database.query("opencypher",
          "UNWIND [2, 10] AS v RETURN "
              + "CASE WHEN true THEN min(v) ELSE 0 END AS mn, "
              + "CASE WHEN true THEN max(v) ELSE 0 END AS mx, "
              + "CASE WHEN true THEN avg(v) ELSE 0 END AS av, "
              + "CASE WHEN true THEN count(v) ELSE 0 END AS cnt");
      assertThat(rs.hasNext()).isTrue();
      final Result row = rs.next();
      assertThat(((Number) row.getProperty("mn")).intValue()).isEqualTo(2);
      assertThat(((Number) row.getProperty("mx")).intValue()).isEqualTo(10);
      assertThat(((Number) row.getProperty("av")).doubleValue()).isEqualTo(6.0);
      assertThat(((Number) row.getProperty("cnt")).intValue()).isEqualTo(2);
      assertThat(rs.hasNext()).isFalse();
    }

    // Regression: #5220
    @Test
    void caseWrappedAggregationWithGroupBy() {
      // Two groups by parity of v; each group's CASE-wrapped sum must accumulate within the group.
      final ResultSet rs = database.query("opencypher",
          "UNWIND [1, 2, 3, 4] AS v RETURN v % 2 AS parity, "
              + "CASE WHEN true THEN sum(v) ELSE 0 END AS wrapped ORDER BY parity");
      assertThat(rs.hasNext()).isTrue();
      final Result even = rs.next();
      assertThat(((Number) even.getProperty("parity")).intValue()).isEqualTo(0);
      assertThat(((Number) even.getProperty("wrapped")).intValue()).isEqualTo(6); // 2 + 4
      assertThat(rs.hasNext()).isTrue();
      final Result odd = rs.next();
      assertThat(((Number) odd.getProperty("parity")).intValue()).isEqualTo(1);
      assertThat(((Number) odd.getProperty("wrapped")).intValue()).isEqualTo(4); // 1 + 3
      assertThat(rs.hasNext()).isFalse();
    }
  }

  /**
   * The openCypher order of two numbers is the order of their values. {@code min()}, {@code max()}, {@code apoc.coll.min/max/sort}
   * and {@code ORDER BY} over an INTEGER and a FLOAT read both as {@code double}, which holds no integer past 2^53: three
   * identifiers 1500000000000000001..3 were one value to them, so {@code max()} and {@code min()} answered the first row each.
   */
  @Nested
  class MinMaxLongPrecision extends TestHelper {
    private static final String IDS = "[1500000000000000003, 1500000000000000001, 1500000000000000002]";

    // Regression: #12673
    @Test
    void minAndMaxOfLongsPastTheDoublePrecision() {
      assertThat(single("UNWIND " + IDS + " AS x RETURN max(x) AS v")).isEqualTo(1500000000000000003L);
      assertThat(single("UNWIND " + IDS + " AS x RETURN min(x) AS v")).isEqualTo(1500000000000000001L);
      // whatever the row order
      assertThat(single("UNWIND [1500000000000000001, 1500000000000000003, 1500000000000000002] AS x RETURN max(x) AS v"))
          .isEqualTo(1500000000000000003L);
      assertThat(single("UNWIND [1500000000000000002, 1500000000000000003, 1500000000000000001] AS x RETURN min(x) AS v"))
          .isEqualTo(1500000000000000001L);
    }

    // Regression: #12673
    @Test
    void minAndMaxOfStoredLongs() {
      database.transaction(() -> database.command("opencypher",
          "CREATE (:Id {n: 1500000000000000002}), (:Id {n: 1500000000000000003}), (:Id {n: 1500000000000000001})"));
      assertThat(single("MATCH (i:Id) RETURN max(i.n) AS v")).isEqualTo(1500000000000000003L);
      assertThat(single("MATCH (i:Id) RETURN min(i.n) AS v")).isEqualTo(1500000000000000001L);
    }

    // Regression: #12673
    @Test
    void minAndMaxOfALongAndAFloatThatDoubleCannotTellApart() {
      // 2^53 + 1 is above the float 2^53 although both are the same double
      assertThat(single("UNWIND [9007199254740993, 9007199254740992.0] AS x RETURN max(x) AS v")).isEqualTo(9007199254740993L);
      assertThat(single("UNWIND [9007199254740992.0, 9007199254740993] AS x RETURN max(x) AS v")).isEqualTo(9007199254740993L);
      assertThat(single("UNWIND [9007199254740993, 9007199254740992.0] AS x RETURN min(x) AS v")).isEqualTo(9007199254740992.0);
      assertThat(single("UNWIND [9007199254740992.0, 9007199254740993] AS x RETURN min(x) AS v")).isEqualTo(9007199254740992.0);
    }

    // Regression: #12673
    @Test
    void orderByOfALongAndAFloatThatDoubleCannotTellApart() {
      assertThat(column("UNWIND [9007199254740993, 9007199254740992.0] AS x RETURN x AS v ORDER BY x"))
          .containsExactly(9007199254740992.0, 9007199254740993L);
      assertThat(column("UNWIND [9007199254740992.0, 9007199254740993] AS x RETURN x AS v ORDER BY x"))
          .containsExactly(9007199254740992.0, 9007199254740993L);
      assertThat(column("UNWIND [9007199254740992.0, 9007199254740993] AS x RETURN x AS v ORDER BY x DESC"))
          .containsExactly(9007199254740993L, 9007199254740992.0);
      assertThat(column("UNWIND [9007199254740993, 9007199254740992.0] AS x RETURN x AS v ORDER BY x DESC"))
          .containsExactly(9007199254740993L, 9007199254740992.0);
    }

    // Regression: #12673
    @Test
    void orderByTiesNegativeZeroWithZeroWhateverTheirClass() {
      // -0.0, 0 and 0.0 are one value to ORDER BY as they are to min() / max() and to DISTINCT: the stable sort keeps them in the
      // order they arrived in. Two doubles were ordered by Double.compareTo (-0.0 below 0.0) while an INTEGER against either of them
      // tied, so -0.0 = 0 = 0.0 but -0.0 < 0.0, an order the sort could not follow
      assertThat(column("UNWIND [0.0, 0, -0.0] AS x RETURN x AS v ORDER BY x")).containsExactly(0.0, 0L, -0.0);
      assertThat(column("UNWIND [-0.0, 0, 0.0] AS x RETURN x AS v ORDER BY x")).containsExactly(-0.0, 0L, 0.0);
      assertThat(column("UNWIND [0.0, -0.0] AS x RETURN x AS v ORDER BY x")).containsExactly(0.0, -0.0);
      assertThat(column("UNWIND [0.0, 0, -0.0] AS x RETURN x AS v ORDER BY x DESC")).containsExactly(0.0, 0L, -0.0);

      final List<Object> zeros = new ArrayList<>();
      final StringBuilder list = new StringBuilder("[");
      for (int i = 0; i < 96; i++) {
        final int kind = (i * 7 + i / 5) % 3;
        zeros.add(kind == 0 ? (Object) 0.0 : kind == 1 ? (Object) 0L : (Object) (-0.0));
        list.append(i > 0 ? ", " : "").append(kind == 0 ? "0.0" : kind == 1 ? "0" : "-0.0");
      }
      list.append(']');
      assertThat(column("UNWIND " + list + " AS x RETURN x AS v ORDER BY x")).isEqualTo(zeros);
    }

    // Regression: #12673
    @Test
    void orderByPutsNaNAboveEveryNumberAndKeepsTheLongsApart() {
      assertThat(column("UNWIND [1500000000000000003, 0.0 / 0.0, 1500000000000000001, 1.5, 1500000000000000002] AS x RETURN x AS v ORDER BY x"))
          .containsExactly(1.5, 1500000000000000001L, 1500000000000000002L, 1500000000000000003L, Double.NaN);
      assertThat(single("UNWIND [1500000000000000003, 0.0 / 0.0, 1500000000000000001] AS x RETURN min(x) AS v")).isEqualTo(1500000000000000001L);
    }

    // Regression: #12673
    @Test
    void percentileDiscOfLongsPastTheDoublePrecision() {
      assertThat(single("UNWIND " + IDS + " AS x RETURN percentileDisc(x, 0.5) AS v")).isEqualTo(1500000000000000002L);
      assertThat(single("UNWIND " + IDS + " AS x RETURN percentileDisc(x, 0.0) AS v")).isEqualTo(1500000000000000001L);
      assertThat(single("UNWIND " + IDS + " AS x RETURN percentileDisc(x, 1.0) AS v")).isEqualTo(1500000000000000003L);
    }

    // Regression: #12673
    @Test
    void collectionMinMaxAndSortOfLongsPastTheDoublePrecision() {
      assertThat(single("RETURN apoc.coll.max(" + IDS + ") AS v")).isEqualTo(1500000000000000003L);
      assertThat(single("RETURN apoc.coll.min(" + IDS + ") AS v")).isEqualTo(1500000000000000001L);
      assertThat(single("RETURN apoc.coll.sort(" + IDS + ") AS v")).isEqualTo(List.of(1500000000000000001L, 1500000000000000002L, 1500000000000000003L));
    }

    // Regression: #12673
    @Test
    void theValueOrderOfSmallNumbersIsUnchanged() {
      assertThat(single("UNWIND [3, 1.5, 2, -1, 2.5] AS x RETURN max(x) AS v")).isEqualTo(3L);
      assertThat(single("UNWIND [3, 1.5, 2, -1, 2.5] AS x RETURN min(x) AS v")).isEqualTo(-1L);
      assertThat(single("UNWIND [0.0, -0.0, 0] AS x RETURN count(DISTINCT x) AS v")).isEqualTo(1L);
      assertThat(single("UNWIND [1, 1.0] AS x RETURN max(x) AS v")).isIn(1L, 1.0);
      assertThat(column("UNWIND [2, 1.5, 1, 2.5] AS x RETURN x AS v ORDER BY x")).containsExactly(1L, 1.5, 2L, 2.5);
    }

    private Object single(final String query) {
      try (final ResultSet rs = database.command("opencypher", query)) {
        return rs.next().getProperty("v");
      }
    }

    private List<Object> column(final String query) {
      final List<Object> values = new ArrayList<>();
      try (final ResultSet rs = database.command("opencypher", query)) {
        while (rs.hasNext())
          values.add(rs.next().getProperty("v"));
      }
      return values;
    }
  }

  /**
   * Issue #12699: {@code percentileDisc()} and {@code percentileCont()} sorted their values as doubles, which holds no integer past 2^53,
   * so LONG values that differ in their low digits stayed in input order and {@code percentileDisc()} answered the wrong element.
   * The SQL {@code percentile()} had the same sort (issue #12569) and is pinned here alongside them.
   */
  @Nested
  class PercentileLongPrecision extends TestHelper {
    private static final String DESCENDING = "[1500000000000000003, 1500000000000000002, 1500000000000000001]";
    private static final String SHUFFLED = "[1500000000000000003, 1500000000000000001, 1500000000000000002]";

    // Regression: #12699
    @Test
    void percentileDiscOfLongsPastTheDoublePrecision() {
      for (final String input : new String[] { DESCENDING, SHUFFLED }) {
        assertThat(single("UNWIND " + input + " AS x RETURN percentileDisc(x, 0.0) AS v")).isEqualTo(1500000000000000001L);
        assertThat(single("UNWIND " + input + " AS x RETURN percentileDisc(x, 0.5) AS v")).isEqualTo(1500000000000000002L);
        assertThat(single("UNWIND " + input + " AS x RETURN percentileDisc(x, 1.0) AS v")).isEqualTo(1500000000000000003L);
      }
    }

    // Regression: #12699
    @Test
    void percentileDiscOfALongAndAFloatThatDoubleCannotTellApart() {
      assertThat(single("UNWIND [9007199254740993, 9007199254740992.0] AS x RETURN percentileDisc(x, 0.0) AS v")).isEqualTo(9007199254740992.0);
      assertThat(single("UNWIND [9007199254740993, 9007199254740992.0] AS x RETURN percentileDisc(x, 1.0) AS v")).isEqualTo(9007199254740993L);
    }

    // Regression: #12699
    @Test
    void percentilesOfSmallNumbersAreUnchanged() {
      assertThat(single("UNWIND [4, 1, 3, 2] AS x RETURN percentileDisc(x, 0.5) AS v")).isEqualTo(2L);
      assertThat(single("UNWIND [4, 1, 3, 2] AS x RETURN percentileDisc(x, 1.0) AS v")).isEqualTo(4L);
      assertThat(single("UNWIND [4, 1, 3, 2] AS x RETURN percentileCont(x, 0.5) AS v")).isEqualTo(2.5);
      assertThat(single("UNWIND [4, 1.5, 3, 2] AS x RETURN percentileCont(x, 0.0) AS v")).isEqualTo(1.5);
    }

    // Regression: #12699
    /**
     * The SQL {@code percentile()} (and {@code median()}, which extends it) sorted the same way: its lowest and highest quantiles
     * answer one of the values, so they answered the first and the last of the input order (issue #12569).
     */
    @Test
    void sqlPercentileOfLongsPastTheDoublePrecision() {
      database.command("sql", "CREATE DOCUMENT TYPE Big");
      database.transaction(() -> {
        for (final long v : new long[] { 1500000000000000003L, 1500000000000000001L, 1500000000000000002L })
          database.newDocument("Big").set("v", v).save();
      });

      assertThat(sql("SELECT percentile(v, 0) AS v FROM Big")).isEqualTo(1500000000000000001L);
      assertThat(sql("SELECT percentile(v, 1) AS v FROM Big")).isEqualTo(1500000000000000003L);
      // several quantiles share one sort
      assertThat(sql("SELECT percentile(v, 0, 1) AS v FROM Big")).isEqualTo(List.of(1500000000000000001L, 1500000000000000003L));
    }

    // Regression: #12699
    /** The numeric entry point the percentiles sort with orders every pair exactly as the general one does. */
    @Test
    void compareNumbersAgreesWithCompareTo() {
      final Number[] numbers = { 1500000000000000001L, 1500000000000000002L, 9007199254740993L, 9007199254740992.0, 3, 3L, 3.0, 3.0f,
          -0.0, 0.0, 0, -0.0f, 2.5f, 2.5, Long.MAX_VALUE, Long.MIN_VALUE, Double.MAX_VALUE, Double.NEGATIVE_INFINITY,
          Double.POSITIVE_INFINITY, Double.NaN, Float.NaN, (short) 7, (byte) -1, new BigDecimal("2.50"), new BigDecimal("1500000000000000001"),
          new BigInteger("1500000000000000002"), new BigInteger("99999999999999999999999") };
      for (final Number a : numbers)
        for (final Number b : numbers)
          assertThat(Integer.signum(BinaryComparator.compareNumbers(a, b)))
              .as("compareNumbers(%s %s, %s %s)", a.getClass().getSimpleName(), a, b.getClass().getSimpleName(), b)
              .isEqualTo(Integer.signum(BinaryComparator.compareTo(a, b)));
    }

    private Object single(final String query) {
      try (final ResultSet rs = database.command("opencypher", query)) {
        return rs.next().getProperty("v");
      }
    }

    private Object sql(final String query) {
      try (final ResultSet rs = database.query("sql", query)) {
        return rs.next().getProperty("v");
      }
    }
  }

  /**
   * Issue #13019: an aggregate nested in another aggregate was refused in most positions, but three positions were not walked by
   * the semantic validation, so the statement was answered with a number instead:
   * <ul>
   *   <li>under a property access on a map literal: {@code sum({a: count(n.x)}.a)};</li>
   *   <li>under an index access on a list literal: {@code sum([1, 2][count(n.x) - 1])};</li>
   *   <li>inside the body of a reduce(): {@code reduce(acc = 0, x IN [1, 2] | acc + count(n.x))}.</li>
   * </ul>
   * The same holds for every other expression that runs once per element of a list (the predicate of an allReduce, the WHERE
   * of a list comprehension, of all/any/none/single) and for an aggregate under IN, IS NULL and the other boolean operators.
   * The shapes that are legal stay legal: an aggregate in the initial value or in the list of a reduce is evaluated once per group,
   * a map literal or a map projection holding an aggregate is a projection, and two aggregates next to each other are not nested.
   */
  @Nested
  class AggregateNestedInAggregate extends TestHelper {
    private static final String NESTED      = "NestedAggregation: Nested aggregation functions are not allowed";
    private static final String IN_REDUCE   = "InvalidAggregation: Aggregation functions are not allowed in reduce expressions";
    private static final String IN_LIST_OPS = "InvalidAggregation: Aggregation functions are not allowed in list comprehensions";
    private static final String IN_LIST_PREDICATES = "InvalidAggregation: Aggregation functions are not allowed in list predicates";

    @BeforeEach
    void createGraph() {
      database.transaction(() -> database.command("opencypher", "CREATE (:P {x: 1}), (:P {x: 2}), (:P {x: 3})"));
    }

    // Regression: #13019
    @Test
    void anAggregateUnderAPropertyAccessOnAMapLiteralIsRefused() {
      assertRefused("MATCH (n:P) RETURN sum({a: count(n.x)}.a)", NESTED);
    }

    // Regression: #13019
    @Test
    void anAggregateUnderAnIndexAccessOnAListLiteralIsRefused() {
      assertRefused("MATCH (n:P) RETURN sum([1, 2][count(n.x) - 1])", NESTED);
    }

    // Regression: #13019
    @Test
    void anAggregateUnderASliceIsRefused() {
      assertRefused("MATCH (n:P) RETURN sum(size([1, 2, 3][0..count(n.x)]))", NESTED);
      assertRefused("MATCH (n:P) RETURN sum(size([1, 2, 3][count(n.x)..]))", NESTED);
    }

    // Regression: #13019
    @Test
    void anAggregateUnderABooleanOperatorInsideAnAggregateIsRefused() {
      assertRefused("MATCH (n:P) RETURN sum(CASE WHEN count(n.x) IN [3] THEN 1 ELSE 0 END)", NESTED);
      assertRefused("MATCH (n:P) RETURN sum(CASE WHEN count(n.x) IS NULL THEN 1 ELSE 0 END)", NESTED);
      assertRefused("MATCH (n:P) RETURN collect(toString(count(n.x)) STARTS WITH '3')", NESTED);
    }

    // Regression: #13019
    @Test
    void anAggregateInTheBodyOfAReduceIsRefused() {
      assertRefused("MATCH (n:P) RETURN reduce(acc = 0, x IN [1, 2] | acc + count(n.x))", IN_REDUCE);

      // the same for the body and the predicate of an allReduce
      assertRefused("MATCH (n:P) RETURN allReduce(acc = 0, x IN [1, 2] | acc + count(n.x), acc > 0)", IN_REDUCE);
      assertRefused("MATCH (n:P) RETURN allReduce(acc = 0, x IN [1, 2] | acc + x, acc < count(n.x))", IN_REDUCE);

      // the list of the reduce is evaluated once per group: an aggregate there is legal
      assertThat(values("MATCH (n:P) RETURN reduce(acc = 0, x IN collect(n.x) | acc + x) AS s", "s")).containsExactly(6L);
    }

    // Regression: #13019
    @Test
    void anAggregateInTheWhereOfAListComprehensionIsRefused() {
      assertRefused("MATCH (n:P) RETURN [x IN [1, 2, 3, 4] WHERE x < count(n.x)] AS l", IN_LIST_OPS);
      assertRefused("MATCH (n:P) RETURN [x IN [1, 2, 3, 4] WHERE x < count(n.x) | x * 2] AS l", IN_LIST_OPS);
    }

    // Regression: #13019
    @Test
    void anAggregateInTheWhereOfAListPredicateIsRefused() {
      assertRefused("MATCH (n:P) RETURN any(x IN [1, 2] WHERE x < count(n.x)) AS b", IN_LIST_PREDICATES);
      assertRefused("MATCH (n:P) RETURN all(x IN [1, 2] WHERE x < count(n.x)) AS b", IN_LIST_PREDICATES);
      assertRefused("MATCH (n:P) RETURN none(x IN [1, 2] WHERE x < count(n.x)) AS b", IN_LIST_PREDICATES);
      assertRefused("MATCH (n:P) RETURN single(x IN [1, 2] WHERE x < count(n.x)) AS b", IN_LIST_PREDICATES);
      // inside an aggregate the inner aggregate is nested as well: the per-element scope is the more precise refusal
      assertRefused("MATCH (n:P) RETURN sum(CASE WHEN any(x IN [1] WHERE x < count(n.x)) THEN 1 ELSE 0 END)", IN_LIST_PREDICATES);

      // the list of a list predicate is evaluated once per group: an aggregate there is legal
      assertThat(values("MATCH (n:P) RETURN any(x IN collect(n.x) WHERE x > 2) AS b", "b")).containsExactly(true);
    }

    // Regression: #13019
    @Test
    void aPerElementScopeIsFoundUnderEveryExpression() {
      // the walk descends into a property access, an index access and a boolean operand to reach the per-element scope
      assertRefused("MATCH (n:P) RETURN {a: [x IN [1, 2] | count(n.x)]}.a AS l", IN_LIST_OPS);
      assertRefused("MATCH (n:P) RETURN [reduce(acc = 0, x IN [1] | acc + count(n.x))][0] AS l", IN_REDUCE);
      assertRefused("MATCH (n:P) RETURN 1 IN [x IN [1, 2] | count(n.x)] AS b", IN_LIST_OPS);
    }

    // Regression: #13019
    @Test
    void aPerElementScopeIsRefusedInAWithAndNextToAGroupingKey() {
      // the per-element scopes are refused in a projection of its own, not only inside another aggregate, in a WITH as in a RETURN
      assertRefused("MATCH (n:P) WITH [y IN [1, 2, 3, 4] WHERE y <= count(n) | y * 10] AS r RETURN r", IN_LIST_OPS);
      assertRefused("MATCH (n:P) WITH any(y IN [3] WHERE y = count(*)) AS r RETURN r", IN_LIST_PREDICATES);
      assertRefused("MATCH (n:P) RETURN n.x % 2 AS k, [y IN [1, 2, 3, 4] WHERE y <= count(*)] AS r", IN_LIST_OPS);
      assertRefused("MATCH (n:P) RETURN single(y IN [3] WHERE y = count(*)) AS r", IN_LIST_PREDICATES);
      assertRefused("MATCH (n:P) RETURN all(y IN [1, 2] WHERE y < sum(n.x)) AS r", IN_LIST_PREDICATES);

      // a comprehension over the list an aggregation produced, in the next clause, is evaluated once per group: legal
      assertThat(values("MATCH (n:P) WITH collect(n.x) AS xs RETURN size([y IN xs WHERE y > 1]) AS r", "r")).containsExactly(2L);
    }

    // Regression: #13019
    @Test
    void anAggregateHiddenInAWhereOrInAnOrderByAfterANonAggregatingReturnIsRefused() {
      // the WHERE and ORDER BY checks walked only function calls and arithmetic: the same positions hid the aggregate there
      assertRefused("MATCH (n:P) WHERE {a: count(n.x)}.a > 0 RETURN n.x", "InvalidAggregation: Aggregation functions are not allowed in WHERE");
      assertRefused("MATCH (n:P) WHERE [count(n.x)][0] > 0 RETURN n.x", "InvalidAggregation: Aggregation functions are not allowed in WHERE");
      assertRefused("MATCH (n:P) WHERE CASE WHEN count(n.x) > 0 THEN true ELSE false END RETURN n.x",
          "InvalidAggregation: Aggregation functions are not allowed in WHERE");
      assertRefused("MATCH (n:P) RETURN n.x ORDER BY [count(n.x)][0]",
          "InvalidAggregation: Aggregation functions are not allowed in ORDER BY after RETURN");
      assertRefused("MATCH (n:P) RETURN n.x ORDER BY {a: count(n.x)}.a",
          "InvalidAggregation: Aggregation functions are not allowed in ORDER BY after RETURN");

      // a WHERE and an ORDER BY without an aggregate keep working
      assertThat(values("MATCH (n:P) WHERE {a: n.x}.a > 1 RETURN n.x AS x ORDER BY [n.x][0]", "x")).containsExactly(2, 3);
    }

    // Regression: #13019
    @Test
    void theLegalShapesKeepWorking() {
      // a map literal holding an aggregate is a projection, not a nested aggregate
      assertThat(values("MATCH (n:P) RETURN {v: count(n.x)} AS m", "m")).hasSize(1);

      // ... and so is a property access over it (named by the issue as a shape that must keep working)
      assertThat(values("MATCH (n:P) RETURN {v: count(n.x)}.v AS v", "v")).containsExactly(3L);
      assertThat(values("MATCH (n:P) RETURN [count(n.x), 0][0] AS v", "v")).containsExactly(3L);

      // the aggregate of the initial value of a reduce is evaluated once per group
      assertThat(values("MATCH (n:P) RETURN reduce(m = count(n.x), x IN [] | m) AS m", "m")).containsExactly(3L);

      // two aggregates next to each other are not nested
      assertThat(values("MATCH (n:P) RETURN count(n.x) + count(*) AS c", "c")).containsExactly(6L);
      assertThat(values("MATCH (n:P) RETURN count(n.x) AS c ORDER BY count(n.x)", "c")).containsExactly(3L);

      // an aggregate over a boolean operator is a plain aggregate
      assertThat(values("MATCH (n:P) RETURN sum(CASE WHEN n.x IN [1, 3] THEN 1 ELSE 0 END) AS s", "s")).containsExactly(2L);

      // a slice and a chained access over a list and a map of plain values keep working
      assertThat(values("RETURN [1, 2, 3][0] AS v", "v")).containsExactly(1L);
      assertThat(values("RETURN {a: 1}.a AS v", "v")).containsExactly(1L);
      assertThat(values("RETURN [1, 2, 3][0..1] AS v", "v")).containsExactly(Arrays.asList(1L));
    }

    private void assertRefused(final String query, final String message) {
      assertThatThrownBy(() -> database.command("opencypher", query))//
          .as(query)//
          .isInstanceOf(CommandParsingException.class)//
          .hasMessageContaining(message);
    }

    private List<Object> values(final String query, final String column) {
      final List<Object> values = new ArrayList<>();
      try (final ResultSet rs = database.query("opencypher", query)) {
        while (rs.hasNext())
          values.add(rs.next().getProperty(column));
      }
      return values;
    }
  }

  /**
   * Regression test for issue #12993: the openCypher {@code sum()} of integers whose total leaves the 64-bit range answered a
   * BIGDECIMAL, a type Cypher does not have (one operation later an inexact FLOAT), where {@code +}, {@code -}, {@code *},
   * {@code reduce()} and {@code abs()} raise {@code long overflow}. With a FLOAT among the values the type of the answer depended
   * on the order of the rows: FLOAT when the float came before the integer total overflowed, BIGDECIMAL after.
   * <p>
   * The guarantee: an all-integer total out of the 64-bit range is the {@code long overflow} ArithmeticError; a total with a FLOAT
   * in it is the FLOAT of the exact sum; an intermediate overflow that later comes back in range is the exact INTEGER. None of the
   * three depends on the order of the rows nor on how a parallel scan splits them. SQL {@code sum()} keeps widening to DECIMAL.
   */
  @Nested
  class SumLongOverflow extends TestHelper {
    private static final long TWO_62 = 1L << 62;
    private static final long TWO_60 = 1L << 60;
    private static final int  ROWS   = 4_000;
    private static final int  RUNS   = 10;

    @Override
    protected void beginTest() {
      // SMALL UNITS, SO THE TYPES ARE CUT IN SEVERAL PARALLEL SCAN UNITS AND THE PARTIAL SUMS ARE MERGED
      database.getConfiguration().setValue(GlobalConfiguration.QUERY_PARALLEL_SCAN_PAGES_PER_UNIT, 2);
      database.command("sql", "CREATE VERTEX TYPE Big8 BUCKETS 8");
      database.command("sql", "CREATE VERTEX TYPE Cancel8 BUCKETS 8");
      database.command("sql", "CREATE VERTEX TYPE Mixed8 BUCKETS 8");

      database.transaction(() -> {
        for (int i = 0; i < ROWS; i++) {
          database.newVertex("Big8").set("n", TWO_60).save();
          database.newVertex("Mixed8").set("n", TWO_60).save();
          // MAX + MAX + MIN + MIN = -2: EVERY PARTIAL AND EVERY ORDER OVERFLOWS ON THE WAY, THE TOTAL IS -2000
          final long[] cancelling = { Long.MAX_VALUE, Long.MAX_VALUE, Long.MIN_VALUE, Long.MIN_VALUE };
          database.newVertex("Cancel8").set("n", cancelling[i % cancelling.length]).save();
        }
        database.newVertex("Mixed8").set("n", 0.5).save();
      });
    }

    // Regression: #12993
    @Test
    void anAllIntegerTotalPastTheLongRangeIsALongOverflow() {
      for (final String list : new String[] { "[9223372036854775807, 1]", "[1, 9223372036854775807]", "[-9223372036854775808, -1]",
          "[-1, -9223372036854775808]", "[4611686018427387904, 4611686018427387904]" })
        assertThatThrownBy(() -> single("UNWIND " + list + " AS x RETURN sum(x) AS v"))//
            .as(list)//
            .isInstanceOf(ArithmeticErrorException.class)//
            .hasMessageContaining("long overflow");
    }

    // Regression: #12993
    @Test
    void theOverflowIsTheOneOfTheArithmeticOperators() {
      assertThatThrownBy(() -> single("RETURN 9223372036854775807 + 1 AS v")).isInstanceOf(ArithmeticErrorException.class)
          .hasMessageContaining("long overflow");
      assertThatThrownBy(() -> single("UNWIND [9223372036854775807, 1] AS x RETURN sum(x) + 1 AS v")).isInstanceOf(
          ArithmeticErrorException.class).hasMessageContaining("long overflow");
      assertThatThrownBy(() -> single("UNWIND [9223372036854775807, 1, 1] AS x RETURN sum(DISTINCT x) AS v")).isInstanceOf(
          ArithmeticErrorException.class).hasMessageContaining("long overflow");
    }

    // Regression: #12993
    @Test
    void aFloatAmongTheValuesIsAFloatWhateverTheOrder() {
      final Set<Object> answers = new LinkedHashSet<>();
      final Set<Object> types = new LinkedHashSet<>();
      for (final String list : new String[] { "[0.5, 4611686018427387904, 4611686018427387904]",
          "[4611686018427387904, 0.5, 4611686018427387904]", "[4611686018427387904, 4611686018427387904, 0.5]" }) {
        answers.add(single("UNWIND " + list + " AS x RETURN sum(x) AS v"));
        types.add(single("UNWIND " + list + " AS x RETURN valueType(sum(x)) AS v"));
      }
      assertThat(answers).containsExactly(9.223372036854776E18);
      assertThat(types).containsExactly("FLOAT NOT NULL");
    }

    // Regression: #12993
    @Test
    void anOverflowOnTheWayThatComesBackInRangeIsTheExactInteger() {
      for (final String list : new String[] { "[9223372036854775807, 1, -1]", "[1, 9223372036854775807, -1]", "[-1, 1, 9223372036854775807]",
          "[-9223372036854775808, -1, 1]" }) {
        final Object expected = list.contains("-9223372036854775808") ? Long.MIN_VALUE : Long.MAX_VALUE;
        assertThat(single("UNWIND " + list + " AS x RETURN sum(x) AS v")).as(list).isEqualTo(expected);
      }
      assertThat(single("UNWIND [9223372036854775807, 1, -1] AS x RETURN valueType(sum(x)) AS v")).isEqualTo("INTEGER NOT NULL");
    }

    // Regression: #12993
    @Test
    void integerSumsInRangeAreUnchanged() {
      assertThat(single("UNWIND [1, 2, 3] AS x RETURN sum(x) AS v")).isEqualTo(6L);
      assertThat(single("UNWIND [1, 2.5] AS x RETURN sum(x) AS v")).isEqualTo(3.5);
      assertThat(single("UNWIND [] AS x RETURN sum(x) AS v")).isEqualTo(0);
      assertThat(single("UNWIND [9223372036854775806, 1] AS x RETURN sum(x) AS v")).isEqualTo(Long.MAX_VALUE);
    }

    // Regression: #12993
    @Test
    void theParallelScanAnswersTheSameAsTheSequentialOne() {
      final String big = "MATCH (b:Big8) RETURN sum(b.n) AS v";
      final String cancel = "MATCH (c:Cancel8) RETURN sum(c.n) AS v";
      final String mixed = "MATCH (m:Mixed8) RETURN sum(m.n) AS v";
      // PROFILE RUNS THE QUERY, AND THE ONE OVER Big8 FAILS: ITS PLAN IS THE ONE OF THE OTHER TWO
      assertThat(planOf(cancel)).contains("(parallel");
      assertThat(planOf(mixed)).contains("(parallel");

      for (final boolean parallel : new boolean[] { true, false }) {
        database.getConfiguration().setValue(GlobalConfiguration.QUERY_PARALLEL_SCAN, parallel);
        try {
          for (int i = 0; i < RUNS; i++) {
            assertThatThrownBy(() -> single(big)).isInstanceOf(ArithmeticErrorException.class).hasMessageContaining("long overflow");
            assertThat(single(cancel)).isEqualTo(-2L * (ROWS / 4));
            assertThat(single(mixed)).isEqualTo(ROWS * (double) TWO_60);
          }
        } finally {
          database.getConfiguration().setValue(GlobalConfiguration.QUERY_PARALLEL_SCAN, true);
        }
      }
    }

    // Regression: #12993
    @Test
    void aListOperandIsStillATypeErrorAndTheSqlSumStillAddsIt() {
      // THE OVERFLOW-CHECKED sum() IS REACHED THROUGH THE SAME BRIDGE AS THE OTHER NUMERIC AGGREGATIONS (ISSUE #13516)
      for (final String query : new String[] { "UNWIND [1, [1, 2], 2] AS x RETURN sum(x) AS v",
          "UNWIND [1, [1, 2], 2] AS x RETURN sum(DISTINCT x) AS v" })
        assertThatThrownBy(() -> single(query))//
            .as(query)//
            .isInstanceOf(TypeMismatchException.class);
      assertThat(single("UNWIND [1, [1, 2], 2] AS x RETURN sql.sum(x) AS v")).isEqualTo(6L);
    }

    // Regression: #12993
    @Test
    void sqlSumKeepsWideningToDecimal() {
      try (final ResultSet rs = database.query("sql", "SELECT sum(n) AS v FROM Big8")) {
        assertThat(rs.next().<Object>getProperty("v")).isEqualTo(BigDecimal.valueOf(TWO_60).multiply(BigDecimal.valueOf(ROWS)));
      }
      // AN EXPLICIT sql.sum() FROM CYPHER IS THE SQL FUNCTION
      assertThat(single("UNWIND [9223372036854775807, 1] AS x RETURN sql.sum(x) AS v")).isEqualTo(
          new BigDecimal("9223372036854775808"));
    }

    private Object single(final String query) {
      try (final ResultSet rs = database.query("opencypher", query)) {
        return rs.next().getProperty("v");
      }
    }

    private String planOf(final String query) {
      try (final ResultSet rs = database.query("opencypher", "PROFILE " + query)) {
        while (rs.hasNext())
          rs.next();
        return rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
      }
    }
  }
}
