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
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.sql.Timestamp;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Ordering and equality of lists and maps under the three-valued rules of Cypher: NaN, null elements and {@code nullIf}.
 */
class CypherListAndMapComparisonTest extends TestHelper {
  private static final String NAN = "(0.0/0.0)";

  /*
   * Issue #13856: comparing two lists with {@code <}, {@code <=}, {@code >} or {@code >=} read "not less" at the first pair of elements that
   * differ as "greater", so a pair that cannot be ordered at all (NaN) made {@code [1] > [NaN]} true. Neo4j answers null for every ordering of
   * lists that meet NaN where they differ, and the answer of the first pair that can be ordered when an earlier one decides.
   */

  // Regression: #13856
  @Test
  void aListMeetingNaNHasNoOrderAtThatPosition() {
    for (final String operator : new String[] { "<", "<=", ">", ">=" }) {
      assertThat(scalar("RETURN [1] " + operator + " [" + NAN + "] AS v")).as("[1] " + operator + " [NaN]").isNull();
      assertThat(scalar("RETURN [" + NAN + "] " + operator + " [1] AS v")).as("[NaN] " + operator + " [1]").isNull();
      assertThat(scalar("RETURN [" + NAN + "] " + operator + " [" + NAN + "] AS v")).as("[NaN] " + operator + " [NaN]").isNull();
      assertThat(scalar("RETURN [1, 2] " + operator + " [1, " + NAN + "] AS v")).as("[1, 2] " + operator + " [1, NaN]").isNull();
      assertThat(scalar("RETURN [[1]] " + operator + " [[" + NAN + "]] AS v")).as("[[1]] " + operator + " [[NaN]]").isNull();
    }
  }

  // Regression: #13856
  @Test
  void anEarlierPairThatDecidesStillDecides() {
    assertThat(scalar("RETURN [2, 2] > [1, " + NAN + "] AS v")).isEqualTo(true);
    assertThat(scalar("RETURN [2, 2] < [1, " + NAN + "] AS v")).isEqualTo(false);
    assertThat(scalar("RETURN [0, " + NAN + "] < [1, 2] AS v")).isEqualTo(true);
    assertThat(scalar("RETURN [0, " + NAN + "] >= [1, 2] AS v")).isEqualTo(false);
  }

  // Regression: #13856
  @Test
  void equalityOfListsHoldingNaNIsUnchanged() {
    assertThat(scalar("RETURN [" + NAN + "] = [" + NAN + "] AS v")).isEqualTo(false);
    assertThat(scalar("RETURN [" + NAN + "] <> [" + NAN + "] AS v")).isEqualTo(true);
    assertThat(scalar("RETURN [1] = [" + NAN + "] AS v")).isEqualTo(false);
  }

  // Regression: #13856
  @Test
  void orderedListsAreStillOrdered() {
    assertThat(scalar("RETURN [1, 2, 3] < [1, 2, 4] AS v")).isEqualTo(true);
    assertThat(scalar("RETURN [1, 2, 3] > [1, 2, 4] AS v")).isEqualTo(false);
    assertThat(scalar("RETURN [1, 3] > [1, 2, 3] AS v")).isEqualTo(true);
    assertThat(scalar("RETURN [1, 3] >= [1, 2, 3] AS v")).isEqualTo(true);
    assertThat(scalar("RETURN [1, 3] <= [1, 2, 3] AS v")).isEqualTo(false);
    assertThat(scalar("RETURN ['b'] > ['a'] AS v")).isEqualTo(true);
    assertThat(scalar("RETURN [true] > [false] AS v")).isEqualTo(true);
    assertThat(scalar("RETURN [[2]] > [[1]] AS v")).isEqualTo(true);
    assertThat(scalar("RETURN [1.5] > [1] AS v")).isEqualTo(true);
    assertThat(scalar("RETURN [1] >= [1.0] AS v")).isEqualTo(true);
    assertThat(scalar("RETURN [1] > [1.0] AS v")).isEqualTo(false);
    assertThat(scalar("RETURN [1, 2] > [1] AS v")).isEqualTo(true);
    assertThat(scalar("RETURN [] <= [] AS v")).isEqualTo(true);
  }

  // Regression: #13856
  @Test
  void aFilterOnAListOrderingThatIsNullKeepsNothing() {
    try (final ResultSet resultSet = database.query("opencypher", "UNWIND [[1], [2]] AS l WITH l WHERE l > [" + NAN + "] RETURN count(*) AS v")) {
      assertThat(resultSet.next().<Long>getProperty("v")).isEqualTo(0L);
    }
  }

  // Regression: #13856
  /**
   * Each nesting level used to ask =, < and then > of the nested pair, each recursing on its own, so the work grew as 3^depth: depth 30
   * did not finish. The timeout is a hang detector, not a latency bound.
   */
  @Test
  @Timeout(value = 60, unit = TimeUnit.SECONDS)
  void deeplyNestedListsAreOrderedInLinearTime() {
    final int depth = 30;
    assertThat(scalar("RETURN " + nested("2", depth) + " > " + nested("1", depth) + " AS v")).isEqualTo(true);
    assertThat(scalar("RETURN " + nested("2", depth) + " < " + nested("1", depth) + " AS v")).isEqualTo(false);
    assertThat(scalar("RETURN " + nested("1", depth) + " >= " + nested("1", depth) + " AS v")).isEqualTo(true);
    assertThat(scalar("RETURN " + nested("2", depth) + " > " + nested(NAN, depth) + " AS v")).isNull();
  }

  // Regression: #13856
  /**
   * The list elements are compared through comparators shared by every query, whose temporal memos key a java.util.Date by its
   * millis: a java.sql.Timestamp moved below the millisecond between two queries was answered from the memo with its old value.
   */
  @Test
  void aTimestampMovedBelowTheMillisecondIsComparedAgain() {
    final Timestamp timestamp = new Timestamp(0L);
    timestamp.setNanos(100_000);
    final String query = "RETURN $xs = [datetime('1970-01-01T00:00:00.000100Z')] AS v";
    assertThat(scalar(query, Map.of("xs", List.of(timestamp)))).isEqualTo(true);
    timestamp.setNanos(200_000);
    assertThat(scalar(query, Map.of("xs", List.of(timestamp)))).isEqualTo(false);
  }

  /*
   * Issue #14019: {@code <}, {@code <=}, {@code >} and {@code >=} between two maps order the map with fewer entries first, then the sorted keys, then the values with the three-valued
   * rules of the operators, and the map with fewer entries is the smaller whatever its keys. Every answer was read from a live Neo4j 5.26.33.
   */

  static Stream<Arguments> mapsAreOrderedByTheirSortedEntries() {
    return Stream.of(//
        Arguments.of("{a:1} > {a:1}", false), Arguments.of("{a:1} >= {a:1}", true), Arguments.of("{a:1} >= {b:1}", false),
        Arguments.of("{a:1} < {b:1}", true), Arguments.of("{a:2} < {b:1}", true), Arguments.of("{b:1} > {a:2}", true),
        Arguments.of("{a:1,b:1} < {a:1,b:2}", true), Arguments.of("{a:'x'} < {a:'y'}", true), Arguments.of("{a:[1]} < {a:[2]}", true),
        Arguments.of("{a:{b:1}} < {a:{b:2}}", true), Arguments.of("{a:{b:1}} > {a:{c:0}}", false), Arguments.of("{} < {}", false),
        Arguments.of("{} >= {}", true), Arguments.of("{a:1} > {}", true), Arguments.of("{} <= {a:1}", true),
        Arguments.of("{a:true} < {a:false}", false), Arguments.of("{a:1.5} < {a:2}", true), Arguments.of("{a:1,b:2} > {a:1}", true),
        Arguments.of("{b:1, a:2} < {a:3, b:0}", true), Arguments.of("[{a:1}] < [{a:2}]", true),
        // The size decides first, then the keys, then the values
        Arguments.of("{z:9} < {a:1,b:2}", true), Arguments.of("{a:1,b:2} < {z:9}", false), Arguments.of("{a:1} < {a:null,b:2}", true),
        Arguments.of("{} < {a:null}", true), Arguments.of("{a:2,b:1} < {a:1,c:0}", true), Arguments.of("{a:2,b:1} > {a:1,c:0}", false),
        Arguments.of("{a:null,b:1} < {a:1,c:0}", true), Arguments.of("{a:'x',b:1} < {a:1,c:0}", true),
        Arguments.of("{a:1,c:0} > {a:1,b:'x'}", true), Arguments.of("{a:1} < {b:null}", true), Arguments.of("{a:1, b:null} < {a:2, c:1}", true),
        Arguments.of("{a:1, b:(0.0/0.0)} < {a:2, b:1}", true));
  }

  // Regression: #14019
  @ParameterizedTest(name = "{0}")
  @MethodSource
  void mapsAreOrderedByTheirSortedEntries(final String expression, final boolean expected) {
    assertThat(ordering(expression)).isEqualTo(expected);
  }

  // An unknown value, a NaN or two values of two types where the keys are the same leave the order unknown
  // Regression: #14019
  @ParameterizedTest(name = "{0}")
  @ValueSource(strings = { "{a:'x'} < {a:1}", "{a:1} < {a:null}", "{a:null} >= {a:null}", "{a:null,b:1} < {a:1,b:2}",
      "{a:(0.0/0.0)} < {a:1}", "{a:1} >= {a:(0.0/0.0)}", "{a:{b:(0.0/0.0)}} > {a:{b:1}}", "[{a:null}] < [{a:1}]",
      // Points nested in a map keep the point rule: no order under < and >
      "{a:point({x:1,y:2})} < {a:point({x:1,y:3})}", "{a:point({x:1,y:2})} >= {a:point({x:1,y:3})}" })
  void anUnknownOrIncomparableValueMakesTheOrderingNull(final String expression) {
    assertThat(ordering(expression)).isNull();
  }

  // A Java parameter map may hold two keys of one text (1 and '1'): they must stay two entries, never one, nor make the comparison throw
  // Regression: #14019
  @Test
  void twoKeysOfOneTextStayTwoEntries() {
    final Map<Object, Object> mixed = new LinkedHashMap<>();
    mixed.put(1, 1);
    mixed.put("1", 1);
    try (final ResultSet rs = database.query("opencypher", "RETURN $a > $b AS gt, $b < $a AS lt",
        Map.of("a", Map.of("1", 1, "2", 1), "b", mixed))) {
      final Result row = rs.next();
      assertThat(row.<Object>getProperty("gt")).isEqualTo(true);
      assertThat(row.<Object>getProperty("lt")).isEqualTo(true);
    }
  }

  /*
   * Issue #14030: {@code nullIf(a, b)} answered NULL when Java considered the two values equal, so {@code nullIf(NaN, NaN)} and
   * {@code nullIf([null], [null])} lost the value. In Cypher it is {@code CASE WHEN a = b THEN null ELSE a END}: NULL only when the
   * comparison is true, and {@code NaN = NaN} is false while a null inside a list or a map makes the comparison null. Neo4j 5.26 answers
   * every expectation below.
   */

  // Regression: #14030
  @Test
  void aNaNIsNotEqualToItself() {
    assertThat((Double) value("RETURN nullIf(0.0/0.0, 0.0/0.0) AS x")).isNaN();
    assertThat((Double) value("RETURN nullIf(0.0/0.0, 1.0) AS x")).isNaN();
    assertThat(value("RETURN nullIf(1.0, 0.0/0.0) AS x")).isEqualTo(1.0);
  }

  // Regression: #14030
  @Test
  void aNaNInsideAListIsNotEqualToItself() {
    final Object kept = value("RETURN nullIf([0.0/0.0], [0.0/0.0]) AS x");
    assertThat(kept).isInstanceOf(List.class);
    assertThat((Double) ((List<?>) kept).getFirst()).isNaN();
  }

  // Regression: #14030
  @Test
  void aNullInsideAListMakesTheComparisonNull() {
    assertThat(value("RETURN nullIf([null], [null]) AS x")).isEqualTo(Arrays.asList((Object) null));
    assertThat(value("RETURN nullIf([1, null], [1, null]) AS x")).isEqualTo(Arrays.asList(1L, null));
    assertThat(value("RETURN nullIf([[null]], [[null]]) AS x")).isEqualTo(List.of(Arrays.asList((Object) null)));
    assertThat(value("RETURN nullIf([1, null], [1, 2]) AS x")).isEqualTo(Arrays.asList(1L, null));
    assertThat(value("RETURN nullIf([1, null], [2, null]) AS x")).isEqualTo(Arrays.asList(1L, null));
  }

  // Regression: #14030
  @Test
  void aNullInsideAMapMakesTheComparisonNull() {
    final Map<String, Object> withNull = new HashMap<>();
    withNull.put("a", null);
    assertThat(value("RETURN nullIf({a: null}, {a: null}) AS x")).isEqualTo(withNull);
    assertThat(((Map<?, ?>) value("RETURN nullIf({a: null, b: 1}, {a: null, b: 1}) AS x")).get("b")).isEqualTo(1L);
  }

  // Regression: #14030
  @Test
  void equalValuesStillAnswerNull() {
    assertThat(value("RETURN nullIf(1, 1) AS x")).isNull();
    assertThat(value("RETURN nullIf(1, 1.0) AS x")).isNull();
    assertThat(value("RETURN nullIf('a', 'a') AS x")).isNull();
    assertThat(value("RETURN nullIf([1, 2], [1, 2]) AS x")).isNull();
    assertThat(value("RETURN nullIf([1], [1.0]) AS x")).isNull();
    assertThat(value("RETURN nullIf([[1]], [[1.0]]) AS x")).isNull();
    assertThat(value("RETURN nullIf({a: 1}, {a: 1.0}) AS x")).isNull();
    assertThat(value("RETURN nullIf([], []) AS x")).isNull();
    assertThat(value("RETURN nullIf({}, {}) AS x")).isNull();
    assertThat(value("RETURN nullIf(-0.0, 0.0) AS x")).isNull();
    assertThat(value("RETURN nullIf(date('2024-01-01'), date('2024-01-01')) AS x")).isNull();
    assertThat(value("RETURN nullIf(null, null) AS x")).isNull();
  }

  // Regression: #14030
  @Test
  void differentValuesKeepTheFirstOne() {
    assertThat(value("RETURN nullIf(1, 2) AS x")).isEqualTo(1L);
    assertThat(value("RETURN nullIf(1, null) AS x")).isEqualTo(1L);
    assertThat(value("RETURN nullIf(1, 'a') AS x")).isEqualTo(1L);
    assertThat(value("RETURN nullIf('1', 1) AS x")).isEqualTo("1");
    assertThat(value("RETURN nullIf(true, 1) AS x")).isEqualTo(true);
    assertThat(value("RETURN nullIf([1, 2], [2, 1]) AS x")).isEqualTo(List.of(1L, 2L));
  }

  // Regression: #14030
  @Test
  void aStoredPropertyComparesAsBefore() {
    database.transaction(() -> database.command("opencypher", "CREATE (:N {id: 1, v: 1, f: 0.0/0.0}), (:N {id: 2, v: 2})"));
    try (final ResultSet rs = database.query("opencypher", "MATCH (n:N) RETURN n.id AS id, nullIf(n.v, 1) AS v, nullIf(n.f, n.f) AS f ORDER BY id")) {
      final var first = rs.next();
      assertThat(first.<Object>getProperty("v")).isNull();
      assertThat(first.<Double>getProperty("f")).isNaN();
      final var second = rs.next();
      assertThat(second.<Number>getProperty("v").longValue()).isEqualTo(2L);
      assertThat(second.<Object>getProperty("f")).isNull();
    }
  }

  // Regression: #14030
  @Test
  void aPrimitiveArrayParameterEqualsTheListLiteral() {
    // A numeric list nested in an HTTP/driver parameter arrives as a primitive array (JSONObject.toMap(true)): `=` says it equals
    // the list literal, so nullIf must answer null as Neo4j does
    final Map<String, Object> nested = new HashMap<>();
    nested.put("k", new long[] { 1L, 2L });
    final Map<String, Object> params = new HashMap<>();
    params.put("p", List.of(new long[] { 1L, 2L }));
    params.put("m", nested);
    params.put("d", new double[] { 1.5, 2.5 });
    assertThat(value("RETURN nullIf($p[0], [1, 2]) AS x", params)).isNull();
    assertThat(value("RETURN nullIf($m, {k: [1, 2]}) AS x", params)).isNull();
    assertThat(value("RETURN nullIf($d, [1.5, 2.5]) AS x", params)).isNull();
    assertThat(value("RETURN nullIf($p[0], [1, 3]) AS x", params)).isNotNull();
  }

  private static String nested(final String value, final int depth) {
    return "[".repeat(depth) + value + "]".repeat(depth);
  }

  private Object scalar(final String query, final Map<String, Object> parameters) {
    try (final ResultSet resultSet = database.query("opencypher", query, parameters)) {
      return resultSet.next().getProperty("v");
    }
  }

  private Object scalar(final String query) {
    try (final ResultSet resultSet = database.query("opencypher", query)) {
      final Result row = resultSet.next();
      return row.getProperty("v");
    }
  }

  private Object ordering(final String expression) {
    try (final ResultSet rs = database.command("opencypher", "RETURN " + expression + " AS v", Map.of())) {
      return rs.next().getProperty("v");
    }
  }

  private Object value(final String query) {
    return value(query, Map.of());
  }

  // Integral numbers are normalized to long so an expectation does not depend on whether the engine answers Integer or Long
  private Object value(final String query, final Map<String, Object> params) {
    try (final ResultSet rs = database.query("opencypher", query, params)) {
      assertThat(rs.hasNext()).isTrue();
      final Object value = rs.next().getProperty("x");
      assertThat(rs.hasNext()).isFalse();
      return value instanceof Number number && !(value instanceof Double) && !(value instanceof Float) ? (Object) number.longValue() : value;
    }
  }
}
