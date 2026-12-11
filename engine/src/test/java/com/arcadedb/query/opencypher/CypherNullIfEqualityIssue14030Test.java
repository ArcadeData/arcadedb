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
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14030: {@code nullIf(a, b)} answered NULL when Java considered the two values equal, so {@code nullIf(NaN, NaN)} and
 * {@code nullIf([null], [null])} lost the value. In Cypher it is {@code CASE WHEN a = b THEN null ELSE a END}: NULL only when the
 * comparison is true, and {@code NaN = NaN} is false while a null inside a list or a map makes the comparison null. Neo4j 5.26 answers
 * every expectation below.
 */
class CypherNullIfEqualityIssue14030Test extends TestHelper {
  @Test
  void aNaNIsNotEqualToItself() {
    assertThat((Double) value("RETURN nullIf(0.0/0.0, 0.0/0.0) AS x")).isNaN();
    assertThat((Double) value("RETURN nullIf(0.0/0.0, 1.0) AS x")).isNaN();
    assertThat(value("RETURN nullIf(1.0, 0.0/0.0) AS x")).isEqualTo(1.0);
  }

  @Test
  void aNaNInsideAListIsNotEqualToItself() {
    final Object kept = value("RETURN nullIf([0.0/0.0], [0.0/0.0]) AS x");
    assertThat(kept).isInstanceOf(List.class);
    assertThat((Double) ((List<?>) kept).getFirst()).isNaN();
  }

  @Test
  void aNullInsideAListMakesTheComparisonNull() {
    assertThat(value("RETURN nullIf([null], [null]) AS x")).isEqualTo(Arrays.asList((Object) null));
    assertThat(value("RETURN nullIf([1, null], [1, null]) AS x")).isEqualTo(Arrays.asList(1L, null));
    assertThat(value("RETURN nullIf([[null]], [[null]]) AS x")).isEqualTo(List.of(Arrays.asList((Object) null)));
    assertThat(value("RETURN nullIf([1, null], [1, 2]) AS x")).isEqualTo(Arrays.asList(1L, null));
    assertThat(value("RETURN nullIf([1, null], [2, null]) AS x")).isEqualTo(Arrays.asList(1L, null));
  }

  @Test
  void aNullInsideAMapMakesTheComparisonNull() {
    final Map<String, Object> withNull = new HashMap<>();
    withNull.put("a", null);
    assertThat(value("RETURN nullIf({a: null}, {a: null}) AS x")).isEqualTo(withNull);
    assertThat(((Map<?, ?>) value("RETURN nullIf({a: null, b: 1}, {a: null, b: 1}) AS x")).get("b")).isEqualTo(1L);
  }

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

  @Test
  void differentValuesKeepTheFirstOne() {
    assertThat(value("RETURN nullIf(1, 2) AS x")).isEqualTo(1L);
    assertThat(value("RETURN nullIf(1, null) AS x")).isEqualTo(1L);
    assertThat(value("RETURN nullIf(1, 'a') AS x")).isEqualTo(1L);
    assertThat(value("RETURN nullIf('1', 1) AS x")).isEqualTo("1");
    assertThat(value("RETURN nullIf(true, 1) AS x")).isEqualTo(true);
    assertThat(value("RETURN nullIf([1, 2], [2, 1]) AS x")).isEqualTo(List.of(1L, 2L));
  }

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
