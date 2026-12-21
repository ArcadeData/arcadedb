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
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14015: {@code apoc.map.fromValues}, {@code setValues}, {@code setPairs}, {@code setLists}, {@code setEntry}, {@code get} and {@code mget}. Every answer, and every
 * case that must fail, was read from a live Neo4j 5.26.33 with APOC 5.26.33 (38 cases, {@code repros/apoc_map_functions.py}).
 */
class CypherApocMapFunctionsIssue14015Test extends TestHelper {
  @Test
  void theFunctionsAnswerWhatApocAnswers() {
    for (final Object[] row : new Object[][] {
        {"RETURN apoc.map.fromValues(['a',1,'b',2]) AS v", mapOf("a", 1L, "b", 2L)},
        {"RETURN apoc.map.fromValues([]) AS v", java.util.Map.of()},
        {"RETURN apoc.map.fromValues([1,2]) AS v", mapOf("1", 2L)},
        {"RETURN apoc.map.fromValues(['a',null]) AS v", mapOf("a", null)},
        {"RETURN apoc.map.fromValues(['a',1,'a',2]) AS v", mapOf("a", 2L)},
        {"RETURN apoc.map.fromValues([null,1]) AS v", java.util.Map.of()},
        {"RETURN apoc.map.setEntry({a:1},'b',2) AS v", mapOf("a", 1L, "b", 2L)},
        {"RETURN apoc.map.setEntry({a:1},'a',null) AS v", mapOf("a", null)},
        {"RETURN apoc.map.setEntry(null,'a',1) AS v", mapOf("a", 1L)},
        {"RETURN apoc.map.setEntry({a:1},null,1) AS v", mapOf("a", 1L)},
        {"RETURN apoc.map.setValues({a:1},['b',2,'c',3]) AS v", mapOf("a", 1L, "b", 2L, "c", 3L)},
        {"RETURN apoc.map.setValues({a:1},['a',9]) AS v", mapOf("a", 9L)},
        {"RETURN apoc.map.setValues(null,['a',1]) AS v", mapOf("a", 1L)},
        {"RETURN apoc.map.setValues({a:1},['b',null]) AS v", mapOf("a", 1L, "b", null)},
        {"RETURN apoc.map.setPairs({a:1},[['b',2],['c',3]]) AS v", mapOf("a", 1L, "b", 2L, "c", 3L)},
        {"RETURN apoc.map.setPairs({a:1},[['b']]) AS v", mapOf("a", 1L, "b", null)},
        {"RETURN apoc.map.setLists({a:1},['b','c'],[2,3]) AS v", mapOf("a", 1L, "b", 2L, "c", 3L)},
        {"RETURN apoc.map.setLists(null,['a'],[1]) AS v", mapOf("a", 1L)},
        {"RETURN apoc.map.get({a:1},'a') AS v", 1L},
        {"RETURN apoc.map.get({a:1},'b',7) AS v", 7L},
        {"RETURN apoc.map.get({a:1},'b',null,false) AS v", null},
        {"RETURN apoc.map.get({a:null},'a',5) AS v", null},
        {"RETURN apoc.map.mget({a:1,b:2},['a','b']) AS v", java.util.Arrays.asList(1L, 2L)},
        {"RETURN apoc.map.mget({a:1,b:2},['a','z'],[10,20]) AS v", java.util.Arrays.asList(1L, 20L)},
        {"RETURN apoc.map.mget({a:1},[]) AS v", java.util.List.of()},
        {"RETURN apoc.map.mget({a:1},null) AS v", null},
        {"RETURN apoc.map.mget(null,['a']) AS v", null}
    })
      assertThat(value((String) row[0])).as((String) row[0]).isEqualTo(row[1]);
  }

  @Test
  void theFunctionsRefuseWhatApocRefuses() {
    for (final String query : new String[] {
        "RETURN apoc.map.fromValues(['a']) AS v",
        "RETURN apoc.map.fromValues(null) AS v",
        "RETURN apoc.map.setValues({a:1},null) AS v",
        "RETURN apoc.map.setValues({a:1},['b']) AS v",
        "RETURN apoc.map.setPairs({a:1},null) AS v",
        "RETURN apoc.map.setLists({a:1},['b','c'],[2]) AS v",
        "RETURN apoc.map.setLists({a:1},['b'],[2,3]) AS v",
        "RETURN apoc.map.get({a:1},'b') AS v",
        "RETURN apoc.map.get(null,'a') AS v",
        "RETURN apoc.map.mget({a:1,b:2},['a','z']) AS v",
        "RETURN apoc.map.mget({a:1,b:2},['a','z'],[10]) AS v"
    })
      assertThatThrownBy(() -> value(query)).as(query).isInstanceOf(RuntimeException.class);
  }

  @Test
  void nullKeysFollowTheDefaultPolicyAndNonStringKeysAreTypeErrors() {
    // read from Neo4j 5.26.33 with the arguments as parameters, so its planner cannot decide them
    assertThat(value("RETURN apoc.map.get({}, $k, 7) AS v", params("k", null))).isEqualTo(7L);
    assertThat(value("RETURN apoc.map.mget({}, [null], [7]) AS v", Map.of())).isEqualTo(List.of(7L));
    assertThat(value("RETURN apoc.map.setPairs({a:1}, [[], ['b', 2]]) AS v", Map.of())).isEqualTo(mapOf("a", 1L, "b", 2L));
    for (final Object[] row : new Object[][] { { "RETURN apoc.map.get({}, $k) AS v", params("k", null) }, { "RETURN apoc.map.get({`1`: 2}, $k) AS v", params("k", 1L) },
        { "RETURN apoc.map.mget({}, [null]) AS v", Map.of() }, { "RETURN apoc.map.mget({}, $k) AS v", params("k", 42L) },
        { "RETURN apoc.map.mget({a: 1}, ['a'], $k) AS v", params("k", 42L) }, { "RETURN apoc.map.mget({`1`: 2}, $k) AS v", params("k", List.of(1L)) },
        { "RETURN apoc.map.setLists({}, $k, [3, 4]) AS v", params("k", List.of(1L, 2L)) }, { "RETURN apoc.map.setPairs({a: 1}, $p) AS v", params("p", List.of(1L)) } }) {
      @SuppressWarnings("unchecked")
      final Map<String, Object> parameters = (Map<String, Object>) row[1];
      assertThatThrownBy(() -> value((String) row[0], parameters)).as((String) row[0] + " " + parameters).isInstanceOf(RuntimeException.class);
    }
  }

  private static Map<String, Object> params(final String name, final Object value) {
    final Map<String, Object> parameters = new LinkedHashMap<>();
    parameters.put(name, value);
    return parameters;
  }

  private static Map<String, Object> mapOf(final Object... keysAndValues) {
    final Map<String, Object> map = new LinkedHashMap<>();
    for (int i = 0; i < keysAndValues.length; i += 2)
      map.put((String) keysAndValues[i], keysAndValues[i + 1]);
    return map;
  }

  /** The value of the statement, integers widened to Long. */
  private Object value(final String query) {
    return value(query, Map.of());
  }

  private Object value(final String query, final Map<String, Object> parameters) {
    try (final ResultSet rs = database.command("opencypher", query, parameters)) {
      return normalize(rs.next().getProperty("v"));
    }
  }

  private static Object normalize(final Object value) {
    if (value instanceof Integer i)
      return i.longValue();
    if (value instanceof List<?> list)
      return list.stream().map(CypherApocMapFunctionsIssue14015Test::normalize).toList();
    if (value instanceof Map<?, ?> map) {
      final Map<String, Object> result = new LinkedHashMap<>();
      map.forEach((k, v) -> result.put((String) k, normalize(v)));
      return result;
    }
    return value;
  }
}
