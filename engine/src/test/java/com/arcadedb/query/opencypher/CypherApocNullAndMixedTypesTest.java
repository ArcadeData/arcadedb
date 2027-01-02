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
import com.arcadedb.exception.ErrorCategory;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Issue #14165 (#13815, #14101): the {@code apoc.coll.*} and {@code apoc.map.*} functions answer a null, a null element and a list of values
 * of different types as APOC does. Every expected value and every refusal is the answer of Neo4j 5.26 with APOC 5.26.30.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CypherApocNullAndMixedTypesTest extends TestHelper {

  // Regression: #13815
  @Test
  void maxAndMinKeepTheFirstOfTwoValuesThatCannotBeCompared() {
    assertThat(value("apoc.coll.max(['a', 1])")).isEqualTo("a");
    assertThat(value("apoc.coll.max([1, 'a'])")).isEqualTo(1L);
    assertThat(value("apoc.coll.min(['a', 1])")).isEqualTo("a");
    assertThat(value("apoc.coll.min([1, 'a'])")).isEqualTo(1L);
    assertThat(value("apoc.coll.max([false, true, 2])")).isEqualTo(true);
    // the values that can be compared with the one found first still compete
    assertThat(value("apoc.coll.max([null, 1, 'a', 3, null])")).isEqualTo(3L);
    assertThat(value("apoc.coll.min([null, 3, 'a', 1])")).isEqualTo(1L);
  }

  // Regression: #13815
  @Test
  void maxAndMinOrderAsTheComparisonOperatorsDo() {
    assertThat(value("apoc.coll.max([1, 1.5])")).isEqualTo(1.5);
    assertThat(value("apoc.coll.min([2, 1.5])")).isEqualTo(1.5);
    assertThat(value("apoc.coll.max([1, 1.0])")).isEqualTo(1L);
    assertThat(value("apoc.coll.max([1500000000000000001, 1500000000000000003])")).isEqualTo(1500000000000000003L);
    assertThat(value("apoc.coll.max([0.0 / 0.0, 1])")).isEqualTo(Double.NaN);
    assertThat(value("apoc.coll.max([1, 0.0 / 0.0, 2])")).isEqualTo(2L);
    assertThat(value("apoc.coll.max([[1], [2], ['a'], [3]])")).isEqualTo(List.of(3L));
    assertThat(value("apoc.coll.min([[1, null], [0]])")).isEqualTo(List.of(0L));
    assertThat(value("apoc.coll.max([{a: 1}, {a: 2}])")).isEqualTo(Map.of("a", 2L));
    assertThat(value("toString(apoc.coll.max([duration('P1M'), duration('P2M')]))")).isEqualTo("P1M");
    assertThat(value("toString(apoc.coll.max([date('2020-01-01'), datetime('2021-01-01T00:00:00Z'), date('2022-01-01')]))")).isEqualTo(
        "2022-01-01");
    assertThat(value("apoc.coll.max([point({x: 1, y: 1}), point({x: 2, y: 2})]).x")).isEqualTo(1.0);
  }

  @Test
  void maxAndMinOfNothingAreNullAndARangeIsNotWalked() {
    for (final String argument : new String[] { "null", "[]", "[null]", "[null, null]", "range(1, 0)" }) {
      assertThat(value("apoc.coll.max(" + argument + ")")).as(argument).isNull();
      assertThat(value("apoc.coll.min(" + argument + ")")).as(argument).isNull();
    }
    assertThat(value("apoc.coll.max(range(1, 10))")).isEqualTo(10L);
    assertThat(value("apoc.coll.min(range(10, 1, -1))")).isEqualTo(1L);
  }

  // Regression: #14101
  @Test
  void sortOfNullIsAnEmptyList() {
    assertThat(value("apoc.coll.sort(null)")).isEqualTo(List.of());
    assertThat(value("apoc.coll.sort([])")).isEqualTo(List.of());
    assertThat(value("apoc.coll.sort([3, 1, 2])")).isEqualTo(List.of(1L, 2L, 3L));
    assertThat(value("apoc.coll.sort(range(3, 1, -1))")).isEqualTo(List.of(1L, 2L, 3L));
  }

  // Regression: #14101
  @Test
  void unionWithANullListIsTheOtherList() {
    assertThat(value("apoc.coll.union(null, null)")).isNull();
    assertThat(value("apoc.coll.union(null, [1, 1])")).isEqualTo(List.of(1L, 1L));
    assertThat(value("apoc.coll.union([1, 1], null)")).isEqualTo(List.of(1L, 1L));
    assertThat(value("apoc.coll.union([1, 1], [2])")).isEqualTo(List.of(1L, 2L));
    assertThat(value("apoc.coll.unionAll(null, null)")).isNull();
    assertThat(value("apoc.coll.unionAll(null, [1])")).isEqualTo(List.of(1L));
    assertThat(value("apoc.coll.unionAll([1, 1], null)")).isEqualTo(List.of(1L, 1L));
    assertThat(value("apoc.coll.unionAll([1], [1])")).isEqualTo(List.of(1L, 1L));
  }

  // Regression: #14101
  @Test
  void indexOfAndRemoveAnswerAListTheValueOrTheIndexIsNotIn() {
    assertThat(value("apoc.coll.indexOf(null, {})")).isEqualTo(-1L);
    assertThat(value("apoc.coll.remove([null], 1)")).isEqualTo(Collections.singletonList(null));
  }

  @Test
  void sumAndAvgOfNumbersAreUntouched() {
    assertThat(value("apoc.coll.sum(null)")).isNull();
    assertThat(value("apoc.coll.avg(null)")).isNull();
    assertThat(value("apoc.coll.avg([])")).isNull();
    assertThat(value("apoc.coll.sum([1, 2.5])")).isEqualTo(3.5);
    assertThat(value("apoc.coll.avg([1, 2])")).isEqualTo(1.5);
    assertThat(value("apoc.coll.avg(range(1, 10))")).isEqualTo(5.5);
  }

  /** The ArcadeDB names are not the APOC ones: they keep the answers they always gave. */
  @Test
  void theOwnNamesKeepTheirAnswers() {
    assertThat(value("coll.max(['a', 1])")).isEqualTo(1L);
    assertThat(value("coll.min([1, 'a'])")).isEqualTo("a");
    assertThat(value("coll.sort(null)")).isNull();
    assertThat(value("coll.union(null, null)")).isEqualTo(List.of());
    assertThat(value("coll.union(null, [1, 1])")).isEqualTo(List.of(1L));
    assertThat(value("coll.unionAll(null, null)")).isEqualTo(List.of());
    assertThat(value("coll.sum([1, null])")).isEqualTo(1.0);
    assertThat(value("coll.avg([1, null])")).isEqualTo(1.0);
  }

  // Regression: #14101
  @ParameterizedTest
  @ValueSource(strings = { //
      "apoc.coll.sum([null])", "apoc.coll.sum([1, null])", "apoc.coll.avg([null])", "apoc.coll.avg([1, null])", //
      "apoc.coll.union(null, 42)", "apoc.coll.unionAll(42, null)", //
      "apoc.map.unflatten(null)", "apoc.map.flatten(null)", "apoc.map.sortedProperties(null)", //
      "apoc.map.mergeList(null)", "apoc.map.mergeList([null])", "apoc.map.mergeList([{a: 1}, null])", //
      "apoc.map.fromLists([], [1, 2, 3])", "apoc.map.fromLists(['a', 'b'], [1])", "apoc.map.fromLists([1], [1])", //
      "apoc.map.fromPairs([null])", "apoc.map.fromPairs([['a', 1], null])", "apoc.map.fromPairs([5])", "apoc.map.fromPairs([{a: 1}])", //
      "apoc.map.removeKeys({a: 1}, [1, 2, 3], {})", "apoc.map.removeKeys(null, [1])", "apoc.map.removeKey({a: 1}, 1)", //
      "apoc.map.clean({a: 1}, [1], [])", "apoc.map.clean(null, [1], [])", //
      "apoc.map.submap(null, [1, 2, 3])", "apoc.map.submap({a: 1}, [1], [], false)", //
      "apoc.map.values({a: 1}, [1, 2, 3])", "apoc.map.values(null, [1])" })
  void aBadArgumentIsAClientErrorThatSaysWhatIsWrong(final String expression) {
    final Throwable thrown = catchThrowable(() -> value(expression));
    assertThat(thrown).isNotNull();
    // PARSING is the category of the CommandSemanticException the coll functions refuse a null element with
    assertThat(ErrorCategory.of(thrown)).isIn(ErrorCategory.VALIDATION, ErrorCategory.PARSING);
    // the function names itself in the message, as in "map.fromLists(): keys and values must have the same size"
    assertThat(thrown.getMessage()).contains(expression.substring("apoc.".length(), expression.indexOf('(')) + "()");
  }

  @Test
  void theMapFunctionsKeepTheirAnswersForGoodArguments() {
    assertThat(value("apoc.map.fromLists([], [])")).isEqualTo(Map.of());
    assertThat(value("apoc.map.fromLists(['a', 'b'], [1, 2])")).isEqualTo(Map.of("a", 1L, "b", 2L));
    assertThat(value("apoc.map.fromPairs([['a'], [], [1, 2]])")).isEqualTo(mapOfNullable("a", null, "1", 2L));
    assertThat(value("apoc.map.mergeList([])")).isEqualTo(Map.of());
    assertThat(value("apoc.map.unflatten({})")).isEqualTo(Map.of());
    assertThat(value("apoc.map.sortedProperties({})")).isEqualTo(List.of());
    assertThat(value("apoc.map.removeKeys({a: 1, b: 2}, ['a', null])")).isEqualTo(Map.of("b", 2L));
    assertThat(value("apoc.map.clean({a: 1, b: 2}, ['a', null], [])")).isEqualTo(Map.of("b", 2L));
    assertThat(value("apoc.map.submap(null, ['a'])")).isNull();
    assertThat(value("apoc.map.values({a: 1}, ['a', null], true)")).isEqualTo(Arrays.asList(1L, null));
  }

  private static Map<String, Object> mapOfNullable(final String key1, final Object value1, final String key2, final Object value2) {
    final Map<String, Object> map = new HashMap<>();
    map.put(key1, value1);
    map.put(key2, value2);
    return map;
  }

  private Object value(final String expression) {
    try (final ResultSet rs = database.query("opencypher", "RETURN " + expression + " AS v")) {
      return rs.next().getProperty("v");
    }
  }
}
