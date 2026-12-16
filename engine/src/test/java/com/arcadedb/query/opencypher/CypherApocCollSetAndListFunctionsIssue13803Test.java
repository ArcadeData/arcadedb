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

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13803: the list functions of apoc.coll that were not defined - removeAll, subtract, intersection, disjunction, isEqualCollection, zip, pairs,
 * pairWithOffset, partition, fill, frequencies, frequenciesAsMap, insertAll and set. The expected values were read from a live Neo4j 5.26.33 with APOC
 * 5.26.33. APOC returns the three set functions in hash order, which no caller can rely on: they are compared as sets here.
 */
class CypherApocCollSetAndListFunctionsIssue13803Test extends TestHelper {
  @Test
  void removeAllKeepsTheDuplicatesOfWhatRemains() {
    assertThat(value("RETURN apoc.coll.removeAll([1,1,2,2,3], [2]) AS v")).isEqualTo(List.of(1L, 1L, 3L));
    assertThat(value("RETURN apoc.coll.removeAll([1,2,3], [1.0]) AS v")).isEqualTo(List.of(2L, 3L));
    assertThat(value("RETURN apoc.coll.removeAll([1,2,3], null) AS v")).isEqualTo(List.of(1L, 2L, 3L));
    assertThat(value("RETURN apoc.coll.removeAll(null, [1]) AS v")).isNull();
    assertThat(value("RETURN apoc.coll.removeAll([null,1,null], [1.0]) AS v")).isEqualTo(listOf(null, null));
  }

  @Test
  void subtractIntersectionAndDisjunctionAreSets() {
    assertThat(list(value("RETURN apoc.coll.subtract([1,1,2,2,3], [2]) AS v"))).containsExactlyInAnyOrder(1L, 3L);
    assertThat(list(value("RETURN apoc.coll.subtract([1,1.0,2], []) AS v"))).hasSize(2);
    assertThat(value("RETURN apoc.coll.subtract([1,1,2], null) AS v")).isEqualTo(List.of(1L, 1L, 2L));
    assertThat(value("RETURN apoc.coll.subtract(null, [1]) AS v")).isNull();
    assertThat(list(value("RETURN apoc.coll.intersection([1,1,2,2,3], [2,3,4]) AS v"))).containsExactlyInAnyOrder(2L, 3L);
    assertThat(list(value("RETURN apoc.coll.intersection([1,2,3], [1.0,2]) AS v"))).containsExactlyInAnyOrder(1L, 2L);
    assertThat(value("RETURN apoc.coll.intersection([1,2,3], null) AS v")).isEqualTo(List.of());
    assertThat(value("RETURN apoc.coll.intersection(null, null) AS v")).isEqualTo(List.of());
    assertThat(list(value("RETURN apoc.coll.disjunction([1,2,3], [2,3,4]) AS v"))).containsExactlyInAnyOrder(1L, 4L);
    assertThat(list(value("RETURN apoc.coll.disjunction([null,1,null], [2,3,4]) AS v"))).containsExactlyInAnyOrder(null, 1L, 2L, 3L, 4L);
    assertThat(value("RETURN apoc.coll.disjunction(null, [2,3]) AS v")).isEqualTo(List.of(2L, 3L));
    assertThat(value("RETURN apoc.coll.disjunction(null, null) AS v")).isNull();
  }

  @Test
  void isEqualCollectionComparesMultisets() {
    assertThat(value("RETURN apoc.coll.isEqualCollection([1,2], [2,1]) AS v")).isEqualTo(true);
    assertThat(value("RETURN apoc.coll.isEqualCollection([1,1,2], [1,2,2]) AS v")).isEqualTo(false);
    assertThat(value("RETURN apoc.coll.isEqualCollection([1,1,2], [2,1,1]) AS v")).isEqualTo(true);
    assertThat(value("RETURN apoc.coll.isEqualCollection([1], [1.0]) AS v")).isEqualTo(true);
    assertThat(value("RETURN apoc.coll.isEqualCollection(null, [1]) AS v")).isEqualTo(false);
    assertThat(value("RETURN apoc.coll.isEqualCollection(null, null) AS v")).isEqualTo(true);
  }

  @Test
  void zipPairsAndPairWithOffsetPadWithNull() {
    assertThat(value("RETURN apoc.coll.zip([1,2,3], ['a','b','c']) AS v")).isEqualTo(List.of(List.of(1L, "a"), List.of(2L, "b"), List.of(3L, "c")));
    assertThat(value("RETURN apoc.coll.zip([1,2,3], ['a']) AS v")).isEqualTo(List.of(List.of(1L, "a"), listOf(2L, null), listOf(3L, null)));
    assertThat(value("RETURN apoc.coll.zip([1,2], ['a','b','c']) AS v")).isEqualTo(List.of(List.of(1L, "a"), List.of(2L, "b")));
    assertThat(value("RETURN apoc.coll.zip([1,2,3], []) AS v")).isEqualTo(List.of());
    assertThat(value("RETURN apoc.coll.zip([1,2,3], null) AS v")).isNull();
    assertThat(value("RETURN apoc.coll.pairs([1,2,3]) AS v")).isEqualTo(List.of(List.of(1L, 2L), List.of(2L, 3L), listOf(3L, null)));
    assertThat(value("RETURN apoc.coll.pairs([1]) AS v")).isEqualTo(List.of());
    assertThat(value("RETURN apoc.coll.pairs(null) AS v")).isNull();
    assertThat(value("RETURN apoc.coll.pairWithOffset([1,2,3], 2) AS v")).isEqualTo(List.of(List.of(1L, 3L), listOf(2L, null), listOf(3L, null)));
    assertThat(value("RETURN apoc.coll.pairWithOffset([1,2,3], -1) AS v")).isEqualTo(List.of(listOf(1L, null), List.of(2L, 1L), List.of(3L, 2L)));
    assertThat(value("RETURN apoc.coll.pairWithOffset([], 0) AS v")).isEqualTo(List.of());
    assertThatThrownBy(() -> value("RETURN apoc.coll.pairWithOffset([1,2,3], 0) AS v")).isInstanceOf(RuntimeException.class);
  }

  @Test
  void partitionSplitsIntoConsecutiveLists() {
    assertThat(value("RETURN apoc.coll.partition([1,2,3,4,5], 2) AS v")).isEqualTo(List.of(List.of(1L, 2L), List.of(3L, 4L), List.of(5L)));
    assertThat(value("RETURN apoc.coll.partition([1,2,3], 10) AS v")).isEqualTo(List.of(List.of(1L, 2L, 3L)));
    assertThat(value("RETURN apoc.coll.partition([1,2,3], -1) AS v")).isEqualTo(List.of());
    assertThat(value("RETURN apoc.coll.partition(null, 2) AS v")).isEqualTo(List.of());
    assertThat(value("RETURN apoc.coll.partition([], 0) AS v")).isEqualTo(List.of());
    assertThatThrownBy(() -> value("RETURN apoc.coll.partition([1,2,3], 0) AS v")).isInstanceOf(RuntimeException.class);
    assertThatThrownBy(() -> value("RETURN apoc.coll.partition([1,2,3], null) AS v")).isInstanceOf(RuntimeException.class);
  }

  @Test
  void fillRepeatsTheItem() {
    assertThat(value("RETURN apoc.coll.fill('a', 3) AS v")).isEqualTo(List.of("a", "a", "a"));
    assertThat(value("RETURN apoc.coll.fill('a', 0) AS v")).isEqualTo(List.of());
    assertThat(value("RETURN apoc.coll.fill(null, 2) AS v")).isEqualTo(listOf(null, null));
    assertThatThrownBy(() -> value("RETURN apoc.coll.fill('a', -1) AS v")).isInstanceOf(RuntimeException.class);
    assertThatThrownBy(() -> value("RETURN apoc.coll.fill(1, 2) AS v")).isInstanceOf(RuntimeException.class);
  }

  @Test
  void frequenciesCountTheDistinctValuesInOrderOfFirstAppearance() {
    assertThat(value("RETURN apoc.coll.frequencies([3,1,3,2]) AS v")).isEqualTo(
        List.of(map("item", 3L, "count", 2L), map("item", 1L, "count", 1L), map("item", 2L, "count", 1L)));
    assertThat(value("RETURN apoc.coll.frequencies([1,1.0,2]) AS v")).isEqualTo(List.of(map("item", 1L, "count", 2L), map("item", 2L, "count", 1L)));
    assertThat(value("RETURN apoc.coll.frequencies([null,1,null]) AS v")).isEqualTo(List.of(map("item", null, "count", 2L), map("item", 1L, "count", 1L)));
    assertThat(value("RETURN apoc.coll.frequencies(null) AS v")).isEqualTo(List.of());
    assertThat(value("RETURN apoc.coll.frequenciesAsMap(['a','b','a']) AS v")).isEqualTo(map("a", 2L, "b", 1L));
    assertThat(value("RETURN apoc.coll.frequenciesAsMap([1,1.0]) AS v")).isEqualTo(map("1", 2L));
    assertThat(value("RETURN apoc.coll.frequenciesAsMap([null,1]) AS v")).isEqualTo(map("1", 1L, "NO_VALUE", 1L));
    assertThat(value("RETURN apoc.coll.frequenciesAsMap(null) AS v")).isEqualTo(Map.of());
  }

  @Test
  void insertAllAndSetLeaveTheListAloneOutsideIt() {
    assertThat(value("RETURN apoc.coll.insertAll([1,2,3], 1, [9,8]) AS v")).isEqualTo(List.of(1L, 9L, 8L, 2L, 3L));
    assertThat(value("RETURN apoc.coll.insertAll([1,2,3], 3, [9,8]) AS v")).isEqualTo(List.of(1L, 2L, 3L, 9L, 8L));
    assertThat(value("RETURN apoc.coll.insertAll([1,2,3], 4, [9,8]) AS v")).isEqualTo(List.of(1L, 2L, 3L));
    assertThat(value("RETURN apoc.coll.insertAll([1,2,3], -1, [9,8]) AS v")).isEqualTo(List.of(1L, 2L, 3L));
    assertThat(value("RETURN apoc.coll.insertAll([1,2,3], 1, null) AS v")).isEqualTo(List.of(1L, 2L, 3L));
    assertThat(value("RETURN apoc.coll.insertAll(null, 1, [9]) AS v")).isNull();
    assertThatThrownBy(() -> value("RETURN apoc.coll.insertAll([1,2,3], null, [9]) AS v")).isInstanceOf(RuntimeException.class);
    assertThat(value("RETURN apoc.coll.set([1,2,3], 1, 9) AS v")).isEqualTo(List.of(1L, 9L, 3L));
    assertThat(value("RETURN apoc.coll.set([1,2,3], 3, 9) AS v")).isEqualTo(List.of(1L, 2L, 3L));
    assertThat(value("RETURN apoc.coll.set([1,2,3], -1, 9) AS v")).isEqualTo(List.of(1L, 2L, 3L));
    assertThat(value("RETURN apoc.coll.set([1,2,3], 0, null) AS v")).isEqualTo(List.of(1L, 2L, 3L));
    assertThat(value("RETURN apoc.coll.set(null, 0, 1) AS v")).isNull();
  }

  @Test
  void stdevSumLongsAndRunningTotalAnswerTheNumbersAPOCDoes() {
    assertThat(value("RETURN apoc.coll.stdev([1,2,3,4]) AS v")).isEqualTo(1.2909944487358056);
    assertThat(value("RETURN apoc.coll.stdev([1,2,3,4], false) AS v")).isEqualTo(1.118033988749895);
    assertThat(value("RETURN apoc.coll.stdev([1.5,2.5]) AS v")).isEqualTo(0.7071067811865476);
    assertThat(value("RETURN apoc.coll.stdev([1]) AS v")).isEqualTo(0L);
    assertThat(value("RETURN apoc.coll.stdev([]) AS v")).isNull();
    assertThat(value("RETURN apoc.coll.stdev(null) AS v")).isNull();
    assertThat(value("RETURN apoc.coll.sumLongs([1,2,3]) AS v")).isEqualTo(6L);
    assertThat(value("RETURN apoc.coll.sumLongs([1.5,2.5]) AS v")).isEqualTo(3L);
    assertThat(value("RETURN apoc.coll.sumLongs([]) AS v")).isEqualTo(0L);
    assertThat(value("RETURN apoc.coll.sumLongs(null) AS v")).isNull();
    assertThat(value("RETURN apoc.coll.runningTotal([1,2,3]) AS v")).isEqualTo(List.of(1L, 3L, 6L));
    assertThat(value("RETURN apoc.coll.runningTotal([1.5,2.5]) AS v")).isEqualTo(List.of(1.5, 4L));
    assertThat(value("RETURN apoc.coll.runningTotal([]) AS v")).isNull();
    assertThat(value("RETURN apoc.coll.runningTotal(null) AS v")).isNull();
    for (final String query : new String[] { "RETURN apoc.coll.stdev([null,1,2]) AS v", "RETURN apoc.coll.sumLongs([null,1]) AS v", "RETURN apoc.coll.runningTotal([null,1]) AS v",
        "RETURN apoc.coll.stdev([1,2,'a']) AS v" })
      assertThatThrownBy(() -> value(query)).as(query).isInstanceOf(RuntimeException.class);
  }

  @SuppressWarnings("unchecked")
  private static List<Object> list(final Object value) {
    return (List<Object>) value;
  }

  private static List<Object> listOf(final Object... items) {
    final List<Object> list = new ArrayList<>();
    for (final Object item : items)
      list.add(item);
    return list;
  }

  private static Map<String, Object> map(final Object... keysAndValues) {
    final Map<String, Object> map = new LinkedHashMap<>();
    for (int i = 0; i < keysAndValues.length; i += 2)
      map.put((String) keysAndValues[i], keysAndValues[i + 1]);
    return map;
  }

  /** The single value of the query, with every integer widened to a Long so it compares with what Cypher answers. */
  private Object value(final String query) {
    try (final ResultSet rs = database.command("opencypher", query, Map.of())) {
      return normalize(rs.next().getProperty("v"));
    }
  }

  private static Object normalize(final Object value) {
    if (value instanceof Integer i)
      return i.longValue();
    if (value instanceof List<?> list) {
      final List<Object> result = new ArrayList<>();
      for (final Object item : list)
        result.add(normalize(item));
      return result;
    }
    if (value instanceof Map<?, ?> map) {
      final Map<String, Object> result = new LinkedHashMap<>();
      for (final Map.Entry<?, ?> entry : map.entrySet())
        result.put((String) entry.getKey(), normalize(entry.getValue()));
      return result;
    }
    return value;
  }
}
