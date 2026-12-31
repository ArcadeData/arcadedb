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
package com.arcadedb.function;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The keys of the lists and maps that hold other lists or maps: what they are equal to, what tells two of them apart, and the
 * hash they carry.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class DistinctNestedKeysTest {
  private static Object key(final Object value) {
    return DistinctNumericKey.canonicalize(value);
  }

  private static Map<String, Object> mapOf(final Object... keysAndValues) {
    final Map<String, Object> map = new LinkedHashMap<>();
    for (int i = 0; i < keysAndValues.length; i += 2)
      map.put((String) keysAndValues[i], keysAndValues[i + 1]);
    return map;
  }

  @Test
  void aKeyIsEqualToItself() {
    final Object list = key(List.of(List.of(1), List.of(2)));
    final Object sameList = list;
    final Object map = key(mapOf("a", List.of(1)));
    final Object sameMap = map;
    assertThat(list.equals(sameList)).isTrue();
    assertThat(map.equals(sameMap)).isTrue();
  }

  @Test
  void aListKeyAndAMapKeyAreNeverEqual() {
    final Object list = key(List.of(List.of(1)));
    final Object map = key(mapOf("a", List.of(1)));
    assertThat(list.equals(map)).isFalse();
    assertThat(map.equals(list)).isFalse();
    assertThat(list.equals(null)).isFalse();
    assertThat(map.equals(null)).isFalse();
    // Told apart one level down too: a list where the other holds a map, and a scalar where the other holds a list
    assertThat(key(List.of(List.of(1))).equals(key(List.of(mapOf("a", 1))))).isFalse();
    assertThat(key(List.of(mapOf("a", 1))).equals(key(List.of(List.of(1))))).isFalse();
    assertThat(key(Arrays.asList(1, List.of(1))).equals(key(Arrays.asList(List.of(1), List.of(1))))).isFalse();
    assertThat(key(Arrays.asList(List.of(1), List.of(1))).equals(key(Arrays.asList(1, List.of(1))))).isFalse();
  }

  @Test
  void aNullAndAContainerAreTwoKeys() {
    final Object withNull = key(Arrays.asList(null, List.of(1)));
    final Object withList = key(Arrays.asList(List.of(2), List.of(1)));
    assertThat(withNull.equals(withList)).isFalse();
    assertThat(withList.equals(withNull)).isFalse();
    assertThat(withNull.equals(key(Arrays.asList(null, List.of(1))))).isTrue();
  }

  @Test
  void keysOfAnotherSizeAreNotEqual() {
    assertThat(key(List.of(List.of(1))).equals(key(List.of(List.of(1), List.of(2))))).isFalse();
    assertThat(key(List.of(List.of(1), List.of(2))).equals(key(List.of(List.of(1))))).isFalse();
    assertThat(key(mapOf("a", List.of(1))).equals(key(mapOf("a", List.of(1), "b", List.of(2))))).isFalse();
    assertThat(key(mapOf("a", List.of(1), "b", List.of(2))).equals(key(mapOf("a", List.of(1))))).isFalse();
  }

  @Test
  void keysThatCarryAnotherHashAreNotEqual() {
    final Object firstList = key(List.of(List.of(1), List.of(2)));
    final Object secondList = key(List.of(List.of(1), List.of(3)));
    assertThat(firstList.hashCode()).isNotEqualTo(secondList.hashCode());
    assertThat(firstList.equals(secondList)).isFalse();
    assertThat(secondList.equals(firstList)).isFalse();

    final Object firstMap = key(mapOf("a", List.of(1), "b", List.of(2)));
    final Object secondMap = key(mapOf("a", List.of(1), "b", List.of(3)));
    assertThat(firstMap.hashCode()).isNotEqualTo(secondMap.hashCode());
    assertThat(firstMap.equals(secondMap)).isFalse();
    assertThat(secondMap.equals(firstMap)).isFalse();
  }

  @Test
  void aKeyThatWasHashedEqualsOneThatWasNot() {
    final Object hashed = key(List.of(List.of(1, 2), mapOf("a", List.of(3))));
    final Object notHashed = key(List.of(List.of(1L, 2L), mapOf("a", List.of(3L))));
    hashed.hashCode();
    assertThat(hashed.equals(notHashed)).isTrue();
    assertThat(notHashed.equals(hashed)).isTrue();
    assertThat(notHashed.hashCode()).isEqualTo(hashed.hashCode());
  }

  @Test
  void aKeyThatWasHashedIsComparedWithOneThatWasNot() {
    final Object hashedList = key(List.of(List.of(1), List.of(2)));
    hashedList.hashCode();
    assertThat(hashedList.equals(key(List.of(List.of(1), List.of(3))))).isFalse();
    assertThat(key(List.of(List.of(1), List.of(3))).equals(hashedList)).isFalse();

    final Object hashedMap = key(mapOf("a", List.of(1), "b", List.of(2)));
    hashedMap.hashCode();
    assertThat(hashedMap.equals(key(mapOf("a", List.of(1), "b", List.of(3))))).isFalse();
    assertThat(key(mapOf("a", List.of(1), "b", List.of(3))).equals(hashedMap)).isFalse();
  }

  @Test
  void aHashIsKeptOnceItWasAsked() {
    final Object list = key(List.of(List.of(1), List.of(2)));
    final Object map = key(mapOf("a", List.of(1)));
    assertThat(list.hashCode()).isEqualTo(list.hashCode());
    assertThat(map.hashCode()).isEqualTo(map.hashCode());
  }

  @Test
  void mapsThatHoldAnotherNameAreNotEqual() {
    final Object first = key(mapOf("a", List.of(1), "b", List.of(2)));
    final Object second = key(mapOf("a", List.of(1), "c", List.of(2)));
    assertThat(first.equals(second)).isFalse();
    assertThat(second.equals(first)).isFalse();
  }

  @Test
  void aMapKeyHoldingNullsEqualsAndHashesAsThePlainMap() {
    final Map<String, Object> value = new HashMap<>();
    value.put("a", null);
    value.put("b", List.of(1));
    value.put(null, List.of(2, List.of(3)));
    final Map<String, Object> plain = new HashMap<>();
    plain.put("a", null);
    plain.put("b", List.of(1L));
    plain.put(null, List.of(2L, List.of(3L)));

    final Object key = key(value);
    assertThat(key.equals(key(new HashMap<>(value)))).isTrue();
    assertThat(key).isEqualTo(plain);
    assertThat(plain).isEqualTo(key);
    assertThat(key.hashCode()).isEqualTo(plain.hashCode());

    // The value that is null on one side and a list on the other
    final Map<String, Object> other = new HashMap<>();
    other.put("a", List.of(9));
    other.put("b", List.of(1));
    other.put(null, List.of(2, List.of(3)));
    assertThat(key.equals(key(other))).isFalse();
    assertThat(key(other).equals(key)).isFalse();
  }

  @Test
  void aListKeyHoldingNullsEqualsAndHashesAsThePlainList() {
    final List<Object> value = Arrays.asList(null, List.of(1), null);
    final List<Object> plain = Arrays.asList(null, List.of(1L), null);
    final Object key = key(value);
    assertThat(key).isEqualTo(plain);
    assertThat(plain).isEqualTo(key);
    assertThat(key.hashCode()).isEqualTo(plain.hashCode());
  }

  @Test
  void aMapKeyAnswersAsAMap() {
    final Object key = key(mapOf("a", List.of(1), "b", List.of(2)));
    final Map<?, ?> map = (Map<?, ?>) key;
    assertThat(map).hasSize(2);
    assertThat(map.containsKey("a")).isTrue();
    assertThat(map.containsKey("c")).isFalse();
    assertThat(map.get("b")).isEqualTo(List.of(2L));
    assertThat(map.get("c")).isNull();
    assertThat(new HashMap<>(map)).isEqualTo(Map.of("a", List.of(1L), "b", List.of(2L)));
  }

  @Test
  void aListKeyAnswersAsAList() {
    final List<?> list = (List<?>) key(List.of(List.of(1), 2.0d, List.of(3)));
    assertThat(list).hasSize(3);
    assertThat(list.get(0)).isEqualTo(List.of(1L));
    assertThat(list.get(1)).isEqualTo(2L);
    assertThat(list.indexOf(List.of(3L))).isEqualTo(2);
  }

  @Test
  void aSetOrAnArrayHoldingAContainerIsTheListOfItsKeys() {
    final Set<Object> set = new LinkedHashSet<>();
    set.add(1);
    set.add(List.of(2));
    assertThat(key(set)).isEqualTo(List.of(1L, List.of(2L)));

    assertThat(key(new Object[] { 1, 2, List.of(3) })).isEqualTo(List.of(1L, 2L, List.of(3L)));
    assertThat(key(new Object[] { new Object[] { 1 }, mapOf("a", 2) })).isEqualTo(List.of(List.of(1L), Map.of("a", 2L)));
    assertThat(key(new List<?>[] { List.of(1), List.of(1.0d) })).isEqualTo(List.of(List.of(1L), List.of(1L)));
  }

  @Test
  void aSetOrAnArrayHoldingScalarsOnlyIsTheListOfItsKeys() {
    final Set<Object> set = new LinkedHashSet<>();
    set.add(1);
    set.add(2.0d);
    assertThat(key(set)).isEqualTo(List.of(1L, 2L));
    assertThat(key(new Object[] { 1, 2.0d, "x" })).isEqualTo(List.of(1L, 2L, "x"));
    assertThat(key(new Integer[] { 1, 2 })).isEqualTo(List.of(1L, 2L));
    assertThat(key(new Object[0])).isEqualTo(List.of());
  }

  @Test
  void aMapHoldingAContainerAfterNumbersThatChangeIsKeyedByItsContainers() {
    final Set<Object> set = new LinkedHashSet<>();
    set.add(3);
    assertThat(key(mapOf("a", 1, "b", List.of(2), "c", set))).isEqualTo(Map.of("a", 1L, "b", List.of(2L), "c", List.of(3L)));
    assertThat(key(mapOf("a", new Object[] { 1 }))).isEqualTo(Map.of("a", List.of(1L)));
  }

  @Test
  void aListHoldingAContainerAfterNumbersThatChangeIsKeyedByItsContainers() {
    assertThat(key(new ArrayList<>(Arrays.asList(1, 2.0d, List.of(3))))).isEqualTo(List.of(1L, 2L, List.of(3L)));
    assertThat(key(new ArrayList<>(Arrays.asList("x", mapOf("a", List.of(1)))))).isEqualTo(List.of("x", Map.of("a", List.of(1L))));
  }

  @Test
  void aContainerHeldTwiceIsOneKey() {
    final List<Object> inner = new ArrayList<>(List.of(1, List.of(2)));
    final Map<String, Object> innerMap = mapOf("a", List.of(3));
    final List<?> list = (List<?>) DistinctNestedKeys.of(new ArrayList<>(Arrays.asList(inner, inner, innerMap, innerMap)));
    assertThat(list.get(0)).isSameAs(list.get(1));
    assertThat(list.get(2)).isSameAs(list.get(3));
    assertThat(list.get(0)).isNotSameAs(list.get(2));
  }

  @Test
  void aPairFoundEqualIsNotComparedAgainOnceEnoughPairsWereCompared() {
    // Enough pairs to be remembered, and a pair that is met again while it is
    List<Object> first = new ArrayList<>(List.of(1));
    List<Object> second = new ArrayList<>(List.of(1));
    for (int i = 0; i < 40; i++) {
      first = new ArrayList<>(Arrays.asList(first, first, first));
      second = new ArrayList<>(Arrays.asList(second, second, second));
    }
    assertThat(key(first).equals(key(second))).isTrue();

    // One pair that stays apart is found whatever the pairs remembered before it
    final List<Object> third = new ArrayList<>(Arrays.asList(second, new ArrayList<>(List.of(2))));
    final List<Object> fourth = new ArrayList<>(Arrays.asList(second, new ArrayList<>(List.of(3))));
    assertThat(key(third).equals(key(fourth))).isFalse();
  }
}
