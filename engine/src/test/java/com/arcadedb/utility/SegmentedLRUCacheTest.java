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
package com.arcadedb.utility;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class SegmentedLRUCacheTest {

  @Test
  void hotEntriesSurviveAScanOfOneOffKeys() {
    final SegmentedLRUCache<String, Integer> cache = new SegmentedLRUCache<>(100);
    cache.put("hot", 1);
    assertThat(cache.get("hot")).isEqualTo(1);
    for (int i = 0; i < 10_000; i++)
      cache.put("scan" + i, i);

    assertThat(cache.get("hot")).isEqualTo(1);
    assertThat(cache.size()).isEqualTo(100);
  }

  @Test
  void neverExceedsCapacityAndEvictsOldestOneOff() {
    final SegmentedLRUCache<Integer, Integer> cache = new SegmentedLRUCache<>(3);
    for (int i = 0; i < 5; i++)
      cache.put(i, i);
    assertThat(cache.size()).isEqualTo(3);
    assertThat(cache.containsKey(0)).isFalse();
    assertThat(cache.containsKey(4)).isTrue();
  }

  @Test
  void protectedOverflowDemotesInsteadOfLosingEntries() {
    final SegmentedLRUCache<Integer, Integer> cache = new SegmentedLRUCache<>(10);
    for (int i = 0; i < 10; i++) {
      cache.put(i, i);
      cache.get(i);
    }
    assertThat(cache.size()).isEqualTo(10);
    for (int i = 0; i < 10; i++)
      assertThat(cache.get(i)).isEqualTo(i);
  }

  @Test
  void tinyCapacitiesWork() {
    final SegmentedLRUCache<String, String> one = new SegmentedLRUCache<>(1);
    one.put("a", "a");
    one.put("b", "b");
    assertThat(one.size()).isEqualTo(1);
    assertThat(one.get("b")).isEqualTo("b");
    assertThat(one.get("a")).isNull();
  }

  @Test
  void removeAndClear() {
    final SegmentedLRUCache<String, String> cache = new SegmentedLRUCache<>(10);
    cache.put("a", "1");
    cache.get("a");
    cache.put("b", "2");
    assertThat(cache.remove("a")).isEqualTo("1");
    assertThat(cache.remove("b")).isEqualTo("2");
    cache.put("c", "3");
    cache.clear();
    assertThat(cache.size()).isZero();
  }

  @Test
  void zeroCapacityCachesNothing() {
    final SegmentedLRUCache<String, String> cache = new SegmentedLRUCache<>(0);
    cache.put("a", "1");
    assertThat(cache.size()).isZero();
    assertThat(cache.get("a")).isNull();
  }

  @Test
  void theTotalWeightIsBounded() {
    final SegmentedLRUCache<String, Integer> cache = new SegmentedLRUCache<>(1000, 100, String::length);
    for (int i = 0; i < 500; i++) {
      final String key = "k".repeat(1 + i % 30) + i;
      cache.put(key, i);
      if (i % 3 == 0)
        cache.get(key);
      if (i % 50 == 0)
        cache.remove(key);
      assertThat(cache.weight()).isLessThanOrEqualTo(100);
    }
    assertThat(cache.size()).isPositive();

    cache.clear();
    assertThat(cache.weight()).isZero();
  }

  @Test
  void aHeavyEntryLeavesTheProtectedOnesInPlace() {
    final SegmentedLRUCache<String, Integer> cache = new SegmentedLRUCache<>(1000, 100, String::length);
    for (int i = 0; i < 6; i++) {
      final String key = "0123456789" + i; // 11 each, 66 in total
      cache.put(key, i);
      cache.get(key);
    }

    cache.put("x".repeat(50), 1); // does not fit next to them
    cache.put("y".repeat(101), 1); // does not fit alone
    assertThat(cache.containsKey("x".repeat(50))).isFalse();
    assertThat(cache.containsKey("y".repeat(101))).isFalse();
    for (int i = 0; i < 6; i++)
      assertThat(cache.get("0123456789" + i)).isEqualTo(i);

    cache.put("z".repeat(30), 1);
    assertThat(cache.get("z".repeat(30))).isEqualTo(1);
    assertThat(cache.weight()).isLessThanOrEqualTo(100);
  }

  @Test
  void anEntryHeavierThanTheProtectedShareIsServedFromProbation() {
    final SegmentedLRUCache<String, Integer> cache = new SegmentedLRUCache<>(1000, 100, String::length);
    final String heavy = "h".repeat(90);
    cache.put(heavy, 1);
    assertThat(cache.get(heavy)).isEqualTo(1);
    assertThat(cache.get(heavy)).isEqualTo(1);
    // it was never protected: new entries take its place
    cache.put("n".repeat(20), 2);
    assertThat(cache.containsKey(heavy)).isFalse();
    assertThat(cache.weight()).isEqualTo(20);
  }

  @Test
  void aReplacedValueWeighsOnce() {
    final SegmentedLRUCache<String, Integer> cache = new SegmentedLRUCache<>(10, 100, String::length);
    for (int i = 0; i < 100; i++)
      cache.put("same key", i);
    assertThat(cache.weight()).isEqualTo(8);
    cache.get("same key");
    cache.put("same key", 7);
    assertThat(cache.weight()).isEqualTo(8);
    assertThat(cache.remove("same key")).isEqualTo(7);
    assertThat(cache.weight()).isZero();
  }
}
