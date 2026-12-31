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
package com.arcadedb.integration.importer;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The id map of the bulk importers (issue #15210).
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class CompactStringLongMapTest {
  @Test
  void storesAndFindsKeysAcrossResizes() {
    final CompactStringLongMap map = new CompactStringLongMap(4);
    final Map<String, Long> expected = new HashMap<>();
    final Random random = new Random(15210);
    for (int i = 0; i < 200_000; i++) {
      final String key = switch (i % 4) {
        case 0 -> "n" + i;
        case 1 -> Long.toHexString(random.nextLong());
        case 2 -> "ключ-" + i;          // NOT LATIN-1: TWO BYTES A CHARACTER
        default -> "é" + i + "ÿ";   // LATIN-1 ABOVE ASCII: ONE BYTE A CHARACTER
      };
      if (expected.putIfAbsent(key, (long) i) == null)
        assertThat(map.putIfAbsent(key, i)).isEqualTo(CompactStringLongMap.MISSING);
    }

    assertThat(map.size()).isEqualTo(expected.size());
    for (final Map.Entry<String, Long> entry : expected.entrySet())
      assertThat(map.get(entry.getKey())).isEqualTo(entry.getValue());

    assertThat(map.get("absent")).isEqualTo(CompactStringLongMap.MISSING);
    assertThat(map.get("n")).isEqualTo(CompactStringLongMap.MISSING);
    assertThat(map.get("n00")).isEqualTo(CompactStringLongMap.MISSING);
  }

  @Test
  void keepsTheFirstValueOfAKey() {
    final CompactStringLongMap map = new CompactStringLongMap(16);
    assertThat(map.putIfAbsent("a", 1)).isEqualTo(CompactStringLongMap.MISSING);
    assertThat(map.putIfAbsent("a", 2)).isEqualTo(1);
    assertThat(map.get("a")).isEqualTo(1);
    assertThat(map.size()).isEqualTo(1);
  }

  @Test
  void putReplacesTheValueOfAKey() {
    final CompactStringLongMap map = new CompactStringLongMap(16);
    assertThat(map.put("a", 1)).isEqualTo(CompactStringLongMap.MISSING);
    assertThat(map.put("a", 2)).isEqualTo(1);
    assertThat(map.get("a")).isEqualTo(2);
    assertThat(map.size()).isEqualTo(1);
  }

  @Test
  void theEmptyStringAndKeysLargerThanAPageAreKeys() {
    final CompactStringLongMap map = new CompactStringLongMap(16);
    final String huge = "x".repeat(3 << 20);
    final String hugeWide = "ж".repeat(1 << 20);
    map.putIfAbsent("", 0);
    map.putIfAbsent(huge, 1);
    map.putIfAbsent("after", 2);
    map.putIfAbsent(hugeWide, 3);

    assertThat(map.get("")).isEqualTo(0);
    assertThat(map.get(huge)).isEqualTo(1);
    assertThat(map.get("after")).isEqualTo(2);
    assertThat(map.get(hugeWide)).isEqualTo(3);
    assertThat(map.get(huge + "y")).isEqualTo(CompactStringLongMap.MISSING);
  }

  /** Two different strings with the same String.hashCode() are two keys. */
  @Test
  void collidingHashesAreDifferentKeys() {
    assertThat("Aa".hashCode()).isEqualTo("BB".hashCode());
    final CompactStringLongMap map = new CompactStringLongMap(16);
    map.putIfAbsent("Aa", 1);
    map.putIfAbsent("BB", 2);
    assertThat(map.get("Aa")).isEqualTo(1);
    assertThat(map.get("BB")).isEqualTo(2);
  }

  @Test
  void refusesTheMissingMarkerAsAValue() {
    final CompactStringLongMap map = new CompactStringLongMap(16);
    assertThatThrownBy(() -> map.putIfAbsent("a", CompactStringLongMap.MISSING)).isInstanceOf(IllegalArgumentException.class);
  }
}
