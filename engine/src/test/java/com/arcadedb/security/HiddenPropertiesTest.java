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
package com.arcadedb.security;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The registry of masks a record points at with one {@code char}: its ids must never be reused or wrapped, a mask found after the ids
 * ran out must hide everything, and neither registering nor running out may cost more than the masks that are really there.
 */
class HiddenPropertiesTest {
  private static PropertyMask hiding(final String name) {
    return new PropertyMask(false, false, Set.of(), false, Set.of(name));
  }

  @Test
  void aMaskKeepsItsIdAndEachDistinctMaskGetsItsOwn() {
    final HiddenProperties.Registry registry = new HiddenProperties.Registry(1_000);
    final char a = registry.intern(hiding("a"));
    final char b = registry.intern(hiding("b"));

    assertThat(a).isNotEqualTo((char) 0).isNotEqualTo(HiddenProperties.HIDE_ALL);
    assertThat(b).isNotEqualTo(a);
    assertThat(registry.intern(hiding("a"))).isEqualTo(a);
    assertThat(registry.hides(a, "a")).isTrue();
    assertThat(registry.hides(a, "b")).isFalse();
    assertThat(registry.hides(b, "b")).isTrue();
    assertThat(registry.size()).isEqualTo(2);
  }

  @Test
  void aRegisteredMaskRemovesExactlyTheHiddenPropertiesFromAMap() {
    final HiddenProperties.Registry registry = new HiddenProperties.Registry(1_000);
    final char id = registry.intern(hiding("ssn"));
    final Map<String, Object> map = new HashMap<>(Map.of("name", "n", "ssn", "1", "k", 2));

    registry.removeFrom(id, map);

    assertThat(map).containsOnlyKeys("name", "k");
  }

  @Test
  void everyIdOfEverySegmentAnswersItsOwnMask() {
    // more than two segments: an id of the third must not answer with a mask of the first
    final int count = 600;
    final HiddenProperties.Registry registry = new HiddenProperties.Registry(count);
    final Set<Character> seen = new HashSet<>();
    final char[] ids = new char[count + 1];
    for (int i = 1; i <= count; i++) {
      ids[i] = registry.intern(hiding("p" + i));
      assertThat(ids[i]).isNotEqualTo(HiddenProperties.HIDE_ALL);
      assertThat(seen.add(ids[i])).as("id %d reused", (int) ids[i]).isTrue();
    }
    for (int i = 1; i <= count; i++) {
      assertThat(registry.hides(ids[i], "p" + i)).isTrue();
      assertThat(registry.hides(ids[i], "p" + (i % count + 1))).isFalse();
    }
  }

  @Test
  void aMaskBeyondTheBoundHidesEverythingAndIsNotRetained() {
    final HiddenProperties.Registry registry = new HiddenProperties.Registry(300);
    for (int i = 1; i <= 300; i++)
      assertThat(registry.intern(hiding("p" + i))).isNotEqualTo(HiddenProperties.HIDE_ALL);
    assertThat(registry.size()).isEqualTo(300);

    for (int i = 0; i < 1_000; i++) {
      final char id = registry.intern(hiding("overflow" + i));
      assertThat(id).isEqualTo(HiddenProperties.HIDE_ALL);
    }
    assertThat(registry.size()).as("the overflowing masks are not kept").isEqualTo(300);
    assertThat(registry.overflows()).isEqualTo(1_000);

    // the answer for the overflow id: everything hidden, and the registered ones still answer for themselves
    assertThat(registry.hides(HiddenProperties.HIDE_ALL, "anything")).isTrue();
    final Map<String, Object> map = new HashMap<>(Map.of("x", 1));
    registry.removeFrom(HiddenProperties.HIDE_ALL, map);
    assertThat(map).isEmpty();
    assertThat(registry.hides(registry.intern(hiding("p7")), "p7")).isTrue();
    assertThat(registry.intern(hiding("p7"))).isNotEqualTo(HiddenProperties.HIDE_ALL);
  }

  @Test
  void theIdsNeverWrapAroundToOneInUse() {
    assertThat(HiddenProperties.idFor(1, HiddenProperties.MAX_MASKS)).isEqualTo((char) 1);
    assertThat(HiddenProperties.idFor(HiddenProperties.MAX_MASKS, HiddenProperties.MAX_MASKS)).isEqualTo((char) HiddenProperties.MAX_MASKS);
    assertThat(HiddenProperties.idFor(HiddenProperties.MAX_MASKS + 1, HiddenProperties.MAX_MASKS)).isEqualTo(HiddenProperties.HIDE_ALL);
    assertThat(HiddenProperties.idFor(Character.MAX_VALUE + 7, HiddenProperties.MAX_MASKS)).isEqualTo(HiddenProperties.HIDE_ALL);
  }

  @Test
  void concurrentRegistrationGivesOneIdPerMaskAndEveryReaderSeesItsMask() throws Exception {
    final int threads = 8;
    final int masks = 500;
    final HiddenProperties.Registry registry = new HiddenProperties.Registry(masks);
    final ExecutorService pool = Executors.newFixedThreadPool(threads);
    final CountDownLatch start = new CountDownLatch(1);
    final List<Future<char[]>> results = new ArrayList<>();
    try {
      for (int t = 0; t < threads; t++)
        results.add(pool.submit(() -> {
          start.await();
          final char[] ids = new char[masks];
          for (int i = 0; i < masks; i++) {
            ids[i] = registry.intern(hiding("p" + i));
            // the id is usable by the thread that was handed it, as soon as it has it
            if (!registry.hides(ids[i], "p" + i))
              throw new AssertionError("mask " + i + " not visible under its id");
          }
          return ids;
        }));
      start.countDown();
      final char[] first = results.getFirst().get(60, TimeUnit.SECONDS);
      for (final Future<char[]> result : results)
        assertThat(result.get(60, TimeUnit.SECONDS)).containsExactly(first);
    } finally {
      pool.shutdownNow();
    }
    assertThat(registry.size()).isEqualTo(masks);
  }

  @Test
  void theGlobalRegistryReportsItsMasks() {
    final char id = HiddenProperties.intern(hiding("globalCountProbe"));
    assertThat(HiddenProperties.maskCount()).isGreaterThanOrEqualTo(1);
    assertThat(HiddenProperties.hides(id, "globalCountProbe")).isTrue();
    assertThat(HiddenProperties.overflowCount()).isZero();
  }
}
