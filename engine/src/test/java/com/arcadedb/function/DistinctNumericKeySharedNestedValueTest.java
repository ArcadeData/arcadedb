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

import com.arcadedb.query.sql.executor.MultiValue;
import com.arcadedb.utility.LongRangeList;
import com.arcadedb.utility.StallAwareStopwatch;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;

/**
 * The key of a list or a map that holds one nested list or map at several positions: building it, hashing it and comparing it with
 * another costs what the value holds in memory (its distinct containers), and it keeps the equality and the hash of the list and
 * map contracts, so a key still equals the plain list or map of the same items.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class DistinctNumericKeySharedNestedValueTest {
  /** Levels of nesting: each level holds the one below it at two positions. */
  private static final int DEPTH = 60;

  /** A hang detector, not a latency bound: the work it guards finishes in microseconds. */
  private static final long HANG_DETECTOR_SECONDS = 120;

  /** The bound a key built per container stays far under, and one built per position of the value would not. */
  private static final long TRIPWIRE_MS = 60_000;

  private static List<Object> sharedLists(final int depth, final Object leaf) {
    List<Object> value = new ArrayList<>(List.of(leaf));
    for (int i = 0; i < depth; i++)
      value = new ArrayList<>(Arrays.asList(value, value));
    return value;
  }

  private static Map<String, Object> sharedMaps(final int depth, final Object leaf) {
    Map<String, Object> value = new LinkedHashMap<>();
    value.put("leaf", leaf);
    for (int i = 0; i < depth; i++) {
      final Map<String, Object> next = new LinkedHashMap<>();
      next.put("left", value);
      next.put("right", value);
      value = next;
    }
    return value;
  }

  private static List<Object> sharedMixed(final int depth, final Object leaf) {
    Object value = new ArrayList<>(List.of(leaf));
    for (int i = 0; i < depth; i++) {
      if (i % 2 == 0) {
        final Map<String, Object> map = new HashMap<>();
        map.put("a", value);
        map.put("b", value);
        value = map;
      } else
        value = new ArrayList<>(Arrays.asList(value, value));
    }
    return new ArrayList<>(List.of(value));
  }

  /** Runs {@code work} off the test thread, so work that does not finish in time fails the test instead of stalling it. */
  private static <T> T bounded(final Callable<T> work) {
    final ExecutorService executor = Executors.newSingleThreadExecutor(runnable -> {
      final Thread thread = new Thread(runnable, "shared-nested-key-test");
      thread.setDaemon(true);
      return thread;
    });
    try {
      final StallAwareStopwatch stopwatch = StallAwareStopwatch.start();
      final Future<T> future = executor.submit(work);
      try {
        final T result = future.get(HANG_DETECTOR_SECONDS, TimeUnit.SECONDS);
        stopwatch.assertGaveUpWithin(TRIPWIRE_MS, "keying a value costs its containers, not the positions that hold them");
        return result;
      } catch (final TimeoutException e) {
        future.cancel(true);
        return fail("the work did not finish in " + HANG_DETECTOR_SECONDS + " seconds");
      } catch (final InterruptedException e) {
        Thread.currentThread().interrupt();
        return fail("interrupted");
      } catch (final ExecutionException e) {
        throw new AssertionError(e.getCause());
      }
    } finally {
      executor.shutdownNow();
    }
  }

  @Test
  void aSharedNestedListIsKeyedOnceAndEqualsAnotherBuiltTheSameWay() {
    final boolean equal = bounded(() -> {
      final Object first = DistinctNumericKey.canonicalize(sharedLists(DEPTH, 1));
      final Object second = DistinctNumericKey.canonicalize(sharedLists(DEPTH, 1));
      return first.hashCode() == second.hashCode() && first.equals(second) && second.equals(first);
    });
    assertThat(equal).isTrue();
  }

  @Test
  void aSharedNestedMapIsKeyedOnceAndEqualsAnotherBuiltTheSameWay() {
    final boolean equal = bounded(() -> {
      final Object first = DistinctNumericKey.canonicalize(sharedMaps(DEPTH, 1));
      final Object second = DistinctNumericKey.canonicalize(sharedMaps(DEPTH, 1));
      return first.hashCode() == second.hashCode() && first.equals(second) && second.equals(first);
    });
    assertThat(equal).isTrue();
  }

  @Test
  void aSharedNestedMixOfListsAndMapsIsKeyedOnceAndEqualsAnotherBuiltTheSameWay() {
    final boolean equal = bounded(() -> {
      final Object first = DistinctNumericKey.canonicalize(sharedMixed(DEPTH, 1));
      final Object second = DistinctNumericKey.canonicalize(sharedMixed(DEPTH, 1));
      return first.hashCode() == second.hashCode() && first.equals(second) && second.equals(first);
    });
    assertThat(equal).isTrue();
  }

  @Test
  void numbersOfDifferentTypesAtTheBottomOfASharedValueShareAKey() {
    final boolean equal = bounded(() -> {
      final Object first = DistinctNumericKey.canonicalize(sharedLists(DEPTH, 1));
      final Object second = DistinctNumericKey.canonicalize(sharedLists(DEPTH, 1.0d));
      final Object third = DistinctNumericKey.canonicalize(sharedLists(DEPTH, 1L));
      return first.hashCode() == second.hashCode() && first.equals(second) && second.equals(third);
    });
    assertThat(equal).isTrue();
  }

  @Test
  void valuesThatDifferAtTheBottomOfASharedValueAreTwoKeys() {
    final boolean[] answers = bounded(() -> {
      final Object first = DistinctNumericKey.canonicalize(sharedLists(DEPTH, 1));
      final Object second = DistinctNumericKey.canonicalize(sharedLists(DEPTH, 2));
      final Object third = DistinctNumericKey.canonicalize(sharedLists(DEPTH - 1, 1));
      final Object maps = DistinctNumericKey.canonicalize(sharedMaps(DEPTH, 1));
      final Object otherMaps = DistinctNumericKey.canonicalize(sharedMaps(DEPTH, 2));
      return new boolean[] { first.equals(second), second.equals(first), first.equals(third), maps.equals(otherMaps), otherMaps.equals(maps) };
    });
    assertThat(answers).containsOnly(false);
  }

  @Test
  void aSharedValueThatHoldsTheSameContainerUnderTwoShapesIsKeyedByWhatItHolds() {
    // The two halves of the first value are one list, the two halves of the second are two lists with the same items
    final boolean equal = bounded(() -> {
      final List<Object> one = new ArrayList<>(List.of(1, 2));
      final List<Object> sameItems = new ArrayList<>(List.of(1L, 2L));
      final Object shared = DistinctNumericKey.canonicalize(new ArrayList<>(Arrays.asList(one, one)));
      final Object apart = DistinctNumericKey.canonicalize(new ArrayList<>(Arrays.asList(one, sameItems)));
      return shared.equals(apart) && apart.equals(shared) && shared.hashCode() == apart.hashCode();
    });
    assertThat(equal).isTrue();
  }

  @Test
  void aKeyKeepsTheEqualityAndTheHashOfThePlainListAndMapOfTheSameItems() {
    final Object key = DistinctNumericKey.canonicalize(List.of(List.of(1, 2), Map.of("a", List.of(3)), List.of()));
    final List<Object> plain = List.of(List.of(1L, 2L), Map.of("a", List.of(3L)), List.of());
    assertThat(key).isEqualTo(plain);
    assertThat(plain).isEqualTo(key);
    assertThat(key.hashCode()).isEqualTo(plain.hashCode());

    final Object mapKey = DistinctNumericKey.canonicalize(Map.of("a", List.of(1, 2), "b", Map.of("c", List.of(3))));
    final Map<String, Object> plainMap = Map.of("a", List.of(1L, 2L), "b", Map.of("c", List.of(3L)));
    assertThat(mapKey).isEqualTo(plainMap);
    assertThat(plainMap).isEqualTo(mapKey);
    assertThat(mapKey.hashCode()).isEqualTo(plainMap.hashCode());
  }

  @Test
  void aKeyIsOrderedAsTheListItWasMadeFromAndAMapKeyIsNot() {
    assertThat(DistinctNumericKey.canonicalize(List.of(List.of(1), List.of(2))))
        .isNotEqualTo(DistinctNumericKey.canonicalize(List.of(List.of(2), List.of(1))));
    final Map<String, Object> first = new LinkedHashMap<>();
    first.put("a", List.of(1));
    first.put("b", List.of(2));
    final Map<String, Object> second = new LinkedHashMap<>();
    second.put("b", List.of(2));
    second.put("a", List.of(1));
    assertThat(DistinctNumericKey.canonicalize(first)).isEqualTo(DistinctNumericKey.canonicalize(second));
  }

  @Test
  void nullsAndSetsAndArraysNestedInAValueAreKeyed() {
    final List<Object> withNulls = new ArrayList<>();
    withNulls.add(null);
    withNulls.add(new ArrayList<>(withNulls));
    assertThat(DistinctNumericKey.canonicalize(withNulls)).isEqualTo(DistinctNumericKey.canonicalize(new ArrayList<>(withNulls)));

    final Set<Object> set = new LinkedHashSet<>(List.of(1, 2));
    assertThat(DistinctNumericKey.canonicalize(List.of(set))).isEqualTo(DistinctNumericKey.canonicalize(List.of(List.of(1L, 2L))));
    assertThat(DistinctNumericKey.canonicalize(Collections.singletonList(new Object[] { 1, List.of(2) })))
        .isEqualTo(DistinctNumericKey.canonicalize(List.of(List.of(1L, List.of(2L)))));
    assertThat(DistinctNumericKey.canonicalize(Collections.singletonList(new int[] { 1, 2 }))).isEqualTo(DistinctNumericKey.canonicalize(List.of(List.of(1L, 2L))));
    assertThat(DistinctNumericKey.canonicalize(List.of(new byte[] { 1 }, List.of(1))))
        .isEqualTo(DistinctNumericKey.canonicalize(List.of(new byte[] { 1 }, List.of(1L))));
  }

  @Test
  void typedArraysOfObjectsNestedInAValueAreKeyed() {
    assertThat(DistinctNumericKey.canonicalize(new String[][] { { "x" } })).isEqualTo(List.of(List.of("x")));
    assertThat(DistinctNumericKey.canonicalize(new Integer[][] { { 1, 2 }, { 3 } })).isEqualTo(List.of(List.of(1L, 2L), List.of(3L)));
    assertThat(DistinctNumericKey.canonicalize(Collections.singletonList(new Integer[] { 1, 2 }))).isEqualTo(List.of(List.of(1L, 2L)));
    assertThat(DistinctNumericKey.canonicalize(Collections.singletonList(new Object[] { 1, List.of(2) })))
        .isEqualTo(List.of(List.of(1L, List.of(2L))));
  }

  @Test
  void aLazyRangeNestedInAValueIsComparedWithoutBeingRead() {
    // Two billion elements: reading them costs seconds, comparing the one range the two keys hold costs nothing
    final LongRangeList range = new LongRangeList(0L, 1L, Integer.MAX_VALUE);
    final StallAwareStopwatch stopwatch = StallAwareStopwatch.start();
    final boolean equal = DistinctNumericKey.canonicalize(List.of(List.of(range)))
        .equals(DistinctNumericKey.canonicalize(List.of(List.of(range))));
    stopwatch.assertStayedUnder(2_000, "keys that hold one lazy range are compared without reading its elements");
    assertThat(equal).isTrue();
  }

  @Test
  void memberOfASharedNestedItemIsFoundByItsKey() {
    final boolean[] answers = bounded(() -> new boolean[] { MultiValue.sameItem(sharedLists(DEPTH, 1), sharedLists(DEPTH, 1)),
        MultiValue.sameItem(sharedLists(DEPTH, 1), sharedLists(DEPTH, 2)), MultiValue.sameItem(sharedMaps(DEPTH, 1), sharedMaps(DEPTH, 1)),
        MultiValue.sameItem(List.of(1, 2), List.of(1L, 2L)), MultiValue.sameItem(List.of(1, 2), new ArrayList<>(List.of(1, 2))) });
    assertThat(answers).containsExactly(true, false, true, true, true);
  }

  @Test
  void memberOfAListOrMapHoldingNoContainerIsDecidedByItsItems() {
    final boolean[] answers = new boolean[] { MultiValue.sameItem(new ArrayList<>(List.of(1, 2)), new ArrayList<>(List.of(1, 2))),
        MultiValue.sameItem(new ArrayList<>(List.of(1, 2)), new ArrayList<>(List.of(1, 3))),
        MultiValue.sameItem(new HashMap<>(Map.of("a", 1)), new HashMap<>(Map.of("a", 1))),
        MultiValue.sameItem(new HashMap<>(Map.of("a", 1)), new HashMap<>(Map.of("a", 2))), MultiValue.sameItem(1, 1),
        MultiValue.sameItem(1, 1L), MultiValue.sameItem(1, null), MultiValue.sameItem(new LongRangeList(0L, 1L, 5), new LongRangeList(0L, 1L, 5)),
        MultiValue.sameItem(new LongRangeList(0L, 1L, 5), new LongRangeList(0L, 1L, 6)) };
    assertThat(answers).containsExactly(true, false, true, false, true, true, false, true, false);
  }

  @Test
  void memberOfAListOrMapHoldingAContainerIsDecidedByItsKey() {
    final boolean[] answers = new boolean[] {
        MultiValue.sameItem(new ArrayList<>(List.of(new ArrayList<>(List.of(1)))), new ArrayList<>(List.of(new ArrayList<>(List.of(1.0d))))),
        MultiValue.sameItem(new ArrayList<>(List.of(new ArrayList<>(List.of(1)))), new ArrayList<>(List.of(new ArrayList<>(List.of(2))))),
        MultiValue.sameItem(new HashMap<>(Map.of("a", List.of(1))), new HashMap<>(Map.of("a", List.of(1L)))),
        MultiValue.sameItem(new HashMap<>(Map.of("a", Map.of("b", 1))), new HashMap<>(Map.of("a", Map.of("b", 2)))),
        MultiValue.sameItem(new ArrayList<>(List.of(Set.of(1))), new ArrayList<>(List.of(Set.of(1)))),
        MultiValue.sameItem(new ArrayList<>(Collections.singletonList(new Object[] { 1 })),
            new ArrayList<>(Collections.singletonList(new Object[] { 1 }))),
        MultiValue.sameItem(new ArrayList<>(Collections.singletonList(new Object[] { 1 })),
            new ArrayList<>(Collections.singletonList(new Object[] { 2 }))) };
    assertThat(answers).containsExactly(true, false, true, false, true, true, false);
  }

  @Test
  void theKeysOfSharedValuesFillAHashSetWithOneEntryPerValue() {
    final int size = bounded(() -> {
      final Set<Object> seen = new HashSet<>();
      for (int i = 0; i < 4; i++)
        seen.add(DistinctNumericKey.canonicalize(sharedLists(DEPTH, 1)));
      for (int i = 0; i < 4; i++)
        seen.add(DistinctNumericKey.canonicalize(sharedLists(DEPTH, 2)));
      return seen.size();
    });
    assertThat(size).isEqualTo(2);
  }

  @Test
  void distinctValueSetAndTheWrapperKeepOneEntryPerSharedValue() {
    final int[] sizes = bounded(() -> {
      final DistinctValueSet set = new DistinctValueSet();
      for (int i = 0; i < 4; i++)
        set.add(sharedLists(DEPTH, 1));
      final Set<Object> wrapped = new HashSet<>();
      for (int i = 0; i < 4; i++)
        wrapped.add(new DistinctNumberWrapper(sharedLists(DEPTH, 1)));
      return new int[] { set.size(), wrapped.size() };
    });
    assertThat(sizes).containsExactly(1, 1);
  }
}
