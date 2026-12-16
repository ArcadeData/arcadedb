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
package com.arcadedb.query.sql.executor;

import com.arcadedb.TestHelper;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.function.DistinctValueSet;
import com.arcadedb.query.opencypher.temporal.CypherLocalDateTime;
import com.arcadedb.utility.StallAwareStopwatch;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code MultiValue.remove} removed a collection of values one value at a time, and each value scanned the whole receiver and
 * computed the membership key of each of its items again. {@code removeAll(list)}, {@code remove(list)} and
 * {@code UPDATE ... REMOVE l = <list>} were O(n * m): 40,000 values out of 40,000 items took 6 to 7 s. They now take one pass, and
 * answer what one value at a time answered.
 */
class MultiValueRemoveTest extends TestHelper {
  // Regression: #14565
  @Test
  void allOccurrencesGoForEveryValue() {
    final List<Object> list = new ArrayList<>(List.of("a", 1, 2, "a", 1L, 3, 2.0, "b"));
    MultiValue.remove(list, List.of("a", 1L, 2), true);
    assertThat(list).containsExactly(3, "b");
  }

  // Regression: #14565
  @Test
  void oneOccurrenceGoesForEachValue() {
    final List<Object> list = new ArrayList<>(List.of("a", "a", "a", "b", 1, 1L, 1.0, 2));
    MultiValue.remove(list, List.of("a", "a", 1L, 1), false);
    // the first items of a key go, as many as the values of that key
    assertThat(list).containsExactly("a", "b", 1.0, 2);
  }

  // Regression: #14565
  @Test
  void numbersAreEqualAcrossTheirJavaClasses() {
    final List<Object> list = new ArrayList<>(List.of(1, 2L, 3.0, 4.5f, new BigDecimal("5.00"), (short) 6, (byte) 7));
    MultiValue.remove(list, List.of(1L, 2, 3, 4.5, 5, 6L, 7.0), false);
    assertThat(list.isEmpty()).isTrue();
  }

  // Regression: #14565
  @Test
  void aStringIsNotTheNumberItSpells() {
    final List<Object> list = new ArrayList<>(List.of(2, "2", true, "true"));
    MultiValue.remove(list, List.of("2", true), true);
    assertThat(list).containsExactly(2, "true");
  }

  // Regression: #14565
  @Test
  void nullIsRemovedAsAValue() {
    final List<Object> one = new ArrayList<>(Arrays.asList(null, "a", null));
    MultiValue.remove(one, Arrays.asList((Object) null), false);
    assertThat(one).containsExactly("a", null);

    final List<Object> all = new ArrayList<>(Arrays.asList(null, "a", null));
    MultiValue.remove(all, Arrays.asList(null, "zz"), true);
    assertThat(all).containsExactly("a");
  }

  // Regression: #14565
  @Test
  void aNestedMultiValueRemovesItsOwnItems() {
    final List<Object> list = new ArrayList<>(List.of(1, 2, 3, 4, List.of(1, 2)));
    MultiValue.remove(list, List.of(List.of(1, 2), 3), false);
    assertThat(list).containsExactly(4, List.of(1, 2));
  }

  // Regression: #14565
  @Test
  void anArrayOfValuesAnswersAsAList() {
    final List<Object> list = new ArrayList<>(List.of(1, 2, 2, 3));
    MultiValue.remove(list, new int[] { 2, 3 }, false);
    assertThat(list).containsExactly(1, 2);

    final List<Object> all = new ArrayList<>(List.of("a", "b", "a"));
    MultiValue.remove(all, new Object[] { "a" }, true);
    assertThat(all).containsExactly("b");
  }

  // Regression: #14565
  @Test
  void aSetLosesEveryItemOfTheKey() {
    // a set built by Java equals() can hold 1 and 1L both: both are the item asked for, with or without all occurrences
    final Set<Object> set = new LinkedHashSet<>(List.of(1, 1L, 2, "a"));
    MultiValue.remove(set, List.of(1, "a"), false);
    assertThat(set).containsExactly(2);

    final DistinctValueSet distinct = new DistinctValueSet();
    distinct.addAll(List.of(1, 2, 3, "a"));
    MultiValue.remove(distinct, List.of(1L, 3.0, "a", 9), false);
    assertThat(distinct).containsExactly(2);
  }

  // Regression: #14565
  @Test
  void theSameListOnBothSidesEmptiesIt() {
    final List<Object> list = new ArrayList<>(List.of("a", 1, "a", 1L, 2));
    MultiValue.remove(list, list, false);
    assertThat(list.isEmpty()).isTrue();
  }

  // Regression: #14565
  @Test
  void recordsAreEqualByIdentity() {
    database.transaction(() -> {
      database.getSchema().createDocumentType("R");
      final MutableDocument first = database.newDocument("R").set("n", 1).save();
      final MutableDocument second = database.newDocument("R").set("n", 2).save();
      final MutableDocument third = database.newDocument("R").set("n", 3).save();

      final List<Object> list = new ArrayList<>(List.of(first, second.getIdentity(), third, first.getIdentity()));
      MultiValue.remove(list, List.of(first.getIdentity(), second), false);
      assertThat(list).containsExactly(third, first.getIdentity());

      MultiValue.remove(list, List.of(first), true);
      assertThat(list).containsExactly(third);
    });
  }

  // Regression: #14565
  @Test
  void aTemporalEqualByJavaEqualsIsTheSameItem() {
    // a stored local datetime and one a query built are equal, and their membership keys differ: the value still finds the item
    final LocalDateTime instant = LocalDateTime.of(2024, 1, 2, 3, 4, 5);
    final List<Object> list = new ArrayList<>(List.of(CypherLocalDateTime.ofStored(instant), 1, CypherLocalDateTime.ofStored(instant)));
    MultiValue.remove(list, List.of(new CypherLocalDateTime(instant), 1L), false);
    assertThat(list).containsExactly(CypherLocalDateTime.ofStored(instant));

    MultiValue.remove(list, List.of(new CypherLocalDateTime(instant)), true);
    assertThat(list.isEmpty()).isTrue();
  }

  // Regression: #14565
  /** The values one at a time, through the single-value path the change leaves as it was, are the reference answer. */
  @Test
  void answersAsOneValueAtATime() {
    final Random random = new Random(14565);
    for (int round = 0; round < 200; round++) {
      final List<Object> items = randomValues(random, random.nextInt(60));
      final List<Object> values = randomValues(random, random.nextInt(30));
      for (final boolean allOccurrences : new boolean[] { false, true }) {
        final List<Object> expected = new ArrayList<>(items);
        for (final Object value : values)
          MultiValue.remove(expected, value, allOccurrences);

        final List<Object> actual = new ArrayList<>(items);
        MultiValue.remove(actual, values, allOccurrences);
        assertThat(actual).as("%s minus %s, all occurrences: %s", items, values, allOccurrences).isEqualTo(expected);
      }
    }
  }

  // Regression: #14565
  /**
   * Nested lists and temporals are removed on their own, before the values the one pass takes: the answer must not depend on it.
   * The reference here is written out with {@link MultiValue#sameItem}, so it does not go through the code under test at all.
   */
  @Test
  void nestedListsAndTemporalsAmongScalarsAnswerAsOneValueAtATime() {
    final Random random = new Random(145651);
    for (int round = 0; round < 300; round++) {
      final List<Object> items = mixedValues(random, random.nextInt(60), false);
      final List<Object> values = mixedValues(random, random.nextInt(30), true);
      for (final boolean allOccurrences : new boolean[] { false, true }) {
        final List<Object> expected = new ArrayList<>(items);
        for (final Object value : values)
          removeOneValueAtATime(expected, value, allOccurrences);

        final List<Object> actual = new ArrayList<>(items);
        MultiValue.remove(actual, values, allOccurrences);
        assertThat(actual).as("%s minus %s, all occurrences: %s", items, values, allOccurrences).isEqualTo(expected);

        final List<Object> linked = new LinkedList<>(items);
        MultiValue.remove(linked, values, allOccurrences);
        assertThat(linked).as("linked %s minus %s, all occurrences: %s", items, values, allOccurrences).isEqualTo(expected);
      }
    }
  }

  // Regression: #14565
  @Test
  void aValueWhoseHashCodeDisagreesWithEqualsIsStillFound() {
    // equals() by name, hashCode() by identity: a list finds it by equals(), as it always did, where a hash map of keys would not
    final List<Object> list = new ArrayList<>(List.of(new EqualByName("x"), 1, new EqualByName("y"), new EqualByName("x")));
    MultiValue.remove(list, List.of(new EqualByName("x"), 1L), false);
    assertThat(list).containsExactly(new EqualByName("y"), new EqualByName("x"));

    MultiValue.remove(list, List.of(new EqualByName("x"), new EqualByName("y")), true);
    assertThat(list.isEmpty()).isTrue();
  }

  // Regression: #14565
  @Test
  void oneValueStopsTakingOnceItsItemIsGone() {
    final List<Object> list = new ArrayList<>(List.of(5, "a", 5L, 5.0, "a", 5));
    MultiValue.remove(list, List.of(5L), false);
    assertThat(list).containsExactly("a", 5L, 5.0, "a", 5);

    // 5L and 5.0 are the first two items of the key of 5
    MultiValue.remove(list, List.of("a", 5, 5), false);
    assertThat(list).containsExactly("a", 5);
  }

  // Regression: #14565
  @Test
  void sqlMethodsAndUpdateRemoveAnswerAsBefore() {
    final List<Object> a = List.of(1, 2, 2, 3, 3, 3, "a", "a", 4L, 5.0);
    final List<Object> b = List.of(2, 3L, 3, "a", 4, 5, 9);
    try (final ResultSet rs = database.query("sql", "SELECT :a.removeAll(:b) AS all, :a.remove(:b) AS one",
        Map.of("a", a, "b", b))) {
      final Result row = rs.next();
      assertThat(row.<List<Object>>getProperty("all")).containsExactly(1);
      assertThat(row.<List<Object>>getProperty("one")).containsExactly(1, 2, 3, "a");
    }

    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE D");
      database.command("sql", "INSERT INTO D SET l = [1, 2, 2, 3, 3, 3, 'a', 'a', 4L, 5.0]");
      database.command("sql", "UPDATE D REMOVE l = :b", Map.of("b", b));
    });
    try (final ResultSet rs = database.query("sql", "SELECT l FROM D")) {
      assertThat(rs.next().<List<Object>>getProperty("l")).containsExactly(1, 2, 3, "a");
    }
  }

  // Regression: #14565
  /** The regular-lane form of the slow test below: 30,000 by 30,000 took about 3 s with a pass per value, and takes milliseconds. */
  @Test
  void thousandsOfValuesTakeOnePass() {
    final int size = 30_000;
    final Random random = new Random(145652);
    final List<Object> list = new ArrayList<>(size);
    final List<Object> values = new ArrayList<>(size);
    for (int i = 0; i < size; i++) {
      list.add(random.nextInt(4 * size));
      values.add((long) random.nextInt(4 * size));
    }

    final StallAwareStopwatch stopwatch = StallAwareStopwatch.start();
    MultiValue.remove(list, values, false);
    stopwatch.assertStayedUnder(1_500, "30,000 values out of 30,000 items in one pass, not a pass per value");
    assertThat(list.size() < size).isTrue();
  }

  // Regression: #14565
  @Test
  @Tag("slow")
  void manyValuesOutOfManyItemsTakeOnePass() {
    final int size = 200_000;
    final Random random = new Random(14565);
    final List<Object> items = new ArrayList<>(size);
    final List<Object> values = new ArrayList<>(size);
    for (int i = 0; i < size; i++) {
      items.add(random.nextInt(4 * size));
      values.add((long) random.nextInt(4 * size));
    }

    final List<Object> list = new ArrayList<>(items);
    final StallAwareStopwatch stopwatch = StallAwareStopwatch.start();
    MultiValue.remove(list, values, true);
    stopwatch.assertStayedUnder(3_000,
        "200,000 values out of 200,000 items in one pass, not a pass per value (40,000 by 40,000 took 6 s before)");
    assertThat(list.size() < size).isTrue();
  }

  /** What removing the values one at a time did before the one pass: a nested multi-value removes its items, a value its matches. */
  private static void removeOneValueAtATime(final List<Object> list, final Object value, final boolean allOccurrences) {
    if (value instanceof List<?> nested) {
      for (final Object item : nested)
        removeOneValueAtATime(list, item, allOccurrences);
      return;
    }
    if (allOccurrences) {
      list.removeIf(element -> MultiValue.sameItem(value, element));
      return;
    }
    for (final Iterator<Object> it = list.iterator(); it.hasNext(); )
      if (MultiValue.sameItem(value, it.next())) {
        it.remove();
        return;
      }
  }

  /** Scalars of several classes, temporals stored and built by a query, and (as values) nested lists of them. */
  private static List<Object> mixedValues(final Random random, final int count, final boolean nested) {
    final List<Object> values = new ArrayList<>(count);
    for (int i = 0; i < count; i++) {
      final int kind = random.nextInt(nested ? 10 : 8);
      if (kind < 6)
        values.add(randomValues(random, 1).getFirst());
      else if (kind < 8) {
        final LocalDateTime instant = LocalDateTime.of(2024, 1, 1 + random.nextInt(3), 0, 0);
        values.add(kind == 6 ? CypherLocalDateTime.ofStored(instant) : new CypherLocalDateTime(instant));
      } else
        values.add(mixedValues(random, random.nextInt(4), false));
    }
    return values;
  }

  /** Equal by name, hashed by identity. */
  private static final class EqualByName {
    private final String name;

    private EqualByName(final String name) {
      this.name = name;
    }

    @Override
    public boolean equals(final Object obj) {
      return obj instanceof EqualByName other && name.equals(other.name);
    }

    @Override
    public int hashCode() {
      return System.identityHashCode(this);
    }

    @Override
    public String toString() {
      return name;
    }
  }

  private static List<Object> randomValues(final Random random, final int count) {
    final List<Object> values = new ArrayList<>(count);
    for (int i = 0; i < count; i++) {
      final int n = random.nextInt(8);
      values.add(switch (random.nextInt(6)) {
        case 0 -> n;
        case 1 -> (long) n;
        case 2 -> (double) n;
        case 3 -> String.valueOf(n);
        case 4 -> n == 0 ? null : n + 0.5;
        default -> new BigDecimal(n);
      });
    }
    return values;
  }
}
