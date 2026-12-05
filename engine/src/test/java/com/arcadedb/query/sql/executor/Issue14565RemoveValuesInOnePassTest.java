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
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression test for #14565: {@code MultiValue.remove} removed a collection of values one value at a time, and each value scanned
 * the whole receiver and computed the membership key of each of its items again. {@code removeAll(list)}, {@code remove(list)} and
 * {@code UPDATE ... REMOVE l = <list>} were O(n * m): 40,000 values out of 40,000 items took 6 to 7 s. They now take one pass, and
 * answer what one value at a time answered.
 */
class Issue14565RemoveValuesInOnePassTest extends TestHelper {

  @Test
  void allOccurrencesGoForEveryValue() {
    final List<Object> list = new ArrayList<>(List.of("a", 1, 2, "a", 1L, 3, 2.0, "b"));
    MultiValue.remove(list, List.of("a", 1L, 2), true);
    assertThat(list).containsExactly(3, "b");
  }

  @Test
  void oneOccurrenceGoesForEachValue() {
    final List<Object> list = new ArrayList<>(List.of("a", "a", "a", "b", 1, 1L, 1.0, 2));
    MultiValue.remove(list, List.of("a", "a", 1L, 1), false);
    // the first items of a key go, as many as the values of that key
    assertThat(list).containsExactly("a", "b", 1.0, 2);
  }

  @Test
  void numbersAreEqualAcrossTheirJavaClasses() {
    final List<Object> list = new ArrayList<>(List.of(1, 2L, 3.0, 4.5f, new BigDecimal("5.00"), (short) 6, (byte) 7));
    MultiValue.remove(list, List.of(1L, 2, 3, 4.5, 5, 6L, 7.0), false);
    assertThat(list.isEmpty()).isTrue();
  }

  @Test
  void aStringIsNotTheNumberItSpells() {
    final List<Object> list = new ArrayList<>(List.of(2, "2", true, "true"));
    MultiValue.remove(list, List.of("2", true), true);
    assertThat(list).containsExactly(2, "true");
  }

  @Test
  void nullIsRemovedAsAValue() {
    final List<Object> one = new ArrayList<>(Arrays.asList(null, "a", null));
    MultiValue.remove(one, Arrays.asList((Object) null), false);
    assertThat(one).containsExactly("a", null);

    final List<Object> all = new ArrayList<>(Arrays.asList(null, "a", null));
    MultiValue.remove(all, Arrays.asList(null, "zz"), true);
    assertThat(all).containsExactly("a");
  }

  @Test
  void aNestedMultiValueRemovesItsOwnItems() {
    final List<Object> list = new ArrayList<>(List.of(1, 2, 3, 4, List.of(1, 2)));
    MultiValue.remove(list, List.of(List.of(1, 2), 3), false);
    assertThat(list).containsExactly(4, List.of(1, 2));
  }

  @Test
  void anArrayOfValuesAnswersAsAList() {
    final List<Object> list = new ArrayList<>(List.of(1, 2, 2, 3));
    MultiValue.remove(list, new int[] { 2, 3 }, false);
    assertThat(list).containsExactly(1, 2);

    final List<Object> all = new ArrayList<>(List.of("a", "b", "a"));
    MultiValue.remove(all, new Object[] { "a" }, true);
    assertThat(all).containsExactly("b");
  }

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

  @Test
  void theSameListOnBothSidesEmptiesIt() {
    final List<Object> list = new ArrayList<>(List.of("a", 1, "a", 1L, 2));
    MultiValue.remove(list, list, false);
    assertThat(list.isEmpty()).isTrue();
  }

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
