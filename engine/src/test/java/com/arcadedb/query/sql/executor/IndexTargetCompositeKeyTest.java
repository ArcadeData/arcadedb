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

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Regression test for https://github.com/ArcadeData/arcadedb/issues/14522
 * <p>
 * On a composite index, a list in a condition of the SQL index target is the key, one item per indexed property. It was read as
 * one key component, so {@code key = [1, 'x']}, the ranges and {@code IN} matched nothing and DELETE removed nothing.
 * <p>
 * The keys are compared item by item, so an item no INTEGER key equals (1.5) decides a range on its own: {@code key >= [1.5, 'x']}
 * is every key with {@code a >= 2}, and an equality on it matches nothing, on SELECT and on DELETE alike (issues #9021, #9125).
 */
class IndexTargetCompositeKeyTest extends TestHelper {
  private static final List<Object> X1 = List.of(1, "x");
  private static final List<Object> Y1 = List.of(1, "y");
  private static final List<Object> X2 = List.of(2, "x");

  /** {@code DELETE FROM index:...} removes index entries and keeps their records: the index no longer matches them, by design. */
  @Override
  protected boolean isCheckingDatabaseIntegrity() {
    return false;
  }

  @Override
  protected void beginTest() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE T");
      database.command("sql", "CREATE PROPERTY T.a INTEGER");
      database.command("sql", "CREATE PROPERTY T.b STRING");
      database.command("sql", "CREATE INDEX ON T (a, b) NOTUNIQUE");
      database.command("sql", "CREATE DOCUMENT TYPE P");
      database.command("sql", "CREATE PROPERTY P.a INTEGER");
      database.command("sql", "CREATE PROPERTY P.b INTEGER");
      database.command("sql", "CREATE INDEX ON P (a, b) NOTUNIQUE");
      database.command("sql", "CREATE DOCUMENT TYPE L");
      database.command("sql", "CREATE PROPERTY L.l LIST");
      database.command("sql", "CREATE INDEX ON L (l) NOTUNIQUE");
      database.command("sql", "INSERT INTO T SET a = 1, b = 'x'");
      database.command("sql", "INSERT INTO T SET a = 1, b = 'y'");
      database.command("sql", "INSERT INTO T SET a = 2, b = 'x'");
      database.command("sql", "INSERT INTO P SET a = 0, b = 1");
      database.command("sql", "INSERT INTO P SET a = 1, b = 1");
      database.command("sql", "INSERT INTO P SET a = 1, b = 2");
      database.command("sql", "INSERT INTO P SET a = 2, b = 1");
      database.command("sql", "INSERT INTO L SET l = [1, 2]");
    });
  }

  @Test
  void equalityMatchesTheCompositeKey() {
    assertThat(keys("SELECT FROM index:`T[a,b]` WHERE key = [1, 'x']")).containsExactly(X1);
  }

  @Test
  void rangesCompareTheCompositeKey() {
    assertThat(keys("SELECT FROM index:`T[a,b]` WHERE key >= [1, 'y']")).containsExactly(Y1, X2);
    assertThat(keys("SELECT FROM index:`T[a,b]` WHERE key > [1, 'x']")).containsExactly(Y1, X2);
    assertThat(keys("SELECT FROM index:`T[a,b]` WHERE key < [1, 'y']")).containsExactly(X1);
    assertThat(keys("SELECT FROM index:`T[a,b]` WHERE key <= [1, 'y']")).containsExactlyInAnyOrder(X1, Y1);
    assertThat(keys("SELECT FROM index:`T[a,b]` WHERE key BETWEEN [1, 'a'] AND [1, 'z']")).containsExactly(X1, Y1);
  }

  @Test
  void inMatchesEachCompositeKey() {
    assertThat(keys("SELECT FROM index:`T[a,b]` WHERE key IN [[1, 'x'], [2, 'x']]")).containsExactlyInAnyOrder(X1, X2);
  }

  @Test
  void deleteRemovesTheCompositeKey() {
    assertThat(delete("DELETE FROM index:`T[a,b]` WHERE key = [1, 'x']")).isEqualTo(1L);
    assertThat(keys("SELECT FROM index:`T[a,b]`")).containsExactly(Y1, X2);

    assertThat(delete("DELETE FROM index:`T[a,b]` WHERE key BETWEEN [1, 'a'] AND [1, 'z']")).isEqualTo(1L);
    assertThat(keys("SELECT FROM index:`T[a,b]`")).containsExactly(X2);
  }

  @Test
  void deleteGreaterThanBoundsTheCompositeKey() {
    assertThat(delete("DELETE FROM index:`T[a,b]` WHERE key > [1, 'x']")).isEqualTo(2L);
    assertThat(keys("SELECT FROM index:`T[a,b]`")).containsExactly(X1);
  }

  @Test
  void deleteGreaterOrEqualBoundsTheCompositeKey() {
    assertThat(delete("DELETE FROM index:`T[a,b]` WHERE key >= [1, 'y']")).isEqualTo(2L);
    assertThat(keys("SELECT FROM index:`T[a,b]`")).containsExactly(X1);
  }

  @Test
  void deleteLessThanBoundsTheCompositeKey() {
    assertThat(delete("DELETE FROM index:`T[a,b]` WHERE key < [1, 'y']")).isEqualTo(1L);
    assertThat(keys("SELECT FROM index:`T[a,b]`")).containsExactly(Y1, X2);
  }

  @Test
  void deleteLessOrEqualBoundsTheCompositeKey() {
    assertThat(delete("DELETE FROM index:`T[a,b]` WHERE key <= [1, 'y']")).isEqualTo(2L);
    assertThat(keys("SELECT FROM index:`T[a,b]`")).containsExactly(X2);
  }

  /** 1.5 is no INTEGER key: no key equals a composite key holding it, and a range on it is decided by that item alone. */
  @Test
  void fractionalItemBoundsTheSelect() {
    assertThat(keys("SELECT FROM index:`T[a,b]` WHERE key = [1.5, 'x']")).isEmpty();
    assertThat(keys("SELECT FROM index:`T[a,b]` WHERE key >= [1.5, 'x']")).containsExactly(X2);
    assertThat(keys("SELECT FROM index:`T[a,b]` WHERE key > [1.5, 'z']")).containsExactly(X2);
    assertThat(keys("SELECT FROM index:`T[a,b]` WHERE key <= [1.5, 'a']")).containsExactlyInAnyOrder(X1, Y1);
    assertThat(keys("SELECT FROM index:`T[a,b]` WHERE key < [1.5, 'a']")).containsExactlyInAnyOrder(X1, Y1);
    assertThat(keys("SELECT FROM index:`T[a,b]` WHERE key BETWEEN [0.5, 'z'] AND [1.5, 'a']")).containsExactly(X1, Y1);
    assertThat(keys("SELECT FROM index:`T[a,b]` WHERE key BETWEEN [1.2, 'a'] AND [1.7, 'z']")).isEmpty();
  }

  @Test
  void fractionalItemEqualityDeletesNothing() {
    assertThat(delete("DELETE FROM index:`T[a,b]` WHERE key = [1.5, 'x']")).isEqualTo(0L);
    assertThat(keys("SELECT FROM index:`T[a,b]`")).containsExactly(X1, Y1, X2);
  }

  @Test
  void fractionalItemGreaterThanDeletesTheKeysAboveIt() {
    assertThat(delete("DELETE FROM index:`T[a,b]` WHERE key > [1.5, 'z']")).isEqualTo(1L);
    assertThat(keys("SELECT FROM index:`T[a,b]`")).containsExactly(X1, Y1);
  }

  @Test
  void fractionalItemLessThanDeletesTheKeysBelowIt() {
    assertThat(delete("DELETE FROM index:`T[a,b]` WHERE key < [1.5, 'a']")).isEqualTo(2L);
    assertThat(keys("SELECT FROM index:`T[a,b]`")).containsExactly(X2);
  }

  @Test
  void fractionalItemBetweenDeletesTheKeysBetween() {
    assertThat(delete("DELETE FROM index:`T[a,b]` WHERE key BETWEEN [0.5, 'z'] AND [1.5, 'a']")).isEqualTo(2L);
    assertThat(keys("SELECT FROM index:`T[a,b]`")).containsExactly(X2);
  }

  @Test
  void fractionalItemEmptyBetweenDeletesNothing() {
    assertThat(delete("DELETE FROM index:`T[a,b]` WHERE key BETWEEN [1.2, 'a'] AND [1.7, 'z']")).isEqualTo(0L);
    assertThat(keys("SELECT FROM index:`T[a,b]`")).containsExactly(X1, Y1, X2);
  }

  /** An inexact item after the first keeps the prefix before it: {@code [a, b] > [1, 1.5]} is {@code [a, b] >= [1, 2]}. */
  @Test
  void inexactLaterItemBoundsSelectAndDeleteAlike() {
    assertThat(keys("SELECT FROM index:`P[a,b]` WHERE key > [1, 1.5]")).containsExactly(List.of(1, 2), List.of(2, 1));
    assertThat(keys("SELECT FROM index:`P[a,b]` WHERE key < [1, 1.5]")).containsExactlyInAnyOrder(List.of(0, 1), List.of(1, 1));
    assertThat(keys("SELECT FROM index:`P[a,b]` WHERE key = [1, 1.5]")).isEmpty();

    assertThat(delete("DELETE FROM index:`P[a,b]` WHERE key = [1, 1.5]")).isEqualTo(0L);
    assertThat(delete("DELETE FROM index:`P[a,b]` WHERE key > [1, 1.5]")).isEqualTo(2L);
    assertThat(keys("SELECT FROM index:`P[a,b]`")).containsExactly(List.of(0, 1), List.of(1, 1));
    assertThat(delete("DELETE FROM index:`P[a,b]` WHERE key < [1, 1.5]")).isEqualTo(2L);
    assertThat(keys("SELECT FROM index:`P[a,b]`")).isEmpty();
  }

  /** A bound with fewer items than the index bounds every key that starts with it, whether a scalar or a list. */
  @Test
  void boundsOfDifferentLengthsBoundByTheirPrefix() {
    assertThat(keys("SELECT FROM index:`T[a,b]` WHERE key BETWEEN 1 AND [1, 'x']")).containsExactly(X1);
    assertThat(keys("SELECT FROM index:`T[a,b]` WHERE key BETWEEN [1, 'y'] AND 2")).containsExactly(Y1, X2);
    assertThat(keys("SELECT FROM index:`T[a,b]` WHERE key BETWEEN 1.5 AND [2, 'x']")).containsExactly(X2);
    assertThat(keys("SELECT FROM index:`T[a,b]` WHERE key BETWEEN [1] AND [1]")).containsExactly(X1, Y1);
  }

  @Test
  void deleteWithBoundsOfDifferentLengths() {
    assertThat(delete("DELETE FROM index:`T[a,b]` WHERE key BETWEEN [1, 'y'] AND 2")).isEqualTo(2L);
    assertThat(keys("SELECT FROM index:`T[a,b]`")).containsExactly(X1);

    assertThat(delete("DELETE FROM index:`T[a,b]` WHERE key BETWEEN 0.5 AND [1, 'x']")).isEqualTo(1L);
    assertThat(keys("SELECT FROM index:`T[a,b]`")).isEmpty();
  }

  /**
   * An item past every INTEGER key (3e9) bounds the keys by the items before it: {@code [a, b] >= [1, 3e9]} is every key with
   * {@code a > 1}, and {@code [a, b] <= [1, -3e9]} every key with {@code a < 1}.
   */
  @Test
  void itemPastEveryKeyOfItsComponentBoundsByThePrefix() {
    assertThat(keys("SELECT FROM index:`P[a,b]` WHERE key >= [1, 3000000000]")).containsExactly(List.of(2, 1));
    assertThat(keys("SELECT FROM index:`P[a,b]` WHERE key <= [1, -3000000000]")).containsExactly(List.of(0, 1));
    assertThat(keys("SELECT FROM index:`P[a,b]` WHERE key BETWEEN [0, 3000000000] AND [1, 3000000000]")).containsExactly(
        List.of(1, 1), List.of(1, 2));
    assertThat(keys("SELECT FROM index:`P[a,b]` WHERE key = [1, 3000000000]")).isEmpty();

    assertThat(delete("DELETE FROM index:`P[a,b]` WHERE key >= [1, 3000000000]")).isEqualTo(1L);
    assertThat(delete("DELETE FROM index:`P[a,b]` WHERE key <= [1, -3000000000]")).isEqualTo(1L);
    assertThat(keys("SELECT FROM index:`P[a,b]`")).containsExactly(List.of(1, 1), List.of(1, 2));
  }

  /**
   * A list with fewer items than the index is the same key as the scalar it holds. An equality is a lookup of a whole key, so on
   * a composite index both are refused with the same error (a partial key is a range: {@code BETWEEN [1] AND [1]}).
   */
  @Test
  void aShorterListIsTheSameKeyAsItsScalar() {
    final Throwable scalar = catchThrowable(() -> keys("SELECT FROM index:`T[a,b]` WHERE key = 1"));
    final Throwable list = catchThrowable(() -> keys("SELECT FROM index:`T[a,b]` WHERE key = [1]"));
    assertThat(scalar).isNotNull().hasMessageContaining("key is composed of 1 items, while the index defined 2 items");
    assertThat(list).isNotNull().hasMessage(scalar.getMessage());
  }

  /** A list with more items than the index has properties names no key: it matches nothing and removes nothing, never fails. */
  @Test
  void aLongerListMatchesNoKey() {
    assertThat(keys("SELECT FROM index:`T[a,b]` WHERE key = [1, 'x', 3]")).isEmpty();
    assertThat(keys("SELECT FROM index:`T[a,b]` WHERE key >= [1, 'x', 3]")).isEmpty();
    assertThat(keys("SELECT FROM index:`T[a,b]` WHERE key <= [1, 'x', 3]")).isEmpty();
    assertThat(keys("SELECT FROM index:`T[a,b]` WHERE key BETWEEN [1, 'a', 3] AND [1, 'z', 3]")).isEmpty();
    assertThat(keys("SELECT FROM index:`T[a,b]` WHERE key IN [[1, 'x', 3], [2, 'x']]")).containsExactly(X2);

    assertThat(delete("DELETE FROM index:`T[a,b]` WHERE key = [1, 'x', 3]")).isZero();
    assertThat(delete("DELETE FROM index:`T[a,b]` WHERE key >= [1, 'x', 3]")).isZero();
    assertThat(delete("DELETE FROM index:`T[a,b]` WHERE key < [1, 'x', 3]")).isZero();
    assertThat(delete("DELETE FROM index:`T[a,b]` WHERE key BETWEEN [1, 'a', 3] AND [1, 'z', 3]")).isZero();
    assertThat(keys("SELECT FROM index:`T[a,b]`")).containsExactly(X1, Y1, X2);
  }

  /** A single-property index on a LIST property keeps the list as its one key. */
  @Test
  void aListKeyOfASinglePropertyIndexStaysOneKey() {
    assertThat(keys("SELECT FROM index:`L[l]` WHERE key = [1, 2]")).hasSize(1);
  }

  private long delete(final String sql) {
    final long[] count = new long[1];
    database.transaction(() -> {
      try (final ResultSet rs = database.command("sql", sql)) {
        count[0] = rs.next().<Number>getProperty("count").longValue();
      }
    });
    return count[0];
  }

  private List<Object> keys(final String sql) {
    final List<Object> keys = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", sql)) {
      while (rs.hasNext())
        keys.add(normalized(rs.next().getProperty("key")));
    }
    return keys;
  }

  /** The key as a list of Integer and String, whatever array or number class the cursor answers it with. */
  private static Object normalized(final Object key) {
    final Collection<?> items = key instanceof Object[] array ? Arrays.asList(array) : key instanceof Collection<?> c ? c : null;
    if (items == null)
      return key;
    final List<Object> list = new ArrayList<>(items.size());
    for (final Object item : items)
      list.add(item instanceof Number n ? (Object) n.intValue() : item);
    return list;
  }
}
