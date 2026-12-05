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

/**
 * Regression test for https://github.com/ArcadeData/arcadedb/issues/14522
 * <p>
 * On a composite index, a list in a condition of the SQL index target is the key, one item per indexed property. It was read as
 * one key component, so {@code key = [1, 'x']}, the ranges and {@code IN} matched nothing and DELETE removed nothing.
 */
class Issue14522IndexTargetCompositeKeyTest extends TestHelper {
  @Override
  protected void beginTest() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE T");
      database.command("sql", "CREATE PROPERTY T.a INTEGER");
      database.command("sql", "CREATE PROPERTY T.b STRING");
      database.command("sql", "CREATE INDEX ON T (a, b) NOTUNIQUE");
      database.command("sql", "CREATE DOCUMENT TYPE L");
      database.command("sql", "CREATE PROPERTY L.l LIST");
      database.command("sql", "CREATE INDEX ON L (l) NOTUNIQUE");
      database.command("sql", "INSERT INTO T SET a = 1, b = 'x'");
      database.command("sql", "INSERT INTO T SET a = 1, b = 'y'");
      database.command("sql", "INSERT INTO T SET a = 2, b = 'x'");
      database.command("sql", "INSERT INTO L SET l = [1, 2]");
    });
  }

  @Test
  void equalityMatchesTheCompositeKey() {
    assertThat(keys("SELECT FROM index:`T[a,b]` WHERE key = [1, 'x']")).containsExactly(List.of(1, "x"));
  }

  @Test
  void rangesCompareTheCompositeKey() {
    assertThat(keys("SELECT FROM index:`T[a,b]` WHERE key >= [1, 'y']")).containsExactly(List.of(1, "y"), List.of(2, "x"));
    assertThat(keys("SELECT FROM index:`T[a,b]` WHERE key < [1, 'y']")).containsExactly(List.of(1, "x"));
    assertThat(keys("SELECT FROM index:`T[a,b]` WHERE key BETWEEN [1, 'a'] AND [1, 'z']")).containsExactly(List.of(1, "x"),
        List.of(1, "y"));
  }

  @Test
  void inMatchesEachCompositeKey() {
    assertThat(keys("SELECT FROM index:`T[a,b]` WHERE key IN [[1, 'x'], [2, 'x']]")).containsExactlyInAnyOrder(List.of(1, "x"),
        List.of(2, "x"));
  }

  @Test
  void deleteRemovesTheCompositeKey() {
    database.transaction(() -> {
      try (final ResultSet rs = database.command("sql", "DELETE FROM index:`T[a,b]` WHERE key = [1, 'x']")) {
        assertThat(rs.next().<Number>getProperty("count").longValue()).isEqualTo(1L);
      }
    });
    assertThat(keys("SELECT FROM index:`T[a,b]`")).containsExactly(List.of(1, "y"), List.of(2, "x"));

    database.transaction(() -> {
      try (final ResultSet rs = database.command("sql", "DELETE FROM index:`T[a,b]` WHERE key BETWEEN [1, 'a'] AND [1, 'z']")) {
        assertThat(rs.next().<Number>getProperty("count").longValue()).isEqualTo(1L);
      }
    });
    assertThat(keys("SELECT FROM index:`T[a,b]`")).containsExactly(List.of(2, "x"));
  }

  /** A single-property index on a LIST property keeps the list as its one key. */
  @Test
  void aListKeyOfASinglePropertyIndexStaysOneKey() {
    assertThat(keys("SELECT FROM index:`L[l]` WHERE key = [1, 2]")).hasSize(1);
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
