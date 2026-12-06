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
import com.arcadedb.exception.CommandSemanticException;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression test for https://github.com/ArcadeData/arcadedb/issues/14523
 * <p>
 * The SQL index target on a HASH index: a range is refused as the statement's error ({@link CommandSemanticException}, as the
 * target without a condition is) instead of an {@code UnsupportedOperationException}, and DELETE with {@code key = v} deletes
 * the entry by lookup instead of failing.
 */
class Issue14523HashIndexTargetTest extends TestHelper {
  @Override
  protected void beginTest() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE T");
      database.command("sql", "CREATE PROPERTY T.s STRING");
      database.command("sql", "CREATE INDEX ON T (s) UNIQUE_HASH");
      database.command("sql", "INSERT INTO T SET s = 'a'");
      database.command("sql", "INSERT INTO T SET s = 'b'");
    });
  }

  @ParameterizedTest
  @ValueSource(strings = { "key > 'a'", "key >= 'a'", "key < 'c'", "key <= 'c'", "key BETWEEN 'a' AND 'c'" })
  void aRangeIsRefusedAsTheStatementsError(final String condition) {
    assertThatThrownBy(() -> database.query("sql", "SELECT FROM index:`T[s]` WHERE " + condition).close())
        .isInstanceOf(CommandSemanticException.class).hasMessageContaining("does not support a range condition");
    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "DELETE FROM index:`T[s]` WHERE " + condition).close()))
        .isInstanceOf(CommandSemanticException.class).hasMessageContaining("does not support a range condition");
    assertThat(keys()).containsExactlyInAnyOrder("a", "b");
  }

  @Test
  void deleteWithAnEqualityDeletesTheEntry() {
    database.transaction(() -> {
      try (final ResultSet rs = database.command("sql", "DELETE FROM index:`T[s]` WHERE key = 'a'")) {
        assertThat(rs.next().<Number>getProperty("count").longValue()).isEqualTo(1L);
      }
    });
    assertThat(keys()).containsExactly("b");
  }

  @Test
  void selectWithAnEqualityStillWorks() {
    try (final ResultSet rs = database.query("sql", "SELECT FROM index:`T[s]` WHERE key = 'b'")) {
      assertThat(rs.hasNext()).isTrue();
      assertThat(rs.next().<Object>getProperty("rid")).isNotNull();
      assertThat(rs.hasNext()).isFalse();
    }
  }

  private List<Object> keys() {
    final List<Object> keys = new ArrayList<>();
    // a HASH index cannot be listed without a condition: its entries are looked up
    try (final ResultSet rs = database.query("sql", "SELECT FROM index:`T[s]` WHERE key IN ['a', 'b']")) {
      while (rs.hasNext())
        keys.add(rs.next().getProperty("key"));
    }
    return keys;
  }
}
