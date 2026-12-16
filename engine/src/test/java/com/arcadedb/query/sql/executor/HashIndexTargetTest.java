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
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.CommandSemanticException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The SQL index target on a HASH index: a range is refused as the statement's error ({@link CommandSemanticException}, as the target
 * without a condition is) instead of an {@code UnsupportedOperationException}, and DELETE with {@code key = v} deletes the entry by
 * lookup instead of failing.
 */
class HashIndexTargetTest extends TestHelper {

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

  // Regression: #14523
  @ParameterizedTest
  @ValueSource(strings = { "key > 'a'", "key >= 'a'", "key < 'c'", "key <= 'c'", "key BETWEEN 'a' AND 'c'" })
  void aRangeIsRefusedAsTheStatementsError(final String condition) {
    assertThatThrownBy(() -> database.query("sql", "SELECT FROM index:`T[s]` WHERE " + condition).close())
        .isInstanceOf(CommandSemanticException.class).hasMessageContaining("does not support a range condition");
    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "DELETE FROM index:`T[s]` WHERE " + condition).close()))
        .isInstanceOf(CommandSemanticException.class).hasMessageContaining("does not support a range condition");
    assertThat(keys()).containsExactlyInAnyOrder("a", "b");
  }

  // Regression: #14523
  @Test
  void deleteWithAnEqualityDeletesTheEntry() {
    database.transaction(() -> {
      try (final ResultSet rs = database.command("sql", "DELETE FROM index:`T[s]` WHERE key = 'a'")) {
        assertThat(rs.next().<Number>getProperty("count").longValue()).isEqualTo(1L);
      }
    });
    assertThat(keys()).containsExactly("b");
  }

  // Regression: #14523
  @Test
  void selectWithAnEqualityStillWorks() {
    try (final ResultSet rs = database.query("sql", "SELECT FROM index:`T[s]` WHERE key = 'b'")) {
      assertThat(rs.hasNext()).isTrue();
      assertThat(rs.next().<Object>getProperty("rid")).isNotNull();
      assertThat(rs.hasNext()).isFalse();
    }
  }

  // Regression: #14523
  @Test
  void anOperatorThatIsNoRangeIsNotRefusedAsARange() {
    for (final String condition : new String[] { "key <> 'a'", "key LIKE 'a%'" }) {
      assertThatThrownBy(() -> database.query("sql", "SELECT FROM index:`T[s]` WHERE " + condition).close())
          .isInstanceOf(CommandExecutionException.class).hasMessageNotContaining("range condition");
      assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "DELETE FROM index:`T[s]` WHERE " + condition).close()))
          .isInstanceOf(CommandExecutionException.class).hasMessageNotContaining("range condition");
    }
    assertThat(keys()).containsExactlyInAnyOrder("a", "b");
  }

  // Regression: #14523
  @Test
  void deleteWithAnEqualityRemovesEveryEntryOfANonUniqueKey() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE N");
      database.command("sql", "CREATE PROPERTY N.tag STRING");
      database.command("sql", "CREATE INDEX ON N (tag) NOTUNIQUE_HASH");
      for (int i = 0; i < 5; i++)
        database.command("sql", "INSERT INTO N SET tag = 'x'");
      database.command("sql", "INSERT INTO N SET tag = 'y'");
    });
    assertThat(deleted("DELETE FROM index:`N[tag]` WHERE key = 'x'")).isEqualTo(5L);
    assertThat(entries("SELECT FROM index:`N[tag]` WHERE key = 'x'")).isZero();
    assertThat(entries("SELECT FROM index:`N[tag]` WHERE key = 'y'")).isEqualTo(1);
  }

  // Regression: #14523
  @Test
  void deleteWithAnEqualityAndARidRemovesThatEntryOnly() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE N");
      database.command("sql", "CREATE PROPERTY N.tag STRING");
      database.command("sql", "CREATE INDEX ON N (tag) NOTUNIQUE_HASH");
      for (int i = 0; i < 3; i++)
        database.command("sql", "INSERT INTO N SET tag = 'x'");
    });
    final RID rid;
    try (final ResultSet rs = database.query("sql", "SELECT FROM N LIMIT 1")) {
      rid = rs.next().getIdentity().orElseThrow();
    }
    assertThat(deleted("DELETE FROM index:`N[tag]` WHERE key = 'x' AND rid = " + rid)).isEqualTo(1L);
    try (final ResultSet rs = database.query("sql", "SELECT FROM index:`N[tag]` WHERE key = 'x'")) {
      int found = 0;
      while (rs.hasNext()) {
        assertThat(rs.next().<Identifiable>getProperty("rid").getIdentity()).isNotEqualTo(rid);
        found++;
      }
      assertThat(found).isEqualTo(2);
    }
  }

  // Regression: #14523
  /** A value no INTEGER key equals removes nothing: the lookup would otherwise truncate 1.5 to the key 1 (issue #9125). */
  @Test
  void deleteWithAnEqualityNoIntegralKeyEqualsRemovesNothing() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE I");
      database.command("sql", "CREATE PROPERTY I.n INTEGER");
      database.command("sql", "CREATE INDEX ON I (n) UNIQUE_HASH");
      database.command("sql", "INSERT INTO I SET n = 1");
      database.command("sql", "INSERT INTO I SET n = 2");
    });
    assertThat(deleted("DELETE FROM index:`I[n]` WHERE key = 1.5")).isZero();
    assertThat(entries("SELECT FROM index:`I[n]` WHERE key = 1")).isEqualTo(1);
    assertThat(entries("SELECT FROM index:`I[n]` WHERE key = 2")).isEqualTo(1);
    assertThat(deleted("DELETE FROM index:`I[n]` WHERE key = 1")).isEqualTo(1L);
    assertThat(entries("SELECT FROM index:`I[n]` WHERE key = 1")).isZero();
  }

  // Regression: #14523
  /** A HASH index is looked up by its whole key: a part of it finds nothing, where an ordered index removes the range of the prefix. */
  @Test
  void deleteWithAPartOfACompositeKeyIsRefused() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE W");
      database.command("sql", "CREATE PROPERTY W.a STRING");
      database.command("sql", "CREATE PROPERTY W.b INTEGER");
      database.command("sql", "CREATE INDEX ON W (a, b) UNIQUE_HASH");
      database.command("sql", "INSERT INTO W SET a = 'x', b = 1");
      database.command("sql", "INSERT INTO W SET a = 'x', b = 2");
    });
    for (final String condition : new String[] { "key = 'x'", "key = ['x']" })
      assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "DELETE FROM index:`W[a,b]` WHERE " + condition).close()))
          .isInstanceOf(CommandSemanticException.class).hasMessageContaining("whole key");
    assertThat(entries("SELECT FROM index:`W[a,b]` WHERE key = ['x', 1]")).isEqualTo(1);
    assertThat(entries("SELECT FROM index:`W[a,b]` WHERE key = ['x', 2]")).isEqualTo(1);

    assertThat(deleted("DELETE FROM index:`W[a,b]` WHERE key = ['x', 1]")).isEqualTo(1L);
    assertThat(entries("SELECT FROM index:`W[a,b]` WHERE key = ['x', 1]")).isZero();
    assertThat(entries("SELECT FROM index:`W[a,b]` WHERE key = ['x', 2]")).isEqualTo(1);
  }

  // Regression: #14523
  /**
   * Only a HASH index deletes by lookup. The lookup of a full-text index answers every document that has a word of the text, and
   * removing the text from each of them would leave postings and statistics of documents that are still there: it stays refused,
   * as the statement's error.
   */
  @Test
  void deleteWithAnEqualityOnAFullTextIndexIsRefused() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE F");
      database.command("sql", "CREATE PROPERTY F.t STRING");
      database.command("sql", "CREATE INDEX ON F (t) FULL_TEXT");
      database.command("sql", "INSERT INTO F SET t = 'hello world'");
      database.command("sql", "INSERT INTO F SET t = 'hello there'");
    });
    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "DELETE FROM index:`F[t]` WHERE key = 'hello'").close()))
        .isInstanceOf(CommandSemanticException.class).hasMessageContaining("does not support DELETE");
    assertThatThrownBy(() -> database.transaction(() -> database.command("sql", "DELETE FROM index:`F[t]` WHERE key > 'hello'").close()))
        .isInstanceOf(CommandSemanticException.class).hasMessageContaining("does not support a range condition");
    assertThat(entries("SELECT FROM index:`F[t]` WHERE key = 'hello'")).isEqualTo(2);
    assertThat(entries("SELECT FROM index:`F[t]` WHERE key = 'world'")).isEqualTo(1);
  }

  // Regression: #14523
  /** The ordered index keeps answering what the HASH index refuses. */
  @Test
  void anOrderedIndexStillAnswersARangeAndAnEquality() {
    database.transaction(() -> {
      database.command("sql", "CREATE DOCUMENT TYPE L");
      database.command("sql", "CREATE PROPERTY L.n INTEGER");
      database.command("sql", "CREATE INDEX ON L (n) NOTUNIQUE");
      for (int i = 1; i <= 6; i++)
        database.command("sql", "INSERT INTO L SET n = " + i);
    });
    assertThat(entries("SELECT FROM index:`L[n]` WHERE key > 4")).isEqualTo(2);
    assertThat(entries("SELECT FROM index:`L[n]` WHERE key BETWEEN 2 AND 3")).isEqualTo(2);
    assertThat(deleted("DELETE FROM index:`L[n]` WHERE key >= 5")).isEqualTo(2L);
    assertThat(deleted("DELETE FROM index:`L[n]` WHERE key BETWEEN 2 AND 3")).isEqualTo(2L);
    assertThat(deleted("DELETE FROM index:`L[n]` WHERE key = 1")).isEqualTo(1L);
    assertThat(entries("SELECT FROM index:`L[n]` WHERE key >= 0")).isEqualTo(1);
    assertThat(entries("SELECT FROM index:`L[n]` WHERE key = 4")).isEqualTo(1);

    // the records are still there: give them their entries back, for the integrity check that ends every test
    database.command("sql", "REBUILD INDEX `L[n]`").close();
    assertThat(entries("SELECT FROM index:`L[n]` WHERE key >= 0")).isEqualTo(6);
  }

  private long deleted(final String statement) {
    final long[] count = new long[1];
    database.transaction(() -> {
      try (final ResultSet rs = database.command("sql", statement)) {
        count[0] = rs.next().<Number>getProperty("count").longValue();
      }
    });
    return count[0];
  }

  private int entries(final String query) {
    int found = 0;
    try (final ResultSet rs = database.query("sql", query)) {
      while (rs.hasNext()) {
        rs.next();
        found++;
      }
    }
    return found;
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
