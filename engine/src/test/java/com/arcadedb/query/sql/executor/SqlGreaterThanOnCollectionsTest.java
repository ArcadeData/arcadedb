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
import com.arcadedb.exception.TypeMismatchException;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@code >} answered false for a list or a map on its left, whatever it was compared with: the operator returned before comparing
 * anything when its left value was not a {@code Comparable}, which neither a list nor a map is, where {@code <}, {@code <=} and
 * {@code >=} compare them as ORDER BY does. So {@code a < b} was true while {@code b > a} was false, and two rows compared with
 * {@code >} answered false where the other three refuse them as the documentation says.
 */
class SqlGreaterThanOnCollectionsTest extends TestHelper {
  @Override
  protected void beginTest() {
    database.getSchema().createDocumentType("T");
    database.transaction(() -> {
      database.command("sql", "INSERT INTO T SET n = 1, l = [1, 2], m = {'a': 1}");
      database.command("sql", "INSERT INTO T SET n = 2, l = [1, 3], m = {'a': 2}");
      database.command("sql", "INSERT INTO T SET n = 3, l = [2], m = {'a': 3}");
    });
  }

  @Test
  void aListIsGreaterThanTheListsBelowItInTheOrderByOrders() {
    assertThat(rows("l > [1, 2]")).containsExactly(2, 3);
    assertThat(rows("l > [1, 3]")).containsExactly(3);
    assertThat(rows("l > [2]")).isEmpty();
    assertThat(rows("[1, 3] > l")).containsExactly(1);
    assertThat(rows("l >= [1, 3]")).containsExactly(2, 3);
  }

  @Test
  void aMapIsGreaterThanTheMapsBelowIt() {
    assertThat(rows("m > {'a': 1}")).containsExactly(2, 3);
    assertThat(rows("m > {'a': 3}")).isEmpty();
  }

  @Test
  void theFourOperatorsAgreeWithEachOtherOnEveryPair() {
    final String[] lists = { "[]", "[1]", "[1, 2]", "[1, 3]", "[2]", "[1, 2, 0]" };
    for (final String a : lists)
      for (final String b : lists) {
        final String pair = a + " vs " + b;
        assertThat(truth(a + " > " + b)).as(pair).isEqualTo(truth(b + " < " + a));
        assertThat(truth(a + " >= " + b)).as(pair).isEqualTo(truth(b + " <= " + a));
        assertThat(truth(a + " >= " + b)).as(pair).isEqualTo(truth(a + " > " + b) || truth(a + " = " + b));
        assertThat(truth(a + " <= " + b)).as(pair).isEqualTo(truth(a + " < " + b) || truth(a + " = " + b));
      }
  }

  @Test
  void twoRowsComparedWithGreaterThanAreRefusedAsWithLessThan() {
    for (final String operator : new String[] { "<", ">", "<=", ">=" })
      assertThatThrownBy(() -> database.query("sql", "SELECT FROM T WHERE $current " + operator + " (SELECT FROM T LIMIT 1)[0]").stream()
          .count()).as(operator).isInstanceOf(TypeMismatchException.class).hasMessageContaining("Cannot compare a record with a record");
  }

  private List<Integer> rows(final String condition) {
    final List<Integer> found = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", "SELECT n FROM T WHERE " + condition + " ORDER BY n")) {
      while (rs.hasNext())
        found.add(rs.next().<Integer>getProperty("n"));
    }
    return found;
  }

  private boolean truth(final String condition) {
    try (final ResultSet rs = database.query("sql", "SELECT (" + condition + ") AS v")) {
      return Boolean.TRUE.equals(rs.next().getProperty("v"));
    }
  }
}
