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
package com.arcadedb.query.sql;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.ArithmeticErrorException;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #14701: {@code <<}, {@code >>} and {@code >>>} shifted an INTEGER in 32 bits and a LONG in 64 bits, and used only the low bits of
 * the distance, so one value gave two answers. They work on the 64-bit value, whatever integer class holds it.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class SqlShiftOperatorsTest extends TestHelper {

  @Override
  protected void beginTest() {
    database.command("sql", "CREATE DOCUMENT TYPE T").close();
    for (final String property : new String[] { "b BYTE", "s SHORT", "i INTEGER", "l LONG", "i2 LONG", "l2 LONG" })
      database.command("sql", "CREATE PROPERTY T." + property).close();
  }

  @Test
  void anIntegerAndALongOfOneValueGiveOneAnswer() {
    for (final long value : new long[] { 0, 1, -1, 8, -8, 2147483647L, -2147483648L }) {
      database.transaction(() -> {
        database.command("sql", "DELETE FROM T").close();
        database.command("sql", "INSERT INTO T SET i = ?, l = ?", value, value).close();
      });
      for (final String shift : new String[] { "<< 0", "<< 1", "<< 31", ">> 0", ">> 1", ">> 31", ">> 32", ">> 63", ">> 64", ">>> 0", ">>> 1",
          ">>> 32", ">>> 63", ">>> 64" }) {
        final Result row = one("SELECT i " + shift + " AS i, l " + shift + " AS l FROM T");
        assertThat(number(row, "i")).as("%d %s", value, shift).isEqualTo(number(row, "l"));
        final Object literal = one("SELECT " + value + " " + shift + " AS v").getProperty("v");
        assertThat(((Number) literal).longValue()).as("literal %d %s", value, shift).isEqualTo(number(row, "l"));
      }
    }
  }

  @Test
  void aLeftShiftIsAProductByAPowerOfTwo() {
    assertThat(value("SELECT 2147483647 << 1 AS v")).isEqualTo(4294967294L);
    assertThat(value("SELECT 1 << 31 AS v")).isEqualTo(2147483648L);
    assertThat(value("SELECT 1 << 32 AS v")).isEqualTo(4294967296L);
    assertThat(value("SELECT 1 << 62 AS v")).isEqualTo(1L << 62);
    assertThat(value("SELECT -1 << 63 AS v")).isEqualTo(Long.MIN_VALUE);
    assertThat(value("SELECT 0 << 100 AS v")).isEqualTo(0);
    // an INTEGER as long as it fits one, as the other operators answer
    assertThat(value("SELECT 3 << 4 AS v")).isEqualTo(48);
    assertThat(value("SELECT :p << 1 AS v", Map.of("p", -2147483648))).isEqualTo(-4294967296L);
  }

  @Test
  void aRightShiftPastTheLastBitLeavesTheSign() {
    assertThat(value("SELECT 1 >> 32 AS v")).isEqualTo(0);
    assertThat(value("SELECT 5 >> 200 AS v")).isEqualTo(0);
    assertThat(value("SELECT -5 >> 200 AS v")).isEqualTo(-1);
    assertThat(value("SELECT -5 >>> 200 AS v")).isEqualTo(0);
    assertThat(value("SELECT -8 >>> 1 AS v")).isEqualTo(-8L >>> 1);
    assertThat(value("SELECT -1 >>> 63 AS v")).isEqualTo(1);
  }

  @ParameterizedTest
  @ValueSource(strings = { "4611686018427387904 << 1", "1 << 63", "1 << 64", "2 << 63", "-1 << 64", "1 << -1", "1 >> -1", "1 >>> -1" })
  void aLeftShiftThatLosesBitsAndANegativeDistanceAreRefused(final String expression) {
    assertThatThrownBy(() -> value("SELECT " + expression + " AS v")).isInstanceOf(ArithmeticErrorException.class);
  }

  @Test
  void smallIntegersNullAndFractionalOperands() {
    database.transaction(() -> database.command("sql", "INSERT INTO T SET b = 127, s = 32767").close());
    final Result row = one("SELECT b << 1 AS b, s << 17 AS s, i << 1 AS n, 1.5 << 1 AS f FROM T");
    assertThat(row.<Object>getProperty("b")).isEqualTo(254);
    assertThat(row.<Object>getProperty("s")).isEqualTo(4294836224L);
    assertThat(row.<Object>getProperty("n")).isNull();
    assertThat(row.<Object>getProperty("f")).isNull();
  }

  @Test
  void anUpdateStoresTheSameAnswer() {
    database.transaction(() -> {
      database.command("sql", "INSERT INTO T SET i = 2147483647, l = 2147483647").close();
      database.command("sql", "UPDATE T SET i2 = i << 1, l2 = l << 1").close();
    });
    final Result row = one("SELECT i2, l2 FROM T WHERE (i << 1) = (i * 2)");
    assertThat(row.<Object>getProperty("i2")).isEqualTo(4294967294L);
    assertThat(row.<Object>getProperty("l2")).isEqualTo(4294967294L);
  }

  private Result one(final String sql) {
    try (final ResultSet rs = database.query("sql", sql)) {
      return rs.next();
    }
  }

  private static long number(final Result row, final String name) {
    return row.<Number>getProperty(name).longValue();
  }

  private Object value(final String sql) {
    return one(sql).getProperty("v");
  }

  private Object value(final String sql, final Map<String, Object> params) {
    try (final ResultSet rs = database.query("sql", sql, params)) {
      return rs.next().getProperty("v");
    }
  }
}
