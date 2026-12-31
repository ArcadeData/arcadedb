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
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied, see the License for the specific language governing permissions and
 * limitations under the License.
 *
 * SPDX-FileCopyrightText: 2021-present Arcade Data Ltd (info@arcadedata.com)
 * SPDX-License-Identifier: Apache-2.0
 */
package com.arcadedb.function.sql;

import com.arcadedb.TestHelper;
import com.arcadedb.function.sql.misc.SQLStaticReflectiveFunction;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The {@code math_*} functions call the static methods of {@link Math} and pick the overload that fits the arguments. An INTEGER or a
 * LONG used to fit the {@code float} overload first, which keeps 24 bits: {@code math_round(123456789)} answered 123456792,
 * {@code math_round(1700000000000)} answered 2147483647 (the saturated int of {@code Math.round(float)}), and {@code math_ulp},
 * {@code math_nextUp}, {@code math_nextDown}, {@code math_scalb}, {@code math_copySign}, {@code math_fma} and
 * {@code math_nextAfter} computed in float precision. An integral argument now takes the double overload, as a DOUBLE one does,
 * and still reaches a float-only method (a class registered by reflection may have no double overload).
 */
class SQLStaticReflectiveIntegralArgumentTest extends TestHelper {

  private Object value(final String sql) {
    return value(sql, Map.of());
  }

  private Object value(final String sql, final Map<String, Object> params) {
    try (final ResultSet rs = database.query("sql", sql, params)) {
      return rs.next().getProperty("v");
    }
  }

  @Test
  void roundOfAnIntegerBeyondTwentyFourBitsIsTheInteger() {
    assertThat(((Number) value("select math_round(123456789) as v")).longValue()).isEqualTo(123456789L);
    assertThat(((Number) value("select math_round(-123456789) as v")).longValue()).isEqualTo(-123456789L);
    assertThat(((Number) value("select math_round(16777217) as v")).longValue()).isEqualTo(16777217L);
    assertThat(((Number) value("select math_round(2147483647) as v")).longValue()).isEqualTo(2147483647L);
  }

  @Test
  void roundOfALongBeyondTheIntRangeIsNotTheSaturatedInt() {
    assertThat(((Number) value("select math_round(1700000000000) as v")).longValue()).isEqualTo(1700000000000L);
    assertThat(((Number) value("select math_round(-1700000000000) as v")).longValue()).isEqualTo(-1700000000000L);
  }

  @Test
  void roundOfStoredIntegerAndLongProperties() {
    database.getSchema().createDocumentType("T");
    database.getSchema().getType("T").createProperty("i", Type.INTEGER);
    database.getSchema().getType("T").createProperty("n", Type.LONG);
    database.transaction(() -> database.newDocument("T").set("i", 123456789).set("n", 1700000000000L).save());

    try (final ResultSet rs = database.query("sql", "select math_round(i) as a, math_round(n) as b from T")) {
      final Result row = rs.next();
      assertThat(((Number) row.getProperty("a")).longValue()).isEqualTo(123456789L);
      assertThat(((Number) row.getProperty("b")).longValue()).isEqualTo(1700000000000L);
    }
  }

  @Test
  void roundOfADoubleIsUnchanged() {
    assertThat(value("select math_round(2.5) as v")).isEqualTo(3L);
    assertThat(value("select math_round(-2.5) as v")).isEqualTo(-2L);
    assertThat(value("select math_round(123456789.4) as v")).isEqualTo(123456789L);
  }

  @Test
  void floatSensitiveFunctionsOfAnIntegerComputeInDoublePrecision() {
    assertThat(value("select math_ulp(5) as v")).isEqualTo(Math.ulp(5.0));
    assertThat(value("select math_nextUp(123456789) as v")).isEqualTo(Math.nextUp(123456789.0));
    assertThat(value("select math_nextDown(123456789) as v")).isEqualTo(Math.nextDown(123456789.0));
    assertThat(value("select math_scalb(123456789, 1) as v")).isEqualTo(Math.scalb(123456789.0, 1));
    assertThat(value("select math_copySign(123456789, -1) as v")).isEqualTo(Math.copySign(123456789.0, -1.0));
    assertThat(value("select math_fma(123456789, 1, 0) as v")).isEqualTo(Math.fma(123456789.0, 1.0, 0.0));
    assertThat(value("select math_nextAfter(123456789, 1e18) as v")).isEqualTo(Math.nextAfter(123456789.0, 1e18));
    assertThat(value("select math_ulp(9007199254740993) as v")).isEqualTo(Math.ulp(9007199254740993.0));
  }

  @Test
  void aFloatArgumentStillTakesTheFloatOverload() {
    assertThat(value("select math_ulp(:f) as v", Map.of("f", 1.0f))).isEqualTo(Math.ulp(1.0f));
    assertThat(value("select math_nextUp(:f) as v", Map.of("f", 1.0f))).isEqualTo(Math.nextUp(1.0f));
  }

  @Test
  void overloadsThatTakeIntegersExactlyAreUnchanged() {
    assertThat(value("select math_abs(-5) as v")).isEqualTo(5);
    assertThat(value("select math_abs(-4294967296) as v")).isEqualTo(4294967296L);
    assertThat(value("select math_max(3, 7) as v")).isEqualTo(7);
    assertThat(value("select math_max(3000000000, 7) as v")).isEqualTo(3000000000L);
    assertThat(value("select math_floorDiv(7, 2) as v")).isEqualTo(3);
  }

  @Test
  void signumOfAnIntegerIsTheDoubleOverload() {
    assertThat(value("select math_signum(-5) as v")).isEqualTo(-1.0d);
    assertThat(value("select math_signum(1700000000000) as v")).isEqualTo(1.0d);
  }

  @Test
  void anIntegralArgumentStillReachesAMethodThatOnlyTakesAFloat() throws Exception {
    // a static method registered through SQLFunctionReflectionFactory.register may have no double overload: the float one
    // must keep answering an INTEGER or a LONG, as it did before the double overload was preferred
    final SQLStaticReflectiveFunction floatOnly = new SQLStaticReflectiveFunction("test_half",
        FloatTargets.class.getMethod("half", float.class));

    assertThat(floatOnly.execute(null, null, null, new Object[] { 5 }, null)).isEqualTo(2.5f);
    assertThat(floatOnly.execute(null, null, null, new Object[] { 8L }, null)).isEqualTo(4.0f);
  }

  @Test
  void theDoubleOverloadWinsOverTheFloatOneWhicheverOrderTheyAreDeclaredIn() throws Exception {
    final SQLStaticReflectiveFunction both = new SQLStaticReflectiveFunction("test_which",
        FloatTargets.class.getMethod("which", float.class), FloatTargets.class.getMethod("which", double.class));

    assertThat(both.execute(null, null, null, new Object[] { 5 }, null)).isEqualTo("double");
    assertThat(both.execute(null, null, null, new Object[] { 5L }, null)).isEqualTo("double");
    assertThat(both.execute(null, null, null, new Object[] { 5.0f }, null)).isEqualTo("float");
  }

  /** Static methods a reflective function is built over directly, so the shared function registry stays untouched. */
  public static class FloatTargets {
    public static float half(final float value) {
      return value / 2;
    }

    public static String which(final float value) {
      return "float";
    }

    public static String which(final double value) {
      return "double";
    }
  }
}
