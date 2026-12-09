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
package com.arcadedb.query.sql.method.conversion;

import com.arcadedb.TestHelper;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A number outside the range of {@code asInteger()}, {@code asShort()}, {@code asByte()} and {@code asLong()} answers {@code null}, as
 * {@code convert()} of the same type does (#13029) and as the same number spelled as a string does. Regression for #13933: the four
 * methods answered the low bits of the number ({@code 3000000000.asInteger()} was {@code -1294967296}, {@code 300.asByte()} was
 * {@code 44}, {@code 2^64+1 .asLong()} was {@code 1}) or saturated a double ({@code 1e300.asLong()} was {@code Long.MAX_VALUE}), where a
 * declared property refuses the value.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class IntegralConversionRangeTest extends TestHelper {

  /** The four methods of the report, the type {@code convert()} spells for each and the range of that type. */
  enum Target {
    INTEGER("asInteger", Type.INTEGER, Integer.MIN_VALUE, Integer.MAX_VALUE),
    SHORT("asShort", Type.SHORT, Short.MIN_VALUE, Short.MAX_VALUE),
    BYTE("asByte", Type.BYTE, Byte.MIN_VALUE, Byte.MAX_VALUE),
    LONG("asLong", Type.LONG, Long.MIN_VALUE, Long.MAX_VALUE);

    final String method;
    final Type   type;
    final long   min;
    final long   max;

    Target(final String method, final Type type, final long min, final long max) {
      this.method = method;
      this.type = type;
      this.min = min;
      this.max = max;
    }

    /** What the method answers for a number: the value cut to the integral part when it is in range, {@code null} when it is not. */
    Object expected(final Object receiver) {
      final BigDecimal exact = exactValue(receiver);
      if (exact == null)
        return null;
      final BigInteger integral = exact.toBigInteger();
      if (integral.compareTo(BigInteger.valueOf(min)) < 0 || integral.compareTo(BigInteger.valueOf(max)) > 0)
        return null;
      return switch (this) {
        case INTEGER -> integral.intValueExact();
        case SHORT -> integral.shortValueExact();
        case BYTE -> integral.byteValueExact();
        case LONG -> integral.longValueExact();
      };
    }

    /** The receivers that tell a wrapped answer from a right one: the edges of the range, far beyond it and the numbers with no value. */
    List<Object> receivers() {
      final List<Object> receivers = new ArrayList<>();
      // inside the range, whatever the Java class carrying the number
      for (final int value : new int[] { 0, 1, -1, 42, 100, -100 }) {
        receivers.add(value);
        receivers.add((long) value);
        receivers.add(BigInteger.valueOf(value));
        receivers.add(new BigDecimal(value));
        receivers.add((double) value);
        receivers.add((float) value);
      }
      // the fraction is dropped, as it always was
      receivers.add(3.9d);
      receivers.add(-3.9d);
      receivers.add(new BigDecimal("7.5"));

      // the first value inside and the first value outside each end of the range
      for (final BigInteger edge : new BigInteger[] { BigInteger.valueOf(min), BigInteger.valueOf(max), BigInteger.valueOf(min).subtract(BigInteger.ONE),
          BigInteger.valueOf(max).add(BigInteger.ONE) }) {
        if (edge.bitLength() < 64)
          receivers.add(edge.longValueExact());
        receivers.add(edge);
        receivers.add(new BigDecimal(edge));
        receivers.add(edge.doubleValue());
      }

      // far outside it, where the low bits are a different number and a double saturates
      receivers.add(Long.MAX_VALUE);
      receivers.add(Long.MIN_VALUE);
      receivers.add(3000000000L);
      receivers.add(-3000000000L);
      receivers.add(40000);
      receivers.add(300);
      receivers.add(-300);
      receivers.add(new BigInteger("18446744073709551617"));
      receivers.add(new BigInteger("-18446744073709551617"));
      receivers.add(new BigDecimal("1E+30"));
      receivers.add(1.0E300d);
      receivers.add(-1.0E300d);
      receivers.add(1.0E30f);

      // no value at all
      receivers.add(Double.NaN);
      receivers.add(Float.NaN);
      receivers.add(Double.POSITIVE_INFINITY);
      receivers.add(Double.NEGATIVE_INFINITY);
      receivers.add(Float.POSITIVE_INFINITY);
      return receivers;
    }
  }

  // Regression: #13933
  @ParameterizedTest
  @EnumSource(Target.class)
  void theMethodAnswersWhatConvertAnswersForEveryReceiver(final Target target) {
    int answered = 0;
    int refused = 0;
    for (final Object receiver : target.receivers()) {
      final Object expected = target.expected(receiver);
      final String what = target.method + "() of " + receiver + " (" + receiver.getClass().getSimpleName() + ")";

      final Object viaMethod = scalar("SELECT ?." + target.method + "() AS v", receiver);
      final Object viaConvert = scalar("SELECT ?.convert('" + target.type.name() + "') AS v", receiver);

      assertThat(viaMethod).as(what).isEqualTo(expected);
      assertThat(viaMethod).as(what + " against convert('" + target.type.name() + "')").isEqualTo(viaConvert);

      if (expected == null)
        refused++;
      else
        answered++;
    }
    // the census reaches both outcomes, or the equality above says nothing
    assertThat(answered).as("receivers the type holds").isGreaterThan(20);
    assertThat(refused).as("receivers beyond the type").isGreaterThan(10);
  }

  // Regression: #13933
  @Test
  void theReceiversOfTheReport() {
    assertThat(scalar("SELECT ?.asInteger() AS v", 3000000000L)).isNull();
    assertThat(scalar("SELECT ?.asShort() AS v", 40000)).isNull();
    assertThat(scalar("SELECT ?.asByte() AS v", 300)).isNull();
    assertThat(scalar("SELECT ?.asLong() AS v", new BigInteger("18446744073709551617"))).isNull();
    assertThat(scalar("SELECT ?.asLong() AS v", 1.0E300d)).isNull();

    // the string spelling of the same number and the number agree
    assertThat(scalar("SELECT ?.asInteger() AS v", "3000000000")).isNull();
    assertThat(scalar("SELECT ?.asInteger() AS v", 3000000000L)).isNull();
  }

  @Test
  void aNumberInsideTheRangeKeepsItsClass() {
    assertThat(scalar("SELECT ?.asInteger() AS v", 7L)).isEqualTo(7).isInstanceOf(Integer.class);
    assertThat(scalar("SELECT ?.asShort() AS v", 7)).isEqualTo((short) 7).isInstanceOf(Short.class);
    assertThat(scalar("SELECT ?.asByte() AS v", 7)).isEqualTo((byte) 7).isInstanceOf(Byte.class);
    assertThat(scalar("SELECT ?.asLong() AS v", 7)).isEqualTo(7L).isInstanceOf(Long.class);
    assertThat(scalar("SELECT ?.asLong() AS v", Long.MAX_VALUE)).isEqualTo(Long.MAX_VALUE);
    assertThat(scalar("SELECT ?.asLong() AS v", Long.MIN_VALUE)).isEqualTo(Long.MIN_VALUE);
  }

  // Regression: #13933
  @Test
  void aValueThePropertyRefusesIsNotStoredAsAnotherNumber() {
    database.getSchema().createDocumentType("T13933").createProperty("i", Type.INTEGER);

    // the property itself refuses the number...
    assertThatThrownBy(
        () -> database.transaction(() -> database.command("sql", "INSERT INTO T13933 SET id = 1, i = ?", 3000000000L))).isInstanceOf(
        RuntimeException.class);

    // ...and the method no longer turns it into a number the property takes
    database.transaction(() -> database.command("sql", "INSERT INTO T13933 SET id = 2, i = ?.asInteger()", 3000000000L));
    database.transaction(() -> database.command("sql", "INSERT INTO T13933 SET id = 3, i = ?.asInteger()", 12345L));

    try (final ResultSet rs = database.query("sql", "SELECT id, i FROM T13933 ORDER BY id")) {
      final Result stored = rs.next();
      assertThat((Object) stored.getProperty("id")).isEqualTo(2);
      assertThat((Object) stored.getProperty("i")).as("the out of range number is not stored as its low bits").isNull();
      final Result kept = rs.next();
      assertThat((Object) kept.getProperty("id")).isEqualTo(3);
      assertThat((Object) kept.getProperty("i")).isEqualTo(12345);
      assertThat(rs.hasNext()).isFalse();
    }
  }

  private Object scalar(final String sql, final Object... parameters) {
    try (final ResultSet rs = database.query("sql", sql, parameters)) {
      final Result row = rs.next();
      return row.getProperty("v");
    }
  }

  /** The number as the exact decimal it holds, {@code null} for the ones with no value (NaN, the infinities). */
  private static BigDecimal exactValue(final Object number) {
    if (number instanceof BigDecimal decimal)
      return decimal;
    if (number instanceof BigInteger integer)
      return new BigDecimal(integer);
    if (number instanceof Double value)
      return value.isNaN() || value.isInfinite() ? null : new BigDecimal(value);
    if (number instanceof Float value)
      return value.isNaN() || value.isInfinite() ? null : new BigDecimal(value.doubleValue());
    return BigDecimal.valueOf(((Number) number).longValue());
  }
}
