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

import com.arcadedb.query.sql.executor.SQLMethod;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.math.BigInteger;

import static org.assertj.core.api.Assertions.assertThat;

class SQLMethodAsBooleanTest {
  private SQLMethod method;

  @BeforeEach
  void setUp() {
    method = new SQLMethodAsBoolean();
  }

  @Test
  void nulIsReturnedAsNull() {
    final Object result = method.execute(null, null, null, null);
    assertThat(result).isNull();
  }

  @Test
  void booleanReturnedAsBoolean() {
    Object result = method.execute(Boolean.TRUE, null, null, null);
    assertThat(result).isInstanceOf(Boolean.class);
    assertThat(result).isEqualTo(Boolean.TRUE);

    result = method.execute(Boolean.FALSE, null, null, null);
    assertThat(result).isInstanceOf(Boolean.class);
    assertThat(result).isEqualTo(Boolean.FALSE);

    //literal
    result = method.execute(true, null, null, null);
    assertThat(result).isInstanceOf(Boolean.class);
    assertThat(result).isEqualTo(Boolean.TRUE);

    result = method.execute(false, null, null, null);
    assertThat(result).isInstanceOf(Boolean.class);
    assertThat(result).isEqualTo(Boolean.FALSE);
  }

  @Test
  void stringReturnedAsBoolean() {
    Object result = method.execute("true", null, null, null);
    assertThat(result).isInstanceOf(Boolean.class);
    assertThat(result).isEqualTo(Boolean.TRUE);

    result = method.execute("false", null, null, null);
    assertThat(result).isInstanceOf(Boolean.class);
    assertThat(result).isEqualTo(Boolean.FALSE);
  }

  @Test
  void numberNotEqualsToZeroReturnedAsTrue() {
    Object result = method.execute(10, null, null, null);
    assertThat(result).isInstanceOf(Boolean.class);
    assertThat(result).isEqualTo(Boolean.TRUE);

    result = method.execute(-10, null, null, null);
    assertThat(result).isInstanceOf(Boolean.class);
    assertThat(result).isEqualTo(Boolean.TRUE);
  }

  @Test
  void numberEqualsToZeroReturnedAsFalse() {
    final Object result = method.execute(0, null, null, null);
    assertThat(result).isInstanceOf(Boolean.class);
    assertThat(result).isEqualTo(Boolean.FALSE);
  }

  /**
   * 0 is false and every other number true: intValue() kept only the low 32 bits of a LONG or a BigInteger and truncated
   * the fraction of a DOUBLE, so 0.5, 4294967296 and Long.MIN_VALUE answered false (issue #15241).
   */
  @Test
  void nonZeroNumberIsTrueWhateverItsLow32BitsOrIntegralPart() {
    final Object[] nonZero = { 1, 2, 1e10, 0.5d, -0.5d, 0.5f, 4294967296L, BigInteger.ONE.shiftLeft(32), Long.MIN_VALUE,
        new BigDecimal("0.001"), Double.MIN_VALUE };
    for (final Object value : nonZero)
      assertThat(method.execute(value, null, null, null)).as("asBoolean() of %s (%s)", value, value.getClass().getSimpleName())
          .isEqualTo(Boolean.TRUE);

    final Object[] zero = { 0, 0L, 0d, -0d, 0f, (short) 0, (byte) 0, BigInteger.ZERO, new BigDecimal("0.000"), Double.NaN };
    for (final Object value : zero)
      assertThat(method.execute(value, null, null, null)).as("asBoolean() of %s (%s)", value, value.getClass().getSimpleName())
          .isEqualTo(Boolean.FALSE);
  }

  /**
   * asBoolean() and convert('BOOLEAN') read a number by the same rule (issue #15241, the rule of #9027).
   */
  @Test
  void numberAnswersAsConvertToBoolean() {
    final Object[] values = { 1, 2, 1e10, 0, 0.5d, -0.5d, 4294967296L, BigInteger.ONE.shiftLeft(32), Long.MIN_VALUE, 0L, 0d,
        BigInteger.ZERO, new BigDecimal("0.5"), Float.NaN, Double.NaN };
    for (final Object value : values)
      assertThat(method.execute(value, null, null, null)).as("asBoolean() of %s (%s)", value, value.getClass().getSimpleName())
          .isEqualTo(Type.convert(null, value, Boolean.class));
  }
}
