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
 * SPDX-FileCopyrightText: © 2021-present Arcade Data Ltd (info@arcadedata.com)
 * SPDX-License-Identifier: Apache-2.0
 */
package com.arcadedb.query.opencypher;

import com.arcadedb.TestHelper;
import com.arcadedb.exception.ArithmeticErrorException;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The numeric boundaries of {@code % / ^ + - *}, with the values Neo4j 5.26.33 answers (checked live, operands as parameters so no
 * compile-time folding is involved). Found by mutation testing: inverting the zero test of the floating-point modulo, using a floored
 * modulo, a floored division, a power that is not always a float and a power with its operands swapped each survived the whole
 * openCypher test package and changed an answer.
 */
class CypherArithmeticBoundariesTest extends TestHelper {

  @Test
  void integerModuloTakesTheSignOfTheDividend() {
    assertThat(integer("$a % $b", 7, 3)).isEqualTo(1L);
    assertThat(integer("$a % $b", -7, 3)).isEqualTo(-1L);
    assertThat(integer("$a % $b", 7, -3)).isEqualTo(1L);
    assertThat(integer("$a % $b", -7, -3)).isEqualTo(-1L);
    assertThat(integer("$a % $b", 0, 5)).isZero();
  }

  @Test
  void integerDivisionTruncatesTowardZero() {
    assertThat(integer("$a / $b", 7, 2)).isEqualTo(3L);
    assertThat(integer("$a / $b", -7, 2)).isEqualTo(-3L);
    assertThat(integer("$a / $b", 7, -2)).isEqualTo(-3L);
    assertThat(integer("$a / $b", -7, -2)).isEqualTo(3L);
  }

  @Test
  void floatingPointModuloKeepsTheSignOfTheDividendAndIsNotNaN() {
    assertThat(real("$a % $b", 7.5, 2)).isEqualTo(1.5);
    assertThat(real("$a % $b", -7.5, 2)).isEqualTo(-1.5);
    assertThat(real("$a % $b", 7.5, -2)).isEqualTo(1.5);
    assertThat(real("$a % $b", -7.5, -2)).isEqualTo(-1.5);
    assertThat(real("$a % $b", 7, 2.5)).isEqualTo(2.0);
    assertThat(real("$a % $b", 2.5, 2)).isEqualTo(0.5);
    assertThat(real("$a % $b", 7.0, 2)).isEqualTo(1.0);
    assertThat(real("$a % $b", -7.0, 2)).isEqualTo(-1.0);
  }

  @Test
  void floatingPointModuloByZeroIsNaN() {
    assertThat(real("$a % $b", 7.5, 0)).isNaN();
    assertThat(real("$a % $b", 7.5, 0.0)).isNaN();
    assertThat(real("$a % $b", 7, 0.0)).isNaN();
  }

  @Test
  void integerDivisionAndModuloByZeroAreArithmeticErrors() {
    assertThatThrownBy(() -> integer("$a / $b", 7, 0)).isInstanceOf(ArithmeticErrorException.class);
    assertThatThrownBy(() -> integer("$a % $b", 7, 0)).isInstanceOf(ArithmeticErrorException.class);
    assertThatThrownBy(() -> integer("$a % $b", 0, 0)).isInstanceOf(ArithmeticErrorException.class);
    // a positive and a negative divisor are not errors
    assertThat(integer("$a / $b", 7, -2)).isEqualTo(-3L);
    assertThat(integer("$a % $b", 7, -2)).isEqualTo(1L);
  }

  @Test
  void floatingPointDivisionByZeroIsInfinity() {
    assertThat(real("$a / $b", 7.5, 0.0)).isEqualTo(Double.POSITIVE_INFINITY);
    assertThat(real("$a / $b", -7.5, 0.0)).isEqualTo(Double.NEGATIVE_INFINITY);
    assertThat(real("$a / $b", 7, 0.0)).isEqualTo(Double.POSITIVE_INFINITY);
  }

  @Test
  void powerIsAlwaysAFloatAndTheBaseComesFirst() {
    assertThat(value("$a ^ $b", 2, 10)).isEqualTo(1024.0);
    assertThat(value("$a ^ $b", 7, 3)).isEqualTo(343.0);
    assertThat(value("$a ^ $b", 3, 2)).isEqualTo(9.0);
    assertThat(real("$a ^ $b", 2, -1)).isEqualTo(0.5);
    assertThat(real("$a ^ $b", 2, 0.5)).isEqualTo(Math.sqrt(2));
    assertThat(real("$a ^ $b", 0, 0)).isEqualTo(1.0);
    assertThat(real("$a ^ $b", 10, 20)).isEqualTo(1e20);
    assertThat(real("$a ^ $b", -7, 3)).isEqualTo(-343.0);
    assertThat(real("$a ^ $b", -8, 0.5)).isNaN();
  }

  @Test
  void integerOverflowIsAnArithmeticError() {
    assertThatThrownBy(() -> integer("$a + $b", Long.MAX_VALUE, 1)).isInstanceOf(ArithmeticErrorException.class);
    assertThatThrownBy(() -> integer("$a - $b", Long.MIN_VALUE, 1)).isInstanceOf(ArithmeticErrorException.class);
    assertThatThrownBy(() -> integer("$a * $b", Long.MAX_VALUE, 2)).isInstanceOf(ArithmeticErrorException.class);
    assertThat(integer("$a + $b", Long.MAX_VALUE, 0)).isEqualTo(Long.MAX_VALUE);
    assertThat(integer("$a * $b", 3037000499L, 3037000499L)).isEqualTo(3037000499L * 3037000499L);
  }

  private Object value(final String expression, final Number a, final Number b) {
    try (final ResultSet rs = database.query("opencypher", "RETURN " + expression + " AS v", Map.of("a", a, "b", b))) {
      return rs.next().getProperty("v");
    }
  }

  private long integer(final String expression, final long a, final long b) {
    return ((Number) value(expression, a, b)).longValue();
  }

  private double real(final String expression, final Number a, final Number b) {
    return ((Number) value(expression, a, b)).doubleValue();
  }
}
