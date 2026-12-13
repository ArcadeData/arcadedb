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
package com.arcadedb.schema;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Where {@link Type#numbersEqual} stops reading a DOUBLE/BigDecimal pair as loose as the double's ulp (issue #8882) and
 * starts comparing it exactly (issue #8872): past 17 significant digits, counted without trailing zeros, as the SQL parser
 * counts them when it decides whether a literal is a double.
 */
class DoubleDecimalEqualityBoundaryTest {

  @Test
  void seventeenDigitsReadAsTheDoubleTheyNarrowTo() {
    assertThat(Type.numbersEqual(0.1d, new BigDecimal("0.10000000000000001"))).isTrue();
    assertThat(Type.numbersEqual(new BigDecimal("0.10000000000000001"), 0.1d)).isTrue();
  }

  @Test
  void eighteenDigitsAreComparedExactly() {
    assertThat(Type.numbersEqual(0.1d, new BigDecimal("0.100000000000000006"))).isFalse();
    assertThat(Type.numbersEqual(new BigDecimal("0.100000000000000006"), 0.1d)).isFalse();
    // the exact binary expansion of the stored double still equals it
    assertThat(Type.numbersEqual(0.1d, new BigDecimal(0.1d))).isTrue();
  }

  @Test
  void trailingZerosAreNotSignificantDigits() {
    // 18 digits as written, one significant: the same 0.1 a double holds
    assertThat(Type.numbersEqual(0.1d, new BigDecimal("0.100000000000000000"))).isTrue();
    assertThat(Type.numbersEqual(new BigDecimal("0.100000000000000000"), 0.1d)).isTrue();
    assertThat(Type.numbersEqual(12.0d, new BigDecimal("12.0000000000000000000"))).isTrue();
    assertThat(Type.numbersEqual(1e20d, new BigDecimal("100000000000000000000"))).isTrue();
  }

  @Test
  void aNonFiniteDoubleNeverEqualsADecimal() {
    for (final double d : new double[] { Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY }) {
      assertThat(Type.numbersEqual(d, new BigDecimal("1"))).as("%s", d).isFalse();
      assertThat(Type.numbersEqual(new BigDecimal("0.100000000000000006"), d)).as("%s", d).isFalse();
    }
  }

  /** The ordering operators and BETWEEN leave a pair alone that equality calls equal (issue #14700), on either side. */
  @Test
  void equalsLooserThanOrderIsTheLooseEqualityTheOrderingContradicts() {
    final BigDecimal narrowing = new BigDecimal("0.10000000000000001");
    assertThat(Type.equalsLooserThanOrder(0.1d, narrowing)).isTrue();
    assertThat(Type.equalsLooserThanOrder(narrowing, 0.1d)).isTrue();
    // the decimal 0.1 is the shortest spelling of the double: equal by the narrowing, as the order reads it too
    assertThat(Type.equalsLooserThanOrder(0.1d, new BigDecimal("0.1"))).isTrue();
    // 0.1 written with 18 digits is compared exactly, and the order strips its trailing zeros: equal there, so nothing is loosened
    assertThat(Type.equalsLooserThanOrder(0.1d, new BigDecimal("0.100000000000000000"))).isFalse();
    // 18 digits are compared exactly by both
    assertThat(Type.equalsLooserThanOrder(0.1d, new BigDecimal("0.100000000000000006"))).isFalse();
    // the exact binary expansion of the double equals it, while its shortest spelling orders it below the double
    assertThat(Type.equalsLooserThanOrder(0.1d, new BigDecimal(0.1d))).isTrue();
    // a FLOAT against the double or the decimal it narrows to
    assertThat(Type.equalsLooserThanOrder(0.1f, 0.1d)).isTrue();
    assertThat(Type.equalsLooserThanOrder(new BigDecimal("0.10000000001"), 0.1f)).isTrue();
    // a pair numbersEqual does not loosen
    assertThat(Type.equalsLooserThanOrder(1, new BigDecimal("1"))).isFalse();
    assertThat(Type.equalsLooserThanOrder(0.3d, new BigDecimal("0.2999999999999999"))).isFalse();
    assertThat(Type.equalsLooserThanOrder(Double.NaN, new BigDecimal("1"))).isFalse();
    assertThat(Type.equalsLooserThanOrder(new BigDecimal("1"), Double.POSITIVE_INFINITY)).isFalse();
  }
}
