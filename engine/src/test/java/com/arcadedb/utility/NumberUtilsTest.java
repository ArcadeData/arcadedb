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
package com.arcadedb.utility;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class NumberUtilsTest {

  @Test
  void parsePositiveIntegerWithValidNumber() {
    assertThat(NumberUtils.parsePositiveInteger("123")).isEqualTo(123);
    assertThat(NumberUtils.parsePositiveInteger("0")).isEqualTo(0);
    assertThat(NumberUtils.parsePositiveInteger("999999")).isEqualTo(999999);
  }

  @Test
  void parsePositiveIntegerWithNegativeNumberReturnsNull() {
    // parsePositiveInteger returns null for non-digit chars (including minus sign)
    assertThat(NumberUtils.parsePositiveInteger("-1")).isNull();
  }

  @Test
  void parsePositiveIntegerWithInvalidStringReturnsNull() {
    // parsePositiveInteger returns null for invalid strings
    assertThat(NumberUtils.parsePositiveInteger("abc")).isNull();
  }

  @Test
  void parsePositiveIntegerWithEmptyStringThrows() {
    // Empty string: loop doesn't run (no chars), then Integer.parseInt("") throws NumberFormatException
    assertThatThrownBy(() -> NumberUtils.parsePositiveInteger(""))
        .isInstanceOf(NumberFormatException.class);
  }

  @Test
  void parsePositiveIntegerWithWhitespaceReturnsNull() {
    // Whitespace is not a digit, so returns null
    assertThat(NumberUtils.parsePositiveInteger(" ")).isNull();
  }

  @Test
  void isIntegerNumberWithValidInteger() {
    assertThat(NumberUtils.isIntegerNumber("123")).isTrue();
    assertThat(NumberUtils.isIntegerNumber("-456")).isTrue();
    assertThat(NumberUtils.isIntegerNumber("+789")).isTrue();
    assertThat(NumberUtils.isIntegerNumber("0")).isTrue();
  }

  @Test
  void isIntegerNumberWithInvalidInput() {
    assertThat(NumberUtils.isIntegerNumber("abc")).isFalse();
    assertThat(NumberUtils.isIntegerNumber("12.34")).isFalse();
    // Empty string returns true (no invalid characters to check)
    assertThat(NumberUtils.isIntegerNumber("")).isTrue();
  }

  @Test
  void isIntegerNumberWithSpaces() {
    // Spaces are invalid characters
    assertThat(NumberUtils.isIntegerNumber(" ")).isFalse();
    assertThat(NumberUtils.isIntegerNumber(" 123 ")).isFalse();
  }

  @Test
  void parsePositiveIntegerWithLeadingZeros() {
    assertThat(NumberUtils.parsePositiveInteger("007")).isEqualTo(7);
    assertThat(NumberUtils.parsePositiveInteger("00123")).isEqualTo(123);
  }

  @Test
  void parsePositiveIntegerWithMaxValue() {
    assertThat(NumberUtils.parsePositiveInteger(String.valueOf(Integer.MAX_VALUE)))
        .isEqualTo(Integer.MAX_VALUE);
  }

  @Test
  void saturateToIntWithValueInRangeIsUnchanged() {
    assertThat(NumberUtils.saturateToInt(42)).isEqualTo(42);
    assertThat(NumberUtils.saturateToInt(-42)).isEqualTo(-42);
    assertThat(NumberUtils.saturateToInt(0)).isEqualTo(0);
    assertThat(NumberUtils.saturateToInt(Integer.MAX_VALUE)).isEqualTo(Integer.MAX_VALUE);
    assertThat(NumberUtils.saturateToInt(Integer.MIN_VALUE)).isEqualTo(Integer.MIN_VALUE);
  }

  @Test
  void saturateToIntWithLongBeyondIntRangeSaturates() {
    // Issue #5919 - Site A: a Long above Integer.MAX_VALUE (e.g. LIMIT 2147483648) must not wrap
    // to a negative int via a plain narrowing cast.
    assertThat(NumberUtils.saturateToInt(Integer.MAX_VALUE + 1L)).isEqualTo(Integer.MAX_VALUE);
    assertThat(NumberUtils.saturateToInt(Long.MAX_VALUE)).isEqualTo(Integer.MAX_VALUE);
    assertThat(NumberUtils.saturateToInt(Integer.MIN_VALUE - 1L)).isEqualTo(Integer.MIN_VALUE);
    assertThat(NumberUtils.saturateToInt(Long.MIN_VALUE)).isEqualTo(Integer.MIN_VALUE);
  }

  @Test
  void saturateToIntWithBigIntegerBeyondLongRangeSaturates() {
    // PR #5921 review: Number.longValue() on a BigInteger far outside the Long range is
    // documented as lossy in an unspecified way (it can even flip sign), so a BigInteger bind
    // param needs its own magnitude check instead of going through longValue() first.
    final BigInteger huge = BigInteger.valueOf(Long.MAX_VALUE).multiply(BigInteger.TEN);
    assertThat(NumberUtils.saturateToInt(huge)).isEqualTo(Integer.MAX_VALUE);

    final BigInteger hugeNegative = BigInteger.valueOf(Long.MIN_VALUE).multiply(BigInteger.TEN);
    assertThat(NumberUtils.saturateToInt(hugeNegative)).isEqualTo(Integer.MIN_VALUE);

    assertThat(NumberUtils.saturateToInt(BigInteger.valueOf(7))).isEqualTo(7);
  }

  @Test
  void saturateToIntWithBigDecimalBeyondLongRangeSaturates() {
    final BigDecimal huge = BigDecimal.valueOf(Long.MAX_VALUE).multiply(BigDecimal.TEN);
    assertThat(NumberUtils.saturateToInt(huge)).isEqualTo(Integer.MAX_VALUE);

    final BigDecimal hugeNegative = BigDecimal.valueOf(Long.MIN_VALUE).multiply(BigDecimal.TEN);
    assertThat(NumberUtils.saturateToInt(hugeNegative)).isEqualTo(Integer.MIN_VALUE);

    assertThat(NumberUtils.saturateToInt(BigDecimal.valueOf(7))).isEqualTo(7);
  }

  @Test
  void toIntExactWithValueInRangeIsUnchanged() {
    assertThat(NumberUtils.toIntExact(42)).isEqualTo(42);
    assertThat(NumberUtils.toIntExact(-42)).isEqualTo(-42);
    assertThat(NumberUtils.toIntExact(Integer.MAX_VALUE)).isEqualTo(Integer.MAX_VALUE);
    assertThat(NumberUtils.toIntExact(Integer.MIN_VALUE)).isEqualTo(Integer.MIN_VALUE);
  }

  @Test
  void toIntExactWithLongBeyondIntRangeThrows() {
    // Issue #5924 - algorithm tuning knobs (iteration counts, embedding dimensions, ...) must fail
    // loudly on overflow rather than saturate/wrap into a plausible-looking value that silently
    // drives a degenerate computation.
    assertThatThrownBy(() -> NumberUtils.toIntExact(Integer.MAX_VALUE + 1L))
        .isInstanceOf(ArithmeticException.class);
    assertThatThrownBy(() -> NumberUtils.toIntExact(Long.MIN_VALUE))
        .isInstanceOf(ArithmeticException.class);
  }

  @Test
  void toIntExactWithBigIntegerBeyondLongRangeThrows() {
    final BigInteger huge = BigInteger.valueOf(Long.MAX_VALUE).multiply(BigInteger.TEN);
    assertThatThrownBy(() -> NumberUtils.toIntExact(huge)).isInstanceOf(ArithmeticException.class);
    assertThat(NumberUtils.toIntExact(BigInteger.valueOf(7))).isEqualTo(7);
  }

  @Test
  void toIntExactWithBigDecimalBeyondLongRangeThrows() {
    final BigDecimal huge = BigDecimal.valueOf(Long.MAX_VALUE).multiply(BigDecimal.TEN);
    assertThatThrownBy(() -> NumberUtils.toIntExact(huge)).isInstanceOf(ArithmeticException.class);
    assertThat(NumberUtils.toIntExact(BigDecimal.valueOf(7))).isEqualTo(7);
  }

  /**
   * Issue #11022: toLongWhole/toIntWhole are the authority every strict argument helper delegates to, and no census of narrowing
   * instructions can see a whole-number check deleted around a cast it keeps. What each one answers is pinned here, for every
   * kind of Number, rather than through the few functions a behavioural test happens to call.
   */
  @Test
  void toLongWholeAcceptsEveryWholeNumberOfEveryKind() {
    assertThat(NumberUtils.toLongWhole(7)).isEqualTo(7L);
    assertThat(NumberUtils.toLongWhole(Long.MAX_VALUE)).isEqualTo(Long.MAX_VALUE);
    assertThat(NumberUtils.toLongWhole(Long.MIN_VALUE)).isEqualTo(Long.MIN_VALUE);
    assertThat(NumberUtils.toLongWhole((short) -3)).isEqualTo(-3L);
    assertThat(NumberUtils.toLongWhole((byte) 4)).isEqualTo(4L);
    assertThat(NumberUtils.toLongWhole(2.0)).isEqualTo(2L);
    assertThat(NumberUtils.toLongWhole(-2.0f)).isEqualTo(-2L);
    assertThat(NumberUtils.toLongWhole(-0x1p63)).isEqualTo(Long.MIN_VALUE);
    assertThat(NumberUtils.toLongWhole(new BigDecimal("2.000"))).isEqualTo(2L);
    assertThat(NumberUtils.toLongWhole(BigInteger.valueOf(Long.MAX_VALUE))).isEqualTo(Long.MAX_VALUE);
    assertThat(NumberUtils.toLongWhole(new AtomicLong(9))).isEqualTo(9L);
  }

  @Test
  void toLongWholeRefusesAFractionANonFiniteValueAndAMagnitudePastTheLongRange() {
    for (final Number refused : new Number[] { 2.5, -0.5, 2.5f, Double.NaN, Double.POSITIVE_INFINITY, Float.NEGATIVE_INFINITY, 0x1p63,
        1e19, new BigDecimal("2.5"), BigInteger.valueOf(Long.MAX_VALUE).add(BigInteger.ONE),
        new BigDecimal(BigInteger.valueOf(Long.MIN_VALUE).subtract(BigInteger.ONE)) })
      assertThatThrownBy(() -> NumberUtils.toLongWhole(refused)).as("%s (%s)", refused, refused.getClass().getSimpleName())
          .isInstanceOf(ArithmeticException.class);
  }

  @Test
  void toIntWholeAcceptsAWholeNumberInTheIntRangeAndRefusesTheRest() {
    assertThat(NumberUtils.toIntWhole(7L)).isEqualTo(7);
    assertThat(NumberUtils.toIntWhole(7.0)).isEqualTo(7);
    assertThat(NumberUtils.toIntWhole((long) Integer.MAX_VALUE)).isEqualTo(Integer.MAX_VALUE);
    assertThat(NumberUtils.toIntWhole((long) Integer.MIN_VALUE)).isEqualTo(Integer.MIN_VALUE);
    assertThat(NumberUtils.toIntWhole(new BigDecimal("-12.00"))).isEqualTo(-12);

    // past the int range: 3000000000 and 2^32 + 1 are what Number.intValue() wraps to a negative int and to 1
    for (final Number refused : new Number[] { 3_000_000_000L, 4_294_967_297L, Integer.MIN_VALUE - 1L, 3e9, 2.5, Double.NaN,
        BigInteger.valueOf(Integer.MAX_VALUE + 1L) })
      assertThatThrownBy(() -> NumberUtils.toIntWhole(refused)).as("%s (%s)", refused, refused.getClass().getSimpleName())
          .isInstanceOf(ArithmeticException.class);
  }

  /**
   * Issue #13596: the whole-number counterpart of {@link NumberUtils#saturateToIntOrNull(Object)} saturates a whole number past
   * the int range like it, but answers null for a fraction instead of truncating it (2.5 read as 2, -0.5 as 0).
   */
  @Test
  void saturateWholeToIntOrNullSaturatesAWholeNumberAndRefusesAFraction() {
    assertThat(NumberUtils.saturateWholeToIntOrNull(7)).isEqualTo(7);
    assertThat(NumberUtils.saturateWholeToIntOrNull(-7L)).isEqualTo(-7);
    assertThat(NumberUtils.saturateWholeToIntOrNull((short) 3)).isEqualTo(3);
    assertThat(NumberUtils.saturateWholeToIntOrNull(2.0)).isEqualTo(2);
    assertThat(NumberUtils.saturateWholeToIntOrNull(-2.0f)).isEqualTo(-2);
    assertThat(NumberUtils.saturateWholeToIntOrNull(-0.0)).isEqualTo(0);
    assertThat(NumberUtils.saturateWholeToIntOrNull(new BigDecimal("2.000"))).isEqualTo(2);
    assertThat(NumberUtils.saturateWholeToIntOrNull(new BigDecimal("0.000"))).isEqualTo(0);
    assertThat(NumberUtils.saturateWholeToIntOrNull(new BigDecimal("1E+3"))).isEqualTo(1000);
    assertThat(NumberUtils.saturateWholeToIntOrNull(new AtomicLong(9))).isEqualTo(9);
    assertThat(NumberUtils.saturateWholeToIntOrNull("12")).isEqualTo(12);
    assertThat(NumberUtils.saturateWholeToIntOrNull(" 12.00 ")).isEqualTo(12);
    assertThat(NumberUtils.saturateWholeToIntOrNull("+5")).isEqualTo(5);
    assertThat(NumberUtils.saturateWholeToIntOrNull("0E-999999999")).isEqualTo(0);

    // a whole number past the int range saturates, never wraps
    assertThat(NumberUtils.saturateWholeToIntOrNull(4_294_967_296L)).isEqualTo(Integer.MAX_VALUE);
    assertThat(NumberUtils.saturateWholeToIntOrNull(-4_294_967_296L)).isEqualTo(Integer.MIN_VALUE);
    assertThat(NumberUtils.saturateWholeToIntOrNull(1e30)).isEqualTo(Integer.MAX_VALUE);
    assertThat(NumberUtils.saturateWholeToIntOrNull(-1e30f)).isEqualTo(Integer.MIN_VALUE);
    assertThat(NumberUtils.saturateWholeToIntOrNull(BigInteger.TEN.pow(40))).isEqualTo(Integer.MAX_VALUE);
    assertThat(NumberUtils.saturateWholeToIntOrNull(new BigDecimal("1E+999999999"))).isEqualTo(Integer.MAX_VALUE);
    assertThat(NumberUtils.saturateWholeToIntOrNull("4294967296")).isEqualTo(Integer.MAX_VALUE);
    assertThat(NumberUtils.saturateWholeToIntOrNull("-1e+20")).isEqualTo(Integer.MIN_VALUE);
    // a long integer part or a long run of fractional zeros is still read as the whole number it is
    assertThat(NumberUtils.saturateWholeToIntOrNull(new BigDecimal("1" + "0".repeat(40_000) + ".0"))).isEqualTo(Integer.MAX_VALUE);
    assertThat(NumberUtils.saturateWholeToIntOrNull(new BigDecimal("-2." + "0".repeat(40_000)))).isEqualTo(-2);
    assertThat(NumberUtils.saturateWholeToIntOrNull(new BigDecimal("2." + "0".repeat(40_000) + "1"))).isNull();
    assertThat(NumberUtils.saturateWholeToIntOrNull(new BigDecimal("8" + "0".repeat(40_000) + ".5"))).isNull();
    assertThat(NumberUtils.saturateWholeToIntOrNull(new BigDecimal("-12.80"))).isNull();
    assertThat(NumberUtils.saturateWholeToIntOrNull(new BigDecimal("-1250.00"))).isEqualTo(-1250);

    for (final Object refused : new Object[] { 2.5, -0.5, 0.5f, Double.NaN, Double.POSITIVE_INFINITY, Float.NEGATIVE_INFINITY,
        new BigDecimal("2.5"), new BigDecimal("-0.001"), new BigDecimal("1E-999999999"), "2.5", "-0.5", "abc", "", "NaN",
        "Infinity", "1".repeat(NumberUtils.MAX_NUMERIC_LITERAL_LENGTH + 1), null, true, new Object() })
      assertThat(NumberUtils.saturateWholeToIntOrNull(refused)).as("%s", refused).isNull();
  }

  @Test
  void parseBoundedDecimalReadsTheDecimalsOrdinaryDataHolds() {
    assertThat(NumberUtils.parseBoundedDecimal("42")).isEqualTo(new BigDecimal("42"));
    assertThat(NumberUtils.parseBoundedDecimal("-0.000123")).isEqualTo(new BigDecimal("-0.000123"));
    assertThat(NumberUtils.parseBoundedDecimal("99999999999999999999.5")).isEqualTo(new BigDecimal("99999999999999999999.5"));
    // the scale is kept as written
    assertThat(NumberUtils.parseBoundedDecimal("1.50").scale()).isEqualTo(2);
    // the edge of the accepted scale, in both directions
    assertThat(NumberUtils.parseBoundedDecimal("1e" + NumberUtils.MAX_DECIMAL_SCALE).scale()).isEqualTo(-NumberUtils.MAX_DECIMAL_SCALE);
    assertThat(NumberUtils.parseBoundedDecimal("1e-" + NumberUtils.MAX_DECIMAL_SCALE).scale()).isEqualTo(NumberUtils.MAX_DECIMAL_SCALE);
  }

  @Test
  void parseBoundedDecimalRefusesAScaleBeyondTheBound() {
    final int beyond = NumberUtils.MAX_DECIMAL_SCALE + 1;
    for (final String text : new String[] { "1e999999999", "1E+999999999", "-1e-999999999", "1e" + beyond, "1e-" + beyond,
        "0.5e-" + NumberUtils.MAX_DECIMAL_SCALE, "1e00000000000000000000999999999" })
      assertThatThrownBy(() -> NumberUtils.parseBoundedDecimal(text)).as(text).isInstanceOf(NumberFormatException.class);
  }

  @Test
  void parseBoundedDecimalReadsTheExponentDigitsOfEveryScriptTheSameWay() {
    // BigDecimal reads the digits of other scripts: the exponent must be measured on the number it parsed, not on its ASCII digits
    final String arabicIndicNines = "٩٩٩٩٩٩٩٩٩";
    assertThatThrownBy(() -> NumberUtils.parseBoundedDecimal("1e" + arabicIndicNines)).isInstanceOf(NumberFormatException.class);
    assertThatThrownBy(() -> NumberUtils.parseBoundedDecimal("1e-" + arabicIndicNines)).isInstanceOf(NumberFormatException.class);
    assertThat(NumberUtils.parseBoundedDecimal("١٢.٣")).isEqualTo(new BigDecimal("12.3"));
  }

  @Test
  void parseBoundedDecimalRefusesTextBeyondTheLengthBoundBeforeParsingIt() {
    assertThat(NumberUtils.parseBoundedDecimal("1".repeat(NumberUtils.MAX_DECIMAL_TEXT_LENGTH)).precision())
        .isEqualTo(NumberUtils.MAX_DECIMAL_TEXT_LENGTH);
    assertThatThrownBy(() -> NumberUtils.parseBoundedDecimal("1".repeat(NumberUtils.MAX_DECIMAL_TEXT_LENGTH + 1)))
        .isInstanceOf(NumberFormatException.class);
  }

  @Test
  void parseBoundedDecimalKeepsRefusingWhatIsNotANumber() {
    for (final String text : new String[] { "", "abc", "12abc", "1e", "--1", "0x10", "1.5.5", "NaN" })
      assertThatThrownBy(() -> NumberUtils.parseBoundedDecimal(text)).as(text).isInstanceOf(NumberFormatException.class);
  }
}
