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

import java.math.BigDecimal;
import java.math.BigInteger;

public class NumberUtils {

  private static final BigInteger BIGINTEGER_MAX_INT = BigInteger.valueOf(Integer.MAX_VALUE);
  private static final BigInteger BIGINTEGER_MIN_INT = BigInteger.valueOf(Integer.MIN_VALUE);
  private static final BigDecimal BIGDECIMAL_MAX_INT = BigDecimal.valueOf(Integer.MAX_VALUE);
  private static final BigDecimal BIGDECIMAL_MIN_INT = BigDecimal.valueOf(Integer.MIN_VALUE);

  /**
   * The widest scale, in either direction, of a decimal read from text. It is the bound the JSON numbers of the HTTP API (up to
   * 1,000 digits after the point and an exponent of up to 1,000) and the {@code decimal_value} of the gRPC API are held to, so a
   * decimal is read at the same width whichever way it arrives.
   */
  public static final int MAX_DECIMAL_SCALE        = 2_000;
  /**
   * The widest gap between the scales of the two operands of a decimal operator that brings them to a common scale ({@code +},
   * {@code -}, {@code %}, {@code /}): two decimals within {@link #MAX_DECIMAL_SCALE} of zero are within this of each other.
   */
  public static final int MAX_DECIMAL_SCALE_SPREAD = 2 * MAX_DECIMAL_SCALE;
  /**
   * The longest text a decimal is read from, checked before any digit is parsed. The widest decimal within
   * {@link #MAX_DECIMAL_SCALE} is about 3,250 characters in plain notation: 1,234 digits followed by the 2,000 zeros of a scale
   * of -2,000.
   */
  public static final int MAX_DECIMAL_TEXT_LENGTH  = 4_096;

  public static Integer parsePositiveInteger(final String s) {
    for (int i = 0; i < s.length(); i++) {
      if (!Character.isDigit(s.charAt(i)))
        return null;
    }
    return Integer.parseInt(s);
  }

  public static boolean isIntegerNumber(final String s) {
    for (int i = 0; i < s.length(); i++) {
      final char c = s.charAt(i);
      if (!Character.isDigit(c) && c != '+' && s.charAt(i) != '-')
        return false;
    }
    return true;
  }

  /**
   * Narrows a numeric value to an int without wrapping: a value outside the int range saturates to
   * the nearest int bound instead of overflowing into an unrelated value. `BigInteger`/`BigDecimal`
   * are compared by magnitude directly, because `Number.longValue()` on one of those far outside the
   * `Long` range is documented as lossy in an unspecified way (it can even flip sign).
   */
  public static int saturateToInt(final Number value) {
    if (value instanceof BigInteger bigInteger) {
      if (bigInteger.compareTo(BIGINTEGER_MAX_INT) > 0)
        return Integer.MAX_VALUE;
      if (bigInteger.compareTo(BIGINTEGER_MIN_INT) < 0)
        return Integer.MIN_VALUE;
      return bigInteger.intValue();
    }

    if (value instanceof BigDecimal bigDecimal) {
      if (bigDecimal.compareTo(BIGDECIMAL_MAX_INT) > 0)
        return Integer.MAX_VALUE;
      if (bigDecimal.compareTo(BIGDECIMAL_MIN_INT) < 0)
        return Integer.MIN_VALUE;
      return bigDecimal.intValue();
    }

    final long longValue = value.longValue();
    if (longValue > Integer.MAX_VALUE)
      return Integer.MAX_VALUE;
    if (longValue < Integer.MIN_VALUE)
      return Integer.MIN_VALUE;
    return (int) longValue;
  }

  /**
   * Longest numeric literal {@link #saturateToIntOrNull(Object)} will parse. An int is at most ten digits and a
   * sign, and a decimal fraction is allowed on top, so this is generous by a wide margin - it exists only so a
   * pathological literal out of query text cannot make BigDecimal parse megabytes to reach a number that saturates
   * to the same bound either way (issue #6389).
   */
  public static final int MAX_NUMERIC_LITERAL_LENGTH = 64;

  /**
   * Reads the text of a decimal number, within {@link #MAX_DECIMAL_TEXT_LENGTH} characters and a scale within
   * {@link #MAX_DECIMAL_SCALE}. The scale is measured on the number that was parsed, not on the text, so every spelling of an
   * exponent (digits of other scripts, leading zeros, a sign) is held to the same bound.
   *
   * @param text the text of the number, not trimmed
   *
   * @return the decimal, with the scale it was written with
   *
   * @throws NumberFormatException when the text is not a number or is beyond the bounds
   */
  public static BigDecimal parseBoundedDecimal(final String text) {
    if (text.length() > MAX_DECIMAL_TEXT_LENGTH)
      throw new NumberFormatException(
          "Decimal text of " + text.length() + " characters is out of range: at most " + MAX_DECIMAL_TEXT_LENGTH + " are read");

    final BigDecimal decimal = new BigDecimal(text);
    if (!hasBoundedScale(decimal))
      throw new NumberFormatException(
          "Decimal scale " + decimal.scale() + " is out of range: its magnitude is at most " + MAX_DECIMAL_SCALE);
    return decimal;
  }

  /** Whether the scale of a decimal is within {@link #MAX_DECIMAL_SCALE} in either direction. */
  public static boolean hasBoundedScale(final BigDecimal decimal) {
    final int scale = decimal.scale();
    return scale <= MAX_DECIMAL_SCALE && scale >= -MAX_DECIMAL_SCALE;
  }

  /**
   * Whether the gap between the scales of two decimals is within {@link #MAX_DECIMAL_SCALE_SPREAD}, which is what an operator that
   * brings them to a common scale ({@code +}, {@code -}, {@code %}, {@code /}) is asked to take.
   */
  public static boolean hasAlignableScales(final BigDecimal left, final BigDecimal right) {
    return Math.abs((long) left.scale() - right.scale()) <= MAX_DECIMAL_SCALE_SPREAD;
  }

  /**
   * Reads an argument that has to be a whole number - a character index, an offset, a window size - as an int,
   * saturating rather than wrapping, or answers {@code null} when the value is not a number at all.
   * <p>
   * A {@link Number} is truncated toward zero; a string is parsed the same way, including a decimal literal, since
   * {@code Integer.parseInt} rejecting {@code "2.5"} is what made {@code "abcdef".substring(2.5)} throw
   * (issue #6389). Returning {@code null} rather than throwing lets each caller name itself and its own argument in
   * the error, which is the only part of this that differed between the SQL function and SQL method sides.
   *
   * @param value the argument value
   *
   * @return the value as an int, saturated to the int range, or {@code null} if it is not a number
   */
  /**
   * Renders a rejected argument for an error message without echoing an arbitrarily long literal back into a log or
   * an HTTP response: past {@link #MAX_NUMERIC_LITERAL_LENGTH} the value is summarised by its length instead.
   */
  public static String describeRejectedNumber(final Object value) {
    if (value == null)
      return "null";
    final String text = value.toString();
    return text.length() <= MAX_NUMERIC_LITERAL_LENGTH ?
        "'" + text + "'" :
        "a " + text.length() + "-character literal, over the " + MAX_NUMERIC_LITERAL_LENGTH + " limit";
  }

  public static Integer saturateToIntOrNull(final Object value) {
    if (value instanceof Number number)
      return saturateToInt(number);

    if (!(value instanceof CharSequence))
      return null;

    final String text = value.toString().trim();
    try {
      return Integer.parseInt(text);
    } catch (final NumberFormatException ignoreAndTryDecimal) {
      if (text.length() > MAX_NUMERIC_LITERAL_LENGTH)
        return null;
      try {
        return saturateToInt(new BigDecimal(text));
      } catch (final NumberFormatException notANumber) {
        return null;
      }
    }
  }

  /**
   * The whole-number counterpart of {@link #saturateToIntOrNull(Object)}, for an argument that counts rows or values (an
   * offset, a limit): a whole number past the int range still saturates, because it still says "further than any row", but a
   * value that is not a whole number at all answers {@code null} instead of being truncated into a different, plausible one
   * ({@code 2.5} read as 2, {@code -0.5} as 0, NaN as 0, issue #13596). {@code 2.0}, {@code new BigDecimal("2.000")}
   * and {@code '2'} are whole numbers.
   *
   * @param value the argument value
   *
   * @return the value as an int, saturated to the int range, or {@code null} if it is not a whole number: a fraction, NaN, an
   * infinity, a text that does not read as a whole number within {@link #MAX_NUMERIC_LITERAL_LENGTH} characters, or not a
   * number at all
   */
  public static Integer saturateWholeToIntOrNull(final Object value) {
    if (value instanceof Number number)
      return isWholeNumber(number) ? saturateToInt(number) : null;

    if (!(value instanceof CharSequence))
      return null;

    final String text = value.toString().trim();
    if (text.length() > MAX_NUMERIC_LITERAL_LENGTH)
      return null;
    try {
      final BigDecimal decimal = new BigDecimal(text);
      return isWholeNumber(decimal) ? saturateToInt(decimal) : null;
    } catch (final NumberFormatException notANumber) {
      return null;
    }
  }

  /**
   * Whether a number has no fractional part, whatever its magnitude: NaN and the infinities are not whole numbers,
   * {@code 2.0} and {@code new BigDecimal("2.000")} are.
   */
  private static boolean isWholeNumber(final Number value) {
    if (value instanceof Integer || value instanceof Long || value instanceof Short || value instanceof Byte
        || value instanceof BigInteger)
      return true;

    if (value instanceof Double || value instanceof Float) {
      final double d = value.doubleValue();
      // NaN fails the comparison with itself
      return d == Math.rint(d) && !Double.isInfinite(d);
    }

    final BigDecimal decimal;
    if (value instanceof BigDecimal bigDecimal)
      decimal = bigDecimal;
    else
      try {
        // any other Number (the atomic and adder classes) through its decimal text
        decimal = new BigDecimal(value.toString());
      } catch (final NumberFormatException e) {
        return false;
      }
    final int scale = decimal.scale();
    if (scale <= 0 || decimal.signum() == 0)
      return true;

    // whole only when the unscaled value is a multiple of 10^scale = 2^scale * 5^scale. The factors of 2 are counted in linear
    // time and settle most fractions (1E-2000000000 included) without building a power; past that test the scale is bounded by
    // the bit length of the value, so 5^scale is too. stripTrailingZeros() would also strip the zeros of the integer part, a cost
    // quadratic in its digits
    final BigInteger unscaled = decimal.unscaledValue();
    if (unscaled.getLowestSetBit() < scale)
      return false;
    return unscaled.mod(BigInteger.valueOf(5).pow(scale)).signum() == 0;
  }

  /**
   * Narrows a numeric value to an int, throwing {@link ArithmeticException} if it does not fit -
   * the strict counterpart to {@link #saturateToInt(Number)}. Use this for parameters where an
   * out-of-range value should fail loudly rather than saturate or wrap, because a saturated/wrapped
   * value would still look plausible and silently drive a degenerate computation (e.g. an iteration
   * count, embedding dimension, or cluster count) instead of an obviously-bounded result (e.g. LIMIT).
   * `BigInteger`/`BigDecimal` are compared by magnitude directly for the same reason as
   * {@link #saturateToInt(Number)}: `Number.longValue()` on one of those far outside the `Long` range
   * is documented as lossy in an unspecified way.
   */
  public static int toIntExact(final Number value) {
    if (value instanceof BigInteger bigInteger) {
      if (bigInteger.compareTo(BIGINTEGER_MAX_INT) > 0 || bigInteger.compareTo(BIGINTEGER_MIN_INT) < 0)
        throw new ArithmeticException("integer overflow: " + bigInteger);
      return bigInteger.intValue();
    }

    if (value instanceof BigDecimal bigDecimal) {
      if (bigDecimal.compareTo(BIGDECIMAL_MAX_INT) > 0 || bigDecimal.compareTo(BIGDECIMAL_MIN_INT) < 0)
        throw new ArithmeticException("integer overflow: " + bigDecimal);
      return bigDecimal.intValue();
    }

    return Math.toIntExact(value.longValue());
  }

  /**
   * Reads a numeric value that has to be a whole number as a long, throwing {@link ArithmeticException} when it is not
   * one: a fractional part ({@code 2.5}), NaN, an infinity, or a magnitude that does not fit a long. {@code 2.0} and
   * {@code new BigDecimal("2.000")} are whole numbers and are accepted. The strict counterpart of
   * {@code Number.longValue()}, which truncates a fraction and wraps an overflow, so a value the caller got wrong is
   * read as a different, plausible one (issue #10611).
   */
  public static long toLongWhole(final Number value) {
    if (value instanceof Integer || value instanceof Long || value instanceof Short || value instanceof Byte)
      return value.longValue();

    if (value instanceof Double || value instanceof Float) {
      final double d = value.doubleValue();
      // NaN fails the comparison; -2^63 is the smallest long and 2^63 is the first double past the largest
      if (d == Math.rint(d) && d >= -0x1p63 && d < 0x1p63)
        return (long) d;
      throw new ArithmeticException("not a whole number in the long range: " + value);
    }

    if (value instanceof BigInteger bigInteger)
      return bigInteger.longValueExact();

    try {
      // BigDecimal, and any other Number (the atomic and adder classes) through its decimal text
      return (value instanceof BigDecimal bigDecimal ? bigDecimal : new BigDecimal(value.toString())).longValueExact();
    } catch (final NumberFormatException e) {
      throw new ArithmeticException("not a whole number: " + value);
    }
  }

  /**
   * The int counterpart of {@link #toLongWhole(Number)}: throws {@link ArithmeticException} for a value that is not a
   * whole number or does not fit an int.
   */
  public static int toIntWhole(final Number value) {
    return Math.toIntExact(toLongWhole(value));
  }
}
