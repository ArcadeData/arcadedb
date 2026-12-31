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
package com.arcadedb.function.convert;

import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.function.StatelessFunction;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.schema.Type;

import java.math.BigDecimal;
import java.math.BigInteger;

/**
 * toInteger() function - converts a value to an integer.
 */
public class ToIntegerFunction implements StatelessFunction {
  private static final BigDecimal LONG_MAX = new BigDecimal(Long.MAX_VALUE);
  private static final BigDecimal LONG_MIN = new BigDecimal(Long.MIN_VALUE);

  @Override
  public String getName() {
    return "toInteger";
  }

  @Override
  public int getMinArgs() {
    return 1;
  }

  @Override
  public int getMaxArgs() {
    return 1;
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    checkArity(args);
    if (args[0] == null)
      return null;
    if (args[0] instanceof Boolean b)
      return b ? 1L : 0L;
    if (args[0] instanceof Number number) {
      // An exact integer past the 64-bit range (a BIGDECIMAL parameter, a sum() beyond it) is refused as its text is: longValue()
      // keeps its low 64 bits, so 2^64 + 1 became 1 (issue #14645). A float past the range still saturates, as Neo4j's does
      if (isExactBeyondLongRange(number))
        throw new CommandSemanticException("TypeError: integer, " + number + ", is too large");
      return number.longValue();
    }
    if (args[0] instanceof String s)
      return parseInteger(s);
    // Unsupported types: List, Map, Node, Relationship, Path. A client-side type error: a TypeMismatchException, which
    // every protocol answers as a client error (HTTP 400, Neo4j's Statement.TypeError over Bolt, issue #13726) instead of
    // a 500 transaction-commit failure. Same pattern as toString() (see issue #5203). See issue #5294.
    throw new TypeMismatchException("TypeError: InvalidArgumentValue - toInteger() cannot convert " + args[0].getClass().getSimpleName());
  }

  /**
   * Whether {@code value} is an exact number ({@link BigDecimal}, {@link BigInteger}) outside the 64-bit range, which
   * {@link Number#longValue()} would wrap to its low 64 bits instead of saturating it as it does a float.
   */
  static boolean isExactBeyondLongRange(final Number value) {
    return (value instanceof BigDecimal || value instanceof BigInteger) && Type.isBeyondLongRange(value);
  }

  /**
   * Parses a text as an integer, as the reference implementation does (issue #14084): the surrounding whitespace is not
   * part of the number, so it is trimmed away, a fraction is truncated towards zero and a number out of the 64-bit range
   * is a client error instead of a value that does not fit anymore.
   * <p>
   * The range is checked on the value as it is written, before the truncation: {@code '9223372036854775807.9'} does not
   * fit a long even though its truncation would.
   * <p>
   * A text out of the range answers differently when it is written with surrounding whitespace, and Neo4j 2025.10.1 does the
   * same: {@code '1e19'} is an error, {@code ' 1e19 '} is {@link Long#MAX_VALUE} and {@code ' -1e19 '} is
   * {@link Long#MIN_VALUE}, while {@code ' 12345678901234567890 '}, written with neither a fraction nor an exponent, is
   * {@code null}.
   *
   * @return the integer, or {@code null} when the text is not a number
   *
   * @throws CommandSemanticException when the number does not fit in a long
   */
  private static Object parseInteger(final String text) {
    final String trimmed = text.trim();

    final Long hexadecimal = parseHexadecimal(trimmed);
    if (hexadecimal != null)
      return hexadecimal;

    final BigDecimal value;
    try {
      value = new BigDecimal(trimmed);
    } catch (final NumberFormatException e) {
      return null;
    }

    // Deliberately not the TypeMismatchException of a value of the wrong kind (issue #13726): the text is of a kind toInteger()
    // converts, it is its value that does not fit
    if (value.compareTo(LONG_MAX) > 0 || value.compareTo(LONG_MIN) < 0) {
      final boolean padded = trimmed.length() != text.length();
      if (padded) {
        if (!hasFractionOrExponent(trimmed))
          return null;
        return value.signum() > 0 ? Long.MAX_VALUE : Long.MIN_VALUE;
      }
      throw new CommandSemanticException("TypeError: integer, " + text + ", is too large");
    }

    // longValue(), not toBigInteger().longValue(): a text like '1e-1000000000' passes the range check above, and toBigInteger()
    // would build 10^1000000000 to divide by. longValue() truncates towards zero as well and answers 0 for a fraction-only value
    // without building it
    return value.longValue();
  }

  /**
   * Whether a text {@link BigDecimal} has parsed is written as a float: with an exponent, or with digits after the decimal
   * point. The scale of the value does not tell, since it is 0 for {@code '12345678901234567890e0'} too.
   */
  private static boolean hasFractionOrExponent(final String number) {
    if (number.indexOf('e') >= 0 || number.indexOf('E') >= 0)
      return true;
    final int point = number.indexOf('.');
    return point >= 0 && point < number.length() - 1;
  }

  /**
   * Reads the hexadecimal form of a number, the way Neo4j 2025.10.1 reads it: {@code '0x10'} is 16 and {@code '-0x10'} is
   * -16. A leading {@code +} is not accepted, the prefix is the lower case {@code 0x} only, and a value that does not fit a
   * long is not a number at all.
   *
   * @return the number, or {@code null} when the text is not written in hexadecimal
   */
  static Long parseHexadecimal(final String text) {
    final boolean negative = text.startsWith("-");
    final int prefix = negative ? 1 : 0;
    if (!text.startsWith("0x", prefix))
      return null;

    final int start = prefix + 2;
    final int length = text.length();
    // the first character is checked here because parseUnsignedLong() accepts a sign, which may not follow the prefix
    if (start >= length || Character.digit(text.charAt(start), 16) < 0)
      return null;

    final long magnitude;
    try {
      magnitude = Long.parseUnsignedLong(text, start, length, 16);
    } catch (final NumberFormatException e) {
      return null;
    }

    if (negative)
      // Long.MIN_VALUE has one more unit of magnitude than Long.MAX_VALUE, and negating it answers itself
      return Long.compareUnsigned(magnitude, Long.MIN_VALUE) <= 0 ? -magnitude : null;
    return magnitude >= 0 ? magnitude : null;
  }
}
