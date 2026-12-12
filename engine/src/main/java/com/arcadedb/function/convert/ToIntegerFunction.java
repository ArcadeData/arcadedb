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
   * Parses a text as an integer, as Neo4j 5 does (issue #12400): the whole text must be the number, so a text with
   * surrounding whitespace is not a number at all, a fraction is truncated towards zero and a number out of the 64-bit
   * range is a client error instead of a value that does not fit anymore.
   * <p>
   * The range is checked on the value as it is written, before the truncation: {@code '9223372036854775807.9'} does not
   * fit a long even though its truncation would.
   *
   * @return the integer, or {@code null} when the text is not a number
   *
   * @throws CommandSemanticException when the number does not fit in a long
   */
  private static Object parseInteger(final String text) {
    final BigDecimal value;
    try {
      value = new BigDecimal(text);
    } catch (final NumberFormatException e) {
      return null;
    }

    // Deliberately not the TypeMismatchException of a value of the wrong kind (issue #13726): the text is of a kind toInteger()
    // converts, it is its value that does not fit
    if (value.compareTo(LONG_MAX) > 0 || value.compareTo(LONG_MIN) < 0)
      throw new CommandSemanticException("TypeError: integer, " + text + ", is too large");

    // longValue(), not toBigInteger().longValue(): a text like '1e-1000000000' passes the range check above, and toBigInteger()
    // would build 10^1000000000 to divide by. longValue() truncates towards zero as well and answers 0 for a fraction-only value
    // without building it
    return value.longValue();
  }
}
