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
package com.arcadedb.function.number;

import com.arcadedb.exception.InvalidArgumentException;
import com.arcadedb.function.cypher.CypherFunctionHelper;
import com.arcadedb.utility.NumberUtils;

import java.math.BigDecimal;
import java.math.MathContext;
import java.math.RoundingMode;
import java.util.Arrays;

/**
 * Base of the {@code number.exact.*} functions: decimal arithmetic on the text of a number, as APOC does it with {@link BigDecimal}.
 * A null operand answers null; text that is not a number is refused. The precision is a count of significant digits (0 for unlimited)
 * and the rounding mode the name of a {@link RoundingMode}; a quotient that does not end needs a precision.
 * <p>
 * The text and the precision come from a client, so both are bounded as every other decimal the engine reads is
 * ({@link NumberUtils#parseBoundedDecimal}): {@code '1e999999999'} is a valid {@code BigDecimal}, and adding 1 to it, or writing it out
 * in plain notation, would make the server build a number of a billion digits.
 */
abstract class AbstractNumberExactFunction extends AbstractNumberFunction {
  @Override
  public String getName() {
    return NAMESPACE + ".exact." + getSimpleName();
  }

  /**
   * Whether either operand of a binary function is absent (null or {@code ''}): APOC answers null then without reading the other one,
   * so {@code add(null, 'x')} is null, not an error.
   */
  protected static boolean anyAbsent(final Object a, final Object b) {
    return isAbsent(a) || isAbsent(b);
  }

  private static boolean isAbsent(final Object value) {
    return value == null || (value instanceof String text && text.isEmpty());
  }

  /** The refusal of a precision and rounding mode the exact result does not fit, such as UNNECESSARY when rounding is needed. */
  protected InvalidArgumentException roundingRefused(final ArithmeticException e) {
    return new InvalidArgumentException(getName() + "() cannot round the result with this precision and rounding mode: " + e.getMessage(), e);
  }

  /** The operand, or null for a null one; {@code ''} counts as none, as in APOC. */
  protected BigDecimal decimal(final Object value) {
    if (value == null)
      return null;
    final String text = value.toString();
    if (text.isEmpty())
      return null;
    try {
      return NumberUtils.parseBoundedDecimal(text);
    } catch (final NumberFormatException e) {
      throw new InvalidArgumentException(getName() + "() does not take '" + abbreviate(text) + "': it is not a number, or one beyond "
          + NumberUtils.MAX_DECIMAL_TEXT_LENGTH + " characters or a scale of " + NumberUtils.MAX_DECIMAL_SCALE, e);
    }
  }

  protected MathContext mathContext(final Object[] args, final int firstIndex) {
    final int precision = args.length > firstIndex && args[firstIndex] != null ?
        CypherFunctionHelper.requireWholeIntArgument(args[firstIndex], getName(), "precision") :
        0;
    if (precision > NumberUtils.MAX_DECIMAL_TEXT_LENGTH)
      throw new InvalidArgumentException(
          getName() + "() does not take the precision " + precision + ": at most " + NumberUtils.MAX_DECIMAL_TEXT_LENGTH + " digits");
    final String mode = args.length > firstIndex + 1 && args[firstIndex + 1] != null ? args[firstIndex + 1].toString() : "HALF_UP";
    try {
      return new MathContext(precision, RoundingMode.valueOf(mode));
    } catch (final IllegalArgumentException e) {
      throw new InvalidArgumentException(getName() + "() does not take the precision " + precision + " and the rounding mode '" + mode
          + "': use a non-negative precision and one of " + Arrays.toString(RoundingMode.values()), e);
    }
  }

  private static String abbreviate(final String text) {
    return text.length() <= 64 ? text : text.substring(0, 64) + "...";
  }
}
