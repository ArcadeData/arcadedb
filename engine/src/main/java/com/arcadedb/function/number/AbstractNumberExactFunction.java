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

import java.math.BigDecimal;
import java.math.MathContext;
import java.math.RoundingMode;

/**
 * Base of the {@code number.exact.*} functions: decimal arithmetic on the text of a number, as APOC does it with {@link BigDecimal}.
 * A null operand answers null; text that is not a number is refused. The precision is a count of significant digits (0 for unlimited)
 * and the rounding mode the name of a {@link RoundingMode}; a quotient that does not end needs a precision.
 */
abstract class AbstractNumberExactFunction extends AbstractNumberFunction {
  @Override
  public String getName() {
    return NAMESPACE + ".exact." + getSimpleName();
  }

  /** The operand, or null for a null one; {@code ''} counts as none, as in APOC. */
  protected BigDecimal decimal(final Object value) {
    if (value == null)
      return null;
    final String text = value.toString();
    if (text.isEmpty())
      return null;
    try {
      return new BigDecimal(text);
    } catch (final NumberFormatException e) {
      throw new InvalidArgumentException(getName() + "() does not take '" + text + "': it is not a number", e);
    }
  }

  protected MathContext mathContext(final Object[] args, final int firstIndex) {
    final int precision = args.length > firstIndex && args[firstIndex] != null ?
        Math.toIntExact(CypherFunctionHelper.requireWholeNumberArgument(args[firstIndex], getName(), "precision")) :
        0;
    final String mode = args.length > firstIndex + 1 && args[firstIndex + 1] != null ? args[firstIndex + 1].toString() : "HALF_UP";
    try {
      return new MathContext(precision, RoundingMode.valueOf(mode));
    } catch (final IllegalArgumentException e) {
      throw new InvalidArgumentException(getName() + "() does not take the precision " + precision + " and the rounding mode '" + mode
          + "': use a non-negative precision and one of " + java.util.Arrays.toString(RoundingMode.values()), e);
    }
  }
}
