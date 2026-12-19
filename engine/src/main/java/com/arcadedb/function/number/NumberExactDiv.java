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
import com.arcadedb.query.sql.executor.CommandContext;

import java.math.BigDecimal;
import java.math.MathContext;

/**
 * number.exact.div - Divide two decimal numbers given as text, rounded to a precision (0: exact, refused when the quotient does not end) with a rounding mode
 */
public class NumberExactDiv extends AbstractNumberExactFunction {
  @Override
  protected String getSimpleName() {
    return "div";
  }

  @Override
  public int getMinArgs() {
    return 2;
  }

  @Override
  public int getMaxArgs() {
    return 4;
  }

  @Override
  public String getDescription() {
    return "Divide two decimal numbers given as text, rounded to a precision (0: exact, refused when the quotient does not end) with a rounding mode";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    if (anyAbsent(args[0], args[1]))
      return null;
    final BigDecimal a = decimal(args[0]);
    final BigDecimal b = decimal(args[1]);
    final MathContext mc = mathContext(args, 2);
    try {
      return a.divide(b, mc).toPlainString();
    } catch (final ArithmeticException e) {
      throw new InvalidArgumentException(getName() + "() cannot divide " + a + " by " + b + " with this precision and rounding mode: " + e.getMessage(), e);
    }
  }
}
