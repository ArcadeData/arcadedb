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

import com.arcadedb.query.sql.executor.CommandContext;

import java.math.BigDecimal;

/**
 * number.exact.toFloat - Read a decimal number given as text as a float, rounded to a precision (0: not rounded) with a rounding mode
 */
public class NumberExactToFloat extends AbstractNumberExactFunction {
  @Override
  protected String getSimpleName() {
    return "toFloat";
  }

  @Override
  public int getMinArgs() {
    return 1;
  }

  @Override
  public int getMaxArgs() {
    return 3;
  }

  @Override
  public String getDescription() {
    return "Read a decimal number given as text as a float, rounded to a precision (0: not rounded) with a rounding mode";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    final BigDecimal a = decimal(args[0]);
    if (a == null)
      return null;
    try {
      return a.round(mathContext(args, 1)).doubleValue();
    } catch (final ArithmeticException e) {
      throw roundingRefused(e);
    }
  }
}
