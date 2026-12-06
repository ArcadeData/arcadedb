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
package com.arcadedb.function.coll;

import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.function.cypher.CypherFunctionHelper;
import com.arcadedb.query.sql.executor.CommandContext;

import java.util.ArrayList;
import java.util.List;

/**
 * coll.stdev - the sample standard deviation (population when isBiasCorrected is false), as an integer when it is a whole number; null for a null or empty list (issue #13803)
 */
public class CollStdev extends AbstractCollFunction {
  @Override
  protected String getSimpleName() {
    return "stdev";
  }

  @Override
  public int getMinArgs() {
    return 1;
  }

  @Override
  public int getMaxArgs() {
    return 2;
  }

  @Override
  public String getDescription() {
    return "The standard deviation of a list of numbers";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    checkArity(args);
    final List<Object> list = asList(args[0]);
    if (list == null || list.isEmpty())
      return null;
    final boolean biasCorrected;
    if (args.length > 1) {
      if (!(args[1] instanceof Boolean flag))
        throw new CommandSemanticException(getName() + "(): isBiasCorrected must be a BOOLEAN");
      biasCorrected = flag;
    } else
      biasCorrected = true;
    final List<Number> numbers = numbers(list);
    final double[] values = new double[numbers.size()];
    for (int i = 0; i < values.length; i++)
      values[i] = numbers.get(i).doubleValue();
    final double stdev = Math.sqrt(variance(values, biasCorrected));
    return (long) stdev == stdev ? (Object) (long) stdev : (Object) stdev;
  }

  /** The numbers of a list; a null element is refused, as APOC does. */
  private List<Number> numbers(final List<Object> list) {
    final List<Number> numbers = new ArrayList<>(list.size());
    for (final Object item : list) {
      if (item == null)
        throw new CommandSemanticException(getName() + "(): the list cannot hold null");
      numbers.add(CypherFunctionHelper.requireNumberArgument(item, getName()));
    }
    return numbers;
  }

  // The two-pass algorithm of commons-math3 that APOC copies, so the last digit of the answer is the same
  private static double variance(final double[] values, final boolean biasCorrected) {
    final int length = values.length;
    if (length == 1)
      return 0.0;
    double sum = 0.0;
    for (final double value : values)
      sum += value;
    final double xbar = sum / length;
    double correction = 0;
    for (final double value : values)
      correction += value - xbar;
    final double mean = xbar + correction / length;
    double accum = 0.0;
    double accum2 = 0.0;
    for (final double value : values) {
      final double dev = value - mean;
      accum += dev * dev;
      accum2 += dev;
    }
    final double len = length;
    return (accum - accum2 * accum2 / len) / (biasCorrected ? len - 1.0 : len);
  }
}
