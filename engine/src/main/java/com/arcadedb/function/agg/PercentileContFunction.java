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
package com.arcadedb.function.agg;

import com.arcadedb.exception.InvalidArgumentException;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.function.HeapBufferingFunction;
import com.arcadedb.function.StatelessFunction;
import com.arcadedb.function.cypher.CypherFunctionHelper;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.OperationHeapLimit;
import com.arcadedb.serializer.BinaryComparator;

import java.util.ArrayList;
import java.util.List;

/**
 * percentileCont() aggregation function - computes the continuous (interpolated) percentile.
 * Uses linear interpolation between values.
 * Example: percentileCont(n.age, 0.4) returns the 40th percentile age
 */
public class PercentileContFunction implements StatelessFunction, HeapBufferingFunction {
  private final List<Number>       values     = new ArrayList<>();
  private       double             percentile = -1;
  // THE VALUES ARE HELD UNTIL THE AGGREGATION ENDS: CHARGED TO THE HEAP BUDGET OF ALL THE QUERIES (ISSUE #8591)
  private       OperationHeapLimit limit;
  // TRUE WHEN NO STEP HANDED AN OPERATION: THE CHARGE IS THEN THIS FUNCTION'S TO GIVE BACK
  private       boolean            ownLimit;

  @Override
  public void setHeapLimit(final OperationHeapLimit owner) {
    limit = owner.child("percentileCont()");
    ownLimit = false;
  }

  @Override
  public String getName() {
    return "percentileCont";
  }

  @Override
  public int getMinArgs() {
    return 2;
  }

  @Override
  public int getMaxArgs() {
    return 2;
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    checkArity(args);
    if (percentile < 0) {
      if (args[1] == null)
        throw new InvalidArgumentException("percentileCont() percentile argument must not be null");
      percentile = CypherFunctionHelper.requireNumberArgument(args[1], getName()).doubleValue();
      if (percentile < 0.0 || percentile > 1.0)
        throw new InvalidArgumentException("NumberOutOfRange: percentile must be between 0.0 and 1.0, got: " + percentile);
    }
    if (args[0] instanceof Number number) {
      values.add(number);
      if (limit == null) {
        limit = OperationHeapLimit.of(context, "percentileCont()");
        ownLimit = true;
      }
      limit.add(values.size(), number);
    } else if (args[0] != null) {
      // A null is skipped; a value that is not a number is not: Neo4j raises a type error for it, where ignoring it answered a
      // number computed from the other values, or null (issue #13832, the gap #5799 closed for sum() and avg()).
      throw new TypeMismatchException(
          "TypeError: percentileCont() can only handle numerical values or null, but received a " + CypherFunctionHelper.cypherTypeName(args[0])
              + " value");
    }
    return null;
  }

  @Override
  public boolean aggregateResults() {
    return true;
  }

  @Override
  public Object getAggregatedResult() {
    if (ownLimit)
      limit.release();
    if (values.isEmpty())
      return null;
    // By value, not as doubles: LONGs past 2^53 are not the doubles they round to (issue #12699)
    values.sort(BinaryComparator::compareNumbers);
    // The percentile is interpolated only when it falls between two values. When it lands on one of them Neo4j
    // answers that value, with the type it had, so an INTEGER input gives an INTEGER back (issue #13794). An integral
    // value is answered as a long, not as a double: a LONG past 2^53 is not the double it rounds to (#12699).
    if (percentile == 1.0)
      return CypherFunctionHelper.asCypherNumber(values.get(values.size() - 1));
    if (percentile == 0.0)
      return CypherFunctionHelper.asCypherNumber(values.get(0));
    final double pos = percentile * (values.size() - 1);
    final int lower = (int) Math.floor(pos);
    final int upper = (int) Math.ceil(pos);
    if (lower == upper)
      return CypherFunctionHelper.asCypherNumber(values.get(lower));
    final double fraction = pos - lower;
    final double lowerValue = values.get(lower).doubleValue();
    final double upperValue = values.get(upper).doubleValue();
    final double interpolated = lowerValue + fraction * (upperValue - lowerValue);
    // Next to an infinity the difference is NaN (inf - inf) or the sum is (-inf + inf): the weighted form answers the infinity
    // there, as Neo4j does, and NaN only between -Infinity and +Infinity. Every other answer keeps the form above (issue #14069)
    if (Double.isNaN(interpolated))
      return lowerValue * (1 - fraction) + upperValue * fraction;
    return interpolated;
  }
}
