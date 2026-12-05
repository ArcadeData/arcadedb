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
 * percentileDisc() aggregation function - computes the discrete percentile.
 * Returns the nearest value to the given percentile (no interpolation).
 * Example: percentileDisc(n.age, 0.5) returns the median age
 */
public class PercentileDiscFunction implements StatelessFunction, HeapBufferingFunction {
  private final List<Number>       values     = new ArrayList<>();
  private       double             percentile = -1;
  // THE VALUES ARE HELD UNTIL THE AGGREGATION ENDS: CHARGED TO THE HEAP BUDGET OF ALL THE QUERIES (ISSUE #8591)
  private       OperationHeapLimit limit;
  // TRUE WHEN NO STEP HANDED AN OPERATION: THE CHARGE IS THEN THIS FUNCTION'S TO GIVE BACK
  private       boolean            ownLimit;

  @Override
  public void setHeapLimit(final OperationHeapLimit owner) {
    limit = owner.child("percentileDisc()");
    ownLimit = false;
  }

  @Override
  public String getName() {
    return "percentileDisc";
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
        throw new InvalidArgumentException("percentileDisc() percentile argument must not be null");
      percentile = CypherFunctionHelper.requireNumberArgument(args[1], getName()).doubleValue();
      if (percentile < 0.0 || percentile > 1.0)
        throw new InvalidArgumentException("NumberOutOfRange: percentile must be between 0.0 and 1.0, got: " + percentile);
    }
    if (args[0] instanceof Number number) {
      values.add(number);
      if (limit == null) {
        limit = OperationHeapLimit.of(context, "percentileDisc()");
        ownLimit = true;
      }
      limit.add(values.size(), number);
    } else if (args[0] != null) {
      // A null is skipped; a value that is not a number is not: Neo4j raises a type error for it, where ignoring it answered a
      // number computed from the other values, or null (issue #13832, the gap #5799 closed for sum() and avg()).
      throw new TypeMismatchException(
          "TypeError: percentileDisc() can only handle numerical values or null, but received a " + CypherFunctionHelper.cypherTypeName(args[0])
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
    // by value, not as doubles: an INTEGER past 2^53 is not the double it rounds to, and the percentile is one of the values
    // (issue #12673)
    values.sort(BinaryComparator::compareNumbers);
    final int index = (int) Math.ceil(percentile * values.size()) - 1;
    final Number result = values.get(Math.max(0, Math.min(index, values.size() - 1)));
    // Return as long if it's an integer type
    if (result instanceof Long || result instanceof Integer)
      return result.longValue();
    return result.doubleValue();
  }
}
