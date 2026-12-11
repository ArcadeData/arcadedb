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
package com.arcadedb.function.sql.math;

import com.arcadedb.database.Identifiable;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.MultiValue;
import com.arcadedb.function.sql.SQLAggregatedFunction;
import com.arcadedb.schema.Type;

import java.util.Collection;

/**
 * Compute the minimum value for a field. Uses the context to save the last minimum number. When different Number class are used,
 * take the class with most precision.
 *
 * @author Luca Garulli (l.garulli--(at)--arcadedata.com)
 */
public class SQLFunctionMin extends SQLAggregatedFunction {
  public static final String NAME = "min";

  private Object context;

  public SQLFunctionMin() {
    super(NAME);
  }

  @SuppressWarnings({ "unchecked", "rawtypes" })
  public Object execute(final Object self, final Identifiable currentRecord, final Object currentResult, final Object[] params,
      final CommandContext ctx) {

    // calculate min value for current record
    // consider both collection of parameters and collection in each parameter
    Object min = null;
    for (Object item : params) {
      // an ARRAY_OF_* value is a collection here as a LIST is, the set of its elements; a byte[] is the BINARY scalar (issue #10697)
      if (item instanceof Collection<?> || MultiValue.isSequenceArray(item)) {
        for (Object subitem : MultiValue.getMultiValueIterable(item)) {
          if (subitem instanceof Number subNumber && min instanceof Number minNumber &&//
              !subitem.getClass().equals(min.getClass())) {
            final Number[] converted = Type.castComparableNumber(subNumber, minNumber);
            subitem = converted[0];
            min = converted[1];
          }
          if (min == null || subitem != null && compareValues(subitem, min) < 0)
            min = subitem;
        }
      } else {
        if (item instanceof Number number && min instanceof Number number1 &&//
            !item.getClass().equals(min.getClass())) {
          final Number[] converted = Type.castComparableNumber(number, number1);
          item = converted[0];
          min = converted[1];
        }
        if (min == null || item != null && compareValues(item, min) < 0)
          min = item;
      }
    }

    // what to do with the result, for current record, depends on how this function has been invoked
    // for an unique result aggregated from all output records
    if (aggregateResults() && min != null) {
      accumulate(min);
      return null;
    }

    // for non aggregated results (a result per output record)
    return min;
  }

  /**
   * One argument aggregates across rows, several compare the arguments of one row, whatever the argument mentions: a textual
   * {@code $current} test made {@code min($current.k)} answer one row per record (#14871). A LET or a WHERE is no aggregation:
   * {@code FunctionCall.execute} feeds the call its one per-row value, so it still answers that value per record.
   */
  public boolean aggregateResults() {
    return configuredParameters != null && configuredParameters.length == 1;
  }

  /** Folds one row's min into the cross-row one. */
  private void accumulate(Object min) {
    if (context == null)
      // FIRST TIME
      context = min;
    else {
      if (context instanceof Number number && min instanceof Number number1 && !Type.castComparableNumberIsIdentity(number, number1)) {
        final Number[] casted = Type.castComparableNumber(number, number1);
        context = casted[0];
        min = casted[1];
      }

      if (compareValues(context, min) > 0)
        // MINOR
        context = min;
    }
  }

  @Override
  public boolean canMergePartials() {
    return aggregateResults();
  }

  @Override
  public void mergePartial(final SQLAggregatedFunction other) {
    final Object partial = ((SQLFunctionMin) other).context;
    if (partial != null)
      accumulate(partial);
  }

  public String getSyntax() {
    return "min(<field> [,<field>*])";
  }

  @Override
  public Object getResult() {
    return context;
  }

  /** Pure over its rows and arguments (issue #6190): a statement that holds the call keeps its execution plan. */
  @Override
  public boolean isDeterministic() {
    return true;
  }
}
