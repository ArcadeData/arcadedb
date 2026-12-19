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
package com.arcadedb.function.sql.coll;

import com.arcadedb.database.Identifiable;
import com.arcadedb.function.DistinctValueSet;
import com.arcadedb.function.sql.SQLAggregatedCollectionFunction;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.MultiValue;

import java.util.Collection;
import java.util.Set;

/**
 * This operator can work as aggregate or inline. If only one argument is passed than aggregates, otherwise executes, and returns,
 * the DIFFERENCE between the collections received as parameters: the first one less the items of all the others. Works also with no
 * collection values.
 * <p>
 * As an aggregate the result is the first non-null value less the values of the rows after it, so it depends on the order the rows
 * reach the function: order them in a subquery when a stable answer is needed.
 *
 * @author Luca Garulli (l.garulli--(at)--arcadedata.com)
 */
public class SQLFunctionDifference extends SQLAggregatedCollectionFunction<Set<Object>> {
  public static final String NAME = "difference";

  public SQLFunctionDifference() {
    super(NAME);
  }

  @Override
  public int getMinArgs() {
    return 1;
  }

  @SuppressWarnings("unchecked")
  public Object execute(final Object self, final Identifiable currentRecord, final Object currentResult, final Object[] params,
      final CommandContext context) {
    if (params[0] == null)
      return null;

    if (params.length == 1) {
      // AGGREGATION MODE (STATEFUL): THE ITEMS OF THE FIRST VALUE, LESS THOSE OF EVERY VALUE AFTER IT
      final Object items = MultiValue.isSequenceArray(params[0]) ? MultiValue.getMultiValueAsList(params[0]) : params[0];
      // THE PARAMETER NAMED context IS THE COMMAND CONTEXT, NOT THE ACCUMULATED SET: this.context
      if (this.context == null) {
        this.context = new DistinctValueSet();
        if (items instanceof Collection<?> collection)
          this.context.addAll((Collection<Object>) collection);
        else
          this.context.add(items);
      } else if (items instanceof Collection<?> collection)
        this.context.removeAll((Collection<Object>) collection);
      else
        this.context.remove(items);
      return null;
    }

    // IN-LINE MODE (STATELESS)
    final Set<Object> result = new DistinctValueSet();

    boolean first = true;
    for (final Object param : params) {
      // a list stored as ARRAY_OF_LONGS / ARRAY_OF_DOUBLES is a primitive array: it is the list of its items, not one item (issue
      // #12896). A byte[] is a BINARY value and stays one item
      final Object iParameter = MultiValue.isSequenceArray(param) ? MultiValue.getMultiValueAsList(param) : param;
      if (first) {
        if (iParameter instanceof Collection<?>) {
          result.addAll((Collection<Object>) iParameter);
        } else {
          result.add(iParameter);
        }
      } else {
        if (iParameter instanceof Collection<?>) {
          result.removeAll((Collection<Object>) iParameter);
        } else {
          result.remove(iParameter);
        }
      }

      first = false;
    }

    return result;

  }

  public String getSyntax() {
    return "difference(<field> [, <field>]*)";
  }

  /**
   * The inline mode answers on its own arguments, and the aggregation keeps the items of the first value only, which every row
   * after it can just shrink: the input never grows what is held, so nothing is charged (issue #9793).
   */
  @Override
  public boolean holdsEveryValue() {
    return false;
  }
}
