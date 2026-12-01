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
import com.arcadedb.function.DistinctNumericKey;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.MultiValue;
import com.arcadedb.function.sql.SQLAggregatedFunction;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Compute the mode (or multimodal) value for a field. The scores in the field's distribution that occurs more frequently. Nulls are
 * ignored in the calculation.
 *
 * @author Fabrizio Fortino
 */
public class SQLFunctionMode extends SQLAggregatedFunction {

  public static final String NAME = "mode";

  // THE TIMES EACH VALUE WAS SEEN, KEYED SO THAT VALUES THAT COMPARE EQUAL ARE ONE VALUE (1, 1L and 1.0, 19.9 and 19.90), AS IN
  // GROUP BY, DISTINCT AND count(DISTINCT): THE KEY OF A VALUE IS NOT ITS CLASS-SPECIFIC equals()
  private final Map<Object, Integer> seen     = new HashMap<Object, Integer>();
  // THE FIRST VALUE SEEN UNDER EACH KEY, THE ONE THE ANSWER HOLDS FOR IT
  private final Map<Object, Object>  firstSeen = new HashMap<Object, Object>();
  private       int                  max      = 0;
  private final List<Object>         maxElems = new ArrayList<Object>();

  public SQLFunctionMode() {
    super(NAME);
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
  public Object execute(final Object self, final Identifiable currentRecord, final Object currentResult, final Object[] params,
      final CommandContext context) {

    if (MultiValue.isMultiValue(params[0])) {
      for (final Object o : MultiValue.getMultiValueIterable(params[0])) {
        max = evaluate(o, 1, seen, maxElems, max);
      }
    } else {
      max = evaluate(params[0], 1, seen, maxElems, max);
    }
    return getResult();
  }

  @Override
  public Object getResult() {
    return maxElems.isEmpty() ? null : maxElems;
  }

  @Override
  public String getSyntax() {
    return NAME + "(<field>)";
  }

  @Override
  public boolean aggregateResults() {
    return true;
  }

  private int evaluate(final Object value, final int times, final Map<Object, Integer> iSeen, final List<Object> iMaxElems, int iMax) {
    if (value != null) {
      final Object key = DistinctNumericKey.canonicalize(value);
      final Object first = firstSeen.putIfAbsent(key, value);
      final Object representative = first != null ? first : value;
      final int count = iSeen.merge(key, times, Integer::sum);
      if (count > iMax) {
        iMax = count;
        iMaxElems.clear();
        iMaxElems.add(representative);
      } else if (count == iMax) {
        iMaxElems.add(representative);
      }
    }
    return iMax;
  }

  /** Keeps every value it aggregates until the aggregation ends (issue #8591). */
  @Override
  public boolean holdsEveryValue() {
    return true;
  }

  @Override
  public long getHeldValues() {
    return seen.size();
  }
}
