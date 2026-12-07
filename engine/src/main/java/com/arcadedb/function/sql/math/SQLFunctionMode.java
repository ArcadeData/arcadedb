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

  /**
   * Keyed by {@link DistinctNumericKey#canonicalize(Object)}, so values that compare equal are one value (1, 1L and 1.0, 19.9 and
   * 19.90), as in GROUP BY, DISTINCT and count(DISTINCT) (issue #14264).
   */
  private final Map<Object, Occurrences> seen     = new HashMap<>();
  private       int                      max      = 0;
  private final List<Object>             maxElems = new ArrayList<>();

  /** How many times a value was seen, and the first value seen under its key: the one reported in the result. */
  private static final class Occurrences {
    private final Object first;
    private       int    times;

    private Occurrences(final Object first) {
      this.first = first;
    }
  }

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
      for (final Object o : MultiValue.getMultiValueIterable(params[0]))
        evaluate(o);
    } else
      evaluate(params[0]);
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

  private void evaluate(final Object value) {
    if (value == null)
      return;

    final Object key = DistinctNumericKey.canonicalize(value);
    Occurrences occurrences = seen.get(key);
    if (occurrences == null) {
      occurrences = new Occurrences(value);
      seen.put(key, occurrences);
    }

    final int count = ++occurrences.times;
    if (count > max) {
      max = count;
      maxElems.clear();
      maxElems.add(occurrences.first);
    } else if (count == max)
      maxElems.add(occurrences.first);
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
