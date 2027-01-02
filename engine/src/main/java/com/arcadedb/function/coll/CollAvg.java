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

import com.arcadedb.function.cypher.CypherFunctionHelper;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.utility.LongRangeList;

import java.util.List;

/**
 * coll.avg(list) - Returns the average of a list of numbers, or null if the list is empty.
 * <p>
 * The mean of an arithmetic progression is the midpoint of its endpoints, so a range is answered without walking it
 * (issue #6403).
 */
public class CollAvg extends AbstractCollFunction {
  @Override
  protected String getSimpleName() {
    return "avg";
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
  public String getDescription() {
    return "Returns the average of a list of numbers, or null if the list is empty";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    checkArity(args);
    final List<Object> list = asList(args[0]);
    if (list == null)
      return null;

    final LongRangeList range = asRange(list);
    if (range != null)
      return range.isEmpty() ? null : CollSum.rangeSum(range) / range.size();

    double sum = 0.0;
    int count = 0;
    for (final Object item : list) {
      final Number number = numberOf(item);
      if (number != null) {
        sum += number.doubleValue();
        count++;
      }
    }
    return count == 0 ? null : sum / count;
  }

  /** The number an element adds, null to skip it: a null element counts for nothing here. */
  protected Number numberOf(final Object item) {
    return CypherFunctionHelper.requireNumberArgument(item, getName());
  }
}
