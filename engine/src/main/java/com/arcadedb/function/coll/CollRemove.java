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
import com.arcadedb.utility.LongRangeList;

import java.util.ArrayList;
import java.util.List;

/**
 * coll.remove(list, index, [count]) - Returns a new list with element(s) removed starting at the given index.
 * If count is not provided, removes one element.
 * <p>
 * Removing a prefix or a suffix of a range leaves an arithmetic progression, so those two cases are answered in
 * constant space rather than by copying a list that costs no heap while it stays lazy (issue #6353). Cutting out
 * of the middle does not: the result is two progressions, which a Cypher LIST cannot be, so it is materialised.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class CollRemove extends AbstractCollFunction {
  @Override
  protected String getSimpleName() {
    return "remove";
  }

  @Override
  public int getMinArgs() {
    return 2;
  }

  @Override
  public int getMaxArgs() {
    return 3;
  }

  @Override
  public String getDescription() {
    return "Returns a new list with element(s) removed at the given index";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    checkArity(args);
    final List<Object> list = asList(args[0]);
    if (list == null)
      return null;
    if (args[1] == null)
      return null;

    // Issue #10850: a whole number or a type error - intValue() read 1.9 as 1 and 4294967297 as 1
    final long longIndex = CypherFunctionHelper.requireWholeNumberArgument(args[1], getName(), "index");
    if (longIndex < 0 || longIndex >= list.size())
      return indexOutOfRange(list, longIndex);
    final int index = (int) longIndex;
    if (args.length > 2 && args[2] == null)
      return null;
    // a count past the int range removes the rest of the list, which the int range covers: clamping keeps that answer
    final int count = args.length > 2 ?
        Math.clamp(CypherFunctionHelper.requireWholeNumberArgument(args[2], getName(), "count"), Integer.MIN_VALUE, Integer.MAX_VALUE) :
        1;
    final LongRangeList range = asRange(list);
    if (range != null) {
      // The removal below stops at the end of the list, so it removes min(count, size - index) elements.
      final int removed = Math.min(Math.max(count, 0), range.size() - index);
      if (index == 0)
        return range.subList(removed, range.size());
      if (index + removed >= range.size())
        return range.subList(0, index);
    }
    final List<Object> result = new ArrayList<>(list);
    // The elements behind the span move once, whatever the count: removing them one at a time moves them once per element removed
    final int removed = Math.min(Math.max(count, 0), result.size() - index);
    if (removed > 0)
      result.subList(index, index + removed).clear();
    return result;
  }

  /**
   * The answer for an index outside the list ({@code index < 0} or {@code index >= size}): coll.remove refuses it (issue #6403),
   * apoc.coll.remove answers the list unchanged ({@link ApocCollRemove}, issue #13795).
   */
  protected Object indexOutOfRange(final List<Object> list, final long index) {
    if (index < 0)
      throw new CommandSemanticException(getName() + "() does not support negative index: " + index);
    throw new CommandSemanticException(getName() + "() index " + index + " is out of range for list of size " + list.size());
  }
}
