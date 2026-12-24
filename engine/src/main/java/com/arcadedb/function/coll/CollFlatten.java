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
import com.arcadedb.query.sql.executor.ExpressionHeapLimit;
import com.arcadedb.query.sql.executor.MultiValue;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.utility.LongRangeList;

import java.util.ArrayList;
import java.util.List;

/**
 * coll.flatten(list, [recursive | depth]) - Flattens nested lists into a single list.
 * As in APOC's {@code apoc.coll.flatten(list, recursive)}, the second argument is a boolean: {@code false} (the default)
 * flattens one level, {@code true} flattens every level, and a {@code null} list answers the empty list (issue #12108).
 * ArcadeDB also accepts a whole number there, the depth to flatten: 0 returns the list unchanged, -1 flattens every
 * level. A {@code null} second argument returns null.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class CollFlatten extends AbstractCollFunction {
  @Override
  protected String getSimpleName() {
    return "flatten";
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
    return "Flattens nested lists into a single list";
  }

  @Override
  public Object execute(final Object[] args, final CommandContext context) {
    checkArity(args);
    final List<Object> list = asList(args[0]);
    if (list == null)
      return new ArrayList<>();

    int maxDepth = 1; // default: flatten one level
    if (args.length > 1) {
      if (args[1] == null)
        return null;
      if (args[1] instanceof Boolean recursive)
        // APOC's recursive flag: true flattens every level (issue #12108 - it used to be read the other way round)
        maxDepth = recursive ? -1 : 1;
      else
        // A caller mistake here is a client error, exactly like every other argument in the family (issue
        // #6403) - args[1] used to fall through every branch silently and leave maxDepth at its default instead
        // of raising, so coll.flatten([[1]], 'x') answered as though depth had been omitted (code review).
        // Issue #10850: a whole number - intValue() read 1.9 as 1 and wrapped 4294967297 to 1. A depth past the int
        // range is deeper than any list nests, so clamping keeps the answer
        maxDepth = Math.clamp(CypherFunctionHelper.requireWholeNumberArgument(args[1], getName(), "depth"), Integer.MIN_VALUE,
            Integer.MAX_VALUE);
    }

    if (asRange(list) != null)
      // A range holds longs and nothing else, so it is already flat at every depth - including depth 0, where the
      // answer is the input. Copying it materialised a range that costs no heap while it stays lazy (issue #6353).
      return list;

    if (maxDepth == 0)
      return new ArrayList<>(list);

    final List<Object> result = new ArrayList<>();
    flatten(list, result, maxDepth, 0, new Walk(context, getName() + "()", WorkGuard.forCommandDeadline(context)));
    return result;
  }

  /** A list held more than once is flattened every time, so the walk can be far larger than what the query holds. */
  private static final class Walk {
    private final CommandContext context;
    private final String         operation;
    private final WorkGuard      guard;
    private       int            steps;
    private       int            next = ExpressionHeapLimit.SMALL_ELEMENTS;

    private Walk(final CommandContext context, final String operation, final WorkGuard guard) {
      this.context = context;
      this.operation = operation;
      this.guard = guard;
    }

    private void step(final int size) {
      guard.checkPeriodically(steps++);
      if (size >= next) {
        ExpressionHeapLimit.checkElements(context, operation, size);
        next += ExpressionHeapLimit.SMALL_ELEMENTS;
      }
    }
  }

  private void flatten(final List<Object> source, final List<Object> result, final int maxDepth, final int currentDepth,
      final Walk walk) {
    for (final Object item : source) {
      walk.step(result.size());
      // A nested list stored as ARRAY_OF_LONGS / ARRAY_OF_DOUBLES is a primitive array: it is flattened like any other nested
      // list instead of being kept as one element (issue #11582). A byte[] is a BINARY value, not a sequence, and stays whole
      if ((item instanceof List || MultiValue.isSequenceArray(item)) && (maxDepth == -1 || currentDepth < maxDepth))
        flatten(MultiValue.getMultiValueAsList(item), result, maxDepth, currentDepth + 1, walk);
      else
        result.add(item);
    }
  }
}
