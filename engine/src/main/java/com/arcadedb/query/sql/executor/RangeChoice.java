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
package com.arcadedb.query.sql.executor;

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.exception.QueryTerminatedException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.query.sql.parser.BetweenCondition;
import com.arcadedb.query.sql.parser.BinaryCondition;
import com.arcadedb.query.sql.parser.BooleanExpression;
import com.arcadedb.query.sql.parser.Expression;

import java.util.List;

/**
 * The index searches of one AND block that nothing but the number of their entries tells apart: ranges on different indexes covering
 * as many conditions each (issue #16336). {@code WHERE x >= ? AND y >= ?}, with an index on each property, read the index the type
 * listed first, 180,000 entries where the other range held 20.
 * <p>
 * How many entries a range holds depends on its bounds, and a cached plan runs with other bounds than those it was planned for, the
 * literals of the statement included. So the step that reads the chosen index carries its choice, and a plan taken from the cache asks
 * it again ({@link #holdsFor}): the statement is planned anew only when the choice costs more than the planning would.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
final class RangeChoice {
  /**
   * How much wider than the narrowest range the chosen one may be before a cached plan is given up: below it, planning the statement
   * again would cost more than the entries it spares, and two ranges of about the same size would take turns.
   */
  private static final int  TOLERATED_FACTOR  = 2;
  private static final long TOLERATED_ENTRIES = 256;

  private final IndexSearchDescriptor[] candidates;
  private final int                     chosen;

  private RangeChoice(final IndexSearchDescriptor[] candidates, final int chosen) {
    this.candidates = candidates;
    this.chosen = chosen;
  }

  /**
   * The search with the fewest entries among {@code tied}, which carries the choice for the plans that reuse it. The first one, the
   * choice of the planner, on a tie, when an index cannot tell, or when the bounds are not known before the statement runs.
   */
  static IndexSearchDescriptor narrowestOf(final List<IndexSearchDescriptor> tied, final CommandContext context) {
    for (final IndexSearchDescriptor candidate : tied)
      if (!hasKnownBounds(candidate))
        return tied.getFirst();

    final IndexSearchDescriptor[] candidates = tied.toArray(new IndexSearchDescriptor[0]);
    final long[] entries = estimate(candidates, context);
    int narrowest = 0;
    if (entries != null)
      for (int i = 1; i < entries.length; i++)
        if (entries[i] < entries[narrowest])
          narrowest = i;
    candidates[narrowest].rangeChoice = new RangeChoice(candidates, narrowest);
    return candidates[narrowest];
  }

  /** Whether the index chosen is still worth reading for the bounds of this execution: at most twice the fewest entries, plus 256. */
  boolean holdsFor(final CommandContext context) {
    final long[] entries = estimate(candidates, context);
    if (entries == null)
      return true;
    long fewest = Long.MAX_VALUE;
    for (final long count : entries)
      fewest = Math.min(fewest, count);
    return entries[chosen] <= fewest * TOLERATED_FACTOR + TOLERATED_ENTRIES;
  }

  /** The indexes the choice was made among, for the plan. */
  String describe() {
    final StringBuilder names = new StringBuilder("narrowest range among ");
    for (int i = 0; i < candidates.length; i++)
      names.append(i == 0 ? "" : ", ").append(candidates[i].index.getName());
    return names.toString();
  }

  /** The entries each search reads with the parameters bound, or null when one of the indexes cannot tell. */
  private static long[] estimate(final IndexSearchDescriptor[] candidates, final CommandContext context) {
    // The pages read only to choose are not part of what a REPEATABLE_READ transaction read: they are released, and those its
    // statements pinned before are kept
    final TransactionContext tx = ((DatabaseInternal) context.getDatabase()).getTransactionIfExists();
    final int mark = tx != null ? tx.beginPinRecording() : TransactionContext.NOT_RECORDING;
    try {
      final long[] entries = new long[candidates.length];
      for (int i = 0; i < candidates.length; i++) {
        final IndexSearchDescriptor candidate = candidates[i];
        // The conditions are copied: those of a cached plan are shared by the threads that run it
        entries[i] = new FetchFromIndexStep(candidate.index, candidate.keyCondition.copy(),
            candidate.additionalRangeCondition == null ? null : candidate.additionalRangeCondition.copy(), context).estimateEntries();
        if (entries[i] < 0)
          return null;
      }
      return entries;
    } catch (final TimeoutException | QueryTerminatedException e) {
      throw e;
    } catch (final RuntimeException e) {
      // An index a concurrent DDL is changing, or a bound that cannot be read: the search itself answers for it, not the choice
      return null;
    } finally {
      if (tx != null) {
        tx.releasePinsSince(mark);
        tx.endPinRecording(mark);
      }
    }
  }

  /** Whether every value of the key is a literal or a bound parameter: nothing else is evaluated ahead of the statement. */
  private static boolean hasKnownBounds(final IndexSearchDescriptor search) {
    for (final BooleanExpression condition : search.getSubBlocks())
      if (!hasKnownBounds(condition))
        return false;
    return search.additionalRangeCondition == null || hasKnownBounds(search.additionalRangeCondition);
  }

  private static boolean hasKnownBounds(final BooleanExpression condition) {
    if (condition instanceof BinaryCondition comparison)
      return isKnown(comparison.getRight());
    return condition instanceof BetweenCondition between && isKnown(between.getSecond()) && isKnown(between.getThird());
  }

  private static boolean isKnown(final Expression value) {
    return value != null && (value.isLiteral() || SelectExecutionPlanner.isBareInputParameter(value));
  }
}
