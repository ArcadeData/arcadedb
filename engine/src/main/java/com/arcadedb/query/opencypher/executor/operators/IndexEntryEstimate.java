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
package com.arcadedb.query.opencypher.executor.operators;

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.TransactionContext;
import com.arcadedb.index.FloatingKeyBound;
import com.arcadedb.index.IndexCursor;
import com.arcadedb.index.IndexException;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.schema.Type;

import java.util.List;
import java.util.function.LongSupplier;

/**
 * How many entries of an index the keys of a seek, or the range of a scan, hold with the values of this execution (issues #16307 and
 * #16308). A plan is made once for a statement and run with other values, so which of the indexes the WHERE bounds is the one to read is
 * asked when the statement runs, for about what opening a cursor on each costs.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public final class IndexEntryEstimate {
  /** An index cannot tell, or a concurrent DDL is changing it. */
  public static final long UNKNOWN = -1L;
  /** A seek that finds no more entries than this is read without asking what else could serve: to ask costs as much. */
  public static final long FEW     = 32L;
  /** The most keys of a list that are looked at: past it, they are sampled. */
  private static final int MAX_KEYS = 64;

  private IndexEntryEstimate() {
  }

  /**
   * Runs {@code estimate} and forgets what it read: the pages read only to choose are not part of what a REPEATABLE_READ transaction
   * read, so they are released, and those its statements pinned before are kept.
   *
   * @return the entries, or {@link #UNKNOWN}
   */
  public static long of(final CommandContext context, final LongSupplier estimate) {
    final TransactionContext tx = ((DatabaseInternal) context.getDatabase()).getTransactionIfExists();
    final int mark = tx != null ? tx.beginPinRecording() : TransactionContext.NOT_RECORDING;
    try {
      return estimate.getAsLong();
    } catch (final IndexException | IllegalArgumentException e) {
      return UNKNOWN;
    } finally {
      if (tx != null) {
        tx.releasePinsSince(mark);
        tx.endPinRecording(mark);
      }
    }
  }

  /** The entries between two bounds of the leading column of {@code index}, null for an open side. */
  static long ofRange(final TypeIndex index, final NodeIndexRangeScan.KeyBounds bounds) {
    return index.estimateRange(bounds.lower() != null ? new Object[] { bounds.lower() } : null, bounds.lowerInclusive(),
        bounds.upper() != null ? new Object[] { bounds.upper() } : null, bounds.upperInclusive());
  }

  /** {@link #of} the entries between {@code bounds}. */
  public static long ofRange(final CommandContext context, final TypeIndex index, final NodeIndexRangeScan.KeyBounds bounds) {
    return of(context, () -> ofRange(index, bounds));
  }

  /**
   * {@link #of} the entries under {@code keys}, whole keys or prefixes of one length, each counted as one at least for the lookup it takes.
   *
   * @param cap where the count can stop: any answer above it means "more"
   */
  public static long ofKeys(final CommandContext context, final TypeIndex index, final List<Object[]> keys, final long cap) {
    if (keys.size() > cap)
      return keys.size();
    return of(context, () -> {
      final Type[] keyTypes = index.getKeyTypes();
      final boolean ordered = index.supportsOrderedIterations();
      final int looked = Math.min(keys.size(), MAX_KEYS);
      final double share = (double) keys.size() / Math.max(1, looked);
      long total = 0L;
      for (int i = 0; i < looked && total * share <= cap; i++) {
        final Object[] key = keys.get((int) (i * share));
        final long entries = ordered ? ofKey(index, keyTypes, key) : countKey(index, key, cap - total);
        if (entries < 0)
          return UNKNOWN;
        total += Math.max(1L, entries);
      }
      return (long) (total * share);
    });
  }

  private static long ofKey(final TypeIndex index, final Type[] keyTypes, final Object[] key) {
    if (FloatingKeyBound.hasLooseSlot(keyTypes, key))
      return index.estimateRange(FloatingKeyBound.widenedKey(keyTypes, key, false), true, FloatingKeyBound.widenedKey(keyTypes, key, true),
          true);
    final List<Object[]> equalKeys = index.equalNumberKeys(key);
    if (equalKeys == null)
      return index.estimateRange(key, true, key, true);
    long total = 0L;
    for (int i = 0; i < equalKeys.size(); i++) {
      final long entries = index.estimateRange(equalKeys.get(i), true, equalKeys.get(i), true);
      if (entries < 0)
        return UNKNOWN;
      total += entries;
    }
    return total;
  }

  /** A hash index has no positions to subtract: its entries are read, without a record, one past {@code limit} at most. */
  private static long countKey(final TypeIndex index, final Object[] key, final long limit) {
    long entries = 0L;
    try (final IndexCursor cursor = index.get(key, (int) Math.min(limit + 1, Integer.MAX_VALUE))) {
      while (entries <= limit && cursor.hasNext()) {
        cursor.next();
        ++entries;
      }
    }
    return entries;
  }
}
