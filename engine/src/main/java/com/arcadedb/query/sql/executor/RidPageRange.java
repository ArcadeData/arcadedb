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

import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.engine.Bucket;
import com.arcadedb.engine.BucketIterator;
import com.arcadedb.engine.LocalBucket;
import com.arcadedb.query.sql.parser.AndBlock;
import com.arcadedb.query.sql.parser.BinaryCompareOperator;
import com.arcadedb.query.sql.parser.BinaryCondition;
import com.arcadedb.query.sql.parser.BooleanExpression;
import com.arcadedb.query.sql.parser.GeOperator;
import com.arcadedb.query.sql.parser.GtOperator;
import com.arcadedb.query.sql.parser.LeOperator;
import com.arcadedb.query.sql.parser.LtOperator;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

/**
 * Opens the scan of a bucket at the pages the {@code @rid} bounds of a WHERE clause name (issue #14290). The keyset
 * pagination idiom {@code WHERE @rid > :last LIMIT n} only matches records of the pages from the bound's on, so a scan that
 * starts at the first page loads every record before it just to reject it.
 * <p>
 * Only whole pages that hold no match are skipped: the WHERE clause still has to decide every record the scan returns.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
final class RidPageRange {
  private RidPageRange() {
  }

  /**
   * The conjuncts {@code @rid <, <=, >, >= value} of {@code where}, or null when it has none. Only a value that is a literal,
   * a parameter or a RID counts: any other one (a variable, a sub-query) may depend on the record.
   */
  static List<BooleanExpression> boundsOf(final BooleanExpression where) {
    if (where instanceof final AndBlock and) {
      List<BooleanExpression> bounds = null;
      for (final BooleanExpression conjunct : and.getSubBlocks())
        if (isBound(conjunct)) {
          if (bounds == null)
            bounds = new ArrayList<>(2);
          bounds.add(conjunct);
        }
      return bounds;
    }
    return isBound(where) ? List.of(where) : null;
  }

  private static boolean isBound(final BooleanExpression condition) {
    if (!(condition instanceof final BinaryCondition binary) || !RIDFilter.isPushable(binary) || !binary.getRight().isLiteral(true))
      return false;
    final BinaryCompareOperator operator = binary.getOperator();
    return operator instanceof GtOperator || operator instanceof GeOperator || operator instanceof LtOperator
        || operator instanceof LeOperator;
  }

  /**
   * Opens the scan of {@code bucket}, restricted to the pages that can hold a record {@code bounds} accept. The bounds are
   * resolved here, against the parameters of this execution, so a cached plan can keep them.
   *
   * @param bounds     what {@link #boundsOf} returned, null for no bound
   * @param fromPage   first page of the range a parallel scan assigned to the caller, or -1 for the whole bucket
   * @param toPage     page that range stops at, excluded, or -1 for the last page of the bucket
   * @param descending true to scan backwards, when the caller has no page range: a backward scan cannot be given one, so
   *                   the bounds only tell whether the bucket has to be read at all
   */
  static Iterator<Record> open(final Bucket bucket, final List<BooleanExpression> bounds, final int fromPage, final int toPage,
      final boolean descending, final CommandContext context) {
    int from = Math.max(fromPage, 0);
    int to = toPage;

    final RIDFilter filter = bounds != null && bucket instanceof LocalBucket ? resolve(bounds, context) : null;
    if (filter != null) {
      final int bucketId = bucket.getFileId();
      // The bounds lie wholly before or after this bucket: an empty range of pages
      if (!filter.acceptsBucket(bucketId))
        return ((LocalBucket) bucket).iterator(0, 0);

      final int recordsInPage = ((LocalBucket) bucket).getMaxRecordsInPage();
      final RID lower = filter.lowerBound();
      if (lower != null && lower.getBucketId() == bucketId && lower.getPosition() > 0)
        from = Math.max(from, (int) Math.min(lower.getPosition() / recordsInPage, Integer.MAX_VALUE));

      final RID upper = filter.upperBound();
      if (upper != null && upper.getBucketId() == bucketId && upper.getPosition() >= 0) {
        // In long: the page of a position far past the end of the bucket does not fit an int, and bounds nothing
        final long end = upper.getPosition() / recordsInPage + 1;
        // -1 is "to the last page", so any end is narrower than it
        if (end <= Integer.MAX_VALUE && (to < 0 || end < to))
          to = (int) end;
      }
    }

    final Iterator<Record> iterator;
    if (descending && fromPage < 0)
      iterator = bucket.inverseIterator();
    else
      iterator = from == 0 && to < 0 ? bucket.iterator() : ((LocalBucket) bucket).iterator(from, to);
    if (iterator instanceof BucketIterator scan)
      scan.stopWhenOutOfMemory(WorkGuard.forCommandDeadline(context));
    return iterator;
  }

  /** The bounds folded into a range, or null when one cannot be resolved: the WHERE clause then decides, or fails, per record. */
  private static RIDFilter resolve(final List<BooleanExpression> bounds, final CommandContext context) {
    try {
      return RIDFilter.resolve(bounds, context);
    } catch (final RuntimeException e) {
      return null;
    }
  }
}
