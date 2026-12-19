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

import com.arcadedb.database.ImmutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.engine.Bucket;
import com.arcadedb.engine.BucketIterator;
import com.arcadedb.engine.LocalBucket;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.sql.parser.AndBlock;
import com.arcadedb.query.sql.parser.BinaryCondition;
import com.arcadedb.query.sql.parser.BooleanExpression;
import com.arcadedb.query.sql.parser.GeOperator;
import com.arcadedb.query.sql.parser.GtOperator;
import com.arcadedb.query.sql.parser.LeOperator;
import com.arcadedb.query.sql.parser.LtOperator;
import com.arcadedb.query.sql.parser.WhereClause;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.logging.Level;

/**
 * A combined scan + filter step that evaluates the WHERE predicate immediately after loading each record,
 * avoiding the overhead of creating ResultInternal wrappers for records that don't match the filter.
 * <p>
 * A surviving record is handed downstream as a plain wrapper around the {@link ImmutableDocument}
 * it was read from, so every column is still deserialized one at a time, on demand, and only if something actually asks
 * for it. This step used to carry a second "column projection push-down" phase that pre-extracted the SELECT-listed
 * columns into the row instead; it was unreachable by construction and has been removed - see issue #5756 and the note
 * on {@code SelectExecutionPlanner#handleTypeAsTarget}.
 * <p>
 * A candidate the WHERE clause rejects is pointed at the next record instead of being replaced (issue #10655), so an
 * expression evaluated by the clause - a custom SQL function included - must not keep the row it is given (or
 * {@code $current}) past its own evaluation: a row kept that way would answer a later record. Values read from it are
 * unaffected.
 */
public class ScanWithFilterStep extends AbstractExecutionStep {

  private final int         bucketId;
  private final WhereClause whereClause;
  private       Object      order;
  private       long        totalFetched  = 0L;
  private       long        totalFiltered = 0L;
  private       boolean     warnedAboutSkippedRecords;
  // #8523: the page range [fromPage, toPage) a parallel scan assigned to this step, or -1/-1 for the whole bucket
  private       int         fromPage      = -1;
  private       int         toPage        = -1;

  private Iterator<Record> iterator;
  // #10655: the last candidate the WHERE clause rejected, which the next record reuses instead of a new ResultInternal.
  // This relies on WHERE evaluation not keeping a reference to the row ($current) past its own evaluation: whatever
  // kept one would see the next record once the row is re-pointed. Values read from the row are unaffected
  private ResultInternal   rejectedCandidate;

  public ScanWithFilterStep(final int bucketId, final WhereClause whereClause, final CommandContext context) {
    super(context);
    this.bucketId = bucketId;
    this.whereClause = whereClause;
  }

  public void setOrder(final Object order) {
    this.order = order;
  }

  /** The page range of a parallel type scan's unit of work (issue #8523): see {@link FetchFromClusterExecutionStep#setPageRange}. */
  public void setPageRange(final int fromPage, final int toPage) {
    this.fromPage = fromPage;
    this.toPage = toPage;
  }

  public int getBucketId() {
    return bucketId;
  }

  public WhereClause getWhereClause() {
    return whereClause;
  }

  @Override
  public ResultSet syncPull(final CommandContext context, final int nRecords) throws TimeoutException {
    pullPrevious(context, nRecords);
    // A filter that rejects every record scans the whole bucket inside one hasNext() (issue #6266).
    final WorkGuard guard = WorkGuard.forCommandDeadline(context);
    final long begin = context.isProfiling() ? System.nanoTime() : 0;
    try {
      if (iterator == null) {
        final Bucket bucket = context.getDatabase().getSchema().getBucketById(bucketId);
        if (fromPage < 0 && FetchFromClusterExecutionStep.ORDER_DESC == order)
          iterator = bucket.inverseIterator();
        else {
          // A WHERE that bounds @rid (the keyset pagination idiom WHERE @rid > :last LIMIT n) only matches records of the
          // pages from the bound's on: the scan starts there instead of loading every record before it just to reject it
          final int[] ridPages = bucket instanceof final LocalBucket local ? ridPageRange(local, context) : null;
          if (ridPages == null && fromPage < 0)
            iterator = bucket.iterator();
          else {
            int from = Math.max(fromPage, 0);
            int to = toPage;
            if (ridPages != null) {
              from = Math.max(from, ridPages[0]);
              if (ridPages[1] > -1 && (to < 0 || ridPages[1] < to))
                to = ridPages[1];
            }
            iterator = ((LocalBucket) bucket).iterator(from, to);
          }
        }
      }

      return new ResultSet() {
        int nFetched = 0;
        Result nextItem = null;

        private void fetchNextItem() {
          nextItem = null;
          while (iterator.hasNext()) {
            guard.check();
            final Record record = iterator.next();
            totalFetched++;

            // Evaluate WHERE on the document itself: every field access is lazily deserialized on demand. A candidate the
            // clause rejected is pointed at this record rather than replaced (#10655): only a match leaves the scan
            ResultInternal candidate = rejectedCandidate;
            if (candidate == null || !candidate.rewrapElement(record))
              candidate = new ResultInternal(record);
            rejectedCandidate = null;

            // Set $current before WHERE evaluation so method calls (e.g. split()) resolve correctly
            context.setVariable("current", candidate);

            final long filterBegin = context.isProfiling() ? System.nanoTime() : 0;
            try {
              if (whereClause.matchesFilters(candidate, context)) {
                nextItem = candidate;
                context.setVariable("current", nextItem);
                return;
              }
              totalFiltered++;
              rejectedCandidate = candidate;
            } finally {
              if (context.isProfiling())
                cost += System.nanoTime() - filterBegin;
            }
          }
          // THE SCAN IS OVER: A FINISHED STEP DOES NOT KEEP THE LAST REJECTED RECORD REACHABLE
          rejectedCandidate = null;
          warnIfRecordsSkipped();
        }

        @Override
        public boolean hasNext() {
          if (nFetched >= nRecords)
            return false;
          if (nextItem == null)
            fetchNextItem();
          return nextItem != null;
        }

        @Override
        public Result next() {
          if (nFetched >= nRecords)
            throw new NoSuchElementException();
          if (nextItem == null)
            fetchNextItem();
          if (nextItem == null)
            throw new NoSuchElementException();

          final Result result = nextItem;
          nextItem = null;
          nFetched++;
          return result;
        }
      };
    } finally {
      if (context.isProfiling())
        cost += System.nanoTime() - begin;
    }
  }

  /**
   * The pages of {@code bucket} that can hold a record the {@code @rid} bounds of the WHERE clause accept, as
   * {@code {firstPage, pageAfterTheLast}} (the second one -1 for no upper bound), or null when the clause has no such bound
   * on this bucket. Only the top-level conjuncts {@code @rid <, <=, >, >= value} count, so the clause still decides every
   * record of the range: this only skips whole pages the bounds exclude. A bound that cannot be resolved without a record
   * (a variable, a sub-query) narrows nothing.
   */
  private int[] ridPageRange(final LocalBucket bucket, final CommandContext context) {
    final BooleanExpression base = whereClause.getBaseExpression();
    if (base == null)
      return null;
    List<BooleanExpression> bounds = null;
    final List<BooleanExpression> conjuncts = base instanceof final AndBlock and ? and.getSubBlocks() : List.of(base);
    for (final BooleanExpression conjunct : conjuncts)
      if (conjunct instanceof final BinaryCondition binary && RIDFilter.isPushable(binary) && binary.getRight().isLiteral(true)
          && (binary.getOperator() instanceof GtOperator || binary.getOperator() instanceof GeOperator
          || binary.getOperator() instanceof LtOperator || binary.getOperator() instanceof LeOperator)) {
        if (bounds == null)
          bounds = new ArrayList<>(2);
        bounds.add(binary);
      }
    if (bounds == null)
      return null;

    final RIDFilter filter;
    try {
      filter = RIDFilter.resolve(bounds, context);
    } catch (final RuntimeException e) {
      return null;
    }
    final int maxRecordsInPage = bucket.getMaxRecordsInPage();
    final RID lower = filter.lowerBound();
    final RID upper = filter.upperBound();
    final int from = lower != null && lower.getBucketId() == bucketId && lower.getPosition() > 0 ?
        (int) (lower.getPosition() / maxRecordsInPage) :
        0;
    final int to = upper != null && upper.getBucketId() == bucketId && upper.getPosition() >= 0 ?
        (int) (upper.getPosition() / maxRecordsInPage) + 1 :
        -1;
    return from == 0 && to < 0 ? null : new int[] { from, to };
  }

  /**
   * Surfaces #6015's {@link BucketIterator#getSkippedRecordCount()} to a real caller: once the scan is exhausted,
   * log a one-time warning if any record was skipped as corrupted or a confirmed-broken multi-page chain, so a
   * truncated result does not silently look like "the bucket just has fewer records".
   */
  private void warnIfRecordsSkipped() {
    if (warnedAboutSkippedRecords || !(iterator instanceof final BucketIterator bucketIterator))
      return;

    final long skipped = bucketIterator.getSkippedRecordCount();
    if (skipped > 0) {
      warnedAboutSkippedRecords = true;
      LogManager.instance().log(this, Level.WARNING,
          "Scan of bucket %d skipped %d record(s) that could not be read (corrupted or a broken multi-page chain); "
              + "the result may be incomplete, run CHECK DATABASE to investigate", bucketId, skipped);
    }
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    String result = ExecutionStepInternal.getIndent(depth, indent) + "+ SCAN WITH FILTER BUCKET " + bucketId
        + " (" + context.getDatabase().getSchema().getBucketById(bucketId).getName() + ")";
    if (context.isProfiling())
      result += " (" + getCostFormatted() + ")";
    result += "\n" + ExecutionStepInternal.getIndent(depth, indent) + "  " + whereClause;
    return result;
  }

  @Override
  public boolean canBeCached() {
    return true;
  }

  @Override
  public ExecutionStep copy(final CommandContext context) {
    final ScanWithFilterStep copy = new ScanWithFilterStep(this.bucketId, this.whereClause.copy(), context);
    copy.setOrder(this.order);
    return copy;
  }
}
