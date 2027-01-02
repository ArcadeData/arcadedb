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
import com.arcadedb.database.Record;
import com.arcadedb.engine.BucketIterator;
import com.arcadedb.engine.LocalBucket;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.sql.parser.WhereClause;
import com.arcadedb.utility.ScanPressureReporter;

import java.util.Iterator;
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
  // #16310: the iterator, when the records the WHERE clause rejects can be given back to it for their memory to be used again
  private BucketIterator   recyclingIterator;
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
        // The scan starts and ends at the pages the @rid bounds of the WHERE name (issue #14290)
        iterator = RidPageRange.open(context.getDatabase().getSchema().getBucketById(bucketId),
            RidPageRange.boundsOf(whereClause.getBaseExpression()), fromPage, toPage,
            FetchFromClusterExecutionStep.ORDER_DESC == order, context);
        if (iterator instanceof BucketIterator bucketIterator && whereClause.keepsNoReferenceToTheRow()) {
          bucketIterator.expectRecycledRecords();
          recyclingIterator = bucketIterator;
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
              if (recyclingIterator != null)
                recyclingIterator.recycle(record);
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
  public void close() {
    // A SCAN STOPPED BEFORE ITS END (A LIMIT, A FAILURE) GIVES ITS READ-AHEAD BACK TO THE POOL NOW, NOT WHEN IT IS COLLECTED
    ScanPressureReporter.release(iterator);
    super.close();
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
