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

import com.arcadedb.database.Record;
import com.arcadedb.engine.Bucket;
import com.arcadedb.engine.BucketIterator;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.log.LogManager;
import com.arcadedb.query.sql.parser.BooleanExpression;
import com.arcadedb.utility.ScanPressureReporter;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.logging.Level;

/**
 * @author Luigi Dell'Aquila (luigi.dellaquila-(at)-gmail.com)
 */
public class FetchFromClusterExecutionStep extends AbstractExecutionStep {

  public static final Object            ORDER_ASC    = "ASC";
  public static final Object            ORDER_DESC   = "DESC";
  private final       QueryPlanningInfo queryPlanning;
  private final       int               bucketId;
  private             Object            order;
  private             long              totalFetched = 0L;
  private             boolean           warnedAboutSkippedRecords;
  // #8523: the page range [fromPage, toPage) a parallel scan assigned to this step, or -1/-1 for the whole bucket
  private             int               fromPage     = -1;
  private             int               toPage       = -1;
  // #14290: the @rid bounds of the WHERE a later step applies, which narrow the pages to read, or null for none
  private             List<BooleanExpression> ridBounds;

  private Iterator<Record> iterator;

  public FetchFromClusterExecutionStep(final int bucketId, final CommandContext context) {
    this(bucketId, null, null, context);
  }

  public FetchFromClusterExecutionStep(final int bucketId, final QueryPlanningInfo queryPlanning, final Object order,
      final CommandContext context) {
    super(context);
    this.bucketId = bucketId;
    this.queryPlanning = queryPlanning;
    this.order = order;
  }

  @Override
  public ResultSet syncPull(final CommandContext context, final int nRecords) throws TimeoutException {
    pullPrevious(context, nRecords);
    // A blocking consumer (aggregation, ORDER BY, DISTINCT) with no WHERE to guard can otherwise drain
    // the whole bucket past arcadedb.command.timeout without anything ever checking it (issue #6465).
    final WorkGuard guard = WorkGuard.forCommandDeadline(context);
    final long begin = context.isProfiling() ? System.nanoTime() : 0;
    try {
      if (iterator == null) {
        // #5636: report an unknown bucket the way the by-name path does. Targeting one by id (SELECT FROM
        // bucket:9999) escaped as a raw SchemaException from the lookup, while SELECT FROM bucket:unknown got
        // "Bucket 'x' does not exist" from the planner - the same mistake, two different error contracts.
        final Bucket bucket = context.getDatabase().getSchema().getBucketByIdIfExists(bucketId);
        if (bucket == null)
          throw new SchemaException("Bucket with id " + bucketId + " does not exist");

        iterator = RidPageRange.open(bucket, ridBounds, fromPage, toPage, order == ORDER_DESC, context);
      }
      return new ResultSet() {
        int nFetched = 0;

        @Override
        public boolean hasNext() {
          final long begin1 = context.isProfiling() ? System.nanoTime() : 0;
          try {
            if (nFetched >= nRecords)
              return false;

            //TODO
//            if (ORDER_DESC == order) {
//              return iterator.hasPrevious();
//            } else {
            final boolean hasNext = iterator.hasNext();
            if (!hasNext)
              warnIfRecordsSkipped();
            return hasNext;
//            }
          } finally {
            if (context.isProfiling()) {
              cost += System.nanoTime() - begin1;
            }
          }
        }

        @Override
        public Result next() {
          final long begin1 = context.isProfiling() ? System.nanoTime() : 0;
          try {
            if (nFetched >= nRecords)
              throw new NoSuchElementException();

            guard.check();

//            if (ORDER_DESC == order && !iterator.hasPrevious()) {
//              throw new NoSuchElementException();
//            } else
            if (!iterator.hasNext()) {
              throw new NoSuchElementException();
            }

            Record record = null;
//            if (ORDER_DESC == order) {
//              record = iterator.previous();
//            } else {
            record = iterator.next();
//            }
            ++nFetched;
            ++totalFetched;

            final ResultInternal result = new ResultInternal(record);
            context.setVariable("current", result);

            return result;

          } finally {
            if (context.isProfiling()) {
              cost += System.nanoTime() - begin1;
            }
          }
        }
      };
    } finally {
      if (context.isProfiling()) {
        cost += System.nanoTime() - begin;
      }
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
  public String prettyPrint(final int depth, final int indent) {
    String result =
        ExecutionStepInternal.getIndent(depth, indent) + "+ FETCH FROM BUCKET " + bucketId + " (" + context.getDatabase()
            .getSchema().getBucketById(bucketId)
            .getName() + ") " + (ORDER_DESC.equals(order) ? "DESC" : "ASC" + " = " + totalFetched + " RECORDS");
    if (context.isProfiling())
      result += " (" + getCostFormatted() + ")" + ScanPressureReporter.describe(iterator);
    return result;
  }

  @Override
  public void close() {
    // A SCAN STOPPED BEFORE ITS END (A LIMIT, A FAILURE) GIVES ITS READ-AHEAD BACK TO THE POOL NOW, NOT WHEN IT IS COLLECTED
    if (iterator instanceof ScanPressureReporter reporter)
      reporter.releaseReadAhead();
    super.close();
  }

  public void setOrder(final Object order) {
    this.order = order;
  }

  /**
   * Restricts the scan to the pages {@code [fromPage, toPage)} of the bucket, forward: the unit of work of a parallel
   * type scan (issue #8523). {@code toPage} -1 scans to the last page.
   */
  public void setPageRange(final int fromPage, final int toPage) {
    this.fromPage = fromPage;
    this.toPage = toPage;
  }

  /**
   * The {@code @rid} bounds ({@link RidPageRange#boundsOf}) of the WHERE clause a later step of the plan filters the records
   * with: the scan skips the pages they exclude, and still returns records that do not match (issue #14290).
   */
  void setRidBounds(final List<BooleanExpression> ridBounds) {
    this.ridBounds = ridBounds;
  }

  public int getBucketId() {
    return bucketId;
  }

  @Override
  public boolean canBeCached() {
    return true;
  }

  @Override
  public ExecutionStep copy(final CommandContext context) {
    final FetchFromClusterExecutionStep copy = new FetchFromClusterExecutionStep(this.bucketId,
        this.queryPlanning == null ? null : this.queryPlanning.copy(), this.order, context);
    if (ridBounds != null) {
      copy.ridBounds = new ArrayList<>(ridBounds.size());
      for (final BooleanExpression bound : ridBounds)
        copy.ridBounds.add(bound.copy());
    }
    return copy;
  }
}
