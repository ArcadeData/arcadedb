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

import com.arcadedb.database.Database;
import com.arcadedb.database.RID;
import com.arcadedb.exception.InvalidArgumentException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.utility.RidHashSet;

import java.util.Arrays;
import java.util.NoSuchElementException;

/**
 * The barrier of {@code MOVE VERTEX} (issue #15537, the Halloween problem): reads every record address of the previous step BEFORE the
 * first one is passed downstream, then serves the records, loaded by their address, in the order the source returned them.
 * <p>
 * A move deletes the vertex and creates it again, with its edges, so a source that is read while the vertices are moved meets a vertex
 * again where it was moved to, or meets one that is gone. Reading the addresses first makes the vertices to move the ones the source
 * named when the statement started. Each record is loaded when it is asked for, after the rows before it were moved, so it has the edge
 * lists those moves left it. An address the source returns more than once is served once, and a record deleted since is skipped.
 * <p>
 * It differs from {@link MaterializeRecordsStep}, the barrier of UPDATE and DELETE, in two ways the statement needs: the order of the
 * source is kept, because a CONTENT array gives its items to the vertices in that order, and a row that names no record is refused
 * instead of skipped (issues #10336 and #14810). It holds the addresses only, in arrays of primitives.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
public class MaterializeRecordsInOrderStep extends AbstractExecutionStep {
  private static final int INITIAL_CAPACITY = 16;
  /** One address held: its bucket and its position, in arrays that grow by doubling. */
  private static final int ADDRESS_BYTES    = 2 * (Integer.BYTES + Long.BYTES);

  private int[]              bucketIds = new int[INITIAL_CAPACITY];
  private long[]             positions = new long[INITIAL_CAPACITY];
  private int                size;
  private int                next;
  private boolean            drained;
  // CHARGED TO THE HEAP BUDGET ALL QUERIES SHARE, BUT NOT CAPPED IN NUMBER: THE BARRIER IS WHAT MAKES THE MOVE CORRECT
  private OperationHeapLimit heapLimit;

  public MaterializeRecordsInOrderStep(final CommandContext context) {
    super(context);
  }

  @Override
  public ResultSet syncPull(final CommandContext context, final int nRecords) throws TimeoutException {
    final ExecutionStepInternal prevStep = checkForPrevious();
    if (!drained) {
      drained = true;
      drain(context, prevStep);
    }

    final Database database = context.getDatabase();
    return new ResultSet() {
      private int    served;
      private Result nextResult;

      @Override
      public boolean hasNext() {
        while (nextResult == null && served < nRecords && next < size) {
          final RID rid = database.newRID(bucketIds[next], positions[next]);
          ++next;
          try {
            nextResult = new ResultInternal(database.lookupByRID(rid, true));
            ++served;
          } catch (final RecordNotFoundException e) {
            // DELETED SINCE THE ADDRESS WAS READ: NOTHING TO MOVE
          }
        }
        return nextResult != null;
      }

      @Override
      public Result next() {
        if (!hasNext())
          throw new NoSuchElementException();
        final Result result = nextResult;
        nextResult = null;
        return result;
      }
    };
  }

  private void drain(final CommandContext context, final ExecutionStepInternal prevStep) {
    final WorkGuard guard = WorkGuard.forCommandDeadline(context);
    final RidHashSet seen = new RidHashSet();
    heapLimit = OperationHeapLimit.of(context, "record addresses", "MATERIALIZE RECORD ADDRESSES");
    try {
      int rows = 0;
      while (true) {
        final ResultSet upstream = prevStep.syncPull(context, DEFAULT_FETCH_RECORDS_PER_PULL);
        if (!upstream.hasNext())
          break;
        while (upstream.hasNext()) {
          final Result row = upstream.next();
          guard.checkPeriodically(rows++);
          final long begin = context.isProfiling() ? System.nanoTime() : 0;
          try {
            final RID rid = addressOf(row);
            if (seen.add(rid)) {
              heapLimit.charge(ADDRESS_BYTES + RidHashSet.BYTES_PER_ENTRY);
              add(rid);
            }
          } finally {
            if (context.isProfiling())
              cost += System.nanoTime() - begin;
          }
        }
      }
    } catch (final RuntimeException | Error e) {
      // THE STATEMENT FAILS, POSSIBLY BEFORE ITS CALLER HOLDS A RESULT SET TO CLOSE: GIVE THE HEAP BACK NOW
      heapLimit.release();
      throw e;
    }
    // THE SET GOES WITH THIS METHOD
    heapLimit.release((long) size * RidHashSet.BYTES_PER_ENTRY);

    // THE SOURCE IS DONE: FREE ITS CURSORS BEFORE THE FIRST VERTEX IS MOVED
    prevStep.close();
  }

  private void add(final RID rid) {
    if (size == positions.length) {
      bucketIds = Arrays.copyOf(bucketIds, size << 1);
      positions = Arrays.copyOf(positions, size << 1);
    }
    bucketIds[size] = rid.getBucketId();
    positions[size++] = rid.getPosition();
  }

  /** The address of the record the row is or names, refused as the steps that follow refuse a row without one. */
  private static RID addressOf(final Result row) {
    final RID rid = MaterializeRecordsStep.ridOf(row);
    if (rid != null && rid.getBucketId() >= 0 && rid.getPosition() >= 0)
      return rid;
    if (row.isElement())
      throw new TypeMismatchException(MoveVertexReplacementStep.notAVertexMessage(row));
    throw new InvalidArgumentException(ConvertToUpdatableResultStep.NOT_A_RECORD);
  }

  @Override
  public void close() {
    if (heapLimit != null)
      heapLimit.release();
    // A PULL AFTER THE CLOSE SERVES NOTHING: IT MUST NOT DRAIN THE CLOSED SOURCE
    drained = true;
    next = size;
    super.close();
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    final StringBuilder result = new StringBuilder(ExecutionStepInternal.getIndent(depth, indent)).append(
        "+ MATERIALIZE RECORD ADDRESSES (in source order)");
    if (context.isProfiling())
      result.append(" (").append(getCostFormatted()).append(")");
    return result.toString();
  }

  @Override
  public ExecutionStep copy(final CommandContext context) {
    return new MaterializeRecordsInOrderStep(context);
  }
}
