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
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.VertexType;
import com.arcadedb.utility.RidHashSet;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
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
 * instead of skipped (issues #10336 and #14810), like a record that is not a vertex: skipped, an edge of the source would be gone once
 * the vertex before it is moved. It holds the addresses only, in arrays of primitives, plus the value each record gave the variables of
 * a per-record LET of the source, which the SET of the statement can read.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
public class MaterializeRecordsInOrderStep extends AbstractExecutionStep {
  private static final int INITIAL_CAPACITY = 16;
  /** One address held: its bucket and its position, in arrays that grow by doubling. */
  private static final int ADDRESS_BYTES    = 2 * (Integer.BYTES + Long.BYTES);

  /** A variable the source binds for each record, and the context it binds it in. */
  private record RowVariable(String name, CommandContext context) {
  }

  // THE VARIABLES OF THE SOURCE, AND THEIR VALUES FOR EACH ADDRESS ONE AFTER THE OTHER: EMPTY WITHOUT A PER-RECORD LET
  private final List<RowVariable> variables = new ArrayList<>();
  private final List<Object>      values    = new ArrayList<>();

  private int[]              bucketIds = new int[INITIAL_CAPACITY];
  private long[]             positions = new long[INITIAL_CAPACITY];
  private int                size;
  private int                next;
  private boolean            drained;
  // CHARGED TO THE HEAP BUDGET ALL QUERIES SHARE, BUT NOT CAPPED IN NUMBER: THE BARRIER IS WHAT MAKES THE MOVE CORRECT
  private OperationHeapLimit heapLimit;

  /**
   * @param source the plan of the source, the one the previous step runs
   */
  public MaterializeRecordsInOrderStep(final ExecutionPlan source, final CommandContext context) {
    super(context);
    collectVariables(source.getSteps());
  }

  private void collectVariables(final List<ExecutionStep> steps) {
    for (final ExecutionStep step : steps) {
      if (step instanceof final LetExpressionStep let)
        variables.add(new RowVariable(let.getVariableName(), let.getContext()));
      else if (step instanceof final LetQueryStep let)
        variables.add(new RowVariable(let.getVariableName(), let.getContext()));
      else if (step instanceof final ExecutionStepInternal internal && !(step instanceof GlobalLetQueryStep)) {
        collectVariables(step.getSubSteps());
        for (final ExecutionPlan subPlan : internal.getSubExecutionPlans())
          collectVariables(subPlan.getSteps());
      }
    }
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
      private int    nextIndex;
      private Result nextResult;

      @Override
      public boolean hasNext() {
        while (nextResult == null && served < nRecords && next < size) {
          final RID rid = database.newRID(bucketIds[next], positions[next]);
          nextIndex = next++;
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
        restoreVariables(nextIndex);
        return result;
      }
    };
  }

  /** Binds the variables as the source had them at the record, each in the context it was bound in. */
  private void restoreVariables(final int index) {
    for (int i = 0; i < variables.size(); i++)
      variables.get(i).context.setVariable(variables.get(i).name, values.get(index * variables.size() + i));
  }

  private void holdVariables(final Result row) {
    for (final RowVariable variable : variables) {
      final Object value = row.getMetadataKeys().contains(variable.name) ?
          row.getMetadata(variable.name) :
          variable.context.getVariable(variable.name);
      heapLimit.chargeElement(value, HeapEstimator.REFERENCE_BYTES);
      values.add(value);
    }
  }

  private void drain(final CommandContext context, final ExecutionStepInternal prevStep) {
    final WorkGuard guard = WorkGuard.forCommandDeadline(context);
    final RidHashSet seen = new RidHashSet();
    final Schema schema = context.getDatabase().getSchema();
    int vertexBucketId = -1;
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
            // THE ROWS OF A SOURCE COME FROM FEW BUCKETS, ONE AFTER THE OTHER: THE TYPE IS LOOKED UP WHEN THE BUCKET CHANGES
            if (rid.getBucketId() != vertexBucketId) {
              final DocumentType type = schema.getTypeByBucketId(rid.getBucketId());
              if (type != null && !(type instanceof VertexType))
                throw new TypeMismatchException(MoveVertexReplacementStep.notAVertexMessage(
                    row.isElement() ? row : new ResultInternal(context.getDatabase().lookupByRID(rid, true))));
              vertexBucketId = rid.getBucketId();
            }
            if (seen.add(rid)) {
              // A PROJECTED @rid CAN NAME A RECORD THAT NEVER EXISTED: REFUSED NOW, AS ONLY A RECORD GONE SINCE IS SKIPPED LATER
              if (!row.isElement())
                context.getDatabase().lookupByRID(rid, true);
              heapLimit.charge(ADDRESS_BYTES + RidHashSet.BYTES_PER_ENTRY);
              add(rid);
              holdVariables(row);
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
    values.clear();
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
}
