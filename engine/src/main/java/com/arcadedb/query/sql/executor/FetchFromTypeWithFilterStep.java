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

import com.arcadedb.exception.SchemaException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.query.sql.parser.BooleanExpression;
import com.arcadedb.query.sql.parser.WhereClause;
import com.arcadedb.schema.DocumentType;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Fetches records from a type (all buckets) with an integrated WHERE filter.
 * This avoids the separate FilterStep overhead by evaluating the predicate inline
 * during scanning, which is significantly faster for selective queries.
 */
public class FetchFromTypeWithFilterStep extends AbstractExecutionStep implements ParallelAggregationSource {

  private       String      typeName;
  private       WhereClause whereClause;
  private       boolean     orderByRidAsc  = false;
  private       boolean     orderByRidDesc = false;
  private       List<ExecutionStep> subSteps = new ArrayList<>();

  private ResultSet currentResultSet;
  private int       currentStep = 0;

  // #8523: the filter used to make this scan sequential. It runs in the workers of a parallel scan now, decided per
  // execution exactly as FetchFromTypeExecutionStep does.
  private boolean          parallelDecided;
  private ParallelTypeScan parallelScan;

  private FetchFromTypeWithFilterStep(final CommandContext context) {
    super(context);
  }

  public FetchFromTypeWithFilterStep(final String typeName, final Set<String> clusters, final WhereClause whereClause,
      final CommandContext context, final Boolean ridOrder) {
    super(context);
    this.typeName = typeName;
    this.whereClause = whereClause;

    if (Boolean.TRUE.equals(ridOrder))
      orderByRidAsc = true;
    else if (Boolean.FALSE.equals(ridOrder))
      orderByRidDesc = true;

    final DocumentType type = context.getDatabase().getSchema().getType(typeName);
    if (type == null)
      throw new SchemaException("Type " + typeName + " not found");

    final int[] typeBuckets = type.getBuckets(true).stream().mapToInt(x -> x.getFileId()).distinct().sorted().toArray();
    final List<Integer> filteredTypeBuckets = new ArrayList<>();
    for (final int bucketId : typeBuckets)
      // by id when the planner holds the buckets so: a concurrent ALTER TYPE ... NAME renames them (issue #12758)
      if (BucketIdSet.includes(clusters, context.getDatabase().getSchema().getBucketById(bucketId)))
        filteredTypeBuckets.add(bucketId);
    final int[] bucketIds = new int[filteredTypeBuckets.size()];
    for (int i = 0; i < filteredTypeBuckets.size(); i++)
      bucketIds[i] = filteredTypeBuckets.get(i);

    if (orderByRidAsc)
      Arrays.sort(bucketIds);
    else if (orderByRidDesc) {
      Arrays.sort(bucketIds);
      for (int i = 0; i < bucketIds.length / 2; i++) {
        final int old = bucketIds[i];
        bucketIds[i] = bucketIds[bucketIds.length - 1 - i];
        bucketIds[bucketIds.length - 1 - i] = old;
      }
    }

    for (final int bucketId : bucketIds) {
      if (bucketId > 0) {
        final ScanWithFilterStep step = new ScanWithFilterStep(bucketId, whereClause, context);
        if (orderByRidAsc)
          step.setOrder(FetchFromClusterExecutionStep.ORDER_ASC);
        else if (orderByRidDesc)
          step.setOrder(FetchFromClusterExecutionStep.ORDER_DESC);
        subSteps.add(step);
      }
    }
  }

  @Override
  public ResultSet syncPull(final CommandContext context, final int nRecords) throws TimeoutException {
    pullPrevious(context, nRecords);

    if (!parallelDecided) {
      parallelDecided = true;
      if (mayScanInParallel(context))
        parallelScan = ParallelTypeScan.plan(context, typeName, subSteps);
    }

    if (parallelScan != null)
      return parallelScan.pull(context, nRecords);

    return new ResultSet() {
      int totDispatched = 0;

      @Override
      public boolean hasNext() {
        while (true) {
          if (totDispatched >= nRecords)
            return false;

          if (currentResultSet != null && currentResultSet.hasNext())
            return true;
          else {
            if (currentStep >= subSteps.size())
              return false;

            currentResultSet = ((AbstractExecutionStep) subSteps.get(currentStep)).syncPull(context, nRecords);
            if (!currentResultSet.hasNext())
              currentResultSet = ((AbstractExecutionStep) subSteps.get(currentStep++)).syncPull(context, nRecords);
          }
        }
      }

      @Override
      public Result next() {
        while (true) {
          if (totDispatched >= nRecords)
            throw new NoSuchElementException();

          if (currentResultSet != null && currentResultSet.hasNext()) {
            totDispatched++;
            final Result result = currentResultSet.next();
            context.setVariable("current", result);
            return result;
          } else {
            if (currentStep >= subSteps.size())
              throw new NoSuchElementException();

            currentResultSet = ((AbstractExecutionStep) subSteps.get(currentStep)).syncPull(context, nRecords);
            if (!currentResultSet.hasNext())
              currentResultSet = ((AbstractExecutionStep) subSteps.get(currentStep++)).syncPull(context, nRecords);
          }
        }
      }

      @Override
      public void close() {
        for (final ExecutionStep step : subSteps)
          ((AbstractExecutionStep) step).close();
      }
    };
  }

  /**
   * Whether the filter can run in the workers of a parallel scan: no RID order to keep, only calls the engine can evaluate on
   * several threads, and no condition that writes {@code $score} / {@code $similarity} on the record it is evaluated on (a
   * more-like-this function, a full-text search the index does not serve, negated or not). Those variables are written in the
   * context the filter runs in, a worker's own one in a parallel scan, which is not the one the projection reads (and a worker
   * filters a whole batch before any of its rows is consumed), so every row answered {@code null}, or the score of another row
   * (issue #15442).
   */
  private boolean mayScanInParallel(final CommandContext context) {
    return !orderByRidAsc && !orderByRidDesc && SqlAstInspector.isParallelSafe(whereClause) && SqlAstInspector.allNodesMatch(
        whereClause, node -> !(node instanceof BooleanExpression condition && condition.setsScore(context)));
  }

  /** Whether an execution starting now would scan in parallel: what an EXPLAIN shows. */
  @Override
  public boolean wouldRunInParallel(final CommandContext context) {
    return !parallelDecided && mayScanInParallel(context) && ParallelTypeScan.plan(context, typeName, subSteps) != null;
  }

  /**
   * Plans a parallel execution of this scan, filter included, for an aggregation that consumes its rows in the scan's
   * workers (issue #8523), or returns {@code null} when this execution cannot run in parallel, or has already started.
   */
  @Override
  public ParallelTypeScan planParallelAggregation(final CommandContext context) {
    if (parallelDecided || !mayScanInParallel(context))
      return null;
    pullPrevious(context, Integer.MAX_VALUE);
    parallelDecided = true;
    return ParallelTypeScan.plan(context, typeName, subSteps);
  }

  @Override
  public void sendTimeout() {
    for (final ExecutionStep step : subSteps)
      ((AbstractExecutionStep) step).sendTimeout();
    if (prev != null)
      prev.sendTimeout();
  }

  @Override
  public void close() {
    if (parallelScan != null)
      parallelScan.close();
    for (final ExecutionStep step : subSteps)
      ((AbstractExecutionStep) step).close();
    if (prev != null)
      prev.close();
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    final StringBuilder builder = new StringBuilder();
    final String ind = ExecutionStepInternal.getIndent(depth, indent);
    builder.append(ind);
    builder.append("+ FETCH FROM TYPE ").append(typeName).append(" WITH FILTER");
    FetchFromTypeExecutionStep.appendParallelism(builder, parallelDecided, parallelScan, mayScanInParallel(context), context,
        typeName, subSteps);
    if (context.isProfiling())
      // The subtree roll-up rather than a self cost this pure-dispatch step does not have - see
      // FetchFromTypeExecutionStep.prettyPrint() (issue #7329).
      builder.append(" (").append(getTotalCostFormatted()).append(")");
    builder.append("\n");
    for (int i = 0; i < subSteps.size(); i++) {
      final ExecutionStepInternal step = (ExecutionStepInternal) subSteps.get(i);
      builder.append(step.prettyPrint(depth + 1, indent));
      if (i < subSteps.size() - 1)
        builder.append("\n");
    }
    return builder.toString();
  }

  @Override
  public List<ExecutionStep> getSubSteps() {
    return subSteps;
  }

  @Override
  public boolean canBeCached() {
    return true;
  }

  @Override
  public ExecutionStep copy(final CommandContext context) {
    final FetchFromTypeWithFilterStep result = new FetchFromTypeWithFilterStep(context);
    result.typeName = this.typeName;
    result.whereClause = this.whereClause;
    result.orderByRidAsc = this.orderByRidAsc;
    result.orderByRidDesc = this.orderByRidDesc;
    result.subSteps = this.subSteps.stream().map(x -> ((ExecutionStepInternal) x).copy(context)).collect(Collectors.toList());
    return result;
  }
}
