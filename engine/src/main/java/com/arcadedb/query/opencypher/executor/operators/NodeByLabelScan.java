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

import com.arcadedb.database.Identifiable;
import com.arcadedb.database.Record;
import com.arcadedb.query.opencypher.ast.LogicalExpression;
import com.arcadedb.query.opencypher.executor.PartitionPruning;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.ast.BooleanExpression;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.ParallelRecordScan;
import com.arcadedb.query.sql.executor.QueryHeapBudget;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.schema.VertexType;
import com.arcadedb.utility.ScanPressureReporter;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.Map;
import java.util.List;
import java.util.Locale;
import java.util.NoSuchElementException;
import java.util.function.Predicate;

/**
 * Physical operator that performs a full table scan on vertices of a specific type.
 * This is used when no index is available or when the optimizer determines
 * a scan is more efficient than an index seek.
 * <p>
 * Supports optional inline WHERE filter (predicate pushdown) to evaluate
 * predicates during scanning rather than in a separate filter operator.
 *
 * Cost: O(N) where N is the number of vertices of the given type
 * Cardinality: Estimated number of vertices of the type
 */
public class NodeByLabelScan extends AbstractPhysicalOperator {
  /** Inline property map written on the node pattern; only used to prune a partitioned type. */
  private Map<String, Object> patternProperties;
  /** Bucket the scan was restricted to, reported by {@link #explain(int)}. */
  private String usedPartitionBucket;
  private final String            variable;
  private final String            label;
  private BooleanExpression whereFilter; // Optional inline WHERE predicate (pushdown)
  /**
   * Whether the calling thread's last execution filtered in parallel, for the PROFILE that follows it on the same thread.
   * Per thread because the operator belongs to a cached plan that concurrent executions share; null before it decided. Not
   * cleared on close(): the PROFILE text is rendered after the execution closes. What stays behind is one Boolean per
   * worker thread per cached plan, weakly keyed on this operator, so it goes with the plan.
   */
  private final ThreadLocal<Boolean> servedInParallel = new ThreadLocal<>();
  /**
   * How many batches the type scan of the calling thread's last profiled execution read with its read-ahead reduced by the heap budget
   * (#9404), for the PROFILE that follows it. A count, not the scan: the scan holds a batch of records, and this outlives the query.
   * Same lifetime as {@link #servedInParallel}.
   */
  private final ThreadLocal<Long> scanShrunkBatches = new ThreadLocal<>();

  public NodeByLabelScan(final String variable, final String label,
                        final double estimatedCost, final long estimatedCardinality) {
    this(variable, label, estimatedCost, estimatedCardinality, null);
  }

  public NodeByLabelScan(final String variable, final String label,
                        final double estimatedCost, final long estimatedCardinality,
                        final BooleanExpression whereFilter) {
    super(estimatedCost, estimatedCardinality);
    this.variable = variable;
    this.label = label;
    this.whereFilter = whereFilter;
  }

  /**
   * Supplies the node pattern's inline property map, which lets a partitioned type be scanned through
   * the single bucket that can hold the matching records instead of all of them.
   */
  public void setPatternProperties(final Map<String, Object> patternProperties) {
    this.patternProperties = patternProperties;
  }

  /**
   * Adds a predicate the scan can decide on its own, so a row that cannot match is dropped before any
   * expansion sees it. Several pushed predicates are ANDed together.
   */
  public void pushDownFilter(final BooleanExpression filter) {
    this.whereFilter = whereFilter == null ?
        filter : new LogicalExpression(LogicalExpression.Operator.AND, whereFilter, filter);
  }

  public BooleanExpression getWhereFilter() {
    return whereFilter;
  }

  @Override
  public ResultSet execute(final CommandContext context, final int nRecords) {
    return execute(context, nRecords, null);
  }

  /**
   * @param test when not null, dropped are the vertices it refuses, before a row is made of them: a join that streams the scan to one
   *             row makes none for the vertices of another key (#15593). It is asked on the calling thread, so the scan is not parallel
   */
  ResultSet execute(final CommandContext context, final int nRecords, final Predicate<Vertex> test) {
    // Bounds this operator's row loop by the command deadline - see WorkGuard for why between-batches is
    // not enough (issue #6266).
    final WorkGuard guard = WorkGuard.forCommandDeadline(context);
    // A predicate of nodes that read only the row runs in the workers of a parallel scan (issue #8725), as SQL's does
    final BooleanExpression filter = whereFilter;
    final boolean parallelCandidate = test == null && filter != null && ParallelSafeExpressions.isParallelSafe(filter, variable);
    return new ResultSet() {
      private Iterator<Identifiable> iterator = null;
      private ResultSet parallelRows = null;
      private final VertexRowFilter rows = new VertexRowFilter(variable, filter);
      private final List<Result> buffer = new ArrayList<>();
      private int bufferIndex = 0;
      private boolean finished = false;

      @Override
      public boolean hasNext() {
        if (bufferIndex < buffer.size()) {
          return true;
        }

        if (finished) {
          return false;
        }

        fetchMore(nRecords > 0 ? nRecords : 100);
        return bufferIndex < buffer.size();
      }

      @Override
      public Result next() {
        if (!hasNext()) {
          throw new NoSuchElementException();
        }
        return buffer.get(bufferIndex++);
      }

      private void fetchMore(final int n) {
        buffer.clear();
        bufferIndex = 0;

        // Initialize iterator on first call
        if (iterator == null && parallelRows == null) {
          // Check if type exists before iterating
          // This handles multi-label queries where the composite type may not exist.
          // A non-vertex type with the same name (edge/document type) matches no node: labels and
          // relationship types are separate namespaces in Cypher, so the scan yields 0 rows instead
          // of failing with a ClassCastException while casting edges to vertices (issue #5194)
          if (!context.getDatabase().getSchema().existsType(label)
              || !(context.getDatabase().getSchema().getType(label) instanceof VertexType)) {
            finished = true;
            return;
          }

          // A partitioned type whose partition properties are all pinned to literals lives in a
          // single bucket: read that one instead of the whole type.
          final String prunedBucket = PartitionPruning.prunedBucketName(
              context.getDatabase().getSchema().getType(label), patternProperties, context);
          final ParallelRecordScan parallelScan = parallelCandidate && prunedBucket == null ?
              ParallelRecordScan.plan(context, label, () -> new VertexRowFilter(variable, filter)) : null;
          servedInParallel.set(parallelScan != null);
          // THIS EXECUTION'S SCAN, NOT A PREVIOUS ONE'S: THE PARALLEL PATH READS NO ITERATOR OF ITS OWN
          scanShrunkBatches.remove();
          if (parallelScan != null) {
            // The rows come back already filtered, in the order the sequential scan reads them
            parallelRows = parallelScan.pull(context);
          } else if (prunedBucket != null) {
            usedPartitionBucket = prunedBucket;
            @SuppressWarnings("unchecked")
            final Iterator<Identifiable> prunedIter =
                (Iterator<Identifiable>) (Object) context.getDatabase().iterateBucket(prunedBucket);
            iterator = prunedIter;
          } else {
            @SuppressWarnings("unchecked")
            final Iterator<Identifiable> iter = (Iterator<Identifiable>) (Object)
                context.getDatabase().iterateType(label, true);
            iterator = iter;
          }
        }

        if (parallelRows != null) {
          while (buffer.size() < n && parallelRows.hasNext()) {
            guard.check();
            buffer.add(parallelRows.next());
          }
          if (!parallelRows.hasNext())
            finished = true;
          return;
        }

        // Fetch up to n vertices, each bound to the variable and passed through the inline WHERE filter (predicate pushdown)
        while (buffer.size() < n && iterator.hasNext()) {
          guard.check();
          QueryHeapBudget.checkMemoryPressure(guard);
          // Load the actual record from the identifiable (may be RID)
          final Vertex vertex = iterator.next().asVertex();
          if (test != null && !test.test(vertex))
            continue;
          final Result result = rows.map(vertex, context);
          if (result != null)
            buffer.add(result);
        }

        if (!iterator.hasNext()) {
          finished = true;
          rows.forgetRejected();
          captureScanPressure();
        }
      }

      // WHAT A PROFILE SAYS OF THE SCAN IS KEPT AS A COUNT, TAKEN WHEN THE SCAN ENDS OR IS CLOSED: THE ITERATOR ITSELF IS NOT KEPT
      private void captureScanPressure() {
        if (context.isProfiling() && iterator instanceof ScanPressureReporter reporter)
          scanShrunkBatches.set(reporter.getBudgetShrunkBatches());
      }

      @Override
      public void close() {
        // The workers of a parallel scan stop when its result set is closed
        if (parallelRows != null) {
          parallelRows.close();
          parallelRows = null;
        }
        captureScanPressure();
        rows.forgetRejected();
        // A SCAN STOPPED BEFORE ITS END GIVES ITS READ-AHEAD BACK TO THE POOL NOW
        if (iterator instanceof ScanPressureReporter reporter)
          reporter.releaseReadAhead();
        // Nothing is read after a close: the scan must not plan itself again
        finished = true;
      }
    };
  }

  /**
   * Plans this scan for an aggregation that consumes its rows in the workers of a parallel scan, rather than one at a
   * time on the thread consuming the query (issue #8797): the rows pass this scan's own pushed predicate and the
   * {@code extraFilters} of the steps between the scan and the aggregation, all evaluated in the workers. Unlike the
   * scan of {@link #execute}, it also serves a scan with no predicate at all.
   *
   * @return the scan, whose rows the caller aggregates, or {@code null} when this execution must stay sequential: a
   * predicate is not one the workers can evaluate, the type is partitioned and pruned to one bucket, the type does not
   * exist or is not a vertex type, or the parallel scan declines (disabled, in a transaction, too small)
   */
  public ParallelRecordScan planParallelRows(final CommandContext context, final List<BooleanExpression> extraFilters) {
    BooleanExpression filter = whereFilter;
    if (filter != null && !ParallelSafeExpressions.isParallelSafe(filter, variable))
      return null;
    for (final BooleanExpression extra : extraFilters) {
      if (!ParallelSafeExpressions.isParallelSafe(extra, variable))
        return null;
      filter = filter == null ? extra : new LogicalExpression(LogicalExpression.Operator.AND, filter, extra);
    }

    if (!context.getDatabase().getSchema().existsType(label)
        || !(context.getDatabase().getSchema().getType(label) instanceof VertexType))
      return null;
    if (PartitionPruning.prunedBucketName(context.getDatabase().getSchema().getType(label), patternProperties, context) != null)
      return null;

    final BooleanExpression rowFilter = filter;
    final ParallelRecordScan scan = ParallelRecordScan.plan(context, label, () -> new VertexRowFilter(variable, rowFilter));
    servedInParallel.set(scan != null);
    scanShrunkBatches.remove();
    return scan;
  }

  @Override
  public String getOperatorType() {
    return "NodeByLabelScan";
  }

  @Override
  public String explain(final int depth) {
    final StringBuilder sb = new StringBuilder();
    final String indent = getIndent(depth);

    sb.append(indent).append("+ NodeByLabelScan");
    sb.append("(").append(variable).append(":").append(label).append(")");
    if (usedPartitionBucket != null)
      sb.append(" [partition:").append(usedPartitionBucket).append("]");
    if (whereFilter != null)
      sb.append(" [filter: ").append(whereFilter.getText()).append("]");
    if (Boolean.TRUE.equals(servedInParallel.get()))
      sb.append(" [parallel]");
    final Long shrunkBatches = scanShrunkBatches.get();
    sb.append(ScanPressureReporter.describe(shrunkBatches == null ? 0L : shrunkBatches));
    sb.append(" [cost=").append(String.format(Locale.US, "%.2f", estimatedCost));
    sb.append(", rows=").append(estimatedCardinality);
    sb.append("]\n");

    return sb.toString();
  }

  public String getVariable() {
    return variable;
  }

  public String getLabel() {
    return label;
  }

  /**
   * Binds a scanned vertex to the scan's variable and passes the row through the pushed predicate, reusing the row the
   * predicate rejected last instead of building a row and its map per vertex (issue #10818): only a row that passes leaves
   * the scan, so only a match costs an allocation. A row the evaluation wrote anything to besides the one binding is not
   * reused ({@link ResultInternal#rebindSingleProperty}).
   * <p>
   * The reuse relies on the evaluation of a Cypher predicate not keeping the row past its own end, which holds by
   * construction: functions receive evaluated arguments, never the row, and the expressions that need a row of their own
   * (list predicates and comprehensions, pattern predicates, subqueries) copy the bindings they read into a new one.
   * <p>
   * Called by one thread at a time: the sequential scan has one, and every unit of a parallel scan has its own.
   */
  static final class VertexRowFilter implements ParallelRecordScan.RowMapper {
    private final String            variable;
    private final BooleanExpression filter;
    private       ResultInternal    rejected;

    VertexRowFilter(final String variable, final BooleanExpression filter) {
      this.variable = variable;
      this.filter = filter;
    }

    @Override
    public Result map(final Record record, final CommandContext workerContext) {
      return map(record.asVertex(), workerContext);
    }

    /** The row of {@code vertex}, or {@code null} when the predicate rejects it. */
    Result map(final Vertex vertex, final CommandContext context) {
      ResultInternal row = rejected;
      rejected = null;
      if (row == null || !row.rebindSingleProperty(variable, vertex)) {
        row = new ResultInternal();
        row.setProperty(variable, vertex);
      }
      if (filter == null || filter.evaluate(row, context))
        return row;
      rejected = row;
      return null;
    }

    /** A scan that is over does not keep the last vertex it rejected reachable. */
    void forgetRejected() {
      rejected = null;
    }
  }
}
