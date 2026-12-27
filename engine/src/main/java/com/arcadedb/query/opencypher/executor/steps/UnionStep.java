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
package com.arcadedb.query.opencypher.executor.steps;

import com.arcadedb.exception.TimeoutException;
import com.arcadedb.function.DistinctNumericKey;
import com.arcadedb.query.opencypher.executor.CypherExecutionPlan;
import com.arcadedb.query.opencypher.executor.LabelReplacements;
import com.arcadedb.query.opencypher.executor.LazyRecordLoader;
import com.arcadedb.query.sql.executor.AbstractExecutionStep;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.HeapEstimator;
import com.arcadedb.query.sql.executor.OperationHeapLimit;
import com.arcadedb.query.sql.executor.QueryStatistics;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.WorkGuard;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.function.IntFunction;

/**
 * Execution step for UNION and UNION ALL queries.
 * Combines results from multiple subqueries.
 * <p>
 * - UNION: Removes duplicate rows from the combined result
 * - UNION ALL: Keeps all rows including duplicates
 * <p>
 * Example:
 * <pre>
 * MATCH (n:Person) RETURN n.name AS name
 * UNION
 * MATCH (n:Company) RETURN n.name AS name
 * </pre>
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class UnionStep extends AbstractExecutionStep {
  private final List<CypherExecutionPlan> queryPlans;
  private final boolean removeDuplicates;
  // RUNS THE BRANCH OF THE GIVEN INDEX: NULL FOR A STATEMENT-LEVEL UNION, WHICH RUNS IT ON THIS STEP'S CONTEXT
  private final IntFunction<ResultSet> branchRunner;
  // THE BRANCHES, FROM THE FIRST, WHOSE ROWS ARE READ AFTER A LATER WRITE: THEIR RECORDS ARE KEPT AS THEY ARE AS THE ROWS LEAVE
  // (ISSUES #16027, #16124)
  private final int branchesToLoad;
  private final QueryStatistics aggregatedStatistics = new QueryStatistics();

  // THE KEYS A DISTINCT REMEMBERS, UNDER THE PER-OPERATION CAP AND THE HEAP BUDGET OF ALL THE QUERIES (ISSUES #8585,
  // #8591). ON THE STEP: THE CLOSE() OF A QUERY REACHES THE STEPS, NOT THEIR RESULT SETS
  private OperationHeapLimit heapLimit;

  /**
   * Creates a UnionStep.
   *
   * @param queryPlans       execution plans for each subquery
   * @param removeDuplicates true for UNION (dedup), false for UNION ALL
   * @param branchesToLoad   how many branches, from the first, answer rows that are read after a later write: the records these rows
   *                         hold are loaded (issue #16027), and the working copies among them replaced by a copy of their own
   *                         (issue #16124), before that write runs. 0 when nothing writes after a row is produced
   * @param context          command context
   */
  public UnionStep(final List<CypherExecutionPlan> queryPlans, final boolean removeDuplicates, final int branchesToLoad,
                   final CommandContext context) {
    this(queryPlans, removeDuplicates, branchesToLoad, null, context);
  }

  /**
   * Creates a UnionStep whose branches are run by {@code branchRunner}: the body of a {@code CALL { }} or of a subquery
   * expression runs each branch seeded with the outer row. The branches still run one after the other and only as far as
   * the consumer pulls, so a {@code LIMIT} after the subquery stops before a later branch starts (issue #11082).
   *
   * @param branchRunner runs the branch of the given index in {@code queryPlans}, or null to run it on this step's context
   */
  public UnionStep(final List<CypherExecutionPlan> queryPlans, final boolean removeDuplicates, final int branchesToLoad,
                   final IntFunction<ResultSet> branchRunner, final CommandContext context) {
    super(context);
    this.queryPlans = queryPlans;
    this.removeDuplicates = removeDuplicates;
    this.branchesToLoad = branchesToLoad;
    this.branchRunner = branchRunner;
  }

  @Override
  public ResultSet syncPull(final CommandContext context, final int nRecords) throws TimeoutException {
    final WorkGuard guard = WorkGuard.forCommandDeadline(context);
    return new ResultSet() {
      private int currentQueryIndex = 0;
      private ResultSet currentResultSet = null;
      private final List<Result> buffer = new ArrayList<>();
      private int bufferIndex = 0;
      private final Set<List<Object>> seenResults = removeDuplicates ? new HashSet<>() : null;
      private final OperationHeapLimit distinctLimit = removeDuplicates ? distinctHeapLimit(context, "UNION") : null;
      // One per branch: what it remembers of a record holds only until the next branch writes
      private LazyRecordLoader recordLoader = null;
      private boolean finished = false;
      private static final int LINING_PER_ROW  = 0;
      private static final int LINING_IN_ORDER = 1;
      private static final int LINING_PERMUTE  = 2;
      // The columns of the result, in the order of the first branch: the ones it declares, or those of the first row when it
      // declares none it can name before it runs
      private List<String> columns = null;
      // How the rows of the branch being read reach the order of the columns, decided once per branch from what it declares
      // (see LINING_*): the common case, a branch that writes the columns in the same order, then costs nothing per row
      private int lining = LINING_PER_ROW;

      @Override
      public boolean hasNext() {
        if (bufferIndex < buffer.size())
          return true;

        if (finished)
          return false;

        fetchMore(nRecords);
        return bufferIndex < buffer.size();
      }

      @Override
      public Result next() {
        if (!hasNext())
          throw new NoSuchElementException();
        return buffer.get(bufferIndex++);
      }

      private void fetchMore(final int n) {
        buffer.clear();
        bufferIndex = 0;

        while (buffer.size() < n && !finished) {
          // Initialize or advance to next query's result set
          if (currentResultSet == null || !currentResultSet.hasNext()) {
            if (currentResultSet != null) {
              aggregatedStatistics.add(currentResultSet.getStatistics().orElse(null));
              currentResultSet.close();
            }

            // Move to next query
            if (currentQueryIndex >= queryPlans.size()) {
              finished = true;
              // Every branch is read: the UNION keys are not needed anymore, even if the consumer keeps the result set open
              if (seenResults != null) {
                seenResults.clear();
                distinctLimit.release();
              }
              break;
            }

            // Execute next query, on this step's context so the branch joins the enclosing statement's clock
            // instead of freezing one of its own (issue #7052).
            final CypherExecutionPlan branch = queryPlans.get(currentQueryIndex);
            lining = liningOf(branch);
            recordLoader = currentQueryIndex < branchesToLoad ? new LazyRecordLoader(guard) : null;
            currentResultSet = branchRunner != null ? branchRunner.apply(currentQueryIndex) : branch.execute(context);
            currentQueryIndex++;
          }

          // Fetch results from current query
          while (buffer.size() < n && currentResultSet.hasNext()) {
            guard.check();
            final long begin = context.isProfiling() ? System.nanoTime() : 0;
            try {
              if (context.isProfiling())
                rowCount++;

              final Result result = inColumnOrder(currentResultSet.next());

              // Apply deduplication for UNION (not UNION ALL)
              if (removeDuplicates) {
                final List<Object> resultKey = buildResultKey(result);
                if (!seenResults.add(resultKey))
                  continue; // Skip duplicate
                distinctLimit.add(seenResults.size(), resultKey, HeapEstimator.HASH_ENTRY_BYTES);
              }

              buffer.add(result);

              if (recordLoader != null) {
                recordLoader.load(result);
                // Handed out one at a time: who holds the rows charges what this one loaded before the next one loads more
                return;
              }
            } finally {
              if (context.isProfiling())
                cost += System.nanoTime() - begin;
            }
          }
        }
      }

      /**
       * How the rows of {@code branch} come to the order of the result's columns. The columns are those the first branch declares;
       * a branch declaring the same ones in the same order needs nothing, one declaring the same ones in another order is permuted
       * row by row without looking at the row, and any other (a {@code RETURN *} whose scope is only known at run time, on either
       * side) is looked at row by row.
       */
      private int liningOf(final CypherExecutionPlan branch) {
        final List<String> declared = branch.declaredColumns();
        // Only the first branch names the columns: when it declares none, the first row seen does
        if (currentQueryIndex == 0 && declared != null)
          columns = declared;
        if (declared == null || columns == null || declared.size() != columns.size())
          return LINING_PER_ROW;
        if (declared.equals(columns))
          return LINING_IN_ORDER;
        return new HashSet<>(declared).containsAll(columns) ? LINING_PERMUTE : LINING_PER_ROW;
      }

      /**
       * The row with its columns in the order of the result: UNION matches the columns of its branches by name, and the first branch
       * names them ({@code RETURN 1 AS x, 2 AS y UNION ALL RETURN 20 AS y, 10 AS x} answers {@code (x, y)} twice), so whatever reads
       * a row by position or in property order sees one order. A graph element (a lone column: it has no order to keep) and a row
       * that names other columns keep their own.
       */
      private Result inColumnOrder(final Result result) {
        if (lining == LINING_IN_ORDER || result.isElement())
          return result;
        if (lining == LINING_PERMUTE)
          return permuted(result);

        final Set<String> names = result.getPropertyNames();
        if (columns == null)
          columns = new ArrayList<>(names);
        if (names.size() != columns.size() || !names.containsAll(columns))
          return result;

        int position = 0;
        for (final String name : names)
          if (!name.equals(columns.get(position++)))
            return permuted(result);
        return result;
      }

      private Result permuted(final Result result) {
        final ResultInternal lined = new ResultInternal(context.getDatabase());
        for (final String column : columns)
          lined.setProperty(column, result.getProperty(column));
        return lined;
      }

      /**
       * Builds a key for deduplication based on result properties. Values are canonicalized via
       * DistinctNumericKey so numerically-equal values (issue #5789) and graph-element references
       * sharing one RID (issue #6488) collapse together. The row is already in the order of the result's columns, so a branch that
       * writes the same column names in another order ({@code RETURN 1 AS x, 2 AS y UNION RETURN 2 AS y, 1 AS x}) keys the same row
       * alike.
       */
      private List<Object> buildResultKey(final Result result) {
        // A node a later branch's label write replaced is keyed by its original identity, so the row of an earlier branch
        // holding the original and the row of a later one holding the replacement are one row (issue #10614)
        final LabelReplacements replacements = LabelReplacements.existing(context);
        if (replacements != null)
          return DistinctNumericKey.buildKey(result.getPropertyNames(), name -> replacements.distinctKey(result.getProperty(name)));
        return DistinctNumericKey.buildKey(result.getPropertyNames(), result::getProperty);
      }

      @Override
      public void close() {
        if (currentResultSet != null)
          currentResultSet.close();
        if (distinctLimit != null)
          distinctLimit.release();
      }
    };
  }

  /** The operation of the DISTINCT keys of the result set just handed out, which the step's close() releases. */
  private OperationHeapLimit distinctHeapLimit(final CommandContext context, final String operation) {
    heapLimit = OperationHeapLimit.of(context, operation);
    return heapLimit;
  }

  @Override
  public void close() {
    if (heapLimit != null)
      heapLimit.release();
    super.close();
  }

  /**
   * Returns the write statistics summed across every branch that has completed execution so far.
   * The accumulator fills in incrementally as branches are pulled, so the sum is only complete
   * once the caller has fully drained the ResultSet returned by {@link #syncPull}.
   */
  public QueryStatistics getAggregatedStatistics() {
    return aggregatedStatistics;
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    final StringBuilder builder = new StringBuilder();
    final String ind = "  ".repeat(Math.max(0, depth * indent));
    builder.append(ind);
    builder.append("+ UNION");
    if (!removeDuplicates)
      builder.append(" ALL");
    builder.append(" (").append(queryPlans.size()).append(" queries)");

    if (context.isProfiling())
      builder.append(" (").append(getCostFormatted()).append(")");

    return builder.toString();
  }
}
