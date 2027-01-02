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

import com.arcadedb.database.Record;
import com.arcadedb.query.opencypher.Labels;
import com.arcadedb.query.opencypher.ast.BooleanExpression;
import com.arcadedb.query.opencypher.ast.LogicalExpression;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.QueryHeapBudget;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.utility.ScanPressureReporter;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.NoSuchElementException;

/**
 * Physical operator that scans every vertex of the database, for a node pattern with no label (#15730).
 * <p>
 * The types are resolved when the scan runs, not when it is planned: a plan is cached, and a type created since is part of the graph.
 * Each type's scan is opened once the previous one is drained, so a LIMIT reads no type it does not need.
 * <p>
 * Cost: O(N) where N is the number of vertices of the database.
 */
public class AllNodesScan extends AbstractPhysicalOperator {
  private final String            variable;
  private       BooleanExpression whereFilter;

  public AllNodesScan(final String variable, final double estimatedCost, final long estimatedCardinality) {
    super(estimatedCost, estimatedCardinality);
    this.variable = variable;
  }

  /**
   * Adds a predicate the scan can decide on its own, so a row that cannot match is dropped before any expansion sees it. Several
   * pushed predicates are ANDed together.
   */
  public void pushDownFilter(final BooleanExpression filter) {
    this.whereFilter = whereFilter == null ?
        filter : new LogicalExpression(LogicalExpression.Operator.AND, whereFilter, filter);
  }

  public BooleanExpression getWhereFilter() {
    return whereFilter;
  }

  public String getVariable() {
    return variable;
  }

  @Override
  public ResultSet execute(final CommandContext context, final int nRecords) {
    // Bounds this operator's row loop by the command deadline - see WorkGuard for why between-batches is
    // not enough (issue #6266).
    final WorkGuard guard = WorkGuard.forCommandDeadline(context);
    return new ResultSet() {
      private final NodeByLabelScan.VertexRowFilter rows = new NodeByLabelScan.VertexRowFilter(variable, whereFilter);
      private final List<Result> buffer = new ArrayList<>();
      private Iterator<Record> vertices = null;
      private int bufferIndex = 0;
      private boolean finished = false;

      @Override
      public boolean hasNext() {
        if (bufferIndex < buffer.size())
          return true;
        if (finished)
          return false;
        fetchMore(nRecords > 0 ? nRecords : 100);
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

        if (vertices == null)
          vertices = Labels.iterateMatchingVertices(context.getDatabase(), List.of(), false);

        while (buffer.size() < n && vertices.hasNext()) {
          guard.check();
          QueryHeapBudget.checkMemoryPressure(guard);
          final Result row = rows.map(vertices.next(), context);
          if (row != null)
            buffer.add(row);
        }

        if (buffer.size() < n) {
          finished = true;
          rows.forgetRejected();
        }
      }

      @Override
      public void close() {
        // A scan stopped before its end gives its read-ahead back to the pool now
        if (vertices instanceof ScanPressureReporter reporter)
          reporter.releaseReadAhead();
        rows.forgetRejected();
        buffer.clear();
        bufferIndex = 0;
        finished = true;
      }
    };
  }

  @Override
  public String getOperatorType() {
    return "AllNodesScan";
  }

  @Override
  public String explain(final int depth) {
    final StringBuilder sb = new StringBuilder();
    sb.append(getIndent(depth)).append("+ AllNodesScan(").append(variable).append(")");
    if (whereFilter != null)
      sb.append(" [filter: ").append(whereFilter.getText()).append("]");
    sb.append(" [cost=").append(String.format(Locale.US, "%.2f", estimatedCost));
    sb.append(", rows=").append(estimatedCardinality);
    sb.append("]\n");
    return sb.toString();
  }
}
