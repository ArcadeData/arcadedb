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
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.utility.ScanPressureReporter;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.NoSuchElementException;

/**
 * Physical operator for label disjunction node patterns such as {@code (n:A|B)}.
 * <p>
 * Scans every VertexType in the schema and returns vertices whose type is an instance of
 * at least one of the given labels. Types are iterated once (no duplicates).
 * <p>
 * Cost: O(N) where N is the total number of vertices matching any of the given labels.
 * <p>
 * Design notes:
 * <ul>
 *   <li>No inline WHERE pushdown (unlike {@link NodeByLabelScan#whereFilter}). Filters are
 *       applied as a separate step; pushdown is a perf optimization tracked separately.</li>
 *   <li>Which types to scan is decided by {@code Labels.iterateMatchingVertices}, shared with the
 *       MATCH anchor and the start of a pattern comprehension so that one disjunction cannot mean
 *       different things in different places (issues #6338, #6352). Each type's iterator is opened
 *       only once the previous one is drained.</li>
 *   <li>{@code estimatedCardinality} is inherited from the anchor selector, which sums the record count over the
 *       same types this operator scans. It used to be a single-label estimate - the first alternative only - which
 *       under-priced a disjunction anchor against every other candidate and biased join ordering towards driving
 *       from it (issue #6363).</li>
 * </ul>
 */
public class NodeByLabelDisjunctionScan extends AbstractPhysicalOperator {
  private final String       variable;
  private final List<String> labels;

  public NodeByLabelDisjunctionScan(final String variable, final List<String> labels,
      final double estimatedCost, final long estimatedCardinality) {
    super(estimatedCost, estimatedCardinality);
    this.variable = variable;
    this.labels = labels;
  }

  @Override
  public ResultSet execute(final CommandContext context, final int nRecords) {
    // Bounds this operator's row loop by the command deadline - see WorkGuard for why between-batches is
    // not enough (issue #6266).
    final WorkGuard guard = WorkGuard.forCommandDeadline(context);
    return new ResultSet() {
      private Iterator<Record> candidates = null;
      private final List<Result> buffer = new ArrayList<>();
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

        // Disjunction by construction: the planner only picks this operator for (n:A|B). A one-element list
        // would scan the same records either way - a single label is one polymorphic scan, and "any of one" and
        // "all of one" are the same question - so the flag needs no guard tying it to labels.size() > 1.
        if (candidates == null)
          candidates = Labels.iterateMatchingVertices(context.getDatabase(), labels, true);

        while (buffer.size() < n && candidates.hasNext()) {
          guard.check();
          final Record record = candidates.next();
          final ResultInternal result = new ResultInternal();
          result.setProperty(variable, record.asVertex());
          buffer.add(result);
        }

        // Mark exhausted eagerly when the scan is drained, avoiding one redundant fetchMore
        // round-trip when a query reads to the end (matching NodeByLabelScan's pattern).
        if (!candidates.hasNext())
          finished = true;
      }

      @Override
      public void close() {
        // A scan stopped before its end gives its read-ahead back to the pool now, not when it is collected
        ScanPressureReporter.release(candidates);
        buffer.clear();
        bufferIndex = 0;
        // Nothing is read after a close: the scan must not open again
        finished = true;
      }
    };
  }

  @Override
  public String getOperatorType() {
    return "NodeByLabelDisjunctionScan";
  }

  @Override
  public String explain(final int depth) {
    final StringBuilder sb = new StringBuilder();
    final String indent = getIndent(depth);
    sb.append(indent).append("+ NodeByLabelDisjunctionScan");
    sb.append("(").append(variable).append(":").append(String.join("|", labels)).append(")");
    sb.append(" [cost=").append(String.format(Locale.US, "%.2f", estimatedCost));
    sb.append(", rows=").append(estimatedCardinality);
    sb.append("]\n");
    return sb.toString();
  }

  public String getVariable() {
    return variable;
  }

  /**
   * Returns the disjunction labels. Internal-only consumer API; not defensively copied.
   */
  public List<String> getLabels() {
    return labels;
  }
}
