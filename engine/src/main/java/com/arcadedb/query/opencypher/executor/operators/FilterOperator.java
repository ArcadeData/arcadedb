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

import com.arcadedb.query.opencypher.ast.BooleanExpression;
import com.arcadedb.query.opencypher.executor.RowIndependentPredicates;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.IteratorResultSet;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.WorkGuard;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.NoSuchElementException;

/**
 * Physical operator that filters input rows based on a predicate expression.
 * Rows that satisfy the predicate are passed through, others are discarded.
 *
 * This operator is used for:
 * - WHERE clause predicates that cannot be pushed down to scans
 * - Post-join filtering
 * - Complex predicates that require multiple variables
 *
 * Cost: O(N) where N is input cardinality
 * Cardinality: input_cardinality * selectivity
 * <p>
 * A predicate that reads no row ({@code WHERE false}, {@code WHERE $enabled}, see {@link RowIndependentPredicates}) is decided once
 * per execution instead of once per row: one that never holds answers no row without pulling the input, which would otherwise be
 * drained to its end to throw every row away (issue #15432), and one that always holds hands the input on as it is.
 */
public class FilterOperator extends AbstractPhysicalOperator {
  private final BooleanExpression predicate;
  // The variable whose record alone decides the predicate, or null: see RecordPredicateMemo
  private final String            memoVariable;
  // Whether the predicate answers the same for every row, so that one evaluation decides them all
  private final boolean           rowIndependent;

  public FilterOperator(final PhysicalOperator child, final BooleanExpression predicate,
                       final double estimatedCost, final long estimatedCardinality) {
    super(child, estimatedCost, estimatedCardinality);
    this.predicate = predicate;
    this.memoVariable = RecordPredicateMemo.variableOf(predicate);
    this.rowIndependent = RowIndependentPredicates.isRowIndependent(predicate);
  }

  @Override
  public ResultSet execute(final CommandContext context, final int nRecords) {
    if (rowIndependent)
      switch (RowIndependentPredicates.verdict(predicate, context)) {
      // The input is not executed: nothing it produced could be let through
      case NEVER_HOLDS -> {
        return new IteratorResultSet(Collections.emptyIterator());
      }
      case HOLDS -> {
        return child.execute(context, nRecords);
      }
      case UNDECIDED -> {
        // Evaluating it raised: left to the rows, so that an input with none still answers as it did
      }
      }

    // Tested on each pair before the product makes a row of it: most pairs are thrown away
    if (child instanceof CartesianProduct product)
      return product.execute(context, nRecords, predicate);

    // Bounds this operator's row loop by the command deadline - see WorkGuard for why between-batches is
    // not enough (issue #6266).
    final WorkGuard guard = WorkGuard.forCommandDeadline(context);
    final ResultSet inputResults = child.execute(context, nRecords);
    final RecordPredicateMemo memo = RecordPredicateMemo.of(predicate, memoVariable, context);

    return new ResultSet() {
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

        if (memo != null)
          memo.startBatch(context.getDatabase());

        // Filter input rows
        while (buffer.size() < n) {
          guard.check();
          if (!inputResults.hasNext()) {
            finished = true;
            break;
          }

          final Result inputResult = inputResults.next();

          // Evaluate predicate with 3VL; null coerces to false at top level
          final Object predicateValue = memo != null ?
              memo.evaluate(inputResult, context) :
              predicate.evaluateTernary(inputResult, context);

          if (Boolean.TRUE.equals(predicateValue)) {
            buffer.add(inputResult);
          }
        }
      }

      @Override
      public void close() {
        inputResults.close();
      }
    };
  }

  @Override
  public String getOperatorType() {
    return "Filter";
  }

  @Override
  public String explain(final int depth) {
    final StringBuilder sb = new StringBuilder();
    final String indent = getIndent(depth);

    sb.append(indent).append("+ Filter");
    sb.append(" [predicate=").append(predicate.getText());
    sb.append(", cost=").append(String.format(Locale.US, "%.2f", estimatedCost));
    sb.append(", rows=").append(estimatedCardinality);
    sb.append("]\n");

    if (child != null) {
      sb.append(child.explain(depth + 1));
    }

    return sb.toString();
  }

  public BooleanExpression getPredicate() {
    return predicate;
  }
}
