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

import com.arcadedb.exception.TimeoutException;
import com.arcadedb.query.sql.parser.Expression;
import com.arcadedb.query.sql.parser.Identifier;

import java.util.Collection;
import java.util.Map;

/**
 * Created by luigidellaquila on 03/08/16.
 */
public class LetExpressionStep extends AbstractExecutionStep {
  private final Identifier varName;
  private final Expression expression;

  // The value of the row being served, held on the budget: each row takes the place of the previous one, batch after batch
  private OperationHeapLimit held;
  // The value held charged, null for none: a list this row and the next one share stays charged, and is not walked again
  private Object             heldValue;

  public LetExpressionStep(final Identifier varName, final Expression expression, final CommandContext context) {
    super(context);
    this.varName = varName;
    this.expression = expression;
  }

  /** The variable the step binds for each record, with its {@code $}. */
  String getVariableName() {
    return varName.getStringValue();
  }

  @Override
  public ResultSet syncPull(final CommandContext context, final int nRecords) throws TimeoutException {
    checkForPrevious("Cannot execute a local LET on a query without a target");

    cost = 0L;

    if (held == null)
      held = OperationHeapLimit.of(context, "LET");
    final OperationHeapLimit limit = held;

    return new ResultSet() {
      final ResultSet source = getPrev().syncPull(context, nRecords);

      @Override
      public boolean hasNext() {
        return source.hasNext();
      }

      @Override
      public Result next() {
        final long beginTime = context.isProfiling() ? System.nanoTime() : 0;
        try {

          final Result result = source.next();
          final Object value = expression.execute(result, context);
          hold(limit, value);
          // Not every upstream Result is a ResultInternal (e.g. wrapper Results): guard the cast to avoid a
          // ClassCastException. When the row cannot carry per-row metadata, the LET value is still exposed through
          // the context variable below, so $varName keeps resolving.
          if (result instanceof ResultInternal resultInternal)
            resultInternal.setMetadata(varName.getStringValue(), value);
          context.setVariable(varName.getStringValue(), value);
          return result;

        } finally {
          if (context.isProfiling())
            cost += System.nanoTime() - beginTime;
        }
      }

      @Override
      public void close() {
        letGo();
        source.close();
      }
    };
  }

  // Identity on purpose: the very same object is what is charged already
  @SuppressWarnings("PMD.CompareObjectsWithEquals")
  private void hold(final OperationHeapLimit limit, final Object value) {
    if (!limit.isCharging())
      return;
    // A few short values are not worth accounting, as for every value an expression builds
    final Object next = (value instanceof String || value instanceof Collection<?> || value instanceof Map<?, ?>)
        && !ExpressionHeapLimit.isLight(value) ? value : null;
    if (next == heldValue)
      return;
    limit.replace(heldValue, next);
    heldValue = next;
  }

  private void letGo() {
    if (held != null)
      held.release();
    heldValue = null;
  }

  @Override
  public void close() {
    letGo();
    super.close();
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    final String spaces = ExecutionStepInternal.getIndent(depth, indent);

    final StringBuilder result = new StringBuilder();
    result.append(spaces).append("+ LET (for each record)\n").append(spaces).append("  ").append(varName).append(" = (")
        .append(expression).append(")");
    if (context.isProfiling())
      result.append(" (").append(getCostFormatted()).append(")");
    return result.toString();
  }
}
