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
import com.arcadedb.query.sql.parser.ParenthesisExpression;
import com.arcadedb.query.sql.parser.Statement;

/**
 * Created by luigidellaquila on 03/08/16.
 */
public class GlobalLetExpressionStep extends AbstractExecutionStep {
  private final Identifier varname;
  private final Expression expression;

  boolean executed = false;
  // The value of the variable is held until the plan is closed
  private ExpressionHeapLimit held;

  public GlobalLetExpressionStep(final Identifier varName, final Expression expression, final CommandContext context) {
    super(context);
    this.varname = varName;
    this.expression = expression;
  }

  @Override
  public ResultSet syncPull(final CommandContext context, final int nRecords) throws TimeoutException {
    pullPrevious(context, nRecords);

    calculate(context);
    return new InternalResultSet();
  }

  private void calculate(final CommandContext context) {
    if (executed)
      return;

    final long begin = context.isProfiling() ? System.nanoTime() : 0;
    try {
      final Object value = expression.execute((Result) null, context);
      held = ExpressionHeapLimit.of(context, "LET");
      held.add(1, value);
      context.setVariable(varname.getStringValue(), value);
      executed = true;
    } finally {
      if (context.isProfiling())
        cost += System.nanoTime() - begin;
    }
  }

  @Override
  public void close() {
    if (held != null)
      held.release();
    super.close();
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    final StringBuilder result = new StringBuilder();
    final String spaces = ExecutionStepInternal.getIndent(depth, indent);

    result.append(spaces).append("+ LET (once)");

    if (context.isProfiling())
      result.append(" (").append(getCostFormatted()).append(")");

    result.append("\n").append(spaces).append("  + ").append(varname).append(" = ");

    // Check if the expression contains a ParenthesisExpression with a subquery
    if (expression.mathExpression instanceof final ParenthesisExpression parenthesisExpr) {

      // First check if there's an already executed plan
      InternalExecutionPlan executionPlan = parenthesisExpr.getExecutionPlan();

      // If no executed plan, check if there's a statement (subquery) and create its plan
      if (executionPlan == null) {
        final Statement statement = parenthesisExpr.getStatement();
        if (statement != null)
          executionPlan = statement.createExecutionPlan(context);
      }

      if (executionPlan != null) {
        // Recursively print the subquery execution plan
        result.append("\n").append(executionPlan.prettyPrint(depth + 1, indent + 2));
      } else
        result.append(expression.prettyPrint(depth, indent + 2));
    } else
      result.append(expression.prettyPrint(depth, indent + 2));

    return result.toString();
  }
}
