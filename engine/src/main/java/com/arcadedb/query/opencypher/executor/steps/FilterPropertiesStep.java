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

import com.arcadedb.schema.Type;
import com.arcadedb.database.Document;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.query.opencypher.ast.BooleanExpression;
import com.arcadedb.query.opencypher.ast.WhereClause;
import com.arcadedb.query.sql.executor.AbstractExecutionStep;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.ParallelRecordScan;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.serializer.BinaryComparator;

import java.util.ArrayList;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Execution step for filtering results based on WHERE clause conditions.
 * <p>
 * Phase 3: Simple property comparison (n.prop > value)
 * TODO: Full expression evaluation in later phases
 */
public class FilterPropertiesStep extends AbstractExecutionStep implements ParallelRowSource {
  private final WhereClause whereClause;

  // Simple pattern for basic property comparisons: variable.property operator value
  private static final Pattern COMPARISON_PATTERN = Pattern.compile("(\\w+)\\.(\\w+)\\s*([><=!]+)\\s*(\\w+|'[^']*'|\"[^\"]*\"|\\d+(?:\\.\\d+)?)");

  public FilterPropertiesStep(final WhereClause whereClause, final CommandContext context) {
    super(context);
    this.whereClause = whereClause;
  }

  public WhereClause getWhereClause() {
    return whereClause;
  }

  @Override
  public ResultSet syncPull(final CommandContext context, final int nRecords) throws TimeoutException {
    checkForPrevious("FilterPropertiesStep requires a previous step");

    return new ResultSet() {
      private ResultSet prevResults = null;
      private final List<Result> buffer = new ArrayList<>();
      private int bufferIndex = 0;
      private boolean finished = false;
      // The failure of a row met after others passed into the buffer: raised once those are consumed (issue #13683)
      private RuntimeException pendingFailure;

      @Override
      public boolean hasNext() {
        if (bufferIndex < buffer.size()) {
          return true;
        }

        if (pendingFailure != null) {
          final RuntimeException failure = pendingFailure;
          pendingFailure = null;
          finished = true;
          throw failure;
        }

        if (finished) {
          return false;
        }

        // Fetch more results
        fetchMore(nRecords);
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

        // Initialize prevResults on first call
        if (prevResults == null) {
          prevResults = prev.syncPull(context, nRecords);
        }

        try {
          fillBuffer(n);
        } catch (final RuntimeException e) {
          // The rows that passed before the failing one are the consumer's first: the failure is raised when it reaches it, as a
          // streaming executor does (issue #13683). A failure on the first row of the batch has nothing to hold back
          if (buffer.isEmpty())
            throw e;
          pendingFailure = e;
          return;
        }

        // A full buffer leaves the input unasked: asking it would read its next batch ahead of any demand (issue #11082)
        if (buffer.size() < n)
          finished = true;
      }

      /** Filters up to {@code n} rows of the previous step into the buffer. */
      private void fillBuffer(final int n) {
        while (buffer.size() < n && prevResults.hasNext()) {
          final Result result = prevResults.next();
          final long begin = context.isProfiling() ? System.nanoTime() : 0;
          try {
            if (context.isProfiling())
              rowCount++;

            // Evaluate filter condition
            if (evaluateCondition(result)) {
              buffer.add(result);
            }
          } finally {
            if (context.isProfiling())
              cost += System.nanoTime() - begin;
          }
        }
      }

      @Override
      public void close() {
        FilterPropertiesStep.this.close();
      }
    };
  }

  /**
   * A filter the workers can take over only as a condition of the new expression framework: the legacy string
   * fallback of {@link #evaluateCondition} stays on the calling thread.
   */
  @Override
  public String parallelVariable() {
    return whereClause != null && whereClause.getConditionExpression() != null && prev instanceof ParallelRowSource source ?
        source.parallelVariable() : null;
  }

  @Override
  public ParallelRecordScan planParallelRows(final CommandContext context, final List<BooleanExpression> filters) {
    if (parallelVariable() == null)
      return null;
    final List<BooleanExpression> all = new ArrayList<>(filters.size() + 1);
    all.addAll(filters);
    all.add(whereClause.getConditionExpression());
    return ((ParallelRowSource) prev).planParallelRows(context, all);
  }

  /**
   * Evaluates the WHERE condition for a result.
   * Uses new BooleanExpression framework with fallback to legacy string parsing.
   */
  private boolean evaluateCondition(final Result result) {
    if (whereClause == null) {
      return true;
    }

    // Try new BooleanExpression approach first
    final BooleanExpression conditionExpr = whereClause.getConditionExpression();
    if (conditionExpr != null) {
      return conditionExpr.evaluate(result, context);
    }

    // Fall back to legacy string-based parsing for backward compatibility
    final String condition = whereClause.getCondition();
    if (condition == null || condition.trim().isEmpty()) {
      return true;
    }

    // Parse simple comparison: n.property > value
    final Matcher matcher = COMPARISON_PATTERN.matcher(condition);
    if (matcher.find()) {
      final String variable = matcher.group(1);
      final String property = matcher.group(2);
      final String operator = matcher.group(3);
      String value = matcher.group(4);

      // Remove quotes from string-literal source text (regex match is on raw WHERE text)
      if (value.length() >= 2
          && ((value.charAt(0) == '\'' && value.charAt(value.length() - 1) == '\'')
              || (value.charAt(0) == '"' && value.charAt(value.length() - 1) == '"')))
        value = value.substring(1, value.length() - 1);

      // Get the object from result
      final Object obj = result.getProperty(variable);
      if (obj instanceof Document) {
        final Document doc = (Document) obj;
        if (!doc.has(property)) {
          return false;
        }

        final Object propValue = doc.get(property);
        return compareValues(propValue, operator, value);
      }
    }

    // If we can't parse it, default to true (don't filter)
    return true;
  }

  /**
   * Compares two values based on the operator.
   */
  private boolean compareValues(final Object left, final String operator, final String right) {
    if (left == null) {
      return false;
    }

    try {
      // Try numeric comparison
      if (left instanceof Number) {
        // A Float is widened through its decimal form, the same way ComparisonExpression does it, or a FLOAT
        // property holding 0.05 would not match the literal 0.05 (issue #7609).
        final double leftNum = left instanceof Float float1 ? Type.widenFloat(float1) : ((Number) left).doubleValue();
        final double rightNum = Double.parseDouble(right);

        return switch (operator) {
          case ">" -> leftNum > rightNum;
          case ">=" -> leftNum >= rightNum;
          case "<" -> leftNum < rightNum;
          case "<=" -> leftNum <= rightNum;
          case "=" -> leftNum == rightNum;
          case "!=" -> leftNum != rightNum;
          default -> false;
        };
      }

      // String comparison
      final String leftStr = left.toString();
      final int comparison = BinaryComparator.compareStrings(leftStr, right);

      return switch (operator) {
        case ">" -> comparison > 0;
        case ">=" -> comparison >= 0;
        case "<" -> comparison < 0;
        case "<=" -> comparison <= 0;
        case "=" -> comparison == 0;
        case "!=" -> comparison != 0;
        default -> false;
      };
    } catch (final Exception e) {
      // If comparison fails, return false
      return false;
    }
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    final StringBuilder builder = new StringBuilder();
    final String ind = getIndent(depth, indent);
    builder.append(ind);
    builder.append("+ FILTER WHERE ");
    if (whereClause != null) {
      builder.append(whereClause.getCondition());
    }
    if (context.isProfiling()) {
      builder.append(" (").append(getCostFormatted());
      if (rowCount > 0)
        builder.append(", ").append(getRowCountFormatted());
      builder.append(")");
    }
    return builder.toString();
  }

  private static String getIndent(final int depth, final int indent) {
    return "  ".repeat(Math.max(0, depth * indent));
  }
}
