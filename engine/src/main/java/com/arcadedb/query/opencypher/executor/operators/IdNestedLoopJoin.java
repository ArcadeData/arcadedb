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
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.ast.BooleanExpression;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.NodePattern;
import com.arcadedb.query.opencypher.executor.RowIdLookup;
import com.arcadedb.query.opencypher.executor.steps.DynamicNodeLabels;
import com.arcadedb.query.opencypher.query.OpenCypherQueryEngine;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.WorkGuard;

import java.util.List;
import java.util.Locale;
import java.util.NoSuchElementException;

/**
 * Joins a node onto the rows of the rest of the statement by the record id each row names for it (#15778):
 * {@code UNWIND $rids AS rid MATCH (n:Chunk) WHERE id(n) = rid}, or {@code elementId(n) = rid}. One record is looked up per left row,
 * as the steps do ({@link RowIdLookup}), and nothing is buffered: a null id, a value that spells no record id, an id with no record
 * behind it and a record whose type does not carry the labels of the node make no row. The conjuncts on the sought node alone are
 * evaluated before its row is merged; the equality on the id stays in the WHERE above, which compares the id with the value as the
 * steps' filter does.
 */
public class IdNestedLoopJoin extends AbstractPhysicalOperator {
  private final String            variable;
  private final List<String>      labels;
  private final boolean           labelDisjunction;
  /** The id of the node, read from the left row. */
  private final Expression        id;
  /** The WHERE conjuncts that read the sought node alone, or null. */
  private final BooleanExpression rightFilter;
  /** The node whose dynamic labels are resolved for each left row, before its id is looked up (#15593), or null. */
  private final NodePattern       rowLabels;

  public IdNestedLoopJoin(final PhysicalOperator left, final String variable, final List<String> labels, final boolean labelDisjunction,
      final Expression id, final BooleanExpression rightFilter, final double estimatedCost, final long estimatedCardinality,
      final NodePattern rowLabels) {
    super(left, estimatedCost, estimatedCardinality);
    this.variable = variable;
    this.labels = labels;
    this.labelDisjunction = labelDisjunction;
    this.id = id;
    this.rightFilter = rightFilter;
    this.rowLabels = rowLabels;
  }

  public String getVariable() {
    return variable;
  }

  @Override
  public ResultSet execute(final CommandContext context, final int nRecords) {
    final WorkGuard guard = WorkGuard.forCommandDeadline(context);
    return new ResultSet() {
      private ResultSet    leftResults = null;
      private Result       pending     = null;
      private boolean      finished    = false;
      private List<String> allowed     = null; // the labels of the last row, whose types the user may read

      @Override
      public boolean hasNext() {
        while (pending == null && !finished) {
          guard.check();
          if (leftResults == null)
            leftResults = child.execute(context, nRecords);
          if (!leftResults.hasNext()) {
            close();
            break;
          }
          pending = joined(leftResults.next());
        }
        return pending != null;
      }

      @Override
      public Result next() {
        if (!hasNext())
          throw new NoSuchElementException();
        final Result result = pending;
        pending = null;
        return result;
      }

      private Result joined(final Result left) {
        final Object value = OpenCypherQueryEngine.getExpressionEvaluator().evaluate(id, left, context);
        final Identifiable record = value == null ? null : lookUp(value, left);
        if (record == null)
          return null;
        final Vertex vertex;
        try {
          if (!(record.getRecord() instanceof Vertex found))
            return null;
          vertex = found;
        } catch (final RecordNotFoundException e) {
          return null; // deleted by a concurrent commit since it was looked up
        }
        final ResultInternal merged = new ResultInternal();
        for (final String property : left.getPropertyNames())
          merged.setProperty(property, left.getProperty(property));
        merged.setProperty(variable, vertex);
        if (rightFilter != null && !rightFilter.evaluate(merged, context))
          return null;
        return merged;
      }

      private Identifiable lookUp(final Object value, final Result left) {
        if (rowLabels == null)
          return RowIdLookup.vertexOf(value, labels, labelDisjunction, context.getDatabase());
        final List<String> resolved = DynamicNodeLabels.resolveForMatch(rowLabels, left, OpenCypherQueryEngine.getExpressionEvaluator(),
            context);
        if (!resolved.equals(allowed)) {
          DynamicNodeLabels.requireReadable(context.getDatabase(), resolved);
          allowed = resolved;
        }
        return RowIdLookup.vertexOf(value, resolved, rowLabels.isLabelDisjunction(), context.getDatabase());
      }

      @Override
      public void close() {
        finished = true;
        pending = null;
        if (leftResults != null) {
          leftResults.close();
          leftResults = null;
        }
      }
    };
  }

  @Override
  public String getOperatorType() {
    return "IdNestedLoopJoin";
  }

  @Override
  public String explain(final int depth) {
    final StringBuilder sb = new StringBuilder();
    sb.append(getIndent(depth)).append("+ IdNestedLoopJoin(").append(variable);
    for (int i = 0; i < labels.size(); i++)
      sb.append(i == 0 ? ":" : labelDisjunction ? "|" : ":").append(labels.get(i));
    sb.append(") [id=").append(id.getText()).append(", ");
    if (rightFilter != null)
      sb.append("filter: ").append(rightFilter.getText()).append(", ");
    sb.append("cost=").append(String.format(Locale.US, "%.2f", estimatedCost));
    sb.append(", rows=").append(estimatedCardinality);
    sb.append("]\n");
    if (child != null)
      sb.append(child.explain(depth + 1));
    return sb.toString();
  }
}
