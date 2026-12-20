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
import com.arcadedb.query.opencypher.Labels;
import com.arcadedb.query.opencypher.ast.BooleanExpression;
import com.arcadedb.query.opencypher.executor.steps.MultiTypeNodeIndexPlan;
import com.arcadedb.query.opencypher.executor.steps.MultiTypeNodeLookup;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.schema.Type;

import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.NoSuchElementException;

/**
 * Joins a node pattern with no label onto the rows of the rest of the pattern by seeking, for each row, the indexes of every vertex
 * type (#15730): {@code MATCH (a:T), (b) WHERE b.uuid = a.uuid}. What {@link IndexNestedLoopJoin} does with the one index of a
 * label. Nothing is buffered.
 * <p>
 * The indexes are resolved for each row, as {@link MultiTypeNodeSeek} resolves them, so neither a plan made before an index was
 * dropped nor a type that had no vertex when the plan was made loses a row. A row whose value no index can be keyed by walks every
 * vertex. The WHERE is still evaluated above the join, and the conjuncts on the sought node alone before its row is merged.
 */
public class MultiTypeIndexNestedLoopJoin extends AbstractPhysicalOperator {
  private final    String                   variable;
  /** The properties the node is sought by, and the value of each: {@link EquiJoinKey#evaluateLeft} reads it from the left row. */
  private final    Map<String, EquiJoinKey> keys;
  /** The WHERE conjuncts that read the sought node alone, or null. */
  private final    BooleanExpression        rightFilter;
  /** The indexes the last execution sought, null when it sought none: shown by {@link #explain}. */
  private volatile String                   usedIndexes;

  public MultiTypeIndexNestedLoopJoin(final PhysicalOperator left, final String variable, final Map<String, EquiJoinKey> keys,
      final BooleanExpression rightFilter, final double estimatedCost, final long estimatedCardinality) {
    super(left, estimatedCost, estimatedCardinality);
    this.variable = variable;
    this.keys = keys;
    this.rightFilter = rightFilter;
  }

  public String getVariable() {
    return variable;
  }

  @Override
  public ResultSet execute(final CommandContext context, final int nRecords) {
    final WorkGuard guard = WorkGuard.forCommandDeadline(context);
    return new ResultSet() {
      private final NodeByLabelScan.VertexRowFilter rows = new NodeByLabelScan.VertexRowFilter(variable, rightFilter);
      private final MultiTypeNodeLookup lookup = new MultiTypeNodeLookup(context, "MultiTypeIndexNestedLoopJoin");
      private ResultSet leftResults = null;
      private Result currentLeft = null;
      private Iterator<Identifiable> candidates = null;
      private Result pending = null;
      private boolean finished = false;

      @Override
      public boolean hasNext() {
        while (pending == null && !finished) {
          guard.check();
          if (candidates != null && candidates.hasNext())
            pending = matching(candidates.next());
          else
            openNextLeftRow();
        }
        return pending != null;
      }

      @Override
      public Result next() {
        if (!hasNext())
          throw new NoSuchElementException();
        final Result right = pending;
        pending = null;

        // The sought node's variable is bound by no other part of the pattern, so it overwrites nothing
        final ResultInternal merged = new ResultInternal();
        for (final String property : currentLeft.getPropertyNames())
          merged.setProperty(property, currentLeft.getProperty(property));
        merged.setProperty(variable, right.getProperty(variable));
        return merged;
      }

      private Result matching(final Identifiable candidate) {
        final Vertex vertex;
        try {
          vertex = candidate.asVertex();
        } catch (final RecordNotFoundException e) {
          return null; // deleted by a concurrent commit since the index answered: nothing to match (issue #14058)
        }
        return rows.map(vertex, context);
      }

      private void openNextLeftRow() {
        candidates = null;
        if (leftResults == null)
          leftResults = child.execute(context, nRecords);
        if (!leftResults.hasNext()) {
          close();
          return;
        }
        currentLeft = leftResults.next();
        candidates = candidatesOf(currentLeft, context, lookup);
        usedIndexes = lookup.getUsedIndexNames();
      }

      @Override
      public void close() {
        finished = true;
        pending = null;
        candidates = null;
        lookup.close();
        rows.forgetRejected();
        if (leftResults != null) {
          leftResults.close();
          leftResults = null;
        }
      }
    };
  }

  /** The vertices that can match a left row, or null when its WHERE cannot hold. */
  @SuppressWarnings("unchecked")
  private Iterator<Identifiable> candidatesOf(final Result left, final CommandContext context, final MultiTypeNodeLookup lookup) {
    final Map<String, Object> values = new HashMap<>();
    for (final Map.Entry<String, EquiJoinKey> key : keys.entrySet()) {
      final Object value = key.getValue().evaluateLeft(left, context);
      if (value == null)
        return null; // a null equals nothing
      // Cypher reads a float through its decimal form: the index would widen its bits instead
      values.put(key.getKey(), value instanceof Float f ? Type.widenFloat(f) : value);
    }

    final MultiTypeNodeIndexPlan plan = MultiTypeNodeIndexPlan.of(context.getDatabase().getSchema(), List.of(), false, values);
    if (plan != null && plan != MultiTypeNodeIndexPlan.UNKEYABLE) {
      plan.checkReadable(context.getDatabase());
      return lookup.open(plan, values);
    }
    return lookup.trackScan(
        (Iterator<Identifiable>) (Object) Labels.iterateMatchingVertices(context.getDatabase(), List.of(), false));
  }

  @Override
  public String getOperatorType() {
    return "MultiTypeIndexNestedLoopJoin";
  }

  @Override
  public String explain(final int depth) {
    final StringBuilder sb = new StringBuilder();
    sb.append(getIndent(depth)).append("+ MultiTypeIndexNestedLoopJoin(").append(variable).append(") [");
    final String indexes = usedIndexes;
    if (indexes != null)
      sb.append("index: ").append(indexes).append(", ");
    for (final Map.Entry<String, EquiJoinKey> key : keys.entrySet())
      sb.append(key.getKey()).append('=').append(key.getValue().left().getText()).append(", ");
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
