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
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.InExpression;
import com.arcadedb.query.opencypher.ast.LogicalExpression;
import com.arcadedb.query.opencypher.executor.DistinctKeySeek;
import com.arcadedb.query.opencypher.executor.RowIndependentValues;
import com.arcadedb.query.opencypher.executor.steps.MultiTypeNodeIndexPlan;
import com.arcadedb.query.opencypher.executor.steps.MultiTypeNodeLookup;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.MultiValue;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.VertexType;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.NoSuchElementException;

/**
 * Physical operator that finds the vertices of a node pattern with no label, pinned to values, in the indexes of every vertex type
 * (#15730): the types an index covers are sought, the others are walked.
 * <p>
 * The values, the types and the indexes are resolved when the seek runs, not when it is planned: a plan is cached, and an index
 * dropped or created since, or a parameter no index can be keyed by, changes where the vertices are read from and never which ones
 * are found. When no index answers, every vertex is walked, as {@link AllNodesScan} does. The seek only narrows the candidates: the
 * predicate it was built from is pushed down here, or evaluated by the Filter above.
 * <p>
 * A vertex is served once, also in a statement that writes the property sought: every bucket is answered by one source only, the
 * entries of one key are read whole before the first is returned, and those of a list are de-duplicated.
 */
public class MultiTypeNodeSeek extends AbstractPhysicalOperator {
  private final    String              variable;
  private final    Map<String, Object> pinned;
  private final    InListValues        inList;
  private final    String              inListProperty;
  private          BooleanExpression   whereFilter;
  /** The indexes the last execution sought, null when it walked every type: shown by {@link #explain}. */
  private volatile String              usedIndexes;

  /**
   * @param pinned         the properties held equal to a value, a literal or a part of a parameter; empty when only a list pins the node
   * @param inList         the values of a list that holds {@code inListProperty}, sought when no index answers {@code pinned}; null
   *                       when there is none
   * @param inListProperty the property of the list, null when there is none
   */
  public MultiTypeNodeSeek(final String variable, final Map<String, Object> pinned, final InListValues inList,
      final String inListProperty, final double estimatedCost, final long estimatedCardinality) {
    super(estimatedCost, estimatedCardinality);
    this.variable = variable;
    this.pinned = pinned;
    this.inList = inList;
    this.inListProperty = inListProperty;
  }

  /** Adds a predicate the seek decides on every candidate. Several pushed predicates are ANDed together. */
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
    final WorkGuard guard = WorkGuard.forCommandDeadline(context);
    return new ResultSet() {
      private final NodeByLabelScan.VertexRowFilter rows = new NodeByLabelScan.VertexRowFilter(variable, whereFilter);
      private final MultiTypeNodeLookup lookup = new MultiTypeNodeLookup(context, "MultiTypeNodeSeek");
      private final List<Result> buffer = new ArrayList<>();
      private Iterator<Identifiable> candidates = null;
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

        if (candidates == null)
          candidates = candidates(context, lookup);

        while (buffer.size() < n && candidates.hasNext()) {
          guard.check();
          final Vertex vertex;
          try {
            vertex = candidates.next().asVertex();
          } catch (final RecordNotFoundException e) {
            // deleted by a concurrent commit since the index answered: nothing to match (issue #14058)
            continue;
          }
          final Result row = rows.map(vertex, context);
          if (row != null)
            buffer.add(row);
        }
        usedIndexes = lookup.getUsedIndexNames();

        if (buffer.size() < n) {
          finished = true;
          rows.forgetRejected();
        }
      }

      @Override
      public void close() {
        lookup.close();
        rows.forgetRejected();
        buffer.clear();
        bufferIndex = 0;
        finished = true;
      }
    };
  }

  /** Where the vertices are read from in this execution: the indexes of the equalities, else those of the list, else the walk. */
  @SuppressWarnings("unchecked")
  private Iterator<Identifiable> candidates(final CommandContext context, final MultiTypeNodeLookup lookup) {
    if (!pinned.isEmpty()) {
      final Map<String, Object> values = new LinkedHashMap<>();
      for (final Map.Entry<String, Object> entry : pinned.entrySet()) {
        final Object value = RowIndependentValues.resolve(entry.getValue(), context);
        if (value == null)
          return Collections.emptyIterator(); // a null equals nothing
        values.put(entry.getKey(), value);
      }
      final MultiTypeNodeIndexPlan plan = MultiTypeNodeIndexPlan.of(context.getDatabase().getSchema(), List.of(), false, values);
      if (plan != null && plan != MultiTypeNodeIndexPlan.UNKEYABLE) {
        plan.checkReadable(context.getDatabase());
        return lookup.open(plan, values);
      }
    }

    final List<Object[]> keys = inList == null ? null : inListKeys(context);
    if (keys != null) {
      final MultiTypeNodeIndexPlan plan = MultiTypeNodeIndexPlan.ofInList(context.getDatabase().getSchema(), List.of(), false,
          inListProperty, keys);
      if (plan != null && plan != MultiTypeNodeIndexPlan.UNKEYABLE) {
        plan.checkReadable(context.getDatabase());
        return keys.isEmpty() ? Collections.emptyIterator() : lookup.openInList(plan, keys);
      }
    }

    return lookup.trackScan(
        (Iterator<Identifiable>) (Object) Labels.iterateMatchingVertices(context.getDatabase(), List.of(), false));
  }

  /**
   * The distinct keys of the list, or null when the walk answers it: an element that is a list or a map, a right side that is not a
   * list, which the predicate refuses or compares itself, and a list the statement computes that is longer than the graph, which the
   * predicate answers in constant time per vertex (issue #11890).
   */
  private List<Object[]> inListKeys(final CommandContext context) {
    final List<Object> elements = new ArrayList<>();
    for (final Expression element : inList.getValues()) {
      final Object value = RowIndependentValues.resolve(element, context);
      if (value == null)
        continue; // a null equals nothing
      if (!inList.isWholeList(element))
        elements.add(value);
      else if (value instanceof Collection<?> collection) {
        if (RowIndependentValues.isComputedList(element) && collection.size() > countVertices(context)
            && InExpression.isAnsweredInConstantTime(element, collection, null))
          return null;
        elements.addAll(collection);
      } else if (MultiValue.isSequenceArray(value))
        elements.addAll(MultiValue.getMultiValueAsList(value));
      else
        return null;
    }
    return DistinctKeySeek.keysOf(elements, null);
  }

  private static long countVertices(final CommandContext context) {
    long total = 0L;
    for (final DocumentType type : context.getDatabase().getSchema().getTypes())
      if (type instanceof VertexType)
        total += context.getDatabase().countType(type.getName(), false);
    return total;
  }

  @Override
  public String getOperatorType() {
    return "MultiTypeNodeSeek";
  }

  @Override
  public String explain(final int depth) {
    final StringBuilder sb = new StringBuilder();
    sb.append(getIndent(depth)).append("+ MultiTypeNodeSeek(").append(variable).append(") [");
    final String indexes = usedIndexes;
    if (indexes != null)
      sb.append("index: ").append(indexes).append(", ");
    for (final Map.Entry<String, Object> entry : pinned.entrySet())
      sb.append(entry.getKey()).append('=')
          .append(entry.getValue() instanceof Expression expression ? expression.getText() : entry.getValue()).append(", ");
    if (inList != null)
      sb.append(inListProperty).append(' ').append(inList).append(", ");
    if (whereFilter != null)
      sb.append("filter: ").append(whereFilter.getText()).append(", ");
    sb.append("cost=").append(String.format(Locale.US, "%.2f", estimatedCost));
    sb.append(", rows=").append(estimatedCardinality);
    sb.append("]\n");
    return sb.toString();
  }
}
