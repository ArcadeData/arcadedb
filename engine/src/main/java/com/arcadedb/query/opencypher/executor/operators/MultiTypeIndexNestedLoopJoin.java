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
import com.arcadedb.query.opencypher.ast.ComparisonExpression;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.InExpression;
import com.arcadedb.query.opencypher.ast.NodePattern;
import com.arcadedb.query.opencypher.executor.DistinctKeySeek;
import com.arcadedb.query.opencypher.executor.steps.DynamicNodeLabels;
import com.arcadedb.query.opencypher.executor.steps.MultiTypeNodeIndexPlan;
import com.arcadedb.query.opencypher.executor.steps.MultiTypeNodeLookup;
import com.arcadedb.query.opencypher.query.OpenCypherQueryEngine;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.schema.Schema;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.function.LongSupplier;

/**
 * Joins a node pattern onto the rows of the rest of the pattern by seeking, for each row, the indexes of every vertex type its labels
 * select (#15730): {@code MATCH (a:T), (b) WHERE b.uuid = a.uuid} seeks every type, {@code (n:A|B {id: row.id})} the types of A and
 * B (#15778). What {@link IndexNestedLoopJoin} does with the one index of a label. The node is sought by the values of its keys, or
 * by the list of an {@code n.p IN <list>} the row gives ({@code UNWIND $lists AS ks MATCH (n) WHERE n.uuid IN ks}), one key of the
 * list at a time, as the steps seek it. Nothing is buffered, but for the vertices several rows would walk ({@link RereadLabelTable}).
 * <p>
 * The indexes are resolved for each row, as {@link MultiTypeNodeSeek} resolves them, so neither a plan made before an index was
 * dropped nor a type that had no vertex when the plan was made loses a row. A row whose value no index can be keyed by walks every
 * vertex of the types, or is given the ones of its key from the second such row on. The WHERE is still evaluated
 * above the join, and the conjuncts on the sought node alone before its row is merged.
 */
public class MultiTypeIndexNestedLoopJoin extends AbstractPhysicalOperator {
  /**
   * The {@code property IN <list>} a node is sought by, its list read from the left row.
   *
   * @param property the property the list pins
   * @param in       the predicate, whose list is resolved as the steps resolve it ({@link DistinctKeySeek#keysOfList})
   */
  public record InListJoinKey(String property, InExpression in) {
  }

  /** No bound on the elements of a list read from the row: the steps put none on it either. */
  private static final LongSupplier NO_SCAN_BOUND = () -> Long.MAX_VALUE;

  /** The lists of labels an execution keeps a plan for at once, when its left rows give them. */
  private static final int MAX_PLANS = 64;

  private final    String                   variable;
  private final    List<String>             labels;
  private final    boolean                  labelDisjunction;
  /** The properties the node is sought by, and the value of each: {@link EquiJoinKey#evaluateLeft} reads it from the left row. */
  private final    Map<String, EquiJoinKey> keys;
  /** The list the node is sought by in place of {@link #keys}, or null. */
  private final    InListJoinKey            inList;
  /** The WHERE conjuncts that read the sought node alone, or null. */
  private final    BooleanExpression        rightFilter;
  /** The occurrence of the node whose dynamic labels each left row tells, null when {@link #labels} are the ones of every row. */
  private final    NodePattern              rowLabels;
  /** The indexes the last execution sought, null when it sought none: shown by {@link #explain}. */
  private volatile String                   usedIndexes;
  /** The keys the join decides, see {@link #decideKeys}, and the comparison each was written as; null when it decides none. */
  private          EquiJoinKey[]            decidedKeys;
  private          ComparisonExpression[]   decidedComparisons;

  /**
   * @param labels           the labels written on the node, none for a node without a label
   * @param labelDisjunction whether the labels were written as alternatives ({@code A|B})
   * @param keys             the properties the node is sought by and their values; empty when it is sought by {@code inList}
   * @param inList           the list the node is sought by, null when it is sought by {@code keys}
   * @param rowLabels        the node whose dynamic labels are resolved for each left row and tell the types read for it (#15593), or
   *                         null. A node found by them is tested for {@code labels}. The node may then have neither {@code keys} nor {@code inList}: its types are walked
   */
  public MultiTypeIndexNestedLoopJoin(final PhysicalOperator left, final String variable, final List<String> labels,
      final boolean labelDisjunction, final Map<String, EquiJoinKey> keys, final InListJoinKey inList,
      final BooleanExpression rightFilter, final double estimatedCost, final long estimatedCardinality, final NodePattern rowLabels) {
    super(left, estimatedCost, estimatedCardinality);
    this.variable = variable;
    this.labels = labels;
    this.labelDisjunction = labelDisjunction;
    this.keys = keys;
    this.inList = inList;
    this.rightFilter = rightFilter;
    this.rowLabels = rowLabels;
  }

  /**
   * Makes the join decide the keys read from the left row (#15778), by property: each is evaluated once per left row, as the steps
   * resolve an inline value once per row (#12179), and every row the join hands on holds it by the Cypher {@code =} it was written as,
   * so the WHERE above does not evaluate it again. A property with no comparison is a key the join does not decide.
   */
  public void decideKeys(final Map<String, ComparisonExpression> comparisons) {
    final List<EquiJoinKey> decided = new ArrayList<>();
    final List<ComparisonExpression> written = new ArrayList<>();
    for (final Map.Entry<String, EquiJoinKey> key : keys.entrySet()) {
      final ComparisonExpression comparison = comparisons.get(key.getKey());
      if (comparison != null) {
        decided.add(key.getValue());
        written.add(comparison);
      }
    }
    decidedKeys = decided.isEmpty() ? null : decided.toArray(new EquiJoinKey[0]);
    decidedComparisons = decided.isEmpty() ? null : written.toArray(new ComparisonExpression[0]);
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
      private final ExecutionPlans      plans  = new ExecutionPlans();
      private ResultSet leftResults = null;
      private Result currentLeft = null;
      private Iterator<Identifiable> candidates = null;
      private Result pending = null;
      // The row handed on next, when the join decides its keys and so merged it to test them
      private Result pendingMerged = null;
      // The values the decided keys evaluated to on the current left row
      private final Object[] leftValues = decidedKeys != null ? new Object[decidedKeys.length] : null;
      private boolean finished = false;

      @Override
      public boolean hasNext() {
        while (pending == null && !finished) {
          guard.check();
          if (candidates != null && candidates.hasNext()) {
            pending = matching(candidates.next());
            if (pending != null && leftValues != null) {
              final Result merged = merge(pending);
              if (EquiJoinKey.holds(decidedKeys, decidedComparisons, leftValues, merged, context))
                pendingMerged = merged;
              else
                pending = null;
            }
          } else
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
        if (pendingMerged != null) {
          final Result merged = pendingMerged;
          pendingMerged = null;
          return merged;
        }
        return merge(right);
      }

      // The sought node's variable is bound by no other part of the pattern, so it overwrites nothing
      private Result merge(final Result right) {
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
        // Found by the labels of one occurrence, it must carry the ones the others write: (n:A|C), (n:$(row.label))
        if (rowLabels != null && !Labels.matches(vertex, labels, labelDisjunction))
          return null;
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
        // the indexes the rows before sought: the seeks of this row are opened as its candidates are read
        if (lookup.getUsedIndexNames() != null)
          usedIndexes = lookup.getUsedIndexNames();
        candidates = candidatesOf(currentLeft, context, lookup, plans.of(currentLeft, context), leftValues);
      }

      @Override
      public void close() {
        finished = true;
        pending = null;
        pendingMerged = null;
        candidates = null;
        if (lookup.getUsedIndexNames() != null)
          usedIndexes = lookup.getUsedIndexNames();
        lookup.close();
        plans.close();
        rows.forgetRejected();
        if (leftResults != null) {
          leftResults.close();
          leftResults = null;
        }
      }
    };
  }

  /** The plans of one execution: one, or one for each list of labels its left rows give. */
  private final class ExecutionPlans {
    private final ExecutionPlan                    ofEveryRow = rowLabels == null ? new ExecutionPlan(labels, labelDisjunction) : null;
    private final Map<List<String>, ExecutionPlan> byLabels   = rowLabels == null ? null : new HashMap<>();

    private ExecutionPlan of(final Result left, final CommandContext context) {
      if (ofEveryRow != null)
        return ofEveryRow;
      final List<String> resolved = DynamicNodeLabels.resolveForMatch(rowLabels, left, OpenCypherQueryEngine.getExpressionEvaluator(),
          context);
      ExecutionPlan plan = byLabels.get(resolved);
      if (plan == null) {
        DynamicNodeLabels.requireReadable(context.getDatabase(), resolved);
        // The rows may give any number of labels, and a plan may hold the vertices of its types
        if (byLabels.size() == MAX_PLANS)
          close();
        plan = new ExecutionPlan(resolved, rowLabels.isLabelDisjunction());
        byLabels.put(resolved, plan);
      }
      return plan;
    }

    private void close() {
      if (ofEveryRow != null)
        ofEveryRow.close();
      else {
        byLabels.values().forEach(ExecutionPlan::close);
        byLabels.clear();
      }
    }
  }

  /**
   * The plan of the pattern for any value of its keys, made by the first left row that has keys and kept for the execution: the types
   * the labels select, their buckets and their indexes do not change within one, so the rows after it are only asked whether the seeks
   * of the plan can be keyed by their values (#15778). An index dropped or rebuilt meanwhile is walked in place of its seek by
   * {@link MultiTypeNodeLookup}, as for a plan made for the row.
   */
  private final class ExecutionPlan {
    private final List<String>     labels;
    private final boolean          labelDisjunction;
    private boolean                made;
    private MultiTypeNodeIndexPlan forAnyValue;
    private boolean                readableChecked;
    // The vertices of the types hashed by the keys, for the left rows a walk answers (#16132), and the properties of its keys
    private RereadLabelTable       walked;
    private String[]               walkedProperties;

    private ExecutionPlan(final List<String> labels, final boolean labelDisjunction) {
      this.labels = labels;
      this.labelDisjunction = labelDisjunction;
    }

    private void close() {
      if (walked != null)
        walked.close();
    }

    private Iterator<Identifiable> walk(final CommandContext context, final MultiTypeNodeLookup lookup) {
      return lookup.trackScan(everyVertex(context));
    }

    @SuppressWarnings("unchecked")
    private Iterator<Identifiable> everyVertex(final CommandContext context) {
      return (Iterator<Identifiable>) (Object) Labels.iterateMatchingVertices(context.getDatabase(), labels, labelDisjunction);
    }

    /** The vertices that can match a left row a walk would answer, or null when the row has to walk them. */
    private Iterator<Identifiable> candidatesWalkedBefore(final CommandContext context, final Map<String, Object> values) {
      if (walked == null) {
        walkedProperties = keys.keySet().toArray(new String[0]);
        final EquiJoinKey[] walkedKeys = new EquiJoinKey[walkedProperties.length];
        for (int i = 0; i < walkedKeys.length; i++)
          walkedKeys[i] = keys.get(walkedProperties[i]);
        walked = new RereadLabelTable(context, variable, walkedKeys, () -> everyVertex(context));
      }
      final Object[] leftValues = new Object[walkedProperties.length];
      for (int i = 0; i < leftValues.length; i++)
        leftValues[i] = values.get(walkedProperties[i]);
      return walked.candidates(leftValues);
    }

    /** The plan for any value, null when no index answers the keys, which no value can change. */
    private MultiTypeNodeIndexPlan forAnyValue(final CommandContext context) {
      if (!made) {
        made = true;
        final Schema schema = context.getDatabase().getSchema();
        forAnyValue = inList != null ?
            MultiTypeNodeIndexPlan.forAnyList(schema, labels, labelDisjunction, inList.property()) :
            MultiTypeNodeIndexPlan.forAnyValues(schema, labels, labelDisjunction, keys.keySet());
      }
      return forAnyValue;
    }

    /** Refuses a user who may not read a type the plan seeks, once: the access does not change within the execution. */
    private void checkReadable(final CommandContext context) {
      if (!readableChecked) {
        forAnyValue.checkReadable(context.getDatabase());
        readableChecked = true;
      }
    }
  }

  /** The vertices that can match a left row, or null when its WHERE cannot hold. */
  private Iterator<Identifiable> candidatesOf(final Result left, final CommandContext context, final MultiTypeNodeLookup lookup,
      final ExecutionPlan executionPlan, final Object[] leftValues) {
    if (inList != null)
      return candidatesOfList(left, context, lookup, executionPlan);
    if (keys.isEmpty())
      return executionPlan.walk(context, lookup);

    final Map<String, Object> values = new HashMap<>();
    for (final Map.Entry<String, EquiJoinKey> key : keys.entrySet()) {
      final Object value = key.getValue().evaluateLeft(left, context);
      if (leftValues != null)
        for (int i = 0; i < decidedKeys.length; i++)
          if (decidedKeys[i] == key.getValue())
            leftValues[i] = value;
      if (value == null)
        return null; // a null equals nothing
      // A FLOAT is sought as it is: the lookup reads the keys of a DOUBLE index around it (#15884)
      values.put(key.getKey(), value);
    }

    final MultiTypeNodeIndexPlan forAnyValue = executionPlan.forAnyValue(context);
    final boolean keyable = forAnyValue != null && forAnyValue.seeksAreKeyableBy(values);
    if (!keyable || forAnyValue.walksForALooseKey(values)) {
      final Iterator<Identifiable> walkedBefore = executionPlan.candidatesWalkedBefore(context, values);
      if (walkedBefore != null)
        return walkedBefore;
    }
    if (forAnyValue == null)
      return executionPlan.walk(context, lookup);
    if (keyable) {
      executionPlan.checkReadable(context);
      return lookup.open(forAnyValue, values);
    }
    // a value one of the seeks cannot be keyed by: the plan of this row leaves the buckets of that index to the walk
    final MultiTypeNodeIndexPlan plan = MultiTypeNodeIndexPlan.of(context.getDatabase().getSchema(), executionPlan.labels,
        executionPlan.labelDisjunction, values);
    if (plan != null && plan != MultiTypeNodeIndexPlan.UNKEYABLE) {
      plan.checkReadable(context.getDatabase());
      return lookup.open(plan, values);
    }
    return executionPlan.walk(context, lookup);
  }

  /**
   * The vertices the list of the left row can match: none for a list whose elements can equal nothing (empty, or nulls only), the
   * walk of the types for a list no index can be keyed by (an element that is a list, a value that is no list, a key of another
   * kind), which the WHERE above decides, as the steps do.
   */
  private Iterator<Identifiable> candidatesOfList(final Result left, final CommandContext context, final MultiTypeNodeLookup lookup,
      final ExecutionPlan executionPlan) {
    final List<Object[]> listKeys = DistinctKeySeek.keysOfList(inList.in(), left, null, NO_SCAN_BOUND,
        OpenCypherQueryEngine.getExpressionEvaluator(), context);
    if (listKeys != null) {
      final MultiTypeNodeIndexPlan forAnyValue = executionPlan.forAnyValue(context);
      if (forAnyValue == null)
        return executionPlan.walk(context, lookup);
      if (forAnyValue.seeksAreKeyableByList(listKeys)) {
        executionPlan.checkReadable(context);
        return listKeys.isEmpty() ? Collections.emptyIterator() : lookup.openInList(forAnyValue, listKeys);
      }
      final MultiTypeNodeIndexPlan plan = MultiTypeNodeIndexPlan.ofInList(context.getDatabase().getSchema(), executionPlan.labels,
          executionPlan.labelDisjunction, inList.property(), listKeys);
      if (plan != null && plan != MultiTypeNodeIndexPlan.UNKEYABLE) {
        plan.checkReadable(context.getDatabase());
        return listKeys.isEmpty() ? Collections.emptyIterator() : lookup.openInList(plan, listKeys);
      }
    }
    return executionPlan.walk(context, lookup);
  }

  @Override
  public String getOperatorType() {
    return "MultiTypeIndexNestedLoopJoin";
  }

  @Override
  public String explain(final int depth) {
    final StringBuilder sb = new StringBuilder();
    sb.append(getIndent(depth)).append("+ MultiTypeIndexNestedLoopJoin(").append(variable);
    final List<String> written = new ArrayList<>(rowLabels == null ? labels : rowLabels.getLabels());
    if (rowLabels != null)
      for (final Expression label : rowLabels.getDynamicLabels())
        written.add("$(" + label.getText() + ")");
    final boolean alternatives = rowLabels == null ? labelDisjunction : rowLabels.isLabelDisjunction();
    for (int i = 0; i < written.size(); i++)
      sb.append(i == 0 ? ":" : alternatives ? "|" : ":").append(written.get(i));
    sb.append(") [");
    final String indexes = usedIndexes;
    if (indexes != null)
      sb.append("index: ").append(indexes).append(", ");
    for (final Map.Entry<String, EquiJoinKey> key : keys.entrySet())
      sb.append(key.getKey()).append('=').append(key.getValue().left().getText()).append(", ");
    if (inList != null)
      sb.append("list: ").append(inList.in().getText()).append(", ");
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
