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

import com.arcadedb.exception.TimeoutException;
import com.arcadedb.function.DistinctNumericKey;
import com.arcadedb.function.HeapBufferingFunction;
import com.arcadedb.function.StatelessFunction;
import com.arcadedb.query.opencypher.ast.*;
import com.arcadedb.query.opencypher.executor.CypherFunctionFactory;
import com.arcadedb.query.opencypher.executor.ExpressionEvaluator;
import com.arcadedb.query.opencypher.executor.LabelReplacements;
import com.arcadedb.query.opencypher.executor.WrittenCopy;
import com.arcadedb.query.sql.executor.AbstractExecutionStep;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.HeapEstimator;
import com.arcadedb.query.sql.executor.OperationHeapLimit;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.WorkGuard;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Execution step for GROUP BY aggregation.
 * Implements OpenCypher's implicit grouping: when a RETURN clause contains both
 * aggregation functions and non-aggregated expressions, the non-aggregated
 * expressions become grouping keys.
 *
 * Example:
 *   MATCH (n:Person) RETURN n.city, count(n), avg(n.age)
 *
 * This implicitly groups by n.city and computes count(n) and avg(n.age) for each city.
 */
public class GroupByAggregationStep extends AbstractExecutionStep {
  private final ReturnClause returnClause;
  private final CypherFunctionFactory functionFactory;
  private final ExpressionEvaluator evaluator;

  // Batch size for pulling from upstream while accumulating aggregation input. See the identical
  // comment on AggregationStep.CONFIGURED_BATCH_SIZE (issue #6368) for why this defaults to the
  // caller's own nRecords rather than a large fixed size.
  private static final String BATCH_SIZE_PROPERTY = "arcadedb.aggregation.batchSize";
  private static final Integer CONFIGURED_BATCH_SIZE = System.getProperty(BATCH_SIZE_PROPERTY) != null ?
      Integer.parseInt(System.getProperty(BATCH_SIZE_PROPERTY)) : null;

  // THE GROUPS HELD, AND WHAT THEIR AGGREGATES GATHER, UNDER THE PER-OPERATION CAP AND THE HEAP BUDGET OF ALL THE
  // QUERIES (ISSUES #8585, #8591). ON THE STEP: THE CLOSE() OF A QUERY REACHES THE STEPS, NOT THEIR RESULT SETS
  private OperationHeapLimit heapLimit;

  // HOW MANY WORKERS THE LAST EXECUTION AGGREGATED WITH, FOR THE EXPLAIN OF THE PLAN THAT RAN: 0 WHEN IT AGGREGATED ON THE CALLER
  private volatile int parallelWorkers;

  public GroupByAggregationStep(final ReturnClause returnClause, final CommandContext context,
      final CypherFunctionFactory functionFactory) {
    super(context);
    this.returnClause = returnClause;
    this.functionFactory = functionFactory;
    this.evaluator = new ExpressionEvaluator(functionFactory);
  }

  @Override
  public ResultSet syncPull(final CommandContext context, final int nRecords) throws TimeoutException {
    checkForPrevious("GroupByAggregationStep requires a previous step");

    // Identify grouping keys (non-aggregated expressions) and aggregations
    final List<GroupingKey> groupingKeys = new ArrayList<>();
    final List<AggregationItem> aggregationItems = new ArrayList<>();
    // Complex aggregation expressions: arithmetic/other expressions containing aggregations
    final List<ComplexAggregationItem> complexAggregationItems = new ArrayList<>();

    for (final ReturnClause.ReturnItem item : returnClause.getReturnItems()) {
      final Expression expr = item.getExpression();
      if (expr.isAggregation() && expr instanceof FunctionCallExpression) {
        aggregationItems.add(new AggregationItem(item.getOutputName(), (FunctionCallExpression) expr));
      } else if (expr.containsAggregation()) {
        // Complex expression containing aggregations (arithmetic, function wrapping, etc.)
        final Map<String, FunctionCallExpression> innerAggs = new HashMap<>();
        final Map<String, StatelessFunction> dummyFuncs = new HashMap<>();
        collectAggregations(expr, innerAggs, dummyFuncs);
        if (!innerAggs.isEmpty())
          complexAggregationItems.add(new ComplexAggregationItem(item.getOutputName(), expr, innerAggs));
        else
          groupingKeys.add(new GroupingKey(item.getOutputName(), expr));
      } else {
        groupingKeys.add(new GroupingKey(item.getOutputName(), expr));
      }
    }

    // The variable of an aggregating map projection is a grouping key the row does not carry (issue #12316): one group per
    // value of it, so the projection reads it from a row of its own group. Not added again when it is projected bare.
    for (final String variable : ImplicitGroupingKeys.of(returnClause.getReturnItems()))
      if (!isProjectedBare(groupingKeys, variable))
        groupingKeys.add(new GroupingKey(null, new VariableExpression(variable)));

    // Convert aggregation items to arrays for fast indexed access (avoids per-row HashMap lookups)
    final int aggCount = aggregationItems.size();
    final FunctionCallExpression[] aggExpressions = new FunctionCallExpression[aggCount];
    final String[] aggOutputNames = new String[aggCount];
    for (int i = 0; i < aggCount; i++) {
      aggExpressions[i] = aggregationItems.get(i).funcExpr;
      aggExpressions[i].validateArity(functionFactory.getFunctionExecutor(aggExpressions[i].getFunctionName(), aggExpressions[i].isDistinct()));
      aggOutputNames[i] = aggregationItems.get(i).outputName;
    }

    // Use single-key fast path when there's exactly 1 grouping key (most common case)
    // This avoids ArrayList + GroupKeyValues wrapper allocation per row
    final boolean singleKeyPath = groupingKeys.size() == 1 && complexAggregationItems.isEmpty();

    final List<Result> results;

    heapLimit = OperationHeapLimit.of(context, "groups", "GROUP BY");
    parallelWorkers = 0;
    try {
      // The aggregates that merge partial states aggregate in the workers of a parallel label scan (issue #8797)
      final List<Result> parallelResults = complexAggregationItems.isEmpty() && !groupingKeys.isEmpty() ?
          aggregateInParallel(groupingKeys, aggregationItems, aggCount, context) : null;
      if (parallelResults != null) {
        results = parallelResults;
      } else if (singleKeyPath) {
        results = aggregateSingleKey(groupingKeys.get(0), aggExpressions, aggOutputNames, aggCount, context, nRecords);
      } else {
        results = aggregateMultiKey(groupingKeys, aggregationItems, complexAggregationItems,
            aggExpressions, aggOutputNames, aggCount, context, nRecords);
      }
    } catch (final RuntimeException e) {
      releaseHeap();
      throw e;
    }
    // Every input row has made its writes by now: the records the groups hold are read as those writes left them (issue #12565)
    WrittenCopy.resolveRows(context, results);

    return new ResultSet() {
      private int index = 0;

      @Override
      public boolean hasNext() {
        return index < results.size();
      }

      // THE CHARGE STAYS UNTIL THE STEP CLOSES, NOT UNTIL THE LAST GROUP IS SERVED: THE STEP DOWNSTREAM PULLS THE GROUPS
      // IN BATCHES, SO A FEW GROUPS CARRYING LARGE collect() LISTS ARE ALL HANDED OVER - AND STILL HELD THERE - BEFORE THE
      // CALLER READ THE FIRST ONE
      @Override
      public Result next() {
        final Result result = results.get(index++);
        if (index == results.size()) {
          results.clear();
          index = 0;
        }
        return result;
      }

      @Override
      public void close() {
        GroupByAggregationStep.this.close();
      }
    };
  }

  /**
   * The groups, aggregated in the workers of a parallel scan, or {@code null} when the rows are not the ones of one, or an
   * aggregate or expression cannot run there, or this execution cannot run in parallel.
   */
  private List<Result> aggregateInParallel(final List<GroupingKey> groupingKeys, final List<AggregationItem> aggregationItems,
      final int aggCount, final CommandContext context) {
    final Expression[] keys = new Expression[groupingKeys.size()];
    for (int i = 0; i < keys.length; i++)
      keys[i] = groupingKeys.get(i).expression;
    final FunctionCallExpression[] aggregates = new FunctionCallExpression[aggCount];
    for (int i = 0; i < aggCount; i++)
      aggregates[i] = aggregationItems.get(i).funcExpr;

    final ParallelAggregation parallel = ParallelAggregation.create(prev, keys, aggregates, functionFactory, evaluator);
    if (parallel == null)
      return null;

    final long begin = context.isProfiling() ? System.nanoTime() : 0;
    try {
      final ParallelAggregation.Merged merged = parallel.run(context, heapLimit, groupOverheadBytes(aggCount, keys.length + aggCount));
      if (merged == null)
        return null;
      parallelWorkers = merged.workers();
      final List<Result> results = new ArrayList<>(merged.groups().size());
      for (final ParallelAggregation.Group group : merged.groups()) {
        final ResultInternal groupResult = new ResultInternal();
        for (int i = 0; i < keys.length; i++)
          groupResult.setProperty(groupingKeys.get(i).outputName, group.keyValues[i]);
        for (int i = 0; i < aggCount; i++)
          groupResult.setProperty(aggregationItems.get(i).outputName, group.aggregators[i].getAggregatedResult());
        results.add(groupResult);
      }
      return results;
    } finally {
      if (context.isProfiling())
        cost += System.nanoTime() - begin;
    }
  }

  /**
   * Optimized aggregation for the common single-key case.
   * Uses the grouping value directly as HashMap key, avoiding ArrayList and GroupKeyValues
   * wrapper allocation per row.
   */
  private List<Result> aggregateSingleKey(final GroupingKey groupingKey,
      final FunctionCallExpression[] aggExpressions, final String[] aggOutputNames, final int aggCount,
      final CommandContext context, final int nRecords) {

    // Map: canonicalized grouping value -> group state (representative raw key + aggregation functions).
    // Keying on the canonicalized value (DistinctNumericKey#canonicalize) rather than the raw boxed value means the
    // same logical number represented with different Java numeric types (Integer 1 vs Long 1 vs Double 1.0) groups
    // together instead of splitting, matching Cypher's own `=` operator and the sibling DISTINCT paths (#5789,
    // issue #6676). The group's raw, first-seen key value is kept in SingleKeyGroupState for the output row.
    // LinkedHashMap preserves insertion order, needed because ORDER BY in WITH clauses
    // may fail to resolve aggregation expressions and fall back to iteration order
    final Map<Object, SingleKeyGroupState> groups = new LinkedHashMap<>();
    final int groupOverhead = groupOverheadBytes(aggCount, 1 + aggCount);

    final ResultSet prevResults = prev.syncPull(context, CONFIGURED_BATCH_SIZE != null ? CONFIGURED_BATCH_SIZE : nRecords);
    // The whole input is consumed inside this one pull: see AggregationStep (issue #9680)
    final WorkGuard guard = WorkGuard.forCommandDeadline(context);
    int consumed = 0;
    // Pulled after the input: a write step upstream creates it when first pulled (issue #14747)
    final LabelReplacements replacements = LabelReplacements.existing(context);
    // THE GROUP OF THE ROW BEFORE AND THE KEY OBJECT IT HELD: A ROW HOLDING THE VERY SAME OBJECT IS IN THAT GROUP, WITHOUT
    // CANONICALIZING AND HASHING IT AGAIN, WHICH FOR A LIST CARRIED ON EVERY ROW COST ITS LENGTH PER ROW (ISSUE #10254)
    Object lastKey = null;
    SingleKeyGroupState lastGroup = null;

    while (prevResults.hasNext()) {
      guard.checkPeriodically(++consumed);
      final Result inputRow = prevResults.next();

      final long begin = context.isProfiling() ? System.nanoTime() : 0;
      try {
        if (context.isProfiling())
          rowCount++;

        // Evaluate grouping key directly (no wrapper)
        final Object keyValue = evaluator.evaluate(groupingKey.expression, inputRow, context);

        SingleKeyGroupState group;
        if (lastGroup != null && keyValue == lastKey)
          group = lastGroup;
        else {
          // A node a label write replaced is one group with its original: a write after the grouping streams the rows of the
          // write before it, so a row handed out before a later row's label write holds the original (issue #14747)
          final Object canonicalKey = DistinctNumericKey.canonicalize(replacements == null ? keyValue : replacements.distinctKey(keyValue));

          // Get or create aggregators for this group using array (not HashMap)
          group = groups.get(canonicalKey);
          if (group == null) {
            final StatelessFunction[] aggregators = new StatelessFunction[aggCount];
            for (int i = 0; i < aggCount; i++)
              aggregators[i] = HeapBufferingFunction.adopt(functionFactory.getFunctionExecutor(
                  aggExpressions[i].getFunctionName(), aggExpressions[i].isDistinct()), heapLimit);
            group = new SingleKeyGroupState(keyValue, aggregators);
            groups.put(canonicalKey, group);
            heapLimit.add(groups.size(), keyValue, groupOverhead);
          }
          lastKey = keyValue;
          lastGroup = group;
        }

        // Feed row to aggregators using direct array access
        for (int i = 0; i < aggCount; i++) {
          final List<Expression> funcArgs = aggExpressions[i].getArguments();
          final Object[] args = new Object[funcArgs.size()];
          for (int j = 0; j < args.length; j++)
            args[j] = evaluator.evaluate(funcArgs.get(j), inputRow, context);
          group.aggregators[i].execute(args, context);
        }
      } finally {
        if (context.isProfiling())
          cost += System.nanoTime() - begin;
      }
    }

    // Build results
    final List<Result> results = new ArrayList<>(groups.size());
    final long beginBuild = context.isProfiling() ? System.nanoTime() : 0;
    try {
      for (final SingleKeyGroupState group : groups.values()) {
        final ResultInternal groupResult = new ResultInternal();
        groupResult.setProperty(groupingKey.outputName,
            replacements == null ? group.representativeKey : replacements.resolveValue(group.representativeKey));

        for (int i = 0; i < aggCount; i++)
          groupResult.setProperty(aggOutputNames[i], group.aggregators[i].getAggregatedResult());

        results.add(groupResult);
      }
    } finally {
      if (context.isProfiling())
        cost += System.nanoTime() - beginBuild;
    }
    return results;
  }

  /**
   * Holds the aggregation functions for a single-key group together with the raw, first-seen grouping value used
   * for the output row (the map itself is keyed on the canonicalized value - see {@link #aggregateSingleKey}).
   */
  private static final class SingleKeyGroupState {
    final Object              representativeKey;
    final StatelessFunction[] aggregators;

    SingleKeyGroupState(final Object representativeKey, final StatelessFunction[] aggregators) {
      this.representativeKey = representativeKey;
      this.aggregators = aggregators;
    }
  }

  /**
   * General multi-key aggregation path. Used when there are multiple grouping keys
   * or complex aggregation expressions.
   */
  private List<Result> aggregateMultiKey(final List<GroupingKey> groupingKeys,
      final List<AggregationItem> aggregationItems, final List<ComplexAggregationItem> complexAggregationItems,
      final FunctionCallExpression[] aggExpressions, final String[] aggOutputNames, final int aggCount,
      final CommandContext context, final int nRecords) {

    final Map<GroupKeyValues, GroupAggregators> groups = new LinkedHashMap<>();
    final int groupOverhead = groupOverheadBytes(aggCount + complexAggregationItems.size(),
        groupingKeys.size() + aggCount + complexAggregationItems.size());

    final ResultSet prevResults = prev.syncPull(context, CONFIGURED_BATCH_SIZE != null ? CONFIGURED_BATCH_SIZE : nRecords);
    // The whole input is consumed inside this one pull: see AggregationStep (issue #9680)
    final WorkGuard guard = WorkGuard.forCommandDeadline(context);
    int consumed = 0;
    // A KEY VALUE THAT IS THE OBJECT THE ROW BEFORE HELD IS NOT CANONICALIZED AND HASHED AGAIN, AND A ROW HOLDING THE SAME
    // OBJECTS IN EVERY KEY IS IN THE GROUP OF THE ROW BEFORE (ISSUE #10254)
    final GroupKeyValues.Builder keyBuilder = new GroupKeyValues.Builder(groupingKeys.size());
    GroupAggregators lastGroup = null;
    // Pulled after the input: a write step upstream creates it when first pulled (issue #14747)
    final LabelReplacements replacements = LabelReplacements.existing(context);

    while (prevResults.hasNext()) {
      guard.checkPeriodically(++consumed);
      final Result inputRow = prevResults.next();

      final long begin = context.isProfiling() ? System.nanoTime() : 0;
      try {
        if (context.isProfiling())
          rowCount++;

        final Object[] values = evaluateGroupingKey(groupingKeys, inputRow, context);
        // A node a label write replaced is keyed by its original, as in the single-key path (issue #14747)
        final Object[] keys = replacements == null ? values : distinctKeys(replacements, values);

        GroupAggregators groupAgg;
        if (lastGroup != null && keyBuilder.sameAsLast(keys))
          groupAgg = lastGroup;
        else {
          final GroupKeyValues keyValues = keyBuilder.build(keys);
          groupAgg = groups.get(keyValues);
          if (groupAgg == null) {
            groupAgg = createGroupAggregators(aggregationItems, complexAggregationItems);
            groupAgg.keyValues = values;
            groups.put(keyValues, groupAgg);
            if (complexAggregationItems.isEmpty())
              heapLimit.add(groups.size(), keyValues.values, groupOverhead);
            else {
              // THE GROUP KEEPS ITS FIRST INPUT ROW, FOR THE COMPLEX AGGREGATION ITEMS: ONLY THEY READ IT. A GROUP WITHOUT ONE HOLDS
              // ITS KEYS AND ITS AGGREGATES, NOT EVERY RECORD THE ROW BOUND (ISSUE #13584)
              groupAgg.representativeRow = inputRow;
              heapLimit.add(groups.size(), new Object[] { keyValues.values, inputRow }, groupOverhead);
            }
          }
          lastGroup = groupAgg;
        }

        // Feed row using array-indexed access for regular aggregations
        for (int i = 0; i < aggCount; i++) {
          final List<Expression> funcArgs = aggExpressions[i].getArguments();
          final Object[] args = new Object[funcArgs.size()];
          for (int j = 0; j < args.length; j++)
            args[j] = evaluator.evaluate(funcArgs.get(j), inputRow, context);
          groupAgg.aggregatorArray[i].execute(args, context);
        }

        // Process inner aggregations for complex aggregation items
        for (final ComplexAggregationItem complexItem : complexAggregationItems) {
          final Map<String, StatelessFunction> innerFuncs = groupAgg.complexAggregators.get(complexItem.outputName);
          for (final Map.Entry<String, FunctionCallExpression> innerEntry : complexItem.innerAggregations.entrySet()) {
            final FunctionCallExpression innerAgg = innerEntry.getValue();
            final StatelessFunction function = innerFuncs.get(innerEntry.getKey());
            final Object[] args = new Object[innerAgg.getArguments().size()];
            for (int i = 0; i < args.length; i++)
              args[i] = evaluator.evaluate(innerAgg.getArguments().get(i), inputRow, context);
            function.execute(args, context);
          }
        }
      } finally {
        if (context.isProfiling())
          cost += System.nanoTime() - begin;
      }
    }

    // Build results
    final List<Result> results = new ArrayList<>(groups.size());
    final long beginBuild = context.isProfiling() ? System.nanoTime() : 0;
    try {
      // A complex item reads the group's first row (h{.v, c: count(*)} reads h.v there): every input row has made its writes
      // by now, so its records are read as those writes left them. The grouping keys were computed already (issue #12565)
      if (!complexAggregationItems.isEmpty() && WrittenCopy.resolves(context)) {
        final List<Result> representatives = new ArrayList<>(groups.size());
        for (final GroupAggregators groupAgg : groups.values())
          representatives.add(groupAgg.representativeRow);
        WrittenCopy.resolveRows(context, representatives);
      }

      for (final GroupAggregators groupAgg : groups.values()) {
        final ResultInternal groupResult = new ResultInternal();

        for (int i = 0; i < groupingKeys.size(); i++)
          if (groupingKeys.get(i).outputName != null)
            groupResult.setProperty(groupingKeys.get(i).outputName,
                replacements == null ? groupAgg.keyValues[i] : replacements.resolveValue(groupAgg.keyValues[i]));

        for (int i = 0; i < aggCount; i++)
          groupResult.setProperty(aggOutputNames[i], groupAgg.aggregatorArray[i].getAggregatedResult());

        // Evaluate complex aggregation expressions
        for (final ComplexAggregationItem complexItem : complexAggregationItems) {
          final Map<String, StatelessFunction> innerFuncs = groupAgg.complexAggregators.get(complexItem.outputName);
          final Map<String, Object> overrides = new HashMap<>();
          for (final Map.Entry<String, StatelessFunction> funcEntry : innerFuncs.entrySet())
            // the records collect() gathered, as the writes of every row left them (issue #12565)
            overrides.put(funcEntry.getKey(), WrittenCopy.resolveValue(funcEntry.getValue().getAggregatedResult(), context));
          evaluator.setAggregationOverrides(overrides);
          try {
            final Object value = evaluator.evaluate(complexItem.expression, groupAgg.representativeRow, context);
            groupResult.setProperty(complexItem.outputName, value);
          } finally {
            evaluator.clearAggregationOverrides();
          }
        }

        results.add(groupResult);
      }
    } finally {
      if (context.isProfiling())
        cost += System.nanoTime() - beginBuild;
    }
    return results;
  }

  /** Whether {@code variable} is already a grouping key as itself, {@code RETURN p, p{n: count(*)}}. */
  private static boolean isProjectedBare(final List<GroupingKey> groupingKeys, final String variable) {
    for (final GroupingKey key : groupingKeys)
      if (key.expression instanceof VariableExpression bare && bare.getVariableName().equals(variable))
        return true;
    return false;
  }

  /**
   * The values a group is keyed by: {@code values} itself, or a copy where a value holding a record a label write replaced
   * stands for the original record (see {@link LabelReplacements#distinctKey}).
   */
  @SuppressWarnings("PMD.CompareObjectsWithEquals") // identity says whether the value was replaced: a copy is built only then
  private static Object[] distinctKeys(final LabelReplacements replacements, final Object[] values) {
    Object[] keys = values;
    for (int i = 0; i < values.length; i++) {
      final Object key = replacements.distinctKey(values[i]);
      if (key != values[i]) {
        if (keys == values)
          keys = values.clone();
        keys[i] = key;
      }
    }
    return keys;
  }

  /**
   * Evaluate grouping key expressions for a given row.
   */
  private Object[] evaluateGroupingKey(final List<GroupingKey> keys, final Result row, final CommandContext context) {
    final int size = keys.size();
    final Object[] values = new Object[size];
    for (int i = 0; i < size; i++)
      values[i] = evaluator.evaluate(keys.get(i).expression, row, context);
    return values;
  }

  /**
   * Create fresh aggregators for a new group.
   */
  private GroupAggregators createGroupAggregators(final List<AggregationItem> aggregationItems,
      final List<ComplexAggregationItem> complexAggregationItems) {
    // Create array-indexed aggregators for fast per-row access
    final int aggCount = aggregationItems.size();
    final StatelessFunction[] aggregatorArray = new StatelessFunction[aggCount];
    for (int i = 0; i < aggCount; i++) {
      final AggregationItem aggItem = aggregationItems.get(i);
      aggregatorArray[i] = HeapBufferingFunction.adopt(functionFactory.getFunctionExecutor(
          aggItem.funcExpr.getFunctionName(), aggItem.funcExpr.isDistinct()), heapLimit);
    }

    final Map<String, Map<String, StatelessFunction>> complexAggregators = new HashMap<>();
    for (final ComplexAggregationItem complexItem : complexAggregationItems) {
      final Map<String, StatelessFunction> innerFuncs = new HashMap<>();
      for (final Map.Entry<String, FunctionCallExpression> innerEntry : complexItem.innerAggregations.entrySet()) {
        final FunctionCallExpression innerAgg = innerEntry.getValue();
        innerFuncs.put(innerEntry.getKey(), HeapBufferingFunction.adopt(functionFactory.getFunctionExecutor(
            innerAgg.getFunctionName(), innerAgg.isDistinct()), heapLimit));
      }
      complexAggregators.put(complexItem.outputName, innerFuncs);
    }

    return new GroupAggregators(aggregatorArray, complexAggregators);
  }

  /**
   * What a group holds besides its key values and the values its aggregates gather, which are charged on their own:
   * its entry in the map of the groups, its state, one aggregate function per aggregation - and the row it becomes,
   * since the rows are built while the groups are still held, which is the peak of the step.
   */
  private static int groupOverheadBytes(final int aggregates, final int columns) {
    return HeapEstimator.HASH_ENTRY_BYTES + 2 * HeapEstimator.OBJECT_BYTES + 56 * aggregates + HeapEstimator.RESULT_BYTES
        + HeapEstimator.HASH_ENTRY_BYTES * columns;
  }

  private void releaseHeap() {
    if (heapLimit != null)
      heapLimit.release();
  }

  @Override
  public void close() {
    releaseHeap();
    super.close();
  }

  /**
   * Holds aggregation functions for a single group and a representative input row.
   * Uses array-indexed aggregators instead of HashMap for fast per-row access.
   */
  private static class GroupAggregators {
    final StatelessFunction[] aggregatorArray;
    final Map<String, Map<String, StatelessFunction>> complexAggregators;
    // THE RAW, FIRST-SEEN GROUPING VALUES THE OUTPUT ROW REPORTS: THE MAP KEY MAY HOLD THE ORIGINAL OF A REPLACED RECORD
    Object[] keyValues;
    Result representativeRow;

    GroupAggregators(final StatelessFunction[] aggregatorArray,
        final Map<String, Map<String, StatelessFunction>> complexAggregators) {
      this.aggregatorArray = aggregatorArray;
      this.complexAggregators = complexAggregators;
    }
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    final StringBuilder builder = new StringBuilder();
    final String ind = "  ".repeat(Math.max(0, depth * indent));
    builder.append(ind);
    builder.append("+ GROUP BY AGGREGATION ");

    // Show grouping keys
    final List<String> groupKeys = new ArrayList<>();
    final List<String> aggFuncs = new ArrayList<>();
    for (final ReturnClause.ReturnItem item : returnClause.getReturnItems()) {
      if (item.getExpression().isAggregation()) {
        aggFuncs.add(item.getExpression().getText());
      } else {
        groupKeys.add(item.getExpression().getText());
      }
    }

    if (!groupKeys.isEmpty()) {
      builder.append("[").append(String.join(", ", groupKeys)).append("] ");
    }
    builder.append(String.join(", ", aggFuncs));
    if (parallelWorkers > 0)
      builder.append(" (parallel: ").append(parallelWorkers).append(" workers)");

    if (context.isProfiling()) {
      builder.append(" (").append(getCostFormatted());
      if (rowCount > 0)
        builder.append(", ").append(getRowCountFormatted());
      builder.append(")");
    }
    return builder.toString();
  }

  /**
   * Represents a grouping key (non-aggregated expression).
   */
  private static class GroupingKey {
    final String outputName;
    final Expression expression;

    GroupingKey(final String outputName, final Expression expression) {
      this.outputName = outputName;
      this.expression = expression;
    }
  }

  /**
   * Represents an aggregation item.
   */
  private static class AggregationItem {
    final String outputName;
    final FunctionCallExpression funcExpr;

    AggregationItem(final String outputName, final FunctionCallExpression funcExpr) {
      this.outputName = outputName;
      this.funcExpr = funcExpr;
    }
  }

  /**
   * Represents a complex aggregation item - an expression that contains one or more aggregation sub-expressions.
   */
  private static class ComplexAggregationItem {
    final String outputName;
    final Expression expression;
    final Map<String, FunctionCallExpression> innerAggregations;

    ComplexAggregationItem(final String outputName, final Expression expression,
        final Map<String, FunctionCallExpression> innerAggregations) {
      this.outputName = outputName;
      this.expression = expression;
      this.innerAggregations = innerAggregations;
    }
  }

  /**
   * Collects every aggregate call nested in an expression tree, keyed by the call's text for deduplication, with a fresh
   * function instance for each. The walk is the one {@link NestedAggregates} shares with the other aggregation step.
   */
  private void collectAggregations(final Expression expr,
      final Map<String, FunctionCallExpression> innerAggs,
      final Map<String, StatelessFunction> innerFunctions) {
    NestedAggregates.forEach(expr, funcExpr -> {
      final String key = funcExpr.getText();
      if (!innerAggs.containsKey(key)) {
        innerAggs.put(key, funcExpr);
        final StatelessFunction innerFunction = functionFactory.getFunctionExecutor(funcExpr.getFunctionName(), funcExpr.isDistinct());
        funcExpr.validateArity(innerFunction);
        innerFunctions.put(key, innerFunction);
      }
    });
  }

}
