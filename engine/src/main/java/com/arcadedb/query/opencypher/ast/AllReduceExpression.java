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
package com.arcadedb.query.opencypher.ast;

import com.arcadedb.query.opencypher.query.OpenCypherQueryEngine;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.ExpressionHeapLimit;
import com.arcadedb.query.sql.executor.MultiValue;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.VariableOverlayResult;
import com.arcadedb.query.sql.executor.WorkGuard;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Expression representing the Cypher allReduce() function (Cypher 25).
 * Syntax: allReduce(accumulator = initial, variable IN list | expression, predicate)
 * <p>
 * Returns true if, during the stepwise evaluation of a value across the elements in the list,
 * the accumulated result satisfies the predicate at every step. For an empty list, returns true.
 * <p>
 * Examples:
 * - allReduce(acc = 0, x IN [1, 2, 3] | acc + x, acc < 10) -> true (0<10, 1<10, 3<10, 6<10)
 * - allReduce(acc = 0, x IN [] | acc + x, acc < 10) -> true (vacuous truth)
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class AllReduceExpression implements Expression {
  private final String     accumulatorVariable;
  private final Expression initialValue;
  private final String     iteratorVariable;
  private final Expression listExpression;
  private final Expression reduceExpression;
  private final Expression predicateExpression;
  private final String     text;

  public AllReduceExpression(final String accumulatorVariable, final Expression initialValue,
                             final String iteratorVariable, final Expression listExpression,
                             final Expression reduceExpression, final Expression predicateExpression,
                             final String text) {
    this.accumulatorVariable = accumulatorVariable;
    this.initialValue = initialValue;
    this.iteratorVariable = iteratorVariable;
    this.listExpression = listExpression;
    this.reduceExpression = reduceExpression;
    this.predicateExpression = predicateExpression;
    this.text = text;
  }

  @Override
  public Object evaluate(final Result result, final CommandContext context) {
    // Evaluate the initial value for the accumulator
    Object accumulator = OpenCypherQueryEngine.getExpressionEvaluator().evaluate(initialValue, result, context);

    // Evaluate the list expression
    final Object listValue = OpenCypherQueryEngine.getExpressionEvaluator().evaluate(listExpression, result, context);

    if (listValue == null)
      return true;

    // Convert to iterable
    final Iterable<?> iterable;
    if (listValue instanceof Iterable)
      iterable = (Iterable<?>) listValue;
    else if (MultiValue.isSequenceArray(listValue))
      // A byte[] (BINARY) is deliberately excluded: it is one opaque value everywhere in openCypher, the same
      // rule UNWIND already applies, not a sequence to explode one byte at a time (issue #8098).
      iterable = arrayToList(listValue);
    else
      throw new IllegalArgumentException("allReduce() requires a list, got: " + listValue.getClass().getSimpleName());

    // Iterate over each element, updating the accumulator and checking the predicate.
    // The predicate is only evaluated within each iteration where the iterator variable is bound;
    // an empty list yields vacuous truth (true). Matches Neo4j/Cypher 25 semantics.
    // One row per evaluation, rebound per element and again with the new accumulator before the predicate: the outer columns
    // are read through it, not copied (issue #12723). A null item leaves the iterator variable unbound, so it has a row of
    // its own that binds the accumulator only
    final VariableOverlayResult iterResult = new VariableOverlayResult(result, iteratorVariable, accumulatorVariable);
    VariableOverlayResult nullItemResult = null;
    // The walk of one list is inside one row, past every check between rows: the statement's deadline and its termination are asked
    // here too. The check at the first element keeps a list nested in another one answerable as well, whatever its length
    final WorkGuard guard = WorkGuard.forCommandDeadline(context);
    int walked = 0;
    final ExpressionHeapLimit limit = ExpressionHeapLimit.of(context, "allReduce()");
    try {
      limit.hold(accumulator);
      for (final Object item : iterable) {
        guard.checkPeriodically(walked++);
        final VariableOverlayResult row;
        if (item != null)
          row = iterResult.bind(item, accumulator);
        else {
          if (nullItemResult == null)
            nullItemResult = new VariableOverlayResult(result, null, accumulatorVariable);
          row = nullItemResult.bindSecond(accumulator);
        }

        // Evaluate the reduce expression to update accumulator
        accumulator = OpenCypherQueryEngine.getExpressionEvaluator().evaluate(reduceExpression, row, context);

        limit.hold(accumulator);

        // Check predicate with new accumulator value
        final Object predicateCheck = OpenCypherQueryEngine.getExpressionEvaluator().evaluate(predicateExpression,
            row.bindSecond(accumulator), context);

        if (!Boolean.TRUE.equals(BooleanCoercionExpression.toPredicate(predicateCheck)))
          return false;
      }
    } finally {
      limit.release();
    }

    return true;
  }

  private List<Object> arrayToList(final Object array) {
    final List<Object> list = new ArrayList<>();
    if (array instanceof Object[]) {
      list.addAll(Arrays.asList((Object[]) array));
    } else if (array instanceof int[] a) {
      for (final int i : a)
        list.add(i);
    } else if (array instanceof long[] a) {
      for (final long l : a)
        list.add(l);
    } else if (array instanceof double[] a) {
      for (final double d : a)
        list.add(d);
    } else if (array instanceof float[] a) {
      for (final float f : a)
        list.add(f);
    } else if (array instanceof boolean[] a) {
      for (final boolean b : a)
        list.add(b);
    } else if (array instanceof short[] a) {
      for (final short s : a)
        list.add(s);
    } else if (array instanceof char[] a) {
      for (final char c : a)
        list.add(c);
    }
    return list;
  }

  @Override
  public boolean isAggregation() {
    if (initialValue.isAggregation())
      return true;
    if (listExpression.isAggregation())
      return true;
    if (reduceExpression.isAggregation())
      return true;
    if (predicateExpression.isAggregation())
      return true;
    return false;
  }

  /**
   * An aggregate nested in any part makes the expression an aggregation too, as for {@link ReduceExpression} (issue #11770).
   */
  @Override
  public boolean containsAggregation() {
    return initialValue.containsAggregation() || listExpression.containsAggregation() || reduceExpression.containsAggregation()
        || predicateExpression.containsAggregation();
  }

  @Override
  public String getText() {
    return text;
  }

  public String getAccumulatorVariable() {
    return accumulatorVariable;
  }

  public Expression getInitialValue() {
    return initialValue;
  }

  public String getIteratorVariable() {
    return iteratorVariable;
  }

  public Expression getListExpression() {
    return listExpression;
  }

  public Expression getReduceExpression() {
    return reduceExpression;
  }

  public Expression getPredicateExpression() {
    return predicateExpression;
  }
}
