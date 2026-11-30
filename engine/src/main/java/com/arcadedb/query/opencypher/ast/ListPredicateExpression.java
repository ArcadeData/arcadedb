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
import com.arcadedb.query.sql.executor.MultiValue;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.VariableOverlayResult;
import com.arcadedb.query.sql.executor.WorkGuard;

import java.util.List;

/**
 * Expression representing a list predicate: all(), any(), none(), single().
 * Syntax: predicateType(variable IN listExpression WHERE filterExpression)
 * Examples:
 * - all(x IN [1, 2, 3] WHERE x > 0)   -> true if ALL items satisfy the condition
 * - any(x IN [1, 2, 3] WHERE x = 2)    -> true if at least one item satisfies the condition
 * - none(x IN [1, 2, 3] WHERE x < 0)   -> true if NO items satisfy the condition
 * - single(x IN [1, 2, 3] WHERE x = 2) -> true if EXACTLY ONE item satisfies the condition
 */
public class ListPredicateExpression implements Expression {

  public enum PredicateType {
    ALL, ANY, NONE, SINGLE
  }

  private final PredicateType predicateType;
  private final String variable;
  private final Expression listExpression;
  private final Expression whereExpression;
  private final String text;

  public ListPredicateExpression(final PredicateType predicateType, final String variable,
      final Expression listExpression, final Expression whereExpression, final String text) {
    this.predicateType = predicateType;
    this.variable = variable;
    this.listExpression = listExpression;
    this.whereExpression = whereExpression;
    this.text = text;
  }

  @Override
  public Object evaluate(final Result result, final CommandContext context) {
    final Object listValue = OpenCypherQueryEngine.getExpressionEvaluator().evaluate(listExpression, result, context);

    if (listValue == null)
      return null;

    final Iterable<?> iterable;
    if (listValue instanceof Iterable)
      iterable = (Iterable<?>) listValue;
    else if (MultiValue.isSequenceArray(listValue))
      // A byte[] (BINARY) is deliberately excluded: it is one opaque value everywhere in openCypher, the same
      // rule UNWIND already applies, not a sequence to explode one byte at a time (issue #8098).
      iterable = arrayToList(listValue);
    else if (InExpression.isTypedAtRunTime(listExpression) && !(listValue instanceof byte[]))
      // Neo4j cannot type n.p before it runs, so a scalar stored there is a one-element list, where a literal or a parameter, whose
      // type it knows, is refused; the rule of x IN n.p (issues #13563, #13851). A BINARY value stays one opaque value (#8098).
      iterable = List.of(listValue);
    else
      throw new IllegalArgumentException("List predicate requires an iterable, got: " + listValue.getClass().getSimpleName());

    // One row per evaluation, rebound per item: the outer columns are read through it, not copied (issue #12723)
    final VariableOverlayResult row = whereExpression != null ? new VariableOverlayResult(result, variable) : null;
    // The walk of one list is inside one row, past every check between rows: the statement's deadline and its termination are asked
    // here too. The check at the first element keeps a list nested in another one answerable as well, whatever its length
    final WorkGuard guard = WorkGuard.forCommandDeadline(context);
    switch (predicateType) {
    case ALL:
      return evaluateAll(iterable, row, context, guard);
    case ANY:
      return evaluateAny(iterable, row, context, guard);
    case NONE:
      return evaluateNone(iterable, row, context, guard);
    case SINGLE:
      return evaluateSingle(iterable, row, context, guard);
    default:
      throw new IllegalStateException("Unknown predicate type: " + predicateType);
    }
  }

  /**
   * Evaluates all() with three-valued logic.
   * Returns null if any condition is null and none is false.
   */
  private Object evaluateAll(final Iterable<?> iterable, final VariableOverlayResult row, final CommandContext context,
      final WorkGuard guard) {
    boolean hasNull = false;
    int walked = 0;
    for (final Object item : iterable) {
      guard.checkPeriodically(walked++);
      final Boolean test = testItem(item, row, context);
      if (test == null)
        hasNull = true;
      else if (!test)
        return false;
    }
    return hasNull ? null : true;
  }

  /**
   * Evaluates any() with three-valued logic.
   * Returns null if any condition is null and none is true.
   */
  private Object evaluateAny(final Iterable<?> iterable, final VariableOverlayResult row, final CommandContext context,
      final WorkGuard guard) {
    boolean hasNull = false;
    int walked = 0;
    for (final Object item : iterable) {
      guard.checkPeriodically(walked++);
      final Boolean test = testItem(item, row, context);
      if (test == null)
        hasNull = true;
      else if (test)
        return true;
    }
    return hasNull ? null : false;
  }

  /**
   * Evaluates none() with three-valued logic.
   * Returns null if any condition is null and none is true.
   */
  private Object evaluateNone(final Iterable<?> iterable, final VariableOverlayResult row, final CommandContext context,
      final WorkGuard guard) {
    boolean hasNull = false;
    int walked = 0;
    for (final Object item : iterable) {
      guard.checkPeriodically(walked++);
      final Boolean test = testItem(item, row, context);
      if (test == null)
        hasNull = true;
      else if (test)
        return false;
    }
    return hasNull ? null : true;
  }

  /**
   * Evaluates single() with three-valued logic.
   * Returns null if uncertain due to nulls.
   */
  private Object evaluateSingle(final Iterable<?> iterable, final VariableOverlayResult row, final CommandContext context,
      final WorkGuard guard) {
    int trueCount = 0;
    boolean hasNull = false;
    int walked = 0;
    for (final Object item : iterable) {
      guard.checkPeriodically(walked++);
      final Boolean test = testItem(item, row, context);
      if (test == null)
        hasNull = true;
      else if (test) {
        trueCount++;
        if (trueCount > 1)
          return false;
      }
    }
    if (trueCount == 1 && !hasNull)
      return true;
    if (trueCount == 0 && !hasNull)
      return false;
    // With nulls: uncertain
    return null;
  }

  /**
   * Tests a single item against the WHERE expression, on {@code row} with the variable bound to the item.
   * Returns Boolean.TRUE, Boolean.FALSE, or null (for three-valued logic).
   */
  private Boolean testItem(final Object item, final VariableOverlayResult row, final CommandContext context) {
    if (whereExpression == null)
      return item != null ? Boolean.TRUE : null;

    // a non-Boolean WHERE value is a type error, as in every other predicate position (issue #11760)
    return BooleanCoercionExpression.toPredicate(
        OpenCypherQueryEngine.getExpressionEvaluator().evaluate(whereExpression, row.bind(item), context));
  }

  /**
   * Boxes any array by its actual component type via {@link MultiValue#getMultiValueAsList}, so a property typed
   * {@code ARRAY_OF_FLOATS} or {@code ARRAY_OF_SHORTS} is walked like any other array instead of silently
   * producing an empty element list - which used to turn {@code all()}/{@code none()} into vacuous truth and
   * {@code any()}/{@code single()} into false with no error (issue #8036). A {@code byte[]} (BINARY) never
   * reaches this method: {@link #evaluate} excludes it with {@link MultiValue#isSequenceArray} first, the same
   * guard every other openCypher call site now applies, so a BINARY property is one opaque value everywhere
   * (issue #8098) rather than exploding into individual bytes here.
   */
  private List<Object> arrayToList(final Object array) {
    return MultiValue.getMultiValueAsList(array);
  }

  @Override
  public boolean isAggregation() {
    return false;
  }

  @Override
  public boolean containsAggregation() {
    if (listExpression.containsAggregation())
      return true;
    if (whereExpression != null && whereExpression.containsAggregation())
      return true;
    return false;
  }

  public String getVariable() {
    return variable;
  }

  public Expression getListExpression() {
    return listExpression;
  }

  public Expression getWhereExpression() {
    return whereExpression;
  }

  public PredicateType getPredicateType() {
    return predicateType;
  }

  @Override
  public String getText() {
    return text;
  }
}
