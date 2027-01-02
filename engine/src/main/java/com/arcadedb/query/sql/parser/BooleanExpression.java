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
package com.arcadedb.query.sql.parser;

import com.arcadedb.database.Identifiable;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.IndexSearchInfo;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.schema.DocumentType;

import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Created by luigidellaquila on 07/11/14.
 */
public abstract class BooleanExpression extends SimpleNode {

  public static final BooleanExpression TRUE = new BooleanExpression() {
    @Override
    public Boolean evaluate(final Identifiable currentRecord, final CommandContext context) {
      return true;
    }

    @Override
    public Boolean evaluate(final Result currentRecord, final CommandContext context) {
      return true;
    }

    @Override
    public BooleanExpression copy() {
      return TRUE;
    }

    @Override
    public boolean isAlwaysTrue(final CommandContext context) {
      return true;
    }

    @Override
    public List<String> getMatchPatternInvolvedAliases() {
      return null;
    }

    @Override
    public boolean isCacheable() {
      return true;
    }

    @Override
    public String toString() {
      return "true";
    }

    public void toString(final Map<String, Object> params, final StringBuilder builder) {
      builder.append("true");
    }

    @Override
    public boolean isEmpty() {
      return false;
    }

    @Override
    public void extractSubQueries(final SubQueryCollector collector) {
      // NO ACTIONS
    }

    @Override
    public boolean refersToParent() {
      return false;
    }
  };

  public static final BooleanExpression FALSE = new BooleanExpression() {
    @Override
    public Boolean evaluate(final Identifiable currentRecord, final CommandContext context) {
      return false;
    }

    @Override
    public Boolean evaluate(final Result currentRecord, final CommandContext context) {
      return false;
    }

    @Override
    public BooleanExpression copy() {
      return FALSE;
    }

    @Override
    public boolean isAlwaysFalse(final CommandContext context) {
      return true;
    }

    @Override
    public List<String> getMatchPatternInvolvedAliases() {
      return null;
    }

    @Override
    public boolean isCacheable() {
      return true;
    }

    @Override
    public String toString() {
      return "false";
    }

    public void toString(final Map<String, Object> params, final StringBuilder builder) {
      builder.append("false");
    }

    @Override
    public boolean isEmpty() {
      return false;
    }

    @Override
    public void extractSubQueries(final SubQueryCollector collector) {
      // NO ACTIONS
    }

    @Override
    public boolean refersToParent() {
      return false;
    }
  };

  public static final BooleanExpression NULL = new BooleanExpression() {
    @Override
    public Boolean evaluate(final Identifiable currentRecord, final CommandContext context) {
      return null;
    }

    @Override
    public Boolean evaluate(final Result currentRecord, final CommandContext context) {
      return null;
    }

    @Override
    public BooleanExpression copy() {
      return NULL;
    }

    @Override
    public List<String> getMatchPatternInvolvedAliases() {
      return null;
    }

    @Override
    public boolean isCacheable() {
      return true;
    }

    @Override
    public String toString() {
      return "null";
    }

    public void toString(final Map<String, Object> params, final StringBuilder builder) {
      builder.append("null");
    }

    @Override
    public boolean isEmpty() {
      return false;
    }

    @Override
    public void extractSubQueries(final SubQueryCollector collector) {
      // NO ACTIONS
    }

    @Override
    public boolean refersToParent() {
      return false;
    }
  };

  public BooleanExpression() {
  }

  public abstract Boolean evaluate(final Identifiable currentRecord, final CommandContext context);

  public abstract Boolean evaluate(final Result currentRecord, final CommandContext context);

  /**
   * Collapses SQL three-valued logic (TRUE/FALSE/UNKNOWN) down to a primitive boolean, the same way
   * {@link WhereClause#matchesFilters}  does at the outermost WHERE boundary. A nested {@link BooleanExpression}
   * (e.g. an IN condition) can legitimately {@code evaluate()} to {@code null} (UNKNOWN); callers that
   * consume the result in a primitive boolean context (an {@code if}/{@code while}/{@code !}) must go
   * through this helper instead of unboxing the {@link Boolean} directly, or a null right-hand value
   * throws a {@link NullPointerException} on auto-unboxing.
   */
  protected static boolean isTrue(final Boolean value) {
    return Boolean.TRUE.equals(value);
  }

  /**
   * Renders {@code operand} as an operand of AND (when {@code underNot} is false) or of NOT, bracketing it when its own rendering
   * would otherwise bind differently: an OR under an AND, and an AND, an OR or another NOT under a NOT (issue #11299). The parser
   * drops the brackets a condition was written with ({@code visitParenthesizedCondition} returns the inner condition, so the
   * planner sees the {@code AndBlock}/{@code OrBlock} it branches on), so the renderer is where the grouping has to come back,
   * from the shape of the tree. What prints nothing of its own is seen through: a pass-through {@link NotBlock} (no NOT) and an
   * AND or OR of one operand.
   */
  protected static void toStringAsOperand(final BooleanExpression operand, final boolean underNot, final Map<String, Object> params,
      final StringBuilder builder) {
    BooleanExpression shape = operand;
    while (true) {
      if (shape instanceof NotBlock not && !not.negate && not.sub != null)
        shape = not.sub;
      else if (shape instanceof AndBlock and && and.subBlocks.size() == 1)
        shape = and.subBlocks.getFirst();
      else if (shape instanceof OrBlock or && or.subBlocks != null && or.subBlocks.size() == 1)
        shape = or.subBlocks.getFirst();
      else
        break;
    }

    final boolean bracket = shape instanceof OrBlock or && or.subBlocks != null && or.subBlocks.size() > 1 ||//
        underNot && (shape instanceof AndBlock and && and.subBlocks.size() > 1 || shape instanceof NotBlock);
    if (bracket)
      builder.append('(');
    operand.toString(params, builder);
    if (bracket)
      builder.append(')');
  }

  public List<BinaryCondition> getIndexedFunctionConditions(final DocumentType iSchemaClass, final CommandContext context) {
    return null;
  }

  /**
   * Whether evaluating this condition on a record sets {@code $score} to the score the record matched with, as a full-text
   * function condition does (see {@link BinaryCondition#indexedFunctionAnswersByScore}).
   */
  public boolean setsScore(final CommandContext context) {
    return false;
  }

  /**
   * Whether evaluating this condition on a record sets {@code $similarity} too, as a more-like-this function condition does
   * (issue #11773). Implies {@link #setsScore}.
   */
  public boolean setsSimilarity(final CommandContext context) {
    return false;
  }

  /**
   * Whether this condition is cheap and safe to evaluate ahead of the conjuncts written before it in an {@link AndBlock} (issue
   * #13962): it only reads properties of the record (no function, method, traversal, sub-query or context variable), it sets
   * nothing and it cannot throw, so evaluating it earlier changes no answer, and a conjunct that was written as a guard for
   * something else is never one of these. False unless a subclass proves it.
   */
  public boolean isCheapAndInfallible() {
    return false;
  }

  /**
   * Whether nothing keeps the record, nor a value that is a view of its content, once the condition is evaluated: it only compares
   * properties with constants, and runs no function, method nor sub-query. A scan then uses the memory of a rejected record again
   * (issue #16310). Wider than {@link #isCheapAndInfallible()}, because an ordering operator that throws keeps nothing either. False unless
   * a subclass proves it.
   */
  public boolean keepsNoReferenceToTheRow() {
    return isCheapAndInfallible();
  }

  public List<AndBlock> flatten() {
    return List.of(encapsulateInAndBlock(this));
  }

  protected AndBlock encapsulateInAndBlock(final BooleanExpression item) {
    if (item instanceof AndBlock block)
      return block;

    final AndBlock result = new AndBlock();
    result.subBlocks.add(item);
    return result;
  }

  public abstract BooleanExpression copy();

  /**
   * Whether the condition reads an aggregate outside of a subquery, as {@code (count(*) = 3)} in a projection does (issue
   * #14846). The operands are the ones {@link #getCacheableElements()} lists, the same walk {@link #isCacheable()} takes.
   */
  public boolean isAggregate(final CommandContext context) {
    for (final SimpleNode element : getCacheableElements())
      if (isAggregate(element, context))
        return true;
    return false;
  }

  /**
   * The condition evaluated after the aggregation: a copy in which every operand that reads an aggregate is replaced by its
   * split, so the aggregate is computed by the aggregation step and read back under its alias. This condition is left
   * untouched, as it belongs to a parsed statement that is reused.
   */
  public BooleanExpression splitForAggregation(final AggregateProjectionSplit aggregateSplit, final CommandContext context) {
    if (!isAggregate(context))
      return this;
    final BooleanExpression result = copy();
    result.splitOperandsForAggregation(aggregateSplit, context);
    return result;
  }

  /**
   * Replaces, in place, every operand of this (copied) condition that reads an aggregate by its split. An operand of a kind
   * it cannot replace in place is refused rather than left to be evaluated per record; a subclass holding one overrides this.
   */
  protected void splitOperandsForAggregation(final AggregateProjectionSplit aggregateSplit, final CommandContext context) {
    for (final SimpleNode element : getCacheableElements()) {
      if (!isAggregate(element, context))
        continue;
      if (element instanceof Expression expression)
        expression.takeFieldsOf(expression.splitForAggregation(aggregateSplit, context));
      else if (element instanceof BooleanExpression condition)
        condition.splitOperandsForAggregation(aggregateSplit, context);
      else
        throw new CommandSemanticException("Aggregate functions are not supported in the condition " + this);
    }
  }

  private static boolean isAggregate(final SimpleNode element, final CommandContext context) {
    return element instanceof Expression expression && expression.isAggregate(context) ||//
        element instanceof MathExpression math && math.isAggregate(context) ||//
        element instanceof BooleanExpression condition && condition.isAggregate(context);
  }

  public boolean isEmpty() {
    return false;
  }

  /**
   * True if this boolean expression (or any of its descendants) resolves through a parameter
   * binding ({@code ?} / {@code :name}). Used by safety-sensitive plan-time decisions that must
   * not bake a parameter-dependent value into a cached plan (e.g. partition-aware bucket
   * pruning across CASE/WHEN clauses).
   * <p>
   * Default returns {@code true} - conservative for subclasses that haven't overridden it, on
   * the principle that a missed parameter silently corrupts pruning while a false positive only
   * suppresses the optimisation. Subclasses that can answer precisely (BinaryCondition,
   * AndBlock, OrBlock, etc.) override.
   */
  public boolean containsInputParameter() {
    return true;
  }

  public abstract void extractSubQueries(final SubQueryCollector collector);

  /**
   * returns the equivalent of current condition as an UPDATE expression with the same syntax, if possible.
   * <p>
   * Eg. name = 3 can be considered a condition or an assignment. This method transforms the condition in an assignment.
   * This is used mainly for UPSERT operations.
   *
   * @return the equivalent of current condition as an UPDATE expression with the same syntax, if possible.
   */
  public Optional<UpdateItem> transformToUpdateItem() {
    return Optional.empty();
  }

  public abstract List<String> getMatchPatternInvolvedAliases();

  public boolean createRangeWith(final BooleanExpression match) {
    return false;
  }

  public BooleanExpression rewriteIndexChainsAsSubqueries(CommandContext ctx, DocumentType clazz) {
    return this;
  }

  /**
   * Whether the expression is true for every record, decidable from the statement alone ({@code WHERE 1=1},
   * {@code WHERE true}). A filter that keeps everything says nothing the statement did not already say, so the planner
   * drops it and builds the plan the same statement without a WHERE would have got - a plain fetch instead of a
   * fetch-with-filter, and no predicate evaluated per record.
   * <p>
   * Decided exactly like {@link #isAlwaysFalse(CommandContext)}, its mirror: only comparisons between
   * {@link Expression#isLiteral() literal} operands are folded, so nothing here reads a record, binds a parameter or
   * calls a function, and a plan built on this answer stays correct for every execution that reuses it. This is an
   * optimization, so it is allowed to return false negatives - a subclass that cannot decide cheaply, or at all,
   * inherits {@code false}.
   *
   * @param context the context used to fold the literal comparison, never used to read data
   */
  public boolean isAlwaysTrue(final CommandContext context) {
    return false;
  }

  /**
   * Whether the expression is false for every record, decidable from the statement alone. This is what marks a filter
   * as a schema probe ({@code WHERE 1=0}, the shape Spark and several BI tools send to discover a query's columns) and
   * lets the planner answer it without a scan.
   * <p>
   * Only comparisons between {@link Expression#isLiteral() literal} operands are folded, so nothing here reads a
   * record, binds a parameter or calls a function: a plan built on this answer stays correct for every execution that
   * reuses it. Like {@link #isAlwaysTrue(CommandContext)} this is an optimization, so it is allowed to return false
   * negatives - a subclass that cannot decide cheaply, or at all, inherits {@code false}.
   *
   * @param context the context used to fold the literal comparison, never used to read data
   */
  public boolean isAlwaysFalse(final CommandContext context) {
    return false;
  }

  public boolean isIndexAware(final IndexSearchInfo info) {
    return false;
  }

  /**
   * True when the rows an index lookup returns for this condition are a superset of the rows it matches, so the planner keeps the
   * condition as a filter on them instead of dropping it: a {@code CONTAINSALL} is looked up by one of its items (issue #10757).
   */
  public boolean needsRecheckAfterIndexLookup() {
    return false;
  }

  public Expression resolveKeyFrom(BinaryCondition additional) {
    throw new UnsupportedOperationException("Cannot execute index query with " + this);
  }

  public Expression resolveKeyTo(BinaryCondition additional) {
    throw new UnsupportedOperationException("Cannot execute index query with " + this);
  }

  public boolean isKeyFromIncluded(final BinaryCondition additional) {
    throw new UnsupportedOperationException("Cannot execute index query with " + this);
  }

  public boolean isKeyToIncluded(final BinaryCondition additional) {
    throw new UnsupportedOperationException("Cannot execute index query with " + this);
  }
}
