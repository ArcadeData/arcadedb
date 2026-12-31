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

import com.arcadedb.query.opencypher.parser.CypherExpressionWalker;

import java.util.List;

/**
 * Ranks how much traversal evaluating an expression can run of its own - one per outer row - rather than reading values
 * already bound on the row.
 * <p>
 * {@code COUNT { }}, {@code EXISTS { }}, {@code COLLECT { }}, a pattern predicate, a pattern comprehension and
 * {@code shortestPath()} all re-enter the executor for every row, and the work grows with the neighbourhood of that
 * row: one node with 400,000 relationships turns a {@code WHERE} into a 400,000-record scan. A property comparison costs
 * a lookup. The two are not interchangeable operands of {@code AND}/{@code OR}, so the logical operators ask this class
 * which one to evaluate first (issues #9579, #9580), and between two that both run a traversal, the one that runs less
 * of it (issue #13191).
 * <p>
 * The rank is a small integer, fixed when the operator is built:
 * <ul>
 *   <li>{@code 0} for an expression that runs no subquery or pattern: a comparison, a property, a function or procedure
 *   call (the safe default for what cannot be seen into);</li>
 *   <li>otherwise 1 for each subquery or pattern the expression runs, plus one for each relationship the pattern, or the
 *   whole body of the subquery, walks. {@code EXISTS { MATCH (w:P) WHERE w.v < 9 }} is 1, a one-hop body 2, a two-hop body
 *   3, and the operands of an {@code AND}/{@code OR} nested inside one add up. A variable-length relationship counts for
 *   the hops it can take, at most {@link #MAX_RANKED_HOPS}.</li>
 * </ul>
 * A rank is a guess at COST, never at selectivity: nothing here knows which operand is more often true, and the only
 * claim made is the one that always holds - never run a longer traversal to find out what a shorter one would already
 * have told you. Two operands of the same rank keep the order they were written in, so every ordering that existed before
 * the finer ranking is unchanged. The bound is a count of the body's relationships, not a measure of the graph: a
 * zero-hop body whose node the row does not bind is a label scan, which this ranks as the cheapest subquery there is,
 * and a one-hop body answered off the edge list without planning ({@link OneHopPattern}) ranks above it.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
final class ExpressionCost {
  /**
   * A variable-length relationship counts for as many fixed hops as it can take, up to this many: past it the walk is
   * bounded by the neighbourhood of the row and not by the number written in the pattern, so a larger bound would only
   * say how long the pattern is.
   */
  private static final int MAX_RANKED_HOPS = 4;

  private ExpressionCost() {
  }

  static int of(final Expression expression) {
    if (expression == null)
      return 0;
    if (expression instanceof BooleanWrapperExpression wrapper)
      return of(wrapper.getBooleanExpression());
    if (expression instanceof TernaryLogicalExpression logical)
      return logical.cost();
    final Probe probe = new Probe();
    CypherExpressionWalker.walk(expression, probe);
    return probe.cost;
  }

  static int of(final BooleanExpression predicate) {
    if (predicate == null)
      return 0;
    // A logical node already knows: its rank was computed from its operands when it was built, and asking again would
    // re-walk the whole chain once per link.
    if (predicate instanceof BooleanWrapperExpression wrapper)
      return of(wrapper.getBooleanExpression());
    if (predicate instanceof LogicalExpression logical)
      return logical.cost();
    final Probe probe = new Probe();
    CypherExpressionWalker.walk(predicate, probe);
    return probe.cost;
  }

  /** The rank of two operands that are both evaluated: the sum, held at the largest rank rather than wrapping around. */
  static int add(final int left, final int right) {
    final int sum = left + right;
    return sum < 0 ? Integer.MAX_VALUE : sum;
  }

  /** The relationships of a pattern, a variable-length one for the hops it can take (at most {@link #MAX_RANKED_HOPS}). */
  private static int hopsOf(final PathPattern pattern) {
    final List<RelationshipPattern> relationships = pattern.getRelationships();
    if (relationships == null)
      return 0;
    int hops = 0;
    for (int i = 0; i < relationships.size(); i++) {
      final RelationshipPattern relationship = relationships.get(i);
      if (relationship == null)
        continue;
      hops = add(hops, relationship.isVariableLength() ? Math.max(1, Math.min(relationship.getEffectiveMaxHops(), MAX_RANKED_HOPS)) : 1);
    }
    return hops;
  }

  private static final class Probe implements CypherExpressionWalker.Visitor {
    private int cost;

    @Override
    public void visit(final Expression expression) {
      if (expression instanceof CountExpression count)
        cost = add(cost, add(1, bodyHops(count.getParsedSubquery())));
      else if (expression instanceof ExistsExpression exists)
        cost = add(cost, add(1, bodyHops(exists.getParsedSubquery())));
      else if (expression instanceof CollectExpression collect)
        cost = add(cost, add(1, bodyHops(collect.getParsedSubquery())));
      else if (expression instanceof PatternComprehensionExpression || expression instanceof ShortestPathExpression)
        // the relationships of its pattern are added when the walk hands the pattern over
        cost = add(cost, 1);
    }

    @Override
    public void visitPredicate(final BooleanExpression predicate) {
      if (predicate instanceof PatternPredicateExpression)
        cost = add(cost, 1);
    }

    @Override
    public void visitPattern(final PathPattern pattern) {
      // Reached for the patterns of a comprehension, a shortestPath() and a pattern predicate: the body of a subquery is
      // not entered (below), its relationships are counted by bodyHops
      cost = add(cost, hopsOf(pattern));
    }

    @Override
    public CypherExpressionWalker.Visitor forNestedStatement(final CypherStatement statement) {
      // The body is counted as a whole by bodyHops; descending into it here would count its patterns twice.
      return null;
    }

    /** Every relationship the body walks, in its own patterns and in the subqueries nested inside it. */
    private static int bodyHops(final CypherStatement body) {
      if (body == null)
        return 0;
      final HopCounter counter = new HopCounter();
      CypherExpressionWalker.walk(body, counter);
      return counter.hops;
    }
  }

  private static final class HopCounter implements CypherExpressionWalker.Visitor {
    private int hops;

    @Override
    public void visit(final Expression expression) {
      // Only the patterns count
    }

    @Override
    public void visitPattern(final PathPattern pattern) {
      hops = add(hops, hopsOf(pattern));
    }
  }
}
