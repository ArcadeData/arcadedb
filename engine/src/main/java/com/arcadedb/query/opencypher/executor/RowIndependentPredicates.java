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
package com.arcadedb.query.opencypher.executor;

import com.arcadedb.query.opencypher.LoadCSVRowContext;
import com.arcadedb.query.opencypher.ast.ArithmeticExpression;
import com.arcadedb.query.opencypher.ast.BooleanCoercionExpression;
import com.arcadedb.query.opencypher.ast.BooleanExpression;
import com.arcadedb.query.opencypher.ast.BooleanWrapperExpression;
import com.arcadedb.query.opencypher.ast.ComparisonExpression;
import com.arcadedb.query.opencypher.ast.ComparisonExpressionWrapper;
import com.arcadedb.query.opencypher.ast.CypherReferencedVariables;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.InExpression;
import com.arcadedb.query.opencypher.ast.IsNullExpression;
import com.arcadedb.query.opencypher.ast.ListExpression;
import com.arcadedb.query.opencypher.ast.LiteralExpression;
import com.arcadedb.query.opencypher.ast.LogicalExpression;
import com.arcadedb.query.opencypher.parser.CypherExpressionWalker;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;

import java.util.Collections;

/**
 * Predicates a WHERE can decide before any row exists (issue #15432): {@code WHERE false}, {@code WHERE null}, {@code WHERE 1 = 2},
 * {@code WHERE $enabled}. Such a predicate gives the same answer for every row of the statement, so a filter holding it has nothing to
 * learn from its input: it either lets every row through or none, and in the second case pulling the input only to throw it all away is
 * the whole cost of the query. Over two independent MATCH clauses that input is the Cartesian product of their scans, and the subquery
 * expressions of either one were evaluated once per candidate row for a result that was empty by the first predicate alone.
 * <p>
 * A predicate qualifies by the definition of {@link RowIndependentValues}: it reads no variable, calls no non-deterministic function,
 * reads no pattern and holds no aggregation. Two degrees, as there: {@link #isRowIndependent} is every such predicate, which an
 * operator decides once per execution against the parameters it was given, and {@link #isLiteralOnly} is the part of it the planner can
 * decide while it plans, since nothing in it depends on what the statement is run with, so the plan can be cached by the text of the
 * statement whatever the parameters are.
 * <p>
 * Evaluating the predicate may raise ({@code 1 / 0 = 1}, a non-Boolean operand): a statement whose input is empty never evaluates it
 * and so never raises, and must keep answering. {@link #verdict} therefore answers {@link Verdict#UNDECIDED} for a predicate that does,
 * and leaves it to the rows, as before.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public final class RowIndependentPredicates {
  /** The row a row-independent predicate is evaluated against: it reads nothing from it, a parameter resolves from the context. */
  private static final Result NO_ROW = new ResultInternal(Collections.emptyMap());

  /** What a row-independent predicate says about every row of the statement. */
  public enum Verdict {
    /** The predicate is true: it lets every row through. */
    HOLDS,
    /** The predicate is false or null: it lets no row through, whatever the input holds. */
    NEVER_HOLDS,
    /** Evaluating the predicate raised: only a row can say what the statement does with it. */
    UNDECIDED
  }

  private RowIndependentPredicates() {
  }

  /** Whether {@code predicate} answers the same for every row of the statement, see {@link RowIndependentValues#isRowIndependent}. */
  public static boolean isRowIndependent(final BooleanExpression predicate) {
    if (predicate == null)
      return false;
    final CypherReferencedVariables referenced = CypherReferencedVariables.of(predicate);
    if (!referenced.isComplete() || !referenced.getNames().isEmpty())
      return false;
    final Expression expression = new BooleanWrapperExpression(predicate);
    return RowIndependentValues.isDeterministic(expression) && !LoadCSVRowContext.isReadBy(expression);
  }

  /**
   * Whether {@code predicate} is made of literals alone, joined by comparisons, arithmetic, IN, IS NULL and the logical operators: no
   * parameter, no function, no variable, no pattern. Its answer is a property of the text of the statement, so the planner may decide it.
   * An allow-list on purpose: a shape not listed here is left to the operator, which decides it with the parameters of the execution.
   */
  public static boolean isLiteralOnly(final BooleanExpression predicate) {
    if (predicate == null)
      return false;
    final boolean[] other = new boolean[1];
    CypherExpressionWalker.walk(predicate, new CypherExpressionWalker.Visitor() {
      @Override
      public void visit(final Expression expression) {
        if (!(expression instanceof LiteralExpression || expression instanceof ArithmeticExpression
            || expression instanceof ListExpression || expression instanceof BooleanWrapperExpression
            || expression instanceof ComparisonExpressionWrapper))
          other[0] = true;
      }

      @Override
      public void visitPredicate(final BooleanExpression node) {
        if (!(node instanceof ComparisonExpression || node instanceof LogicalExpression || node instanceof InExpression
            || node instanceof IsNullExpression || node instanceof BooleanCoercionExpression))
          other[0] = true;
      }
    });
    return !other[0] && isRowIndependent(predicate);
  }

  /**
   * Whether a conjunct of {@code condition}, the WHERE of a MATCH clause, is made of {@link #isLiteralOnly literals alone} and is not
   * true: {@code WHERE false}, {@code WHERE null}, {@code WHERE a.x > 1 AND 1 = 2}. A MATCH clause with such a conjunct matches
   * nothing, whatever the graph holds and whichever rows reach it. Decided from the text of the statement alone, so a planner may
   * rely on it for a plan kept by that text; a predicate that reads a parameter or calls a function is left to the operator.
   *
   * @param context only for the evaluation of the literals: nothing in them reads it
   */
  public static boolean hasConjunctThatNeverHolds(final BooleanExpression condition, final CommandContext context) {
    if (condition == null)
      return false;
    if (condition instanceof LogicalExpression logical && logical.getOperator() == LogicalExpression.Operator.AND)
      return hasConjunctThatNeverHolds(logical.getLeft(), context) || hasConjunctThatNeverHolds(logical.getRight(), context);
    return isLiteralOnly(condition) && verdict(condition, context) == Verdict.NEVER_HOLDS;
  }

  /**
   * What a row-independent {@code predicate} says about every row: evaluated once, against no row and the parameters of
   * {@code context}. The caller has established {@link #isRowIndependent}.
   */
  public static Verdict verdict(final BooleanExpression predicate, final CommandContext context) {
    try {
      // The truth rule of a filter: only true lets a row through, false and null (unknown) do not
      return Boolean.TRUE.equals(predicate.evaluateTernary(NO_ROW, context)) ? Verdict.HOLDS : Verdict.NEVER_HOLDS;
    } catch (final RuntimeException e) {
      return Verdict.UNDECIDED;
    }
  }
}
