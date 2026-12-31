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

import com.arcadedb.function.CypherFunctionRegistry;
import com.arcadedb.query.opencypher.LoadCSVRowContext;
import com.arcadedb.query.opencypher.ast.ChainedPropertyAccessExpression;
import com.arcadedb.query.opencypher.ast.ClauseEntry;
import com.arcadedb.query.opencypher.ast.CollectExpression;
import com.arcadedb.query.opencypher.ast.CountExpression;
import com.arcadedb.query.opencypher.ast.CypherReferencedVariables;
import com.arcadedb.query.opencypher.ast.CypherStatement;
import com.arcadedb.query.opencypher.ast.ExistsExpression;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.FunctionCallExpression;
import com.arcadedb.query.opencypher.ast.ListExpression;
import com.arcadedb.query.opencypher.ast.ListIndexExpression;
import com.arcadedb.query.opencypher.ast.LiteralExpression;
import com.arcadedb.query.opencypher.ast.ParameterExpression;
import com.arcadedb.query.opencypher.ast.PathPattern;
import com.arcadedb.query.opencypher.ast.PropertyAccessExpression;
import com.arcadedb.query.opencypher.ast.VariableExpression;
import com.arcadedb.query.opencypher.parser.CypherASTBuilder;
import com.arcadedb.query.opencypher.parser.CypherExpressionWalker;
import com.arcadedb.query.opencypher.query.OpenCypherQueryEngine;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;

import java.util.Collections;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * The values an index seek can be built from before any row exists: the value side of {@code n.key = <value>}, of an
 * {@code IN} element, of an inline property map entry. One definition, shared by every planner that turns such a predicate into a
 * seek and by the operators that resolve the seek's key at run time, so a value one of them accepts is never one another cannot
 * evaluate (issues #11480, #11481).
 * <p>
 * A value qualifies when it reads no variable and gives the same answer for every row of the statement: a literal, a parameter, a
 * field of a parameter ({@code $d.u}, {@code $d['u']}, {@code $ids[0]}), and any deterministic function, arithmetic, list or map of
 * those ({@code toLower($name)}, {@code date($day)}). It does not when it reads a variable ({@code other.key}: only a row binds it)
 * or the line of a LOAD CSV ({@code linenumber()}), reads the graph (a pattern, a subquery: the statement may be writing what it
 * reads), calls a function that answers differently on each call ({@code rand()}) or aggregates.
 * <p>
 * Two degrees: {@link #isRowIndependent} is every such value, which the relationship seek takes (it unwraps the Cypher temporal
 * values itself); {@link #isParameterDerived} is the part of it the node seeks take, what the caller passed: a literal, a parameter
 * and a part of one. Before this class each site kept its own list, and the node seek accepted only a literal or a bare parameter,
 * so {@code MATCH (n:Entity {uuid: $d.u})} scanned the whole label where {@code {uuid: $u}} sought the index (#11480).
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public final class RowIndependentValues {
  /** The row a row-independent value is evaluated against: it reads nothing from it, a parameter resolves from the context. */
  private static final Result NO_ROW = new ResultInternal(Collections.emptyMap());

  /** The temporal functions that read the clock when they are called without an argument. */
  private static final Set<String> CLOCK_WITHOUT_ARGUMENTS = Set.of("date", "localtime", "local_time", "time", "zoned_time",
      "localdatetime", "local_datetime", "datetime", "zoned_datetime");
  /** Functions of their arguments alone that {@link DistinctSemiJoin#DETERMINISTIC_FUNCTIONS} does not list. */
  private static final Set<String> TEMPORAL_FUNCTIONS      = Set.of("date.truncate", "localdatetime.truncate", "datetime.truncate",
      "datetime.fromepoch", "datetime.fromepochmillis");

  private static final Set<String> SLEEP_FUNCTIONS         = Set.of("util.sleep", "apoc.util.sleep");

  private RowIndependentValues() {
  }

  /**
   * Whether a NODE index seek can take {@code value} as a key, resolved by {@link #resolve} once per execution: a plain value (an
   * already-evaluated literal), or a {@link #isParameterDerived parameter-derived} expression.
   */
  public static boolean isSeekable(final Object value) {
    // A value that is not an expression is a literal already evaluated, or a parameter reference: both resolve without a row
    return !(value instanceof Expression expression) || isParameterDerived(expression);
  }

  /**
   * Whether {@code expression} is a literal, a parameter, or a part of a parameter: a field ({@code $d.u}, {@code $d.edge.source}),
   * a key ({@code $d['u']}) or an element ({@code $ids[1]}) of one, with a literal or a parameter as the key (issue #11480). Such a
   * value is one the caller passed, of the same kinds a bare parameter takes, so a node seek built from it compares the stored key
   * exactly as a seek built from a flat parameter does.
   * <p>
   * Narrower than {@link #isRowIndependent} on purpose: a computed value such as {@code date('2024-01-01')} or {@code toString(1)}
   * is row-independent too, but it reaches an index as a Cypher value (a temporal wrapper, a coerced text), whose key conversion
   * does not decide what Cypher's equality decides for every temporal implementation and declared type (issues #8572, #9647,
   * #9794). The node seeks keep those as the filter they always were.
   */
  public static boolean isParameterDerived(final Expression expression) {
    if (expression instanceof LiteralExpression || expression instanceof ParameterExpression)
      return true;
    if (expression instanceof ChainedPropertyAccessExpression chained)
      return isParameterDerived(chained.getBaseExpression()) && !(chained.getBaseExpression() instanceof LiteralExpression);
    if (expression instanceof ListIndexExpression index)
      return isParameterDerived(index.getListExpression()) && !(index.getListExpression() instanceof LiteralExpression)
          && (index.getIndexExpression() instanceof LiteralExpression || index.getIndexExpression() instanceof ParameterExpression);
    return false;
  }

  /**
   * Whether a range of an index can start or end at {@code expression}: a value the caller passed ({@link #isParameterDerived}), or one
   * the statement computes from such values, {@code datetime({epochMillis: $from})} or {@code $day + duration({days: 1})}.
   * <p>
   * Wider than what an equality takes, because the comparison is evaluated again on every node the range reads: the range only has to
   * hold every node the comparison accepts, so the key conversion never decides an answer. The range and the comparison evaluate the
   * value separately, so only functions known to answer the same for the same arguments are taken, not one registered at run time and
   * not a read of the clock ({@code datetime()}). {@code util.sleep} is left to the comparison too: a range would wait once more.
   */
  public static boolean isRangeBound(final Expression expression) {
    if (isParameterDerived(expression))
      return true;
    if (!isRowIndependent(expression))
      return false;
    final boolean[] varying = new boolean[1];
    CypherExpressionWalker.walk(expression, new CypherExpressionWalker.Visitor() {
      @Override
      public void visit(final Expression node) {
        if (node instanceof FunctionCallExpression call && isVaryingOrClock(call))
          varying[0] = true;
      }
    });
    return !varying[0];
  }

  private static boolean isVaryingOrClock(final FunctionCallExpression call) {
    final String name = call.getFunctionName().toLowerCase(Locale.ROOT);
    if (call.getArguments().isEmpty() && CLOCK_WITHOUT_ARGUMENTS.contains(name))
      return true;
    if (SLEEP_FUNCTIONS.contains(name))
      return true;
    // A call keeps the function it resolved first, also when an application has unregistered its own since: that one runs, not the
    // built-in the name answers for now
    if (CypherFunctionRegistry.isUserFunction(call.getCachedFunction()))
      return true;
    if (TEMPORAL_FUNCTIONS.contains(name))
      return !CypherFunctionRegistry.isBuiltInOrUnregistered(name);
    return DistinctSemiJoin.isVaryingFunction(name);
  }

  /**
   * Whether {@code expression}, the whole right side of an IN, is a list the statement computes ({@code range(0, $max)}, a list
   * comprehension, a variable bound to one) rather than one the caller wrote out or passed: a parameter or a part of one, or a list
   * literal of such values ({@code ['a', $b]}). A computed list can be far longer than the type it is matched against, and is read
   * by a scan of the type rather than built into one key per item when it is (issues #11890, #13966); the caller's list is already
   * in memory, and is sought.
   */
  public static boolean isComputedList(final Expression expression) {
    if (isParameterDerived(expression))
      return false;
    if (expression instanceof ListExpression literal) {
      for (final Expression element : literal.getElements())
        if (!isParameterDerived(element))
          return true;
      return false;
    }
    return true;
  }

  /** Whether {@code expression} can be evaluated once, without a row, and stand for its value on every row of the statement. */
  public static boolean isRowIndependent(final Expression expression) {
    if (expression == null)
      return false;
    // The two shapes nearly every seek is written with, answered without a walk
    if (expression instanceof LiteralExpression || expression instanceof ParameterExpression)
      return true;

    final CypherReferencedVariables referenced = CypherReferencedVariables.of(expression);
    if (!referenced.isComplete() || !referenced.getNames().isEmpty())
      return false;
    return isDeterministic(expression) && !LoadCSVRowContext.isReadBy(expression);
  }

  /**
   * Whether two evaluations of {@code expression} against the same row give the same value: it calls no aggregation and no
   * non-deterministic function such as {@code rand()}, and reads no pattern or nested statement, whose answer depends on the
   * graph at the moment it is evaluated. A value evaluated once for a seek and once more by a filter must be one.
   */
  public static boolean isDeterministic(final Expression expression) {
    return isDeterministic(expression, false);
  }

  /**
   * {@link #isDeterministic(Expression)}, for a caller that knows the graph cannot change between the two evaluations, because
   * the statement writes nothing ({@code graphIsStable}). A pattern or a nested read-only statement then reads the same answer
   * both times, so only a non-deterministic function (also inside the nested statement), an aggregation of the expression itself,
   * or a procedure {@code CALL}, whose answer nothing here can vouch for, still makes the two differ (issue #14827).
   */
  public static boolean isDeterministic(final Expression expression, final boolean graphIsStable) {
    // The shapes nearly every predicate value is written with (a literal, $param, e.src_id): a leaf has nothing to walk, and this runs
    // once per input row of UNWIND ... MATCH (a:T) WHERE a.id = e.src_id, so it must not allocate a visitor for them
    if (expression instanceof LiteralExpression || expression instanceof ParameterExpression
        || expression instanceof VariableExpression || expression instanceof PropertyAccessExpression)
      return true;

    final boolean[] dependent = new boolean[1];
    CypherExpressionWalker.walk(expression, new DependenceCheck(dependent, graphIsStable, false));
    return !dependent[0];
  }

  /**
   * The key value a seek built from {@code value} looks up in this execution: a parameter from the command's parameters, a literal
   * as written, any other row-independent expression evaluated against no row. A plain value is returned as it is. Null when a
   * parameter is not given, which a seek reads as "no key".
   */
  public static Object resolve(final Object value, final CommandContext context) {
    if (value instanceof ParameterExpression parameter) {
      final Map<String, Object> parameters = context.getInputParameters();
      return parameters != null ? parameters.get(parameter.getParameterName()) : null;
    }
    if (value instanceof CypherASTBuilder.ParameterReference parameter) {
      final Map<String, Object> parameters = context.getInputParameters();
      return parameters != null ? parameters.get(parameter.getName()) : null;
    }
    if (value instanceof LiteralExpression literal)
      return literal.getValue();
    if (value instanceof Expression expression)
      return OpenCypherQueryEngine.getExpressionEvaluator().evaluate(expression, NO_ROW, context);
    return value;
  }

  /** Flags what makes two evaluations of an expression differ, see {@link #isDeterministic(Expression, boolean)}. */
  private static final class DependenceCheck implements CypherExpressionWalker.Visitor {
    private final boolean[] dependent;
    private final boolean   graphIsStable;
    // Inside a nested statement an aggregation is part of what the statement computes, not an aggregation of the outer row
    private final boolean   nested;

    private DependenceCheck(final boolean[] dependent, final boolean graphIsStable, final boolean nested) {
      this.dependent = dependent;
      this.graphIsStable = graphIsStable;
      this.nested = nested;
    }

    @Override
    public void visit(final Expression node) {
      switch (node) {
      case FunctionCallExpression call when (call.isAggregation() && !nested) || (!call.isAggregation()
          && !ExpressionOptimizer.isDeterministicFunction(call.getFunctionName())) -> dependent[0] = true;
      // A subquery with no parsed body runs from its text, which the walk cannot enter to vouch for what it calls
      case ExistsExpression exists when exists.getParsedSubquery() == null -> dependent[0] = true;
      case CountExpression count when count.getParsedSubquery() == null -> dependent[0] = true;
      case CollectExpression collect when collect.getParsedSubquery() == null -> dependent[0] = true;
      default -> {
        // Nothing else this visit sees can answer differently on a second evaluation
      }
      }
    }

    @Override
    public void visitPattern(final PathPattern pattern) {
      // A pattern reads the graph, which the statement itself may be changing between two evaluations
      if (!graphIsStable)
        dependent[0] = true;
    }

    @Override
    public CypherExpressionWalker.Visitor forNestedStatement(final CypherStatement statement) {
      if (!graphIsStable || !statement.isReadOnly()) {
        dependent[0] = true;
        return null;
      }
      // Already nested, this check is the read-only, nested one (graphIsStable holds here, or the test above returned), so it
      // serves a deeper body as it is
      return nested ? this : new DependenceCheck(dependent, true, true);
    }

    @Override
    public CypherExpressionWalker.Visitor forClauseEntry(final ClauseEntry entry) {
      if (entry.getType() == ClauseEntry.ClauseType.CALL)
        dependent[0] = true;
      return this;
    }
  }
}
