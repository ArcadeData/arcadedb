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
package com.arcadedb.query.opencypher.parser;

import com.arcadedb.query.opencypher.ast.BooleanExpression;
import com.arcadedb.query.opencypher.ast.ClauseEntry;
import com.arcadedb.query.opencypher.ast.CypherStatement;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.ForeachClause;
import com.arcadedb.query.opencypher.ast.InExpression;
import com.arcadedb.query.opencypher.ast.LoadCSVClause;
import com.arcadedb.query.opencypher.ast.ParameterExpression;
import com.arcadedb.query.opencypher.ast.ReturnClause;
import com.arcadedb.query.opencypher.ast.SubqueryClause;
import com.arcadedb.query.opencypher.ast.UnionStatement;
import com.arcadedb.query.opencypher.ast.UnwindClause;
import com.arcadedb.query.opencypher.ast.WithClause;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

/**
 * Tells each {@code x IN y} of a statement whether {@code y} is a value whose type is only known at run time, from what the variables
 * it reads are bound to (issue #14912). Neo4j refuses a right side it can type before the run and is no list ({@code 5 IN 5},
 * {@code WITH 5 AS x RETURN 5 IN x}), and compares a scalar it cannot type, a stored value, as a one-element list: through
 * {@code n.p} (#13563) as through a variable bound to it ({@code WITH n.p AS x}, {@code UNWIND collect(n.p) AS x}).
 * <p>
 * Walks the clauses in order with the names bound to such a value, and to a list of such values ({@code collect(n.p)}): a
 * {@code WITH} projects both anew, an {@code UNWIND} binds its variable to such a value when it unwinds such a list
 * ({@link InExpression#holdsTypedAtRunTime}) or a parameter, whose elements Neo4j types as ANY. A name bound any other way (a
 * literal, which the parameterizer turns into a parameter, a parameter, a pattern element, a stored list unwound) is neither, so its
 * refusal stays as it was.
 * <p>
 * The body of an {@code EXISTS}, {@code COUNT} or {@code COLLECT} sees the whole outer row, so it keeps the names. A
 * {@code CALL { }} body sees only what it imports: a name it does not import is its own there ({@code CALL { MATCH (x) ... }}), and
 * is not the stored value the outside bound to it. What the body returns joins the scope after the clause, typed as the body's own
 * {@code RETURN} binds it ({@code CALL (n) { RETURN n.p AS x }}, issue #15406).
 */
final class RunTimeTypedInOperands implements CypherExpressionWalker.Visitor {
  private final Set<String>    values;
  private final Set<String>    lists;
  // The CALL { } clause whose body the walk is about to enter, null everywhere else
  private final SubqueryClause callSubquery;

  private RunTimeTypedInOperands(final Set<String> values, final Set<String> lists) {
    this(values, lists, null);
  }

  private RunTimeTypedInOperands(final Set<String> values, final Set<String> lists, final SubqueryClause callSubquery) {
    this.values = values;
    this.lists = lists;
    this.callSubquery = callSubquery;
  }

  static void mark(final CypherStatement statement) {
    CypherExpressionWalker.walk(statement, new RunTimeTypedInOperands(Set.of(), Set.of()));
  }

  @Override
  public void visit(final Expression expression) {
    // only the IN predicates are of interest
  }

  @Override
  public void visitPredicate(final BooleanExpression predicate) {
    if (predicate instanceof InExpression in && !(values.isEmpty() && lists.isEmpty()))
      in.markRightSideTypedAtRunTime(values, lists);
  }

  @Override
  public CypherExpressionWalker.Visitor forCallSubquery(final SubqueryClause clause) {
    // nothing is tracked, so nothing can leak into the body
    return values.isEmpty() && lists.isEmpty() ? this : new RunTimeTypedInOperands(values, lists, clause);
  }

  @Override
  public CypherExpressionWalker.Visitor forNestedStatement(final CypherStatement nested) {
    // A UNION body is entered as a whole and then once per branch, and it is the branch that opens with an importing WITH or not
    if (callSubquery == null || nested instanceof UnionStatement)
      return this;
    final List<String> imported = callSubquery.getScopeVariables();
    if (imported == null)
      // An importing WITH opens the body on the whole scope and narrows it to what it names; a body with neither imports nothing
      return VariableScopeValidator.startsWithImportingWith(nested) ?
          new RunTimeTypedInOperands(values, lists) :
          new RunTimeTypedInOperands(Set.of(), Set.of());
    if (imported.size() == 1 && "*".equals(imported.getFirst()))
      return new RunTimeTypedInOperands(values, lists);
    final Set<String> importedValues = new HashSet<>(values);
    final Set<String> importedLists = new HashSet<>(lists);
    importedValues.retainAll(imported);
    importedLists.retainAll(imported);
    return new RunTimeTypedInOperands(importedValues, importedLists);
  }

  @Override
  public CypherExpressionWalker.Visitor forClauseEntry(final ClauseEntry entry) {
    return switch (entry.getType()) {
      case WITH -> project(entry.getTypedClause());
      case UNWIND -> {
        final UnwindClause unwind = entry.getTypedClause();
        final Expression list = unwind.getListExpression();
        final Set<String> nextValues = new HashSet<>(values);
        final Set<String> nextLists = new HashSet<>(lists);
        nextLists.remove(unwind.getVariable());
        if (list instanceof ParameterExpression || InExpression.holdsTypedAtRunTime(list, values, lists))
          nextValues.add(unwind.getVariable());
        else
          nextValues.remove(unwind.getVariable());
        yield next(nextValues, nextLists);
      }
      // The loop variable is the element inside the body only (forForeachBody): after the clause the name is what it was before, as
      // in Neo4j, which answers MATCH (n) WITH n, n.p AS x FOREACH (x IN [n] | ...) RETURN 5 IN x from the stored value (#15406)
      case FOREACH -> this;
      case LOAD_CSV -> without(((LoadCSVClause) entry.getTypedClause()).getVariable());
      case SUBQUERY -> afterCallSubquery(entry.getTypedClause());
      default -> this;
    };
  }

  @Override
  public CypherExpressionWalker.Visitor forForeachBody(final ForeachClause clause) {
    // the loop variable is the element inside the body, whatever the name was bound to before
    return without(clause.getVariable());
  }

  @Override
  public CypherExpressionWalker.Visitor forLocalBindings(final String... names) {
    // a comprehension or reduce() variable shadows the outer name and is not tracked
    return without(names);
  }

  private RunTimeTypedInOperands without(final String... names) {
    boolean tracked = false;
    for (final String name : names)
      if (name != null && (values.contains(name) || lists.contains(name))) {
        tracked = true;
        break;
      }
    if (!tracked)
      return this;
    final Set<String> nextValues = new HashSet<>(values);
    final Set<String> nextLists = new HashSet<>(lists);
    for (final String name : names) {
      nextValues.remove(name);
      nextLists.remove(name);
    }
    return new RunTimeTypedInOperands(nextValues, nextLists);
  }

  private RunTimeTypedInOperands project(final WithClause with) {
    final Set<String> nextValues = new HashSet<>();
    final Set<String> nextLists = new HashSet<>();
    project(with.getItems(), with.isLetBinding(), nextValues, nextLists, new HashSet<>());
    return next(nextValues, nextLists);
  }

  /**
   * Adds to {@code projectedValues} and {@code projectedLists} the names a projection binds to a value typed at run time and to a
   * list of such values, and to {@code projected} every name it binds, from the names tracked here. A star keeps every tracked name
   * the projection does not bind again.
   */
  private void project(final List<ReturnClause.ReturnItem> items, final boolean letBinding, final Set<String> projectedValues,
      final Set<String> projectedLists, final Set<String> projected) {
    boolean star = letBinding;
    final Set<String> rebound = new HashSet<>();
    for (final ReturnClause.ReturnItem item : items) {
      if (item.isStar()) {
        star = true;
        continue;
      }
      final String name = item.getOutputName();
      if (name == null)
        continue;
      rebound.add(name);
      if (InExpression.isTypedAtRunTime(item.getExpression(), values, lists))
        projectedValues.add(name);
      if (InExpression.holdsTypedAtRunTime(item.getExpression(), values, lists))
        projectedLists.add(name);
    }
    projected.addAll(rebound);
    if (star) {
      for (final String name : values)
        if (!rebound.contains(name)) {
          projectedValues.add(name);
          projected.add(name);
        }
      for (final String name : lists)
        if (!rebound.contains(name)) {
          projectedLists.add(name);
          projected.add(name);
        }
    }
  }

  /**
   * The scope after a {@code CALL { }} clause: the names its body returns join it, each typed at run time as the final
   * {@code RETURN} of the body binds it, from what the body imports and binds before (issue #15406). A {@code UNION} body returns
   * what any of its branches returns. A name the body returns bound any other way is the body's, not what the outside bound to it.
   */
  private RunTimeTypedInOperands afterCallSubquery(final SubqueryClause clause) {
    final CypherStatement body = clause.getInnerStatement();
    final Set<String> returned = new HashSet<>();
    final Set<String> returnedValues = new HashSet<>();
    final Set<String> returnedLists = new HashSet<>();
    if (body != null) {
      // the same visitors the walk enters the body with, see CypherExpressionWalker's SUBQUERY case
      final CypherExpressionWalker.Visitor entered = forCallSubquery(clause).forNestedStatement(body);
      if (body instanceof UnionStatement union) {
        for (final CypherStatement branch : union.getLeafQueries())
          collectReturned(entered.forNestedStatement(branch), branch, returned, returnedValues, returnedLists);
      } else
        collectReturned(entered, body, returned, returnedValues, returnedLists);
    }
    if (clause.getReportStatusVariable() != null)
      returned.add(clause.getReportStatusVariable());
    if (returned.isEmpty())
      return this;

    final Set<String> nextValues = new HashSet<>(values);
    final Set<String> nextLists = new HashSet<>(lists);
    nextValues.removeAll(returned);
    nextLists.removeAll(returned);
    nextValues.addAll(returnedValues);
    nextLists.addAll(returnedLists);
    return next(nextValues, nextLists);
  }

  private static void collectReturned(final CypherExpressionWalker.Visitor entered, final CypherStatement branch,
      final Set<String> returned, final Set<String> returnedValues, final Set<String> returnedLists) {
    final ReturnClause returnClause = branch.getReturnClause();
    if (returnClause == null || !(entered instanceof RunTimeTypedInOperands))
      // a unit subquery returns nothing
      return;
    RunTimeTypedInOperands scope = (RunTimeTypedInOperands) entered;
    final List<ClauseEntry> clauses = branch.getClausesInOrder();
    if (clauses != null)
      for (final ClauseEntry entry : clauses) {
        if (!(scope.forClauseEntry(entry) instanceof RunTimeTypedInOperands advanced))
          return;
        scope = advanced;
      }
    scope.project(returnClause.getReturnItems(), false, returnedValues, returnedLists, returned);
  }

  private RunTimeTypedInOperands next(final Set<String> nextValues, final Set<String> nextLists) {
    return nextValues.equals(values) && nextLists.equals(lists) ? this : new RunTimeTypedInOperands(nextValues, nextLists);
  }
}
