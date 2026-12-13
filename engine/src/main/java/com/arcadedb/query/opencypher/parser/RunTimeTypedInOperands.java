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
 * is not the stored value the outside bound to it.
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
      // The loop variable is the element inside the body, whatever the name was bound to before. The walk keeps one scope for the
      // body and for what follows the clause, so the name stays untracked after it: an IN over it there is refused as it was
      // before these names were tracked, and Neo4j refuses the whole statement, which declares the name twice
      case FOREACH -> without(((ForeachClause) entry.getTypedClause()).getVariable());
      case LOAD_CSV -> without(((LoadCSVClause) entry.getTypedClause()).getVariable());
      default -> this;
    };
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
    boolean star = with.isLetBinding();
    final Set<String> nextValues = new HashSet<>();
    final Set<String> nextLists = new HashSet<>();
    final Set<String> rebound = new HashSet<>();
    for (final ReturnClause.ReturnItem item : with.getItems()) {
      if (item.isStar()) {
        star = true;
        continue;
      }
      final String name = item.getOutputName();
      if (name == null)
        continue;
      rebound.add(name);
      if (InExpression.isTypedAtRunTime(item.getExpression(), values, lists))
        nextValues.add(name);
      if (InExpression.holdsTypedAtRunTime(item.getExpression(), values, lists))
        nextLists.add(name);
    }
    if (star) {
      for (final String name : values)
        if (!rebound.contains(name))
          nextValues.add(name);
      for (final String name : lists)
        if (!rebound.contains(name))
          nextLists.add(name);
    }
    return next(nextValues, nextLists);
  }

  private RunTimeTypedInOperands next(final Set<String> nextValues, final Set<String> nextLists) {
    return nextValues.equals(values) && nextLists.equals(lists) ? this : new RunTimeTypedInOperands(nextValues, nextLists);
  }
}
