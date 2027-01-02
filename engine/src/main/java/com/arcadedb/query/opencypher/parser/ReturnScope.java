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

import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.query.opencypher.InternalVariables;
import com.arcadedb.query.opencypher.ast.CallClause;
import com.arcadedb.query.opencypher.ast.ClauseEntry;
import com.arcadedb.query.opencypher.ast.CreateClause;
import com.arcadedb.query.opencypher.ast.CypherStatement;
import com.arcadedb.query.opencypher.ast.LoadCSVClause;
import com.arcadedb.query.opencypher.ast.MatchClause;
import com.arcadedb.query.opencypher.ast.MergeClause;
import com.arcadedb.query.opencypher.ast.NodePattern;
import com.arcadedb.query.opencypher.ast.PathPattern;
import com.arcadedb.query.opencypher.ast.QuantifiedPathPattern;
import com.arcadedb.query.opencypher.ast.RelationshipPattern;
import com.arcadedb.query.opencypher.ast.ReturnClause;
import com.arcadedb.query.opencypher.ast.SubqueryClause;
import com.arcadedb.query.opencypher.ast.UnionStatement;
import com.arcadedb.query.opencypher.ast.UnwindClause;
import com.arcadedb.query.opencypher.ast.VariableExpression;
import com.arcadedb.query.opencypher.ast.WithClause;
import com.arcadedb.query.opencypher.procedures.CypherProcedure;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

/**
 * The variables in scope at the RETURN of a statement, read from the statement without running it. It answers the columns a
 * zero-row {@code RETURN *} declares (issue #11543), and the variables the star of {@code RETURN *, expr AS alias} stands for
 * (issue #11556).
 */
public final class ReturnScope {

  private ReturnScope() {
  }

  /**
   * Replaces the star of a RETURN that also has explicit items ({@code RETURN *, z.i AS i}) with the variables in scope at the
   * RETURN, in place, so every execution path (projection, DISTINCT, the aggregations and their grouping keys) sees ordinary
   * items. A bare {@code RETURN *} is left alone. Each branch of a UNION is expanded on its own.
   * <p>
   * An explicit item named like a variable the star stands for ({@code RETURN *, z.i AS z}) is a column defined twice, refused
   * the way Neo4j refuses it. When the scope cannot be read without running (it passes through a procedure the engine does
   * not know, or a subquery whose own {@code RETURN *} scope is not known), the star is kept and the projection resolves it
   * at run time; an aggregation cannot group by a key unknown at planning time, so that case is refused rather than answered
   * without its grouping keys.
   * <p>
   * The star of an aggregating WITH is expanded first, the same way (see {@link #expandStarOfAggregatingWiths}).
   * <p>
   * The statement is changed in place, once, by the parse that builds it, before the statement cache keeps it. It is also
   * idempotent: an expanded RETURN has no star left, so a second call finds nothing to do.
   */
  public static void expandStarMixedWithItems(final CypherStatement statement) {
    if (statement instanceof UnionStatement union) {
      for (final CypherStatement branch : union.getQueries())
        expandStarMixedWithItems(branch);
      return;
    }

    expandStarOfAggregatingWiths(statement);

    final ReturnClause returnClause = statement.getReturnClause();
    if (returnClause == null || returnClause.isReturnAll())
      return;

    final List<ReturnClause.ReturnItem> items = returnClause.getReturnItems();
    int starIndex = -1;
    for (int i = 0; i < items.size(); i++)
      if (items.get(i).isStar()) {
        starIndex = i;
        break;
      }
    if (starIndex < 0)
      return;

    final Set<String> scope = scopeAtReturn(statement);
    if (scope == null) {
      if (returnClause.hasAggregations())
        throw new CommandParsingException(
            "RETURN *, combined with an aggregation is not supported when the variables in scope are only known at run time; "
                + "list the grouping keys explicitly");
      return;
    }

    replaceStar(items, starIndex, scope);
  }

  /**
   * Replaces the star of every aggregating WITH ({@code WITH *, count(*) AS c}) with the variables in scope at it, which are its
   * grouping keys. Kept as an item, the star was read by the aggregation as a variable named {@code *}, always null, so the WITH
   * grouped by nothing and answered one row for its whole input (issue #13879). A WITH without an aggregation forwards its star
   * as it is, which the projection already resolves. The scope at each WITH is walked the way {@link #scopeAtReturn} walks it;
   * when it passes through something the walk cannot follow, the aggregation is refused as the one of a RETURN is.
   */
  private static void expandStarOfAggregatingWiths(final CypherStatement statement) {
    final List<ClauseEntry> clauses = statement.getClausesInOrder();
    if (clauses == null || clauses.isEmpty())
      return;

    final Set<String> scope = new HashSet<>();
    boolean known = true;
    for (final ClauseEntry entry : clauses) {
      if (entry.getType() == ClauseEntry.ClauseType.WITH) {
        final List<ReturnClause.ReturnItem> items = ((WithClause) entry.getTypedClause()).getItems();
        final int starIndex = starIndexOf(items);
        if (starIndex >= 0 && isAggregating(items)) {
          if (!known)
            throw new CommandParsingException(
                "WITH *, combined with an aggregation is not supported when the variables in scope are only known at run time; "
                    + "list the grouping keys explicitly");
          replaceStar(items, starIndex, new TreeSet<>(scope));
        }
        // a WITH without a star rebinds the whole scope: what could not be followed before it is out of scope
        if (starIndexOf(items) < 0)
          known = true;
      }

      final ScopeWalk walk = bindClause(entry, scope, false);
      if (walk == ScopeWalk.DONE)
        return;
      if (walk == ScopeWalk.UNKNOWN)
        known = false;
    }
  }

  private static int starIndexOf(final List<ReturnClause.ReturnItem> items) {
    for (int i = 0; i < items.size(); i++)
      if (items.get(i).isStar())
        return i;
    return -1;
  }

  private static boolean isAggregating(final List<ReturnClause.ReturnItem> items) {
    for (final ReturnClause.ReturnItem item : items)
      if (!item.isStar() && item.getExpression().containsAggregation())
        return true;
    return false;
  }

  /**
   * Replaces the star at {@code starIndex} with one item per variable of {@code scope}, in place. An explicit item named like one
   * of those variables is a column defined twice, refused the way Neo4j refuses it.
   */
  private static void replaceStar(final List<ReturnClause.ReturnItem> items, final int starIndex, final Set<String> scope) {
    final Set<String> explicit = new HashSet<>();
    for (final ReturnClause.ReturnItem item : items)
      if (!item.isStar())
        explicit.add(item.getOutputName());

    final List<ReturnClause.ReturnItem> expanded = new ArrayList<>(scope.size());
    for (final String variable : scope) {
      if (explicit.contains(variable))
        throw new CommandParsingException("ColumnNameConflict: Column name '" + variable + "' is defined more than once");
      final ReturnClause.ReturnItem item = new ReturnClause.ReturnItem(new VariableExpression(variable), null);
      item.setExpressionText(variable);
      expanded.add(item);
    }

    items.remove(starIndex);
    items.addAll(starIndex, expanded);
  }

  /** The names a CALL ... YIELD binds, or {@code null} when it has no YIELD or yields {@code *} of a procedure not known. */
  public static List<String> yieldedFields(final CallClause call) {
    if (!call.hasYield())
      return null;
    if (call.isYieldAll())
      return procedureOutputs(call);
    final List<String> names = new ArrayList<>(call.getYieldItems().size());
    for (final CallClause.YieldItem item : call.getYieldItems())
      names.add(item.getOutputName());
    return names;
  }

  /** Every output of the procedure a CALL runs, or {@code null} when the engine does not know the procedure. */
  public static List<String> procedureOutputs(final CallClause call) {
    final CypherProcedure procedure = call.resolveProcedure();
    if (procedure == null)
      return null;
    // A procedure without outputs may answer null for them
    final List<String> outputs = procedure.getYieldFields();
    return outputs != null ? new ArrayList<>(outputs) : new ArrayList<>();
  }

  /**
   * The columns a statement answers, in order, read without running it: its RETURN items (see {@link #returnedColumns}), or the
   * fields a standalone CALL yields (see {@link #standaloneCallColumns}). A UNION answers those of its first branch. {@code null}
   * when the statement does not fix them before it runs: a FINISH, a write with no RETURN, a {@code RETURN *} over a scope only
   * the run knows, or a CALL of a procedure the engine does not know without an explicit YIELD.
   */
  public static List<String> declaredColumns(final CypherStatement statement) {
    // The branches of a UNION answer the same columns, under the names of the first one, which can be a braced UNION itself
    if (statement instanceof UnionStatement union)
      return declaredColumns(union.getFirstQuery());
    if (statement.hasFinishClause())
      return null;

    final ReturnClause returnClause = statement.getReturnClause();
    if (returnClause == null)
      return standaloneCallColumns(statement);
    return returnedColumns(statement, returnClause);
  }

  /**
   * The fields a statement made of a single CALL yields: its YIELD items, or every output of the procedure for {@code YIELD *}
   * and for no YIELD at all. {@code null} for anything else, and for a procedure the engine does not know without an explicit
   * YIELD (its outputs are not known before it runs).
   */
  private static List<String> standaloneCallColumns(final CypherStatement statement) {
    final List<ClauseEntry> clauses = statement.getClausesInOrder();
    if (clauses == null || clauses.size() != 1 || clauses.getFirst().getType() != ClauseEntry.ClauseType.CALL)
      return null;
    final CallClause call = clauses.getFirst().getTypedClause();
    // no YIELD: a standalone CALL answers every output of the procedure
    return call.hasYield() ? yieldedFields(call) : procedureOutputs(call);
  }

  /**
   * The columns a RETURN answers, in order: its items, with the variables in scope at it in place of {@code *}. {@code null}
   * when the scope of a {@code *} is not known without running the statement.
   */
  public static List<String> returnedColumns(final CypherStatement statement, final ReturnClause returnClause) {
    return returnedColumns(statement, returnClause, false);
  }

  /**
   * The names on the rows a RETURN answers: its {@link #returnedColumns}, or {@code null} when a row may hold others or only the run
   * knows them. A procedure called without a YIELD binds no variable, but leaves its outputs on the row, and a {@code *} hands them
   * on. They are on some rows only: not on those of another branch of a UNION, nor on the one an OPTIONAL CALL without a match answers.
   */
  public static List<String> namesOnTheRows(final CypherStatement statement, final ReturnClause returnClause) {
    if (statement instanceof UnionStatement union)
      for (final CypherStatement branch : union.getLeafQueries())
        if (branch.getReturnClause() == null || returnedColumns(branch, branch.getReturnClause(), true) == null)
          return null;
    return returnedColumns(statement, returnClause, true);
  }

  private static List<String> returnedColumns(final CypherStatement statement, final ReturnClause returnClause,
      final boolean namesOnTheRows) {
    final List<ReturnClause.ReturnItem> items = returnClause.getReturnItems();
    final List<String> columns = new ArrayList<>(items.size());
    for (final ReturnClause.ReturnItem item : items) {
      if (item.isStar()) {
        final Set<String> scope = scopeAtReturn(statement, namesOnTheRows);
        if (scope == null)
          return null;
        for (final String variable : scope)
          if (!columns.contains(variable))
            columns.add(variable);
      } else
        columns.add(item.getOutputName());
    }
    return columns;
  }

  /** What the scope walk of {@link #scopeAtReturn} does after a clause. */
  private enum ScopeWalk {
    /** the clause is accounted for: go on with the next one */
    NEXT,
    /** the RETURN is reached: the scope is complete */
    DONE,
    /** the clause binds names the walk cannot know without running: the scope is unknown */
    UNKNOWN
  }

  /**
   * The variables in scope at the RETURN of a statement, sorted by name, which is the order a {@code RETURN *} row carries them
   * in (issue #11557, as Neo4j does): the order the clauses bind them in depends on the plan (a pattern walked from a bound end
   * binds its elements backwards), so it is not an order a caller can rely on. Anonymous pattern elements, and the names the
   * executor generates for them, are not variables. {@code null} when the scope passes through something this walk does not
   * follow. A UNION answers for its first branch, which can be a braced UNION itself (issue #16026).
   */
  public static Set<String> scopeAtReturn(final CypherStatement statement) {
    return scopeAtReturn(statement, false);
  }

  private static Set<String> scopeAtReturn(final CypherStatement statement, final boolean namesOnTheRows) {
    if (statement instanceof UnionStatement union)
      return scopeAtReturn(union.getFirstQuery(), namesOnTheRows);
    final List<ClauseEntry> clauses = statement.getClausesInOrder();
    if (clauses == null || clauses.isEmpty())
      return null;
    final Set<String> scope = new HashSet<>();
    for (final ClauseEntry entry : clauses) {
      switch (bindClause(entry, scope, namesOnTheRows)) {
      case NEXT -> {
      }
      case DONE -> {
        return new TreeSet<>(scope);
      }
      case UNKNOWN -> {
        return null;
      }
      }
    }
    return new TreeSet<>(scope);
  }

  /**
   * Adds the names {@code entry} binds to {@code scope}, which a WITH without a star clears first.
   *
   * @return false when it binds names only the run knows
   */
  public static boolean bind(final ClauseEntry entry, final Set<String> scope) {
    return bindClause(entry, scope, true) != ScopeWalk.UNKNOWN;
  }

  /**
   * Adds the names one clause binds to the scope. A switch expression with no default on purpose: a new
   * {@link ClauseEntry.ClauseType} does not compile until it says what it binds, so {@code RETURN *} cannot silently miss it.
   *
   * @param namesOnTheRows whether to answer for the names on the row, see {@link #namesOnTheRows}: unknown past a procedure with
   *                       outputs called without a YIELD
   */
  private static ScopeWalk bindClause(final ClauseEntry entry, final Set<String> scope, final boolean namesOnTheRows) {
    return switch (entry.getType()) {
      case MATCH -> {
        final MatchClause match = entry.getTypedClause();
        if (match.hasPathPatterns())
          for (final PathPattern path : match.getPathPatterns())
            bindPattern(path, scope);
        yield ScopeWalk.NEXT;
      }
      case CREATE -> {
        final CreateClause create = entry.getTypedClause();
        if (create != null && !create.isEmpty())
          for (final PathPattern path : create.getPathPatterns())
            bindPattern(path, scope);
        yield ScopeWalk.NEXT;
      }
      case MERGE -> {
        final MergeClause merge = entry.getTypedClause();
        if (merge != null)
          bindPattern(merge.getPathPattern(), scope);
        yield ScopeWalk.NEXT;
      }
      case WITH -> {
        final WithClause with = entry.getTypedClause();
        boolean forwardsAll = false;
        final List<String> projected = new ArrayList<>(with.getItems().size());
        for (final ReturnClause.ReturnItem item : with.getItems())
          if (item.isStar())
            forwardsAll = true;
          else
            projected.add(item.getOutputName());
        if (!forwardsAll)
          scope.clear();
        for (final String name : projected)
          bind(name, scope);
        yield ScopeWalk.NEXT;
      }
      case UNWIND -> {
        bind(((UnwindClause) entry.getTypedClause()).getVariable(), scope);
        yield ScopeWalk.NEXT;
      }
      case LOAD_CSV -> {
        bind(((LoadCSVClause) entry.getTypedClause()).getVariable(), scope);
        yield ScopeWalk.NEXT;
      }
      case CALL -> {
        // An in-query CALL with no YIELD is a side-effect call: it binds nothing
        final CallClause call = entry.getTypedClause();
        if (!call.hasYield()) {
          final List<String> outputs = namesOnTheRows ? procedureOutputs(call) : List.of();
          yield outputs != null && outputs.isEmpty() ? ScopeWalk.NEXT : ScopeWalk.UNKNOWN;
        }
        final List<String> yielded = yieldedFields(call);
        if (yielded == null)
          yield ScopeWalk.UNKNOWN;
        for (final String name : yielded)
          bind(name, scope);
        yield ScopeWalk.NEXT;
      }
      case SUBQUERY -> {
        // What a CALL { } subquery returns joins the enclosing scope; a unit subquery (no RETURN) adds nothing. The branches of
        // a UNION body return the same columns, under the names of the first one. A RETURN * of the body is the scope at that RETURN,
        // walked the same way (issue #11571): the names the body imports are outer names already, so the walk does not need
        // to seed them, and the WITH that imports them clears and rebinds the body's scope as any WITH does
        final CypherStatement inner = ((SubqueryClause) entry.getTypedClause()).getInnerStatement();
        if (inner == null || inner.getReturnClause() == null)
          yield ScopeWalk.NEXT;
        final List<String> returned = namesOnTheRows ?
            namesOnTheRows(inner, inner.getReturnClause()) :
            returnedColumns(inner, inner.getReturnClause());
        if (returned == null)
          yield ScopeWalk.UNKNOWN;
        for (final String name : returned)
          bind(name, scope);
        yield ScopeWalk.NEXT;
      }
      // the FOREACH variable, and what its inner clauses bind, live and die inside the loop
      case SET, REMOVE, DELETE, FOREACH -> ScopeWalk.NEXT;
      case RETURN -> ScopeWalk.DONE;
      // FINISH answers no columns (declaredColumns refuses it first)
      case FINISH -> ScopeWalk.UNKNOWN;
    };
  }

  /** Binds the variables of a pattern: each element along the path, then the path. */
  private static void bindPattern(final PathPattern path, final Set<String> scope) {
    if (path == null)
      return;
    final List<NodePattern> nodes = path.getNodes();
    final List<RelationshipPattern> relationships = path.getRelationships();
    for (int i = 0; i < nodes.size(); i++) {
      bind(nodes.get(i).getVariable(), scope);
      if (i < relationships.size()) {
        final RelationshipPattern relationship = relationships.get(i);
        bind(relationship.getVariable(), scope);
        if (relationship instanceof QuantifiedPathPattern quantified)
          for (final String groupVariable : quantified.getGroupVariables())
            bind(groupVariable, scope);
      }
    }
    if (path.hasPathVariable())
      bind(path.getPathVariable(), scope);
  }

  private static void bind(final String variable, final Set<String> scope) {
    if (variable != null && !variable.isEmpty() && !InternalVariables.isInternal(variable))
      scope.add(variable);
  }
}
