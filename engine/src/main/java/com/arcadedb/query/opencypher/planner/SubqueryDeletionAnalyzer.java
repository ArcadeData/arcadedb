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
package com.arcadedb.query.opencypher.planner;

import com.arcadedb.query.opencypher.ast.BooleanExpression;
import com.arcadedb.query.opencypher.ast.CallClause;
import com.arcadedb.query.opencypher.ast.ClauseEntry;
import com.arcadedb.query.opencypher.ast.CollectExpression;
import com.arcadedb.query.opencypher.ast.CountExpression;
import com.arcadedb.query.opencypher.ast.CreateClause;
import com.arcadedb.query.opencypher.ast.CypherReferencedVariables;
import com.arcadedb.query.opencypher.ast.CypherStatement;
import com.arcadedb.query.opencypher.ast.DeleteClause;
import com.arcadedb.query.opencypher.ast.ExistsExpression;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.ForeachClause;
import com.arcadedb.query.opencypher.ast.FunctionCallExpression;
import com.arcadedb.query.opencypher.ast.ListIndexExpression;
import com.arcadedb.query.opencypher.ast.MatchClause;
import com.arcadedb.query.opencypher.ast.MergeClause;
import com.arcadedb.query.opencypher.ast.NodePattern;
import com.arcadedb.query.opencypher.ast.PathPattern;
import com.arcadedb.query.opencypher.ast.PatternComprehensionExpression;
import com.arcadedb.query.opencypher.ast.PatternPredicateExpression;
import com.arcadedb.query.opencypher.ast.QuantifiedPathPattern;
import com.arcadedb.query.opencypher.ast.RelationshipPattern;
import com.arcadedb.query.opencypher.ast.ReturnClause;
import com.arcadedb.query.opencypher.ast.SubqueryClause;
import com.arcadedb.query.opencypher.ast.UnionStatement;
import com.arcadedb.query.opencypher.ast.UnwindClause;
import com.arcadedb.query.opencypher.ast.VariableExpression;
import com.arcadedb.query.opencypher.ast.WithClause;
import com.arcadedb.query.opencypher.parser.CypherExpressionWalker;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Predicate;

/**
 * Tells whether the body of a {@code CALL { ... }} can delete a node that a read ahead of the subquery has not come to (issue #16290).
 * It follows each name of the body from the pattern that finds a node to the DELETE, through the {@code WITH}, the lists and the
 * nested bodies in between.
 * <p>
 * What the body imports is taken for the row's own, which has been read: {@code CALL (n) { DETACH DELETE n }} streams. A node the
 * body finds is weighed by the labels it is found with, and one it finds with no label can be any node. The exception is a node it
 * reaches from the row in a subquery IN TRANSACTIONS: the barrier holds every row and fails past a limit, which would stop a purge in
 * batches ({@code MATCH (u:User) CALL (u) { MATCH (u)-[:POSTED]->(p) DETACH DELETE p, u } IN TRANSACTIONS}) for a conflict most of
 * them do not have.
 */
final class SubqueryDeletionAnalyzer {
  /** What a name can hold. */
  private enum Holds {
    /** Nothing a read has still to come to: the row's own node, one of another type, a relationship, a value. */
    NOTHING_IN_FLIGHT,
    /** A relationship with such a node at one of its ends: deleting it deletes no node, {@code endNode(r)} is one. */
    RELATIONSHIP_TO_IT,
    /** A node a read may not have come to, or a list or a path with one. */
    NODE_IN_FLIGHT
  }

  /**
   * What a name of the body is bound to.
   *
   * @param holds      what it can hold
   * @param fromTheRow whether it was reached from the row, or came with it
   * @param unlabelled whether it can be, or have in it, a node that no pattern named a label of so far
   */
  private record Binding(Holds holds, boolean fromTheRow, boolean unlabelled) {
  }

  private static final Binding OF_THE_ROW = new Binding(Holds.NOTHING_IN_FLIGHT, true, false);

  private final Predicate<NodePattern> sharesNodesWithARead;
  private final boolean                inBatches;
  private       boolean                deletesNodeInFlight = false;

  /**
   * @param sharesNodesWithARead whether a node of the labels of a pattern can be one a read in flight has not come to
   * @param inBatches            whether the subquery runs IN TRANSACTIONS
   */
  SubqueryDeletionAnalyzer(final Predicate<NodePattern> sharesNodesWithARead, final boolean inBatches) {
    this.sharesNodesWithARead = sharesNodesWithARead;
    this.inBatches = inBatches;
  }

  /** @param boundVariables the names bound ahead of the subquery */
  boolean deletesNodeInFlight(final SubqueryClause subquery, final Iterable<String> boundVariables) {
    final Map<String, Binding> outer = new HashMap<>();
    for (final String name : boundVariables)
      outer.put(name, OF_THE_ROW);
    observeSubquery(subquery, outer);
    return deletesNodeInFlight;
  }

  /** Walks the body of a subquery and adds the names it returns to {@code outer}. */
  private void observeSubquery(final SubqueryClause subquery, final Map<String, Binding> outer) {
    final List<String> imports = subquery.getScopeVariables();
    final Map<String, Binding> imported = new HashMap<>();
    if (imports != null)
      for (final String name : imports)
        if ("*".equals(name))
          imported.putAll(outer);
        else
          imported.put(name, outer.getOrDefault(name, OF_THE_ROW));

    outer.putAll(returnedBy(subquery.getInnerStatement(), imports == null ? outer : null, imported));
  }

  /** Walks a statement, each branch of a UNION on its own, and answers what the names it returns hold. */
  private Map<String, Binding> returnedBy(final CypherStatement body, final Map<String, Binding> importable,
      final Map<String, Binding> imported) {
    final Map<String, Binding> returned = new HashMap<>();
    if (body instanceof UnionStatement union)
      for (final CypherStatement branch : union.getLeafQueries())
        observeBody(branch, importable, imported, returned);
    else if (body != null)
      observeBody(body, importable, imported, returned);
    return returned;
  }

  /** @param importable the names a WITH that opens the body imports, or null when the subquery lists what it imports */
  private void observeBody(final CypherStatement body, final Map<String, Binding> importable, final Map<String, Binding> imported,
      final Map<String, Binding> returned) {
    final List<ClauseEntry> clauses = body.getClausesInOrder();
    if (clauses == null || clauses.isEmpty()) {
      // a body that kept no clause order cannot be followed
      deletesNodeInFlight |= unknown().holds() == Holds.NODE_IN_FLIGHT;
      return;
    }
    final boolean importingWith = importable != null && clauses.getFirst().getType() == ClauseEntry.ClauseType.WITH;
    final Map<String, Binding> scope = new HashMap<>(importingWith ? importable : imported);
    observeClauses(clauses, scope);
    if (body.getReturnClause() != null)
      projected(body.getReturnClause().getReturnItems(), scope).forEach(
          (name, binding) -> returned.merge(name, binding, SubqueryDeletionAnalyzer::either));
  }

  private void observeClauses(final List<ClauseEntry> clauses, final Map<String, Binding> scope) {
    for (final ClauseEntry entry : clauses)
      switch (entry.getType()) {
      case MATCH -> bindFound(entry.<MatchClause>getTypedClause().getPathPatterns(), scope);
      case MERGE -> {
        final PathPattern merged = entry.<MergeClause>getTypedClause().getPathPattern();
        if (merged != null)
          bindFound(List.of(merged), scope);
      }
      case CREATE -> bindCreated(entry.getTypedClause(), scope);
      case UNWIND -> {
        final UnwindClause unwind = entry.getTypedClause();
        scope.put(unwind.getVariable(), of(unwind.getListExpression(), scope));
      }
      case WITH -> {
        final Map<String, Binding> projected = projected(entry.<WithClause>getTypedClause().getItems(), scope);
        scope.clear();
        scope.putAll(projected);
      }
      case CALL -> {
        final CallClause call = entry.getTypedClause();
        if (call.isYieldAll())
          scope.clear();
        else if (call.hasYield())
          for (final CallClause.YieldItem item : call.getYieldItems())
            scope.put(item.getOutputName(), unknown());
      }
      case SUBQUERY -> observeSubquery(entry.getTypedClause(), scope);
      case FOREACH -> {
        final ForeachClause foreach = entry.getTypedClause();
        final Map<String, Binding> inner = new HashMap<>(scope);
        inner.put(foreach.getVariable(), of(foreach.getListExpression(), scope));
        observeClauses(foreach.getInnerClauses(), inner);
      }
      case DELETE -> observeDelete(entry.getTypedClause(), scope);
      default -> {
      }
      }
  }

  private void observeDelete(final DeleteClause delete, final Map<String, Binding> scope) {
    if (delete.isEmpty())
      return;
    for (int i = 0; i < delete.getVariables().size(); i++) {
      final Expression target = delete.getExpressions() != null && i < delete.getExpressions().size() ? delete.getExpressions().get(i) : null;
      final Binding deleted = target != null ? of(target, scope) : scope.getOrDefault(delete.getVariables().get(i), unknown());
      if (deleted.holds() == Holds.NODE_IN_FLIGHT)
        deletesNodeInFlight = true;
    }
  }

  private Map<String, Binding> projected(final List<ReturnClause.ReturnItem> items, final Map<String, Binding> scope) {
    final Map<String, Binding> result = new HashMap<>();
    for (final ReturnClause.ReturnItem item : items)
      if (item.isStar())
        result.putAll(scope);
    for (final ReturnClause.ReturnItem item : items)
      if (!item.isStar())
        result.put(item.getOutputName(), of(item.getExpression(), scope));
    return result;
  }

  /** What an expression can answer: what the names it reads hold, and what the patterns in it find. */
  private Binding of(final Expression expression, final Map<String, Binding> scope) {
    if (expression instanceof VariableExpression variable)
      return scope.getOrDefault(variable.getVariableName(), unknown());

    // these hand on what they project or pick, whatever else is found on the way
    if (expression instanceof PatternComprehensionExpression comprehension) {
      final Map<String, Binding> inner = new HashMap<>(scope);
      final PathPattern pattern = comprehension.getPathPattern();
      final Holds found = bindFound(List.of(pattern), inner);
      if (comprehension.getPathVariable() != null)
        bindPath(comprehension.getPathVariable(), pattern, found, startsFromTheRow(pattern, scope), inner);
      return of(comprehension.getMapExpression(), inner);
    }
    if (expression instanceof ListIndexExpression element)
      return of(element.getListExpression(), scope);
    if (expression instanceof CollectExpression collect && collect.getParsedSubquery() != null) {
      Binding binding = OF_THE_ROW;
      for (final Binding returned : returnedBy(collect.getParsedSubquery(), null, scope).values())
        binding = either(binding, returned);
      return binding;
    }

    final Finder finder = new Finder(scope);
    CypherExpressionWalker.walk(expression, finder);
    if (finder.found == Holds.NODE_IN_FLIGHT)
      return new Binding(Holds.NODE_IN_FLIGHT, false, true);
    final CypherReferencedVariables read = CypherReferencedVariables.of(expression);
    if (!read.isComplete())
      return unknown();
    Binding binding = new Binding(finder.found, true, finder.readsEnds);
    for (final String name : read.getNames())
      if (scope.containsKey(name))
        binding = either(binding, scope.get(name));
    if (binding.holds() == Holds.RELATIONSHIP_TO_IT && finder.readsEnds)
      return new Binding(Holds.NODE_IN_FLIGHT, binding.fromTheRow(), true);
    // the relationships of a path with such a node are relationships
    if (binding.holds() == Holds.NODE_IN_FLIGHT && expression instanceof FunctionCallExpression call
        && "relationships".equalsIgnoreCase(call.getFunctionName()))
      return new Binding(Holds.RELATIONSHIP_TO_IT, binding.fromTheRow(), false);
    return binding;
  }

  /**
   * Binds the names of patterns that find nodes. One that starts from a node of the row goes first: the others can start from what it
   * finds.
   */
  private Holds bindFound(final List<PathPattern> patterns, final Map<String, Binding> scope) {
    final List<PathPattern> remaining = new ArrayList<>(patterns);
    Holds found = Holds.NOTHING_IN_FLIGHT;
    while (!remaining.isEmpty()) {
      int next = 0;
      while (next < remaining.size() && !startsFromTheRow(remaining.get(next), scope))
        next++;
      final boolean fromTheRow = next < remaining.size();
      found = worse(found, bindFound(remaining.remove(fromTheRow ? next : 0), fromTheRow, scope));
    }
    return found;
  }

  private Holds bindFound(final PathPattern pattern, final boolean fromTheRow, final Map<String, Binding> scope) {
    final Holds unlabelled = fromTheRow ? unknown().holds() : Holds.NODE_IN_FLIGHT;
    final List<Holds> nodes = new ArrayList<>(pattern.getNodes().size());
    Holds found = Holds.NOTHING_IN_FLIGHT;
    for (final NodePattern node : pattern.getNodes()) {
      final Binding bound = node.getVariable() != null ? scope.get(node.getVariable()) : null;
      final boolean labelled = node.hasLabels() && !node.hasDynamicLabels();
      // a later pattern can name the label of a node that the one that found it left out
      if (bound != null && !(bound.unlabelled() && labelled)) {
        nodes.add(bound.holds());
        continue;
      }
      final Holds holds = !labelled ? unlabelled : sharesNodesWithARead.test(node) ? Holds.NODE_IN_FLIGHT : Holds.NOTHING_IN_FLIGHT;
      found = worse(found, holds);
      nodes.add(holds);
      if (node.getVariable() != null)
        scope.put(node.getVariable(), new Binding(holds, fromTheRow || bound != null && bound.fromTheRow(), !labelled));
    }
    for (int i = 0; i < pattern.getRelationships().size(); i++) {
      final RelationshipPattern relationship = pattern.getRelationships().get(i);
      Holds ends = i + 1 < nodes.size() ? worse(nodes.get(i), nodes.get(i + 1)) : unlabelled;
      if (relationship instanceof QuantifiedPathPattern group) {
        if (group.getInnerPattern() != null)
          found = worse(found, bindFound(group.getInnerPattern(), fromTheRow, scope));
      } else if (relationship.isVariableLength())
        ends = worse(ends, unlabelled);
      if (relationship.getVariable() != null)
        scope.putIfAbsent(relationship.getVariable(),
            new Binding(ends == Holds.NODE_IN_FLIGHT ? Holds.RELATIONSHIP_TO_IT : ends, fromTheRow, false));
      found = worse(found, ends);
    }
    if (pattern.hasPathVariable())
      bindPath(pattern.getPathVariable(), pattern, found, fromTheRow, scope);
    return found;
  }

  /** @param found what the pattern found, next to the nodes bound before it */
  private static void bindPath(final String name, final PathPattern pattern, final Holds found, final boolean fromTheRow,
      final Map<String, Binding> scope) {
    Holds path = found;
    for (final NodePattern node : pattern.getNodes())
      if (node.getVariable() != null)
        path = worse(path, scope.get(node.getVariable()).holds());
    scope.put(name, new Binding(path, fromTheRow, false));
  }

  private static boolean startsFromTheRow(final PathPattern pattern, final Map<String, Binding> scope) {
    for (final NodePattern node : pattern.getNodes()) {
      final Binding bound = node.getVariable() != null ? scope.get(node.getVariable()) : null;
      if (bound != null && bound.fromTheRow())
        return true;
    }
    return false;
  }

  private static void bindCreated(final CreateClause create, final Map<String, Binding> scope) {
    if (create.getPathPatterns() == null)
      return;
    for (final PathPattern pattern : create.getPathPatterns()) {
      Holds path = Holds.NOTHING_IN_FLIGHT;
      for (final NodePattern node : pattern.getNodes())
        if (node.getVariable() != null) {
          final Binding referenced = scope.putIfAbsent(node.getVariable(), OF_THE_ROW);
          if (referenced != null)
            path = worse(path, referenced.holds());
        }
      for (final RelationshipPattern relationship : pattern.getRelationships())
        if (relationship.getVariable() != null)
          scope.putIfAbsent(relationship.getVariable(), OF_THE_ROW);
      if (pattern.hasPathVariable())
        scope.put(pattern.getPathVariable(), new Binding(path, true, false));
    }
  }

  /** What a name that says nothing of the node it holds is taken for. */
  private Binding unknown() {
    return new Binding(inBatches ? Holds.NOTHING_IN_FLIGHT : Holds.NODE_IN_FLIGHT, true, true);
  }

  private static Binding either(final Binding one, final Binding other) {
    return new Binding(worse(one.holds(), other.holds()), one.fromTheRow() && other.fromTheRow(),
        one.unlabelled() || other.unlabelled());
  }

  private static Holds worse(final Holds one, final Holds other) {
    return one.compareTo(other) >= 0 ? one : other;
  }

  /**
   * Collects what the patterns inside an expression find: a pattern comprehension, a {@code COLLECT { ... }}. A pattern that is only
   * tested or counted (a predicate, an {@code EXISTS}, a {@code COUNT}) hands on no node.
   */
  private final class Finder implements CypherExpressionWalker.Visitor {
    private final Map<String, Binding> scope;
    private       Holds                found         = Holds.NOTHING_IN_FLIGHT;
    private       boolean              readsEnds     = false;
    private       boolean              onlyTested    = false;
    private       PathPattern          testedPattern = null;

    private Finder(final Map<String, Binding> scope) {
      this.scope = new HashMap<>(scope);
    }

    @Override
    public void visit(final Expression expression) {
      // the walk enters the body of the subquery expression right after this call
      onlyTested = expression instanceof ExistsExpression || expression instanceof CountExpression;
      if (expression instanceof FunctionCallExpression call)
        switch (call.getFunctionName().toLowerCase(Locale.ROOT)) {
        case "startnode", "endnode", "nodes" -> readsEnds = true;
        default -> {
        }
        }
    }

    @Override
    public CypherExpressionWalker.Visitor forNestedStatement(final CypherStatement statement) {
      return onlyTested ? null : this;
    }

    @Override
    public void visitPredicate(final BooleanExpression predicate) {
      if (predicate instanceof PatternPredicateExpression tested)
        testedPattern = tested.getPathPattern();
    }

    @Override
    public void visitPattern(final PathPattern pattern) {
      if (pattern != testedPattern)
        found = worse(found, bindFound(List.of(pattern), scope));
    }
  }
}
