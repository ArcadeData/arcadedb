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

import com.arcadedb.query.opencypher.ast.ArithmeticExpression;
import com.arcadedb.query.opencypher.ast.BooleanExpression;
import com.arcadedb.query.opencypher.ast.BooleanWrapperExpression;
import com.arcadedb.query.opencypher.ast.CallClause;
import com.arcadedb.query.opencypher.ast.CaseAlternative;
import com.arcadedb.query.opencypher.ast.CaseExpression;
import com.arcadedb.query.opencypher.ast.ClauseEntry;
import com.arcadedb.query.opencypher.ast.CollectExpression;
import com.arcadedb.query.opencypher.ast.ComparisonExpressionWrapper;
import com.arcadedb.query.opencypher.ast.CountExpression;
import com.arcadedb.query.opencypher.ast.CreateClause;
import com.arcadedb.query.opencypher.ast.CypherReferencedVariables;
import com.arcadedb.query.opencypher.ast.CypherStatement;
import com.arcadedb.query.opencypher.ast.DeleteClause;
import com.arcadedb.query.opencypher.ast.ExistsExpression;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.ForeachClause;
import com.arcadedb.query.opencypher.ast.FunctionCallExpression;
import com.arcadedb.query.opencypher.ast.ListComprehensionExpression;
import com.arcadedb.query.opencypher.ast.ListExpression;
import com.arcadedb.query.opencypher.ast.ListIndexExpression;
import com.arcadedb.query.opencypher.ast.ListPredicateExpression;
import com.arcadedb.query.opencypher.ast.ListSliceExpression;
import com.arcadedb.query.opencypher.ast.LiteralExpression;
import com.arcadedb.query.opencypher.ast.LoadCSVClause;
import com.arcadedb.query.opencypher.ast.MapExpression;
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
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Predicate;

/**
 * Tells whether a clause that deletes can delete a node that a read ahead of it has not come to: a {@code CALL { ... }} whose body does
 * (issue #16290), a FOREACH or a DELETE (issue #16295). It follows each name from the pattern that finds a node to the DELETE, through
 * the {@code WITH}, the lists and the nested bodies in between. The pattern can be a clause of the body, or be inside an expression of
 * any clause up to the one that deletes: a pattern comprehension, a {@code COLLECT { ... }}.
 * <p>
 * What a MATCH ahead of the clause binds is taken for the row's own, which has been read: {@code CALL (n) { DETACH DELETE n }} streams.
 * Where that is not so, because the MATCH can bind the node again, {@code EagerBarriers} decides. A node found any other way is weighed
 * by the labels it is found with, and one found with no label can be any node. The exception is a node reached from the row in a
 * subquery IN TRANSACTIONS: the barrier holds every row and fails past a limit, which would stop a purge in batches ({@code MATCH
 * (u:User) CALL (u) { MATCH (u)-[:POSTED]->(p) DETACH DELETE p, u } IN TRANSACTIONS}) for a conflict most of them do not have.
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
   * What a name is bound to.
   *
   * @param holds      what it can hold
   * @param fromTheRow whether it was reached from the row, or came with it
   * @param unlabelled whether it is a node that no pattern named a label of so far
   */
  private record Binding(Holds holds, boolean fromTheRow, boolean unlabelled) {
  }

  private static final Binding OF_THE_ROW = new Binding(Holds.NOTHING_IN_FLIGHT, true, false);

  private final Predicate<NodePattern> sharesNodesWithAMatch;
  private final Predicate<NodePattern> sharesNodesWithARead;
  private final boolean                inBatches;
  // Whether the walk is still in the clauses ahead of the one that deletes
  private       boolean                aheadOfTheDelete    = false;
  private       boolean                deletesNodeInFlight = false;

  /**
   * @param sharesNodesWithAMatch whether a node of the labels of a pattern can be one a MATCH in flight has not come to: what a node an
   *                              expression ahead of the clause found is weighed with
   * @param sharesNodesWithARead  the same for any read in flight, an expression among them: what a node the clause itself finds is
   *                              weighed with
   * @param inBatches             whether the clause is a subquery that runs IN TRANSACTIONS
   */
  SubqueryDeletionAnalyzer(final Predicate<NodePattern> sharesNodesWithAMatch, final Predicate<NodePattern> sharesNodesWithARead,
      final boolean inBatches) {
    this.sharesNodesWithAMatch = sharesNodesWithAMatch;
    this.sharesNodesWithARead = sharesNodesWithARead;
    this.inBatches = inBatches;
  }

  /**
   * @param clauses     the clauses of the statement
   * @param index       the one among them that deletes
   * @param seededNames the names bound ahead of the first clause, for the body of a subquery
   */
  boolean deletesNodeInFlight(final List<ClauseEntry> clauses, final int index, final Iterable<String> seededNames) {
    final Map<String, Binding> scope = new HashMap<>();
    bindToTheRow(seededNames, scope);
    aheadOfTheDelete = true;
    for (int i = 0; i < index; i++) {
      final ClauseEntry entry = clauses.get(i);
      if (entry.getType() == ClauseEntry.ClauseType.MATCH)
        bindMatched(entry.getTypedClause(), scope);
      else
        observeClauses(List.of(entry), scope);
      // a WITH that does not list a name seeded into a body leaves it readable
      if (entry.getType() == ClauseEntry.ClauseType.WITH)
        bindToTheRow(seededNames, scope);
    }
    aheadOfTheDelete = false;
    // what an earlier clause deletes was weighed when that clause was planned
    deletesNodeInFlight = false;
    observeClauses(List.of(clauses.get(index)), scope);
    return deletesNodeInFlight;
  }

  private static void bindToTheRow(final Iterable<String> names, final Map<String, Binding> scope) {
    for (final String name : names)
      scope.putIfAbsent(name, OF_THE_ROW);
  }

  /** Binds the names of a MATCH ahead of the clause that deletes. One an expression bound before stays what it was, or takes the label. */
  private void bindMatched(final MatchClause match, final Map<String, Binding> scope) {
    bindToTheRow(MatchSegment.variablesOf(List.of(match)), scope);
    bindFound(match.getPathPatterns(), scope);
    for (final PathPattern pattern : match.getPathPatterns())
      if (pattern.hasPathVariable())
        scope.put(pattern.getPathVariable(), OF_THE_ROW);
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

    final Map<String, Binding> returned = new HashMap<>();
    if (subquery.getInnerStatement() != null)
      observeBranches(subquery.getInnerStatement(), imports == null ? outer : null, imported, returned);
    outer.putAll(returned);
  }

  private void observeBranches(final CypherStatement body, final Map<String, Binding> importable, final Map<String, Binding> imported,
      final Map<String, Binding> returned) {
    if (body instanceof UnionStatement union)
      for (final CypherStatement branch : union.getLeafQueries())
        observeBody(branch, importable, imported, returned);
    else
      observeBody(body, importable, imported, returned);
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
      case LOAD_CSV -> scope.put(entry.<LoadCSVClause>getTypedClause().getVariable(), OF_THE_ROW);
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

  /** What an expression can answer: what the names it answers hold, and what the patterns in it find. */
  private Binding of(final Expression expression, final Map<String, Binding> scope) {
    return switch (expression) {
      case VariableExpression variable -> scope.getOrDefault(variable.getVariableName(), unknown());
      case PatternComprehensionExpression comprehension -> {
        final Map<String, Binding> inner = new HashMap<>(scope);
        final PathPattern pattern = comprehension.getPathPattern();
        final boolean fromTheRow = startsFromTheRow(pattern, inner);
        final Holds found = bindFound(pattern, fromTheRow, inner);
        if (comprehension.getPathVariable() != null) {
          Holds path = found;
          for (final NodePattern node : pattern.getNodes())
            if (node.getVariable() != null)
              path = worse(path, inner.get(node.getVariable()).holds());
          inner.put(comprehension.getPathVariable(), new Binding(path, fromTheRow, false));
        }
        yield of(comprehension.getMapExpression(), inner);
      }
      case CollectExpression collect when collect.getParsedSubquery() != null -> {
        final Map<String, Binding> returned = new HashMap<>();
        observeBranches(collect.getParsedSubquery(), null, scope, returned);
        yield returned.isEmpty() ? unknown() : any(returned.values());
      }
      case CaseExpression choice -> {
        Binding binding = choice.getElseExpression() != null ? of(choice.getElseExpression(), scope) : OF_THE_ROW;
        for (final CaseAlternative alternative : choice.getAlternatives())
          binding = either(binding, of(alternative.getThenExpression(), scope));
        yield binding;
      }
      case ListExpression list -> anyOf(list.getElements(), scope);
      case MapExpression map -> anyOf(map.getEntries().values(), scope);
      case ListIndexExpression element -> of(element.getListExpression(), scope);
      case ListSliceExpression slice -> of(slice.getListExpression(), scope);
      case ArithmeticExpression sum -> either(of(sum.getLeft(), scope), of(sum.getRight(), scope));
      case ListComprehensionExpression comprehension -> {
        final Binding element = of(comprehension.getListExpression(), scope);
        if (comprehension.getMapExpression() == null)
          yield element;
        final Map<String, Binding> inner = new HashMap<>(scope);
        inner.put(comprehension.getVariable(), element);
        yield of(comprehension.getMapExpression(), inner);
      }
      case FunctionCallExpression call -> of(call, scope);
      // a condition or a count hands on no node, whatever it reads
      case ExistsExpression exists -> OF_THE_ROW;
      case CountExpression count -> OF_THE_ROW;
      case BooleanWrapperExpression condition -> OF_THE_ROW;
      case ComparisonExpressionWrapper comparison -> OF_THE_ROW;
      case ListPredicateExpression predicate -> OF_THE_ROW;
      case LiteralExpression literal -> OF_THE_ROW;
      case null, default -> ofAnyOther(expression, scope);
    };
  }

  private Binding of(final FunctionCallExpression call, final Map<String, Binding> scope) {
    final String qualified = call.getFunctionName().toLowerCase(Locale.ROOT);
    final Binding arguments = anyOf(call.getArguments(), scope);
    // rel.endNode() and path.elements() are the functions of their last name
    return switch (qualified.substring(qualified.lastIndexOf('.') + 1)) {
      case "size", "length", "id", "elementid", "labels", "type", "count", "exists", "isempty" -> OF_THE_ROW;
      case "startnode", "endnode", "nodes", "elements" ->
        arguments.holds() == Holds.NOTHING_IN_FLIGHT ? arguments : new Binding(Holds.NODE_IN_FLIGHT, arguments.fromTheRow(), false);
      // the relationships of a path with such a node are relationships
      case "relationships" -> arguments.holds() == Holds.NODE_IN_FLIGHT ?
          new Binding(Holds.RELATIONSHIP_TO_IT, arguments.fromTheRow(), false) : arguments;
      default -> arguments;
    };
  }

  private Binding anyOf(final Collection<Expression> expressions, final Map<String, Binding> scope) {
    final List<Binding> bindings = new ArrayList<>(expressions.size());
    for (final Expression expression : expressions)
      bindings.add(of(expression, scope));
    return any(bindings);
  }

  private static Binding any(final Collection<Binding> bindings) {
    Binding binding = OF_THE_ROW;
    for (final Binding other : bindings)
      binding = either(binding, other);
    return binding;
  }

  /** An expression {@link #of(Expression, Map)} does not take apart: it can answer all that the names in it hold and its patterns find. */
  private Binding ofAnyOther(final Expression expression, final Map<String, Binding> scope) {
    if (expression == null)
      return unknown();
    final Finder finder = new Finder(scope);
    CypherExpressionWalker.walk(expression, finder);
    if (finder.found == Holds.NODE_IN_FLIGHT)
      return new Binding(Holds.NODE_IN_FLIGHT, false, false);
    final CypherReferencedVariables read = CypherReferencedVariables.of(expression);
    if (!read.isComplete())
      return unknown();
    Binding binding = new Binding(finder.found, true, false);
    for (final String name : read.getNames())
      if (scope.containsKey(name))
        binding = either(binding, scope.get(name));
    if (binding.holds() == Holds.RELATIONSHIP_TO_IT && finder.readsEnds)
      return new Binding(Holds.NODE_IN_FLIGHT, binding.fromTheRow(), false);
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
      final Holds holds = !labelled ? unlabelled : sharesNodes(node) ? Holds.NODE_IN_FLIGHT : Holds.NOTHING_IN_FLIGHT;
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
    if (pattern.hasPathVariable()) {
      Holds path = found;
      for (final Holds node : nodes)
        path = worse(path, node);
      scope.put(pattern.getPathVariable(), new Binding(path, fromTheRow, false));
    }
    return found;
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

  private boolean sharesNodes(final NodePattern node) {
    return (aheadOfTheDelete ? sharesNodesWithAMatch : sharesNodesWithARead).test(node);
  }

  /** What a name that says nothing of the node it holds is taken for. */
  private Binding unknown() {
    return new Binding(inBatches ? Holds.NOTHING_IN_FLIGHT : Holds.NODE_IN_FLIGHT, true, false);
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
