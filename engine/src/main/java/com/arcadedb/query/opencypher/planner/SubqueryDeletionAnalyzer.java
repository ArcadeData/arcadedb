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

import com.arcadedb.function.CypherFunctionRegistry;
import com.arcadedb.query.opencypher.ast.ArithmeticExpression;
import com.arcadedb.query.opencypher.ast.BooleanExpression;
import com.arcadedb.query.opencypher.ast.BooleanWrapperExpression;
import com.arcadedb.query.opencypher.ast.CallClause;
import com.arcadedb.query.opencypher.ast.CaseAlternative;
import com.arcadedb.query.opencypher.ast.CaseExpression;
import com.arcadedb.query.opencypher.ast.ClauseEntry;
import com.arcadedb.query.opencypher.ast.CollectExpression;
import com.arcadedb.query.opencypher.ast.CountExpression;
import com.arcadedb.query.opencypher.ast.CreateClause;
import com.arcadedb.query.opencypher.ast.CypherReferencedVariables;
import com.arcadedb.query.opencypher.ast.CypherStatement;
import com.arcadedb.query.opencypher.ast.DeleteClause;
import com.arcadedb.query.opencypher.ast.Direction;
import com.arcadedb.query.opencypher.ast.ExistsExpression;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.ForeachClause;
import com.arcadedb.query.opencypher.ast.FunctionCallExpression;
import com.arcadedb.query.opencypher.ast.LabelCheckExpression;
import com.arcadedb.query.opencypher.ast.ListComprehensionExpression;
import com.arcadedb.query.opencypher.ast.ListExpression;
import com.arcadedb.query.opencypher.ast.ListIndexExpression;
import com.arcadedb.query.opencypher.ast.ListSliceExpression;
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
import com.arcadedb.query.opencypher.ast.WhereClause;
import com.arcadedb.query.opencypher.ast.WithClause;
import com.arcadedb.query.opencypher.parser.CypherExpressionWalker;

import java.util.ArrayList;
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
  /**
   * What a name is bound to.
   *
   * @param inFlight   whether it can be a node a read may not have come to, or a list or a path with one
   * @param fromTheRow whether it was reached from the row, or came with it
   * @param unlabelled whether it can be, or have in it, a node that no pattern named a label of so far
   * @param start      what the start node of a relationship is, for a relationship or a list with one, or null. Deleting the relationship
   *                   deletes neither of its ends
   * @param end        what its end node is, null when {@code start} is
   */
  private record Binding(boolean inFlight, boolean fromTheRow, boolean unlabelled, Binding start, Binding end) {
    private Binding(final boolean inFlight, final boolean fromTheRow, final boolean unlabelled) {
      this(inFlight, fromTheRow, unlabelled, null, null);
    }

    private Binding startNode() {
      return start != null ? start : this;
    }

    private Binding endNode() {
      return end != null ? end : this;
    }

    private Binding or(final Binding other) {
      final boolean ends = start != null || other.start != null;
      return new Binding(inFlight || other.inFlight, fromTheRow && other.fromTheRow, unlabelled || other.unlabelled,
          ends ? startNode().or(other.startNode()) : null, ends ? endNode().or(other.endNode()) : null);
    }
  }

  private static final Binding OF_THE_ROW = new Binding(false, true, false);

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
    // a WITH that does not list a name seeded into a body leaves it readable
    final Map<String, Binding> seeded = new HashMap<>();
    bindToTheRow(seededNames, seeded);
    final Map<String, Binding> scope = new HashMap<>(seeded);
    aheadOfTheDelete = true;
    for (int i = 0; i < index; i++) {
      final ClauseEntry entry = clauses.get(i);
      if (entry.getType() == ClauseEntry.ClauseType.MATCH)
        bindMatched(entry.getTypedClause(), scope);
      else
        observeClauses(List.of(entry), scope, seeded);
    }
    aheadOfTheDelete = false;
    // what an earlier clause deletes was weighed when that clause was planned
    deletesNodeInFlight = false;
    observeClauses(List.of(clauses.get(index)), scope, seeded);
    return deletesNodeInFlight;
  }

  private static void bindToTheRow(final Iterable<String> names, final Map<String, Binding> scope) {
    for (final String name : names)
      scope.putIfAbsent(name, OF_THE_ROW);
  }

  /** Binds the names of a MATCH ahead of the clause that deletes. One an expression bound before stays what it was, or takes the label. */
  private void bindMatched(final MatchClause match, final Map<String, Binding> scope) {
    bindToTheRow(MatchSegment.variablesOf(List.of(match)), scope);
    observeMatch(match, scope);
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

    outer.putAll(returnedBy(subquery.getInnerStatement(), imports == null ? outer : null, imported, imports == null ? Map.of() : imported));
  }

  /**
   * Walks a body, each branch of a UNION on its own, and answers what the names it returns hold.
   *
   * @param importable the names a WITH that opens the body imports, or null when the subquery lists what it imports
   * @param kept       the names that a WITH of the body does not have to list: those a subquery lists are readable in all of it
   */
  private Map<String, Binding> returnedBy(final CypherStatement body, final Map<String, Binding> importable,
      final Map<String, Binding> imported, final Map<String, Binding> kept) {
    final Map<String, Binding> returned = new HashMap<>();
    if (body instanceof UnionStatement union)
      for (final CypherStatement branch : union.getLeafQueries())
        observeBody(branch, importable, imported, kept, returned);
    else if (body != null)
      observeBody(body, importable, imported, kept, returned);
    return returned;
  }

  private void observeBody(final CypherStatement body, final Map<String, Binding> importable, final Map<String, Binding> imported,
      final Map<String, Binding> kept, final Map<String, Binding> returned) {
    final List<ClauseEntry> clauses = body.getClausesInOrder();
    if (clauses == null || clauses.isEmpty()) {
      // a body that kept no clause order cannot be followed
      deletesNodeInFlight |= unknown().inFlight();
      return;
    }
    final boolean importingWith = importable != null && clauses.getFirst().getType() == ClauseEntry.ClauseType.WITH;
    final Map<String, Binding> scope = new HashMap<>(importingWith ? importable : imported);
    observeClauses(clauses, scope, kept);
    if (body.getReturnClause() != null)
      projected(body.getReturnClause().getReturnItems(), scope).forEach(
          (name, binding) -> returned.merge(name, binding, Binding::or));
  }

  private void observeClauses(final List<ClauseEntry> clauses, final Map<String, Binding> scope, final Map<String, Binding> kept) {
    for (final ClauseEntry entry : clauses)
      switch (entry.getType()) {
      case MATCH -> observeMatch(entry.getTypedClause(), scope);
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
        final WithClause with = entry.getTypedClause();
        final Map<String, Binding> projected = projected(with.getItems(), scope);
        scope.clear();
        scope.putAll(projected);
        kept.forEach(scope::putIfAbsent);
        bindLabelsOf(with.getWhereClause(), scope);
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
        observeClauses(foreach.getInnerClauses(), inner, kept);
      }
      case DELETE -> observeDelete(entry.getTypedClause(), scope);
      default -> {
      }
      }
  }

  private void observeMatch(final MatchClause match, final Map<String, Binding> scope) {
    bindFound(match.getPathPatterns(), scope);
    bindLabelsOf(match.getWhereClause(), scope);
  }

  private void observeDelete(final DeleteClause delete, final Map<String, Binding> scope) {
    if (delete.isEmpty())
      return;
    for (int i = 0; i < delete.getVariables().size(); i++) {
      final Expression target = delete.getExpressions() != null && i < delete.getExpressions().size() ? delete.getExpressions().get(i) : null;
      final Binding deleted = target != null ? of(target, scope) : scope.getOrDefault(delete.getVariables().get(i), unknown());
      if (deleted.inFlight())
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
    // these hand on what they project, pick or are given, whatever else a pattern in them finds on the way
    if (expression instanceof PatternComprehensionExpression comprehension)
      return ofComprehension(comprehension, scope);
    if (expression instanceof CollectExpression collect && collect.getParsedSubquery() != null)
      return ofCollect(collect.getParsedSubquery(), scope);
    if (expression instanceof ListIndexExpression element)
      return of(element.getListExpression(), scope);
    if (expression instanceof ListSliceExpression slice)
      return of(slice.getListExpression(), scope);
    if (expression instanceof ListExpression list)
      return ofAny(list.getElements(), scope);
    if (expression instanceof MapExpression map)
      return ofAny(map.getEntries().values(), scope);
    if (expression instanceof ArithmeticExpression sum)
      return of(sum.getLeft(), scope).or(of(sum.getRight(), scope));
    if (expression instanceof ListComprehensionExpression comprehension)
      return ofComprehension(comprehension, scope);
    if (expression instanceof CaseExpression choice)
      return ofCase(choice, scope);
    if (expression instanceof FunctionCallExpression call)
      return ofFunction(call, scope);

    final Finder finder = new Finder(scope);
    CypherExpressionWalker.walk(expression, finder);
    if (finder.found)
      return new Binding(true, false, true);
    final CypherReferencedVariables read = CypherReferencedVariables.of(expression);
    if (!read.isComplete())
      return unknown();
    Binding binding = new Binding(false, true, finder.findsNodes);
    for (final String name : read.getNames())
      if (scope.containsKey(name))
        binding = binding.or(scope.get(name));
    return finder.readsEnds ? binding.or(binding.startNode()).or(binding.endNode()) : binding;
  }

  private Binding ofAny(final Iterable<Expression> expressions, final Map<String, Binding> scope) {
    Binding binding = OF_THE_ROW;
    for (final Expression expression : expressions)
      binding = binding.or(of(expression, scope));
    return binding;
  }

  private Binding ofComprehension(final PatternComprehensionExpression comprehension, final Map<String, Binding> scope) {
    final Map<String, Binding> inner = new HashMap<>(scope);
    final PathPattern pattern = comprehension.getPathPattern();
    bindFound(pattern, comprehension.getPathVariable(), startsFromTheRow(pattern, scope), inner);
    if (comprehension.getWhereExpression() instanceof BooleanWrapperExpression where)
      bindLabelsOf(where.getBooleanExpression(), inner);
    return of(comprehension.getMapExpression(), inner);
  }

  private Binding ofComprehension(final ListComprehensionExpression comprehension, final Map<String, Binding> scope) {
    final Map<String, Binding> inner = new HashMap<>(scope);
    inner.put(comprehension.getVariable(), of(comprehension.getListExpression(), scope));
    if (comprehension.getWhereExpression() instanceof BooleanWrapperExpression where)
      bindLabelsOf(where.getBooleanExpression(), inner);
    return comprehension.getMapExpression() != null ?
        of(comprehension.getMapExpression(), inner) :
        inner.get(comprehension.getVariable());
  }

  /** A CASE hands on one of its results, and nothing its conditions read. */
  private Binding ofCase(final CaseExpression choice, final Map<String, Binding> scope) {
    Binding binding = choice.getElseExpression() != null ? of(choice.getElseExpression(), scope) : OF_THE_ROW;
    for (final CaseAlternative alternative : choice.getAlternatives())
      binding = binding.or(of(alternative.getThenExpression(), scope));
    return binding;
  }

  private Binding ofCollect(final CypherStatement body, final Map<String, Binding> scope) {
    final boolean deletesBefore = deletesNodeInFlight;
    Binding binding = OF_THE_ROW;
    for (final Binding returned : returnedBy(body, null, scope, Map.of()).values())
      binding = binding.or(returned);
    if (deletesNodeInFlight == deletesBefore)
      return binding;
    // the body cannot be followed: a COLLECT deletes nothing, but what it answers is not known
    deletesNodeInFlight = deletesBefore;
    return unknown();
  }

  /** A function answers what its arguments hold, except for those that go from a relationship or a path to its parts, or that find nodes. */
  private Binding ofFunction(final FunctionCallExpression call, final Map<String, Binding> scope) {
    final String name = call.getFunctionName().toLowerCase(Locale.ROOT);
    final String function = name.startsWith("apoc.") ? name.substring("apoc.".length()) : name;
    // one that runs a query, an SQL function or one of the user can answer a node it was not given
    if (function.startsWith("cypher.") || !CypherFunctionRegistry.isBuiltInOrUnregistered(name)
        || name.contains(".") && !CypherFunctionRegistry.hasFunction(name))
      return unknown();
    final Binding given = ofAny(call.getArguments(), scope);
    return switch (function) {
      case "startnode", "rel.startnode" -> given.startNode();
      case "endnode", "rel.endnode" -> given.endNode();
      case "nodes", "path.elements" -> given.startNode().or(given.endNode());
      case "relationships" -> given.start() != null ? given : new Binding(false, given.fromTheRow(), false, given, given);
      default -> given;
    };
  }

  private void bindLabelsOf(final WhereClause where, final Map<String, Binding> scope) {
    if (where != null)
      bindLabelsOf(where.getConditionExpression(), scope);
  }

  /** A condition can name the label of a node that the pattern left out: {@code WHERE o:A}. */
  private void bindLabelsOf(final BooleanExpression condition, final Map<String, Binding> scope) {
    for (final BooleanExpression conjunct : WhereClause.conjuncts(condition))
      if (conjunct instanceof LabelCheckExpression check && !check.hasDynamicLabels() && !check.getLabels().isEmpty()
          && check.getVariableExpression() instanceof VariableExpression variable) {
        final Binding bound = scope.get(variable.getVariableName());
        if (bound != null && bound.unlabelled())
          scope.put(variable.getVariableName(), new Binding(isInFlight(
              new NodePattern(variable.getVariableName(), check.getLabels(), null, Map.of(), null,
                  check.getOperator() == LabelCheckExpression.LabelOperator.OR, null)), bound.fromTheRow(), false));
      }
  }

  private boolean isInFlight(final NodePattern node) {
    return (aheadOfTheDelete ? sharesNodesWithAMatch : sharesNodesWithARead).test(node);
  }

  /**
   * Binds the names of patterns that find nodes. One that starts from a node of the row goes first: the others can start from what it
   * finds.
   */
  private boolean bindFound(final List<PathPattern> patterns, final Map<String, Binding> scope) {
    final List<PathPattern> remaining = new ArrayList<>(patterns);
    boolean found = false;
    while (!remaining.isEmpty()) {
      int next = 0;
      while (next < remaining.size() && !startsFromTheRow(remaining.get(next), scope))
        next++;
      final boolean fromTheRow = next < remaining.size();
      found |= bindFound(remaining.remove(fromTheRow ? next : 0), null, fromTheRow, scope);
    }
    return found;
  }

  /**
   * @param pathVariable the name of the path when the pattern does not carry it, or null
   *
   * @return whether the pattern finds a node in flight
   */
  private boolean bindFound(final PathPattern pattern, final String pathVariable, final boolean fromTheRow,
      final Map<String, Binding> scope) {
    final Binding anyNode = new Binding(!fromTheRow || !inBatches, fromTheRow, true);
    final List<Binding> nodes = new ArrayList<>(pattern.getNodes().size());
    boolean found = false;
    for (final NodePattern node : pattern.getNodes()) {
      final String name = node.getVariable();
      final Binding bound = name != null ? scope.get(name) : null;
      final boolean labelled = node.hasLabels() && !node.hasDynamicLabels();
      Binding binding = bound;
      // a later pattern can name the label of a node that the one that found it left out
      if (bound == null || bound.unlabelled() && labelled)
        binding = labelled ?
            new Binding(isInFlight(node), fromTheRow || bound != null && bound.fromTheRow(), false) :
            anyNode;
      if (name != null) {
        scope.put(name, binding);
        bindLabelsOf(node.getWhereExpression(), scope);
        binding = scope.get(name);
      }
      if (binding != bound)
        found |= binding.inFlight();
      nodes.add(binding);
    }
    for (int i = 0; i < pattern.getRelationships().size(); i++) {
      final RelationshipPattern relationship = pattern.getRelationships().get(i);
      final Binding left = nodes.get(i);
      final Binding right = i + 1 < nodes.size() ? nodes.get(i + 1) : anyNode;
      if (relationship instanceof QuantifiedPathPattern group) {
        if (group.getInnerPattern() != null)
          found |= bindFound(group.getInnerPattern(), null, fromTheRow, scope);
      } else if (relationship.isVariableLength())
        found |= anyNode.inFlight();
      if (relationship.getVariable() != null)
        scope.putIfAbsent(relationship.getVariable(), ofRelationship(relationship, left, right, anyNode, fromTheRow));
    }
    final String pathName = pattern.hasPathVariable() ? pattern.getPathVariable() : pathVariable;
    if (pathName != null) {
      Binding path = new Binding(found, fromTheRow, false);
      for (final Binding node : nodes)
        path = path.or(node);
      scope.put(pathName, path);
    }
    return found;
  }

  private static Binding ofRelationship(final RelationshipPattern relationship, final Binding left, final Binding right,
      final Binding between, final boolean fromTheRow) {
    final boolean chain = relationship.isVariableLength() || relationship instanceof QuantifiedPathPattern;
    // written without a direction, or one of a chain, it can start at either
    if (chain || relationship.getDirection() != Direction.OUT && relationship.getDirection() != Direction.IN) {
      final Binding any = chain ? left.or(right).or(between) : left.or(right);
      return new Binding(false, fromTheRow, false, any, any);
    }
    final boolean out = relationship.getDirection() == Direction.OUT;
    return new Binding(false, fromTheRow, false, out ? left : right, out ? right : left);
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
      Binding path = OF_THE_ROW;
      for (final NodePattern node : pattern.getNodes())
        if (node.getVariable() != null) {
          final Binding referenced = scope.putIfAbsent(node.getVariable(), OF_THE_ROW);
          if (referenced != null)
            path = path.or(referenced);
        }
      for (final RelationshipPattern relationship : pattern.getRelationships())
        if (relationship.getVariable() != null)
          scope.putIfAbsent(relationship.getVariable(), OF_THE_ROW);
      if (pattern.hasPathVariable())
        scope.put(pattern.getPathVariable(), path);
    }
  }

  /** What a name that says nothing of the node it holds is taken for. */
  private Binding unknown() {
    return new Binding(!inBatches, true, true);
  }

  /**
   * Collects what the patterns inside an expression find, for one that is not followed to what it hands on (a reduce). A pattern
   * that is only tested or counted (a predicate, an {@code EXISTS}, a {@code COUNT}) hands on no node.
   */
  private final class Finder implements CypherExpressionWalker.Visitor {
    private final Map<String, Binding> scope;
    private       boolean              found         = false;
    private       boolean              readsEnds     = false;
    // Whether a pattern in it finds nodes, whatever they are
    private       boolean              findsNodes    = false;
    private       boolean              onlyTested    = false;
    private       PathPattern          testedPattern = null;

    private Finder(final Map<String, Binding> scope) {
      this.scope = scope;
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
      if (pattern != testedPattern) {
        // on its own: what it binds is bound in its comprehension only
        found |= bindFound(List.of(pattern), new HashMap<>(scope));
        findsNodes = true;
      }
    }
  }
}
