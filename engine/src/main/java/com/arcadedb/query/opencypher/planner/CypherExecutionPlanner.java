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

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.opencypher.ast.*;
import com.arcadedb.query.opencypher.executor.CypherExecutionPlan;
import com.arcadedb.query.opencypher.executor.ExpressionEvaluator;
import com.arcadedb.query.opencypher.executor.RowIndependentValues;
import com.arcadedb.query.opencypher.executor.steps.MatchNodeStep;
import com.arcadedb.query.opencypher.optimizer.CypherOptimizer;
import com.arcadedb.query.opencypher.optimizer.OptimizerDecline;
import com.arcadedb.query.opencypher.optimizer.plan.PhysicalPlan;
import com.arcadedb.query.opencypher.query.WithoutKeyIndexes;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.VertexType;
import com.arcadedb.security.SecurityHelper;

import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Creates optimized execution plans for Cypher statements.
 * Analyzes the query and determines the best execution strategy.
 *
 * @author Luca Garulli (l.garulli--(at)--arcadedata.com)
 */
public class CypherExecutionPlanner {
  private static final Set<ClauseEntry.ClauseType> MUTATING_CLAUSES = EnumSet.of(
      ClauseEntry.ClauseType.DELETE,
      ClauseEntry.ClauseType.SET,
      ClauseEntry.ClauseType.REMOVE,
      ClauseEntry.ClauseType.CREATE,
      ClauseEntry.ClauseType.MERGE
  );

  private final DatabaseInternal    database;
  private final CypherStatement     statement;
  private final Map<String, Object> parameters;
  private final ExpressionEvaluator expressionEvaluator;
  private final String              queryText;
  /** Why the optimizer had no plan, for the {@link CypherPlanningObserver}; null after a plan or when optimize() is overridden. */
  private       OptimizerDecline decline;
  /**
   * False for a branch of a UNION another branch of which writes: no hop of it is planned over a Graph Analytical View (#15961), and
   * the steps of its plan take no node from one when they run (#15997).
   */
  private       boolean          readsViews = true;

  public CypherExecutionPlanner(final DatabaseInternal database, final CypherStatement statement,
                                final Map<String, Object> parameters, final ExpressionEvaluator expressionEvaluator) {
    this(database, statement, parameters, expressionEvaluator, null);
  }

  /**
   * @param queryText the query as {@link OptimizerFailures} reports it, null when the caller has none
   */
  public CypherExecutionPlanner(final DatabaseInternal database, final CypherStatement statement,
                                final Map<String, Object> parameters, final ExpressionEvaluator expressionEvaluator,
                                final String queryText) {
    this.database = database;
    this.statement = statement;
    this.parameters = parameters;
    this.expressionEvaluator = expressionEvaluator;
    this.queryText = queryText;
  }

  /**
   * Creates an execution plan for the Cypher statement.
   * Phase 4: Uses Cost-Based Query Optimizer for applicable queries.
   *
   * @param configuration context configuration
   * @return execution plan
   */
  public CypherExecutionPlan createExecutionPlan(final ContextConfiguration configuration) {
    // A pattern naming a time-series type would match nothing and answer as if the series held no samples (issue #10440).
    // Walked once over the whole statement, UNION branches and subquery bodies included
    TimeSeriesPatternGuard.check(database.getSchema(), statement);
    // As one a parameter names is refused, here and not as a failure of the optimizer
    KnownLabels.of(database, statement, parameters);
    // The types the statement reads are asked for here, once for both paths, and not where each of them opens a scan
    final boolean userBound = SecurityHelper.currentUser(database) != null;
    final String[] readTypes = userBound ? ReadPatternTypes.of(statement) : null;
    if (userBound)
      ReadPatternTypes.checkReadable(database, readTypes);

    final CypherExecutionPlan plan = buildExecutionPlan(configuration);
    // A physical plan may be reused by another user, who is asked for the same types
    if (plan.getPhysicalPlan() != null)
      plan.getPhysicalPlan().setReadTypes(userBound ? readTypes : ReadPatternTypes.of(statement));
    return plan;
  }

  private CypherExecutionPlan buildExecutionPlan(final ContextConfiguration configuration) {
    // Handle UNION statements specially
    if (statement instanceof UnionStatement) {
      return createUnionExecutionPlan((UnionStatement) statement, configuration);
    }

    PhysicalPlan physicalPlan = null;
    Exception optimizerFailure = null;

    // Use optimizer for applicable queries
    // Currently: Simple MATCH queries with basic patterns
    // Future: Expand to more complex queries
    final LegacyRoute route = legacyRoute();
    final CypherPlanningObserver observer = CypherPlanningObserver.installed();
    if (plansBySegments(route))
      // Each run of MATCH clauses of a statement with a MATCH, or a write, after another clause is planned on its own (#15769, #15799):
      // the plan holds one per run the optimizer plans, the others keep their steps. No fallback: a failure of the optimizer on a run
      // it owns is the answer to the statement
      physicalPlan = optimizeSegments(MatchSegment.of(statement), observer);
    else if (route == null) {
      try {
        physicalPlan = optimize();
      } catch (final SecurityException e) {
        // the user may not read what the plan needs: the answer to the statement, not a failure of the optimizer
        throw e;
      } catch (final RuntimeException e) {
        if (GlobalConfiguration.OPENCYPHER_OPTIMIZER_STRICT.getValueAsBoolean())
          throw e;
        // The step pipeline answers the query all the same, but a bug of the optimizer must not go unseen (issue #15585)
        OptimizerFailures.record(e, queryText);
        optimizerFailure = e;
      }
    }

    // A statement planned by its runs of MATCH clauses has no route of its own once one of them is planned: the observer heard the
    // route of each run
    if (observer != null)
      observer.routed(database, statement, parameters, queryText, physicalPlan == null ? route : null,
          physicalPlan == null ? decline : null, optimizerFailure != null, physicalPlan);

    return new CypherExecutionPlan(database, statement, parameters, configuration, physicalPlan, expressionEvaluator,
        optimizerFailure).withBodyPlanner(bodyPlanner()).withViewNodes(readsViews);
  }

  /** Who plans the subquery bodies of the statement as it runs. A test overrides it to keep them on the steps, or to count them. */
  protected SubqueryBodyPlanner bodyPlanner() {
    return queryText != null ? SubqueryBodyPlanner.DEFAULT : SubqueryBodyPlanner.UNCACHED;
  }

  /**
   * The plan of the statement as the body of a subquery that starts from a row holding {@code seedNames} (#15593): one per run of
   * MATCH clauses the optimizer plans, none for a run that keeps its steps, so it may hold no plan at all. As for the runs of a
   * statement, what the optimizer throws is the answer to the statement.
   *
   * @param seedsGlobal see {@link MatchSegment#ofBody}
   * @param readsViews  whether a hop of it may be planned over a Graph Analytical View
   */
  PhysicalPlan planAsBody(final Set<String> seedNames, final boolean seedsGlobal, final boolean readsViews) {
    this.readsViews = readsViews;
    final PhysicalPlan plan = optimizeSegments(MatchSegment.ofBody(statement, seedNames, seedsGlobal),
        CypherPlanningObserver.installed());
    return plan != null ? plan : PhysicalPlan.ofSegments(Map.of());
  }

  /**
   * Whether the statement is planned by its runs of MATCH clauses (#15769, #15799): the gate refused it for the order of its
   * clauses, a MATCH after another clause, a write after one that makes rows, a CALL or a FOREACH, several MERGE (#15593). A statement
   * refused for the shape of one of its clauses keeps its steps, every run of it. One the gate lets through is planned by its runs too
   * when its MATCH clauses are more than one run ({@link MatchSegment#lastClauseOf}), and when the parts of its pattern are to be joined
   * one after the other ({@link #joinsItsPartsInOrder}), which only a run does.
   */
  private boolean plansBySegments(final LegacyRoute route) {
    return route == LegacyRoute.MATCH_AFTER_NON_MATCH || route == LegacyRoute.WRITE_AFTER_ROW_SOURCE
        || route == LegacyRoute.CALL_OR_FOREACH || route == LegacyRoute.SEVERAL_MERGES_OR_MERGE_WITH_DELETE
        || (route == null && (MatchSegment.splitsARun(statement.getClausesInOrder())
        || joinsItsPartsInOrder(statement.getMatchClauses(), database)));
  }

  /**
   * Whether the parts of the pattern are joined one after the other, which only a run does: a quantified group reads another of them,
   * whose names prune its walk then, a shortest path is searched for between their nodes, a filter compares one with a named path of
   * another, which finds its nodes by the path then, or the few rows of one are the keys of an index on the other (#15593).
   */
  public static boolean joinsItsPartsInOrder(final List<MatchClause> matches, final DatabaseInternal database) {
    return ShortestPathOrder.hasShortestPath(matches) || aGroupReadsAnotherPart(matches)
        || matches != null && (MatchSegment.joinsOnAPath(matches) || anEarlierPartGivesTheKeyOf(matches, database));
  }

  /**
   * Whether a pattern an index finds by a value of the statement gives the key of an index on a node of a pattern written after it, which
   * has relationships and which no node joins to it. Planned apart, the later one would be read whole to be joined.
   */
  private static boolean anEarlierPartGivesTheKeyOf(final List<MatchClause> matches, final DatabaseInternal database) {
    final List<PathPattern> patterns = new ArrayList<>();
    final Map<String, String> labels = new HashMap<>();
    for (final MatchClause match : matches)
      for (final PathPattern pattern : patternsOf(match)) {
        patterns.add(pattern);
        for (final NodePattern node : pattern.getNodes())
          if (node.getVariable() != null && node.getLabels() != null && node.getLabels().size() == 1 && !node.hasDynamicLabels())
            labels.putIfAbsent(node.getVariable(), node.getFirstLabel());
      }
    if (patterns.size() < 2 || labels.isEmpty() || patterns.stream().skip(1).allMatch(PathPattern::isSingleNode))
      return false;

    // By the variable of a node an index can find, the names each value it is found by reads: none for a value of the statement
    final Map<String, List<Set<String>>> sought = new HashMap<>();
    for (final MatchClause match : matches) {
      for (final PathPattern pattern : patternsOf(match))
        for (final NodePattern node : pattern.getNodes())
          if (node.getVariable() != null && node.hasProperties())
            for (final Map.Entry<String, Object> entry : node.getProperties().entrySet())
              addSought(sought, node.getVariable(), entry.getKey(), entry.getValue(), labels, database);
      if (match.getWhereClause() != null && match.getWhereClause().getConditionExpression() != null)
        for (BooleanExpression conjunct : WhereClause.conjuncts(match.getWhereClause().getConditionExpression())) {
          while (conjunct instanceof BooleanWrapperExpression wrapper)
            conjunct = wrapper.getBooleanExpression();
          if (conjunct instanceof ComparisonExpression equality && equality.getOperator() == ComparisonExpression.Operator.EQUALS) {
            if (equality.getLeft() instanceof PropertyAccessExpression left)
              addSought(sought, left.getVariableName(), left.getPropertyName(), equality.getRight(), labels, database);
            if (equality.getRight() instanceof PropertyAccessExpression right)
              addSought(sought, right.getVariableName(), right.getPropertyName(), equality.getLeft(), labels, database);
          }
        }
    }
    if (sought.size() < 2)
      return false;

    for (int i = 1; i < patterns.size(); i++) {
      if (patterns.get(i).isSingleNode())
        continue;
      final List<PathPattern> apart = patternsApartFrom(patterns.get(i), patterns, Set.of());
      for (final PathPattern earlier : patterns.subList(0, i)) {
        if (!apart.contains(earlier)
            || pathVariables(earlier).stream().noneMatch(node -> sought.getOrDefault(node, List.of()).stream().anyMatch(Set::isEmpty)))
          continue;
        final Set<String> names = new HashSet<>();
        addNamesOf(earlier, names);
        if (pathVariables(patterns.get(i)).stream().anyMatch(
            node -> sought.getOrDefault(node, List.of()).stream().anyMatch(read -> !Collections.disjoint(read, names))))
          return true;
      }
    }
    return false;
  }

  /** Adds the names {@code value} reads to those of {@code variable}, when an index of its label finds the node by {@code property}. */
  private static void addSought(final Map<String, List<Set<String>>> sought, final String variable, final String property,
      final Object value, final Map<String, String> labels, final DatabaseInternal database) {
    final String label = labels.get(variable);
    if (label == null || !(database.getSchema().getTypeOrNull(label) instanceof VertexType type))
      return;
    Set<String> names = Set.of();
    if (value instanceof Expression expression) {
      final CypherReferencedVariables reads = CypherReferencedVariables.of(expression);
      if (!reads.isComplete())
        return;
      names = reads.getNames();
    }
    for (final TypeIndex index : WithoutKeyIndexes.filterReadyForQueries(type.getAllIndexes(true)))
      if (property.equals(index.getPropertyNames().getFirst())) {
        sought.computeIfAbsent(variable, ignored -> new ArrayList<>(2)).add(names);
        return;
      }
  }

  /**
   * Whether a pattern with a quantified group, or a variable-length hop with a filter, reads a name of a pattern that no node joins to
   * it.
   */
  public static boolean aGroupReadsAnotherPart(final List<MatchClause> matches) {
    if (matches == null)
      return false;
    final List<PathPattern> patterns = new ArrayList<>();
    for (final MatchClause match : matches)
      patterns.addAll(patternsOf(match));
    if (patterns.size() < 2)
      return false;

    for (final PathPattern pattern : patterns) {
      if (pattern.getRelationships().stream().noneMatch(CypherExecutionPlanner::testsAConditionAsItWalks))
        continue;
      final Set<String> names = new HashSet<>();
      for (final PathPattern other : patternsApartFrom(pattern, patterns, Set.of()))
        addNamesOf(other, names);
      // A name bound in two groups is the group's own in each of them
      for (final RelationshipPattern relationship : pattern.getRelationships())
        relationship.getBoundNames().forEach(names::remove);
      if (!names.isEmpty() && CypherReferencedVariables.of(pattern).referencesAny(names))
        return true;
    }
    return false;
  }

  private static boolean testsAConditionAsItWalks(final RelationshipPattern relationship) {
    return relationship instanceof QuantifiedPathPattern
        || relationship.isVariableLength() && (relationship.hasProperties() || relationship.hasWhereExpression());
  }

  /**
   * Those of {@code patterns} that no node joins to {@code pattern}, be it through others of them, in their order.
   *
   * @param bound the names the rows hold before the patterns: a node they give joins nothing
   */
  public static List<PathPattern> patternsApartFrom(final PathPattern pattern, final List<PathPattern> patterns, final Set<String> bound) {
    final List<PathPattern> apart = new ArrayList<>(patterns);
    apart.remove(pattern);
    final Set<String> joined = pathVariables(pattern);
    joined.removeAll(bound);
    for (int i = 0; i < apart.size(); i++)
      if (!Collections.disjoint(joined, pathVariables(apart.get(i)))) {
        joined.addAll(pathVariables(apart.remove(i)));
        joined.removeAll(bound);
        // One passed over before may be joined through this one
        i = -1;
      }
    return apart;
  }

  /** Runs the optimizer: null when it has no plan for the statement. A test overrides it to make the optimizer fail. */
  protected PhysicalPlan optimize() {
    final CypherOptimizer optimizer = new CypherOptimizer(database, statement, parameters, readsViews);
    final PhysicalPlan plan = optimizer.optimize();
    decline = optimizer.getDecline();
    return plan;
  }

  /**
   * The plan of the runs of MATCH clauses of the statement the optimizer plans on their own, null when it plans none of them. A run
   * its route keeps on the steps never reaches the optimizer, and a run the optimizer declines keeps its steps; what the optimizer
   * throws on a run it owns is thrown, whatever the other runs are.
   */
  private PhysicalPlan optimizeSegments(final List<MatchSegment> segments, final CypherPlanningObserver observer) {
    Map<Integer, PhysicalPlan> plans = null;
    for (final MatchSegment segment : segments) {
      final LegacyRoute segmentRoute = segmentRoute(segment);
      PhysicalPlan plan = null;
      decline = null;
      if (segmentRoute == null) {
        plan = optimizeSegment(segment);
        if (plan != null) {
          if (plans == null)
            plans = new HashMap<>();
          plans.put(segment.firstClause(), plan);
        }
      }
      if (observer != null)
        observer.segmentRouted(statement, queryText, segment, segmentRoute, plan == null ? decline : null);
    }
    decline = null;
    return plans != null ? PhysicalPlan.ofSegments(plans) : null;
  }

  /** Whether a clause before the segment writes. */
  private boolean followsAWrite(final MatchSegment segment) {
    final List<ClauseEntry> clauses = statement.getClausesInOrder();
    if (clauses != null)
      for (int i = 0; i < segment.firstClause() && i < clauses.size(); i++)
        if (writes(clauses.get(i)))
          return true;
    return false;
  }

  /**
   * Runs the optimizer on one segment of the statement its route gives to the optimizer (#15769): null when the optimizer has no plan
   * for it, which keeps the segment on its steps. A test overrides it to keep every segment on the steps, or to make the optimizer
   * fail.
   */
  protected PhysicalPlan optimizeSegment(final MatchSegment segment) {
    // A view holds the graph from before the statement, and not what a clause before the segment wrote
    final CypherOptimizer optimizer = CypherOptimizer.forSegment(database, statement, segment, parameters,
        readsViews && !followsAWrite(segment));
    final PhysicalPlan plan = optimizer.optimize();
    decline = optimizer.getDecline();
    return plan;
  }

  /**
   * Why one segment of the statement stays on the step path, or null when the optimizer plans it on its own (#15769). Consulted
   * only for a statement planned by its segments (see {@link #plansBySegments}). A segment moves when
   * {@link MatchSegment} knows what the clauses before it bind ({@link LegacyRoute#UNKNOWN_COLUMNS_OF_A_CALL}) and each of its clauses
   * has a pattern. A part of its pattern that holds no node of the input rows is joined onto them (#15778), unless it is bounded by a
   * range or a STARTS WITH the input row gives on a property an ordered index covers ({@link LegacyRoute#RANGE_FROM_THE_INPUT_ROW}).
   * What the statement writes keeps a segment on the steps in two cases only. Where a write after the segment, in a body too, can
   * change what the segment still reads, or one before it what it is about to read (#15593), the step builder has every row read, or
   * written, first, whoever plans the segment. The exceptions are a segment after a CALL { } IN TRANSACTIONS that writes ({@link
   * LegacyRoute#MATCH_AFTER_COMMITTED_BATCHES}), and one of a statement that calls a user-defined function ({@link
   * LegacyRoute#FUNCTION_THAT_MAY_WRITE}).
   * A segment this method gives to the optimizer has no fallback: what the optimizer throws on it reaches the user.
   */
  public LegacyRoute segmentRoute(final MatchSegment segment) {
    final List<ClauseEntry> clauses = statement.getClausesInOrder();
    if (clauses != null)
      for (int i = 0; i < segment.firstClause() && i < clauses.size(); i++) {
        final ClauseEntry clause = clauses.get(i);
        if (clause.getType() == ClauseEntry.ClauseType.SUBQUERY && writes(clause) && commitsBatches(clause.getTypedClause()))
          return LegacyRoute.MATCH_AFTER_COMMITTED_BATCHES;
      }
    if (statement.hasUnconfirmedFunctionCall())
      return LegacyRoute.FUNCTION_THAT_MAY_WRITE;
    if (!segment.knowsItsInput())
      return LegacyRoute.UNKNOWN_COLUMNS_OF_A_CALL;

    final LegacyRoute patternRoute = patternRoute(segment.matches());
    if (patternRoute != null)
      return patternRoute;

    // A part of the pattern that holds no node of the input rows is joined onto them by the optimizer (#15778), unless an ordered
    // index answers a range the input row bounds, which the steps read for each input row
    return readsARangeFromTheInputRow(segment) ? LegacyRoute.RANGE_FROM_THE_INPUT_ROW : null;
  }

  private static boolean commitsBatches(final SubqueryClause subquery) {
    return subquery.isInTransactions() || subquery.getInnerStatement().hasSubqueryInTransactions();
  }

  /** Whether {@code clause} may write: one that names a write, a FOREACH, or a CALL of a procedure or a subquery that does. */
  private static boolean writes(final ClauseEntry clause) {
    return switch (clause.getType()) {
      case CREATE, MERGE, SET, REMOVE, DELETE, FOREACH -> true;
      case CALL -> SimpleCypherStatement.isWriteProcedureCall(clause.getTypedClause());
      case SUBQUERY -> !clause.<SubqueryClause>getTypedClause().getInnerStatement().isReadOnly();
      default -> false;
    };
  }

  /**
   * Whether a node of a part of the pattern of the segment that holds no node of the input rows is bounded, in the top-level AND
   * chain of a WHERE of the segment, by a range ({@code <}, {@code <=}, {@code >}, {@code >=}) or a {@code STARTS WITH} whose value
   * reads the input row and nothing the pattern binds, on a property an ordered index of its one label covers (#15778). The steps
   * read that range in the index for each input row ({@code MatchNodeStep}); without such an index the bound is a filter of the
   * optimizer's join.
   */
  private boolean readsARangeFromTheInputRow(final MatchSegment segment) {
    final Set<String> boundNames = segment.boundNames();
    if (boundNames.isEmpty())
      return false;
    final Map<String, NodePattern> freeNodes = freeNodes(segment);
    if (freeNodes.isEmpty())
      return false;
    for (final MatchClause match : segment.matches()) {
      final WhereClause where = match.getWhereClause();
      if (where == null || where.getConditionExpression() == null)
        continue;
      for (final BooleanExpression conjunct : WhereClause.conjuncts(where.getConditionExpression()))
        if (isRangeFromTheInputRow(conjunct, freeNodes, boundNames))
          return true;
    }
    return false;
  }

  private boolean isRangeFromTheInputRow(BooleanExpression conjunct, final Map<String, NodePattern> freeNodes,
      final Set<String> boundNames) {
    while (conjunct instanceof BooleanWrapperExpression wrapper)
      conjunct = wrapper.getBooleanExpression();
    final PropertyAccessExpression property;
    final Expression value;
    if (conjunct instanceof ComparisonExpression comparison) {
      switch (comparison.getOperator()) {
      case GREATER_THAN, GREATER_THAN_OR_EQUAL, LESS_THAN, LESS_THAN_OR_EQUAL -> {
      }
      default -> {
        return false;
      }
      }
      if (comparison.getLeft() instanceof PropertyAccessExpression left && freeNodes.containsKey(left.getVariableName())) {
        property = left;
        value = comparison.getRight();
      } else if (comparison.getRight() instanceof PropertyAccessExpression right && freeNodes.containsKey(right.getVariableName())) {
        property = right;
        value = comparison.getLeft();
      } else
        return false;
    } else if (conjunct instanceof StringMatchExpression match
        && match.getMatchType() == StringMatchExpression.MatchType.STARTS_WITH
        && match.getExpression() instanceof PropertyAccessExpression left && freeNodes.containsKey(left.getVariableName())) {
      property = left;
      value = match.getPattern();
    } else
      return false;

    if (value == null || !RowIndependentValues.isDeterministic(value))
      return false;
    final CypherReferencedVariables referenced = CypherReferencedVariables.of(value);
    if (!referenced.isComplete() || referenced.getNames().isEmpty() || !boundNames.containsAll(referenced.getNames()))
      return false;

    final NodePattern node = freeNodes.get(property.getVariableName());
    if (node.getLabels() == null || node.getLabels().size() != 1 || node.hasDynamicLabels())
      return false;
    final DocumentType type = database.getSchema().getTypeOrNull(node.getFirstLabel());
    return type instanceof VertexType
        && MatchNodeStep.rangeIndexOf(WithoutKeyIndexes.filterReadyForQueries(type.getAllIndexes(true)), property.getPropertyName()) != null;
  }

  /**
   * The named nodes of the connected parts of the patterns of the segment, across its MATCH clauses, that hold no node the input
   * binds, by variable; empty when every part holds one. A relationship the input binds holds both its nodes.
   */
  private static Map<String, NodePattern> freeNodes(final MatchSegment segment) {
    final List<Set<String>> parts = new ArrayList<>();
    final Map<String, NodePattern> nodes = new HashMap<>();
    final Set<String> held = new HashSet<>(segment.boundNodes());
    for (final MatchClause match : segment.matches())
      for (final PathPattern path : patternsOf(match)) {
        final Set<String> part = pathVariables(path);
        for (final RelationshipPattern relationship : path.getRelationships())
          if (relationship.getVariable() != null && segment.boundNames().contains(relationship.getVariable()))
            held.addAll(part);
        for (final NodePattern node : path.getNodes())
          if (node.getVariable() != null)
            nodes.putIfAbsent(node.getVariable(), node);
        // a part sharing a node with parts met before joins them into one
        for (int i = parts.size() - 1; i >= 0; i--)
          if (!Collections.disjoint(parts.get(i), part))
            part.addAll(parts.remove(i));
        parts.add(part);
      }
    Map<String, NodePattern> free = null;
    for (final Set<String> part : parts)
      if (Collections.disjoint(part, held))
        for (final String variable : part) {
          if (free == null)
            free = new HashMap<>();
          free.put(variable, nodes.get(variable));
        }
    return free == null ? Map.of() : free;
  }

  private static List<PathPattern> patternsOf(final MatchClause match) {
    return match.hasPathPatterns() ? match.getPathPatterns() : List.of();
  }

  /**
   * Creates an execution plan for a UNION statement.
   * Combines results from multiple subqueries.
   *
   * @param unionStatement the UNION statement
   * @param configuration  context configuration
   * @return execution plan that combines subquery results
   */
  private CypherExecutionPlan createUnionExecutionPlan(final UnionStatement unionStatement,
                                                       final ContextConfiguration configuration) {
    // Create execution plans for each subquery
    final List<CypherExecutionPlan> subqueryPlans = new ArrayList<>();
    for (final CypherStatement subquery : unionStatement.getQueries()) {
      final CypherExecutionPlanner branch = branchPlanner(subquery);
      branch.readsViews = readsViews && !unionStatement.anotherBranchWrites(subquery);
      subqueryPlans.add(branch.buildExecutionPlan(configuration));
    }

    // Determine if all unions are UNION ALL (no deduplication needed)
    final boolean removeDuplicates = !unionStatement.isAllUnionAll();

    // Return a special execution plan for UNION
    return new CypherExecutionPlan(database, unionStatement, parameters, configuration, null, expressionEvaluator,
        subqueryPlans, removeDuplicates).withBodyPlanner(bodyPlanner()).withViewNodes(readsViews);
  }

  /** The planner of one branch of a UNION. */
  protected CypherExecutionPlanner branchPlanner(final CypherStatement branch) {
    return new CypherExecutionPlanner(database, branch, parameters, expressionEvaluator, queryText);
  }

  /**
   * Determines if the optimizer should be used for this query.
   * Currently conservative - only optimizes simple MATCH queries.
   * <p>
   * Criteria:
   * - Must have exactly one MATCH clause (multiple MATCH not yet supported)
   * - Every node must have a label, here or in another MATCH clause, unless a relationship reaches it
   * - Should not have complex features that aren't yet supported
   *
   * @return null when the optimizer plans the statement, otherwise the reason it takes the legacy path
   */
  LegacyRoute legacyRoute() {
    // Must have MATCH clauses
    if (statement.getMatchClauses() == null || statement.getMatchClauses().isEmpty())
      return LegacyRoute.NO_MATCH;

    final LegacyRoute patternRoute = patternRoute(statement.getMatchClauses());
    if (patternRoute != null)
      return patternRoute;
    return clauseOrderRoute();
  }

  /** The checks of the gate on the order and the kinds of the clauses of the statement: null when they let it through. */
  private LegacyRoute clauseOrderRoute() {
    // The optimizer path (buildExecutionStepsWithOptimizer) runs every MATCH first and then chains
    // the remaining clauses in source order. So it may take a statement only when every clause before
    // its last MATCH is itself a MATCH: any other clause (WITH, UNWIND, LOAD CSV, a write, and any
    // clause type added later) may bind or change what the later MATCH reads, which the optimizer
    // would apply only after it (MATCH-UNWIND-MATCH #11586, LOAD CSV-MATCH #11771). This is a
    // deny-by-default rule on purpose: listing the unsafe clauses one at a time missed LOAD CSV.
    // A write must likewise not follow a clause that introduces or reshapes rows (anything that is
    // neither a MATCH nor itself a write), since the writes are chained after the optimized MATCH.
    if (statement.getClausesInOrder() != null) {
      int mergeCount = 0;
      int deleteCount = 0;
      boolean seenNonMatch = false;
      boolean seenRowSource = false;
      for (final ClauseEntry clause : statement.getClausesInOrder()) {
        final ClauseEntry.ClauseType type = clause.getType();
        final boolean mutating = MUTATING_CLAUSES.contains(type);

        // Validate ordering before updating state
        if (seenRowSource && mutating)
          return LegacyRoute.WRITE_AFTER_ROW_SOURCE;
        // An OPTIONAL MATCH is planned on its own wherever it stands: its WHERE may not reach the rows of the other clauses
        if (type == ClauseEntry.ClauseType.MATCH && (seenNonMatch || clause.<MatchClause>getTypedClause().isOptional()))
          return LegacyRoute.MATCH_AFTER_NON_MATCH;

        switch (type) {
        case FOREACH:
        case CALL:
        case SUBQUERY:
          return LegacyRoute.CALL_OR_FOREACH;
        case MERGE:
          mergeCount++;
          break;
        case DELETE:
          deleteCount++;
          break;
        default:
          break;
        }

        if (type != ClauseEntry.ClauseType.MATCH) {
          seenNonMatch = true;
          if (!mutating)
            seenRowSource = true;
        }
      }
      // Multiple CREATE clauses ARE handled by the optimizer path: buildExecutionStepsWithOptimizer
      // iterates clausesInOrder and chains a CreateStep per CREATE clause. Variables created by an
      // earlier CREATE are threaded forward because each CreateStep copies its input row's properties
      // (including freshly created vertices/edges) into the new row, and createPath reuses any node
      // variable already bound in the row instead of re-creating it. So a chain like
      // CREATE (q:Person {...}) CREATE (p)-[:R]->(q) correctly links the matched p to the new q. See #5136.
      // MERGE, however, is still limited to one clause, and DELETE+MERGE mixing is unsupported.
      if (mergeCount > 1 || (deleteCount > 0 && mergeCount > 0))
        return LegacyRoute.SEVERAL_MERGES_OR_MERGE_WITH_DELETE;
    }

    // Unidirectional edges need no bail-out: the anchor selection prefers an anchor that walks every such hop from its
    // source, and a hop that still reads the incoming side no vertex stores is answered by the expansion through the
    // query's lookup (issue #8625).

    // Aggregation queries: the optimizer doesn't enforce Cypher's relationship uniqueness
    // constraint (each edge matched at most once per MATCH clause). Edge uniqueness is scoped
    // to each individual MATCH clause, NOT across clauses. The CountOp detectors
    // (PropagateChainOp, AntiJoinChainOp, PairHashJoinOp) handle duplicate edge types
    // correctly - they count tuples, not distinct edges. So we allow duplicate edge types
    // through to the optimizer; the CountOp fast paths and the GAVFusedChainOperator
    // both produce correct results regardless of edge type overlap.

    return null;
  }

  /**
   * The checks on the shape of the patterns of {@code matches}, shared by the gate of a statement and the route of one of its
   * segments (#15769): null when the optimizer can plan them.
   */
  static LegacyRoute patternRoute(final List<MatchClause> matches) {
    if (matches.size() > 1)
      for (final MatchClause match : matches)
        if (!match.hasPathPatterns())
          return LegacyRoute.MATCH_WITHOUT_PATTERN;
    return null;
  }

  public static void addNamesOf(final PathPattern path, final Set<String> names) {
    if (path.hasPathVariable())
      names.add(path.getPathVariable());
    for (final NodePattern node : path.getNodes())
      if (node.getVariable() != null)
        names.add(node.getVariable());
    for (final RelationshipPattern relationship : path.getRelationships())
      names.addAll(relationship.getBoundNames());
  }

  public static Set<String> pathVariables(final PathPattern path) {
    final Set<String> variables = new HashSet<>();
    for (final NodePattern node : path.getNodes())
      if (node.getVariable() != null)
        variables.add(node.getVariable());
    return variables;
  }

  /**
   * Checks whether all edge types across all hops in a path pattern are disjoint
   * (no type appears in more than one hop). When disjoint, the optimizer is safe
   * to use even for aggregation queries because edge uniqueness is automatically satisfied.
   */
  private static boolean allEdgeTypesDisjoint(final PathPattern pathPattern) {
    if (pathPattern.getRelationshipCount() <= 1)
      return true;
    final Set<String> seenTypes = new HashSet<>();
    for (int i = 0; i < pathPattern.getRelationshipCount(); i++) {
      final RelationshipPattern rel = pathPattern.getRelationship(i);
      if (!rel.hasTypes())
        return false; // untyped hop overlaps with everything
      for (final String type : rel.getTypes())
        if (!seenTypes.add(type))
          return false; // duplicate type
    }
    return true;
  }
}
