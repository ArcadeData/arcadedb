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
import com.arcadedb.query.opencypher.LoadCSVRowContext;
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
   * clauses, a MATCH after another clause, a write after one that makes rows, a CALL or a FOREACH, several MERGE (#15593). Or for a pattern of its
   * MATCH clauses, taken all together, that shares no node with the others, where the order of its clauses alone would have refused
   * it for that: connected is a property of the patterns of one run, which {@link #segmentRoute} judges for each run on its own,
   * and so is what the filter of a relationship reads, or what a path is joined to, a name an earlier run bound being one of the
   * input row (#15593). A statement refused for the shape of one of its clauses keeps its
   * steps, every run of it. One the gate lets through, but with a path a clause reads before its MATCH clauses are over, is planned
   * by its runs too ({@link MatchSegment#lastClauseOf}). So is one with a shortest path, and one with a quantified group that reads a part of the pattern no node
   * joins it to: only a run plans its parts one after the other, and the walk of the group is pruned by what the earlier ones bind.
   */
  private boolean plansBySegments(final LegacyRoute route) {
    final LegacyRoute orderRoute = (route == LegacyRoute.DISCONNECTED_MULTI_HOP || route == LegacyRoute.RELATIONSHIP_FILTER_READS_THE_PATTERN
        || route == LegacyRoute.FILTER_JOINS_ON_A_PATH || route == LegacyRoute.GROUP_NAME_BOUND_TWICE
        || route == LegacyRoute.RELATIONSHIP_BOUND_BEFORE)
        && patternRoute(statement.getMatchClauses(), false, Set.of()) == null ? clauseOrderRoute() : route;
    return orderRoute == LegacyRoute.MATCH_AFTER_NON_MATCH || orderRoute == LegacyRoute.WRITE_AFTER_ROW_SOURCE
        || orderRoute == LegacyRoute.CALL_OR_FOREACH || orderRoute == LegacyRoute.SEVERAL_MERGES_OR_MERGE_WITH_DELETE
        || (orderRoute == null && (MatchSegment.splitsARun(statement.getClausesInOrder())
        || joinsItsPartsInOrder(statement.getMatchClauses())));
  }

  /**
   * Whether the parts of the pattern are joined one after the other, which only a run does: a quantified group reads another of them, or
   * a shortest path is searched for between their nodes (#15593).
   */
  public static boolean joinsItsPartsInOrder(final List<MatchClause> matches) {
    return ShortestPathOrder.hasShortestPath(matches) || aGroupReadsAnotherPart(matches);
  }

  /** Whether a pattern with a quantified group reads a name of a pattern that no node joins to it. */
  public static boolean aGroupReadsAnotherPart(final List<MatchClause> matches) {
    if (matches == null)
      return false;
    final List<PathPattern> patterns = new ArrayList<>();
    for (final MatchClause match : matches)
      patterns.addAll(patternsOf(match));
    if (patterns.size() < 2)
      return false;

    for (final PathPattern pattern : patterns) {
      if (pattern.getRelationships().stream().noneMatch(QuantifiedPathPattern.class::isInstance))
        continue;
      final Set<String> names = new HashSet<>();
      for (final PathPattern other : patternsApartFrom(pattern, patterns, Set.of()))
        addNamesOf(other, names);
      if (!names.isEmpty() && CypherReferencedVariables.of(pattern).referencesAny(names))
        return true;
    }
    return false;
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
   * {@link MatchSegment} knows what the clauses before it bind ({@link LegacyRoute#UNKNOWN_COLUMNS_OF_A_CALL}), its patterns pass the
   * checks the gate makes on a statement's patterns, and it names no path or variable-length relationship the input row holds. A
   * part of its pattern that holds no node of the input rows is joined onto them (#15778), unless it is bounded by a range or a
   * STARTS WITH the input row gives on a property an ordered index covers ({@link LegacyRoute#RANGE_FROM_THE_INPUT_ROW}).
   * One that reads the line of a LOAD CSV stays too ({@link LegacyRoute#LINE_OF_A_CSV}).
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

    final LegacyRoute patternRoute = patternRoute(segment.matches(), true, segment.boundNames());
    if (patternRoute != null)
      return patternRoute;

    final Set<String> boundNames = segment.boundNames();
    if (!boundNames.isEmpty())
      for (final MatchClause match : segment.matches())
        for (final PathPattern path : patternsOf(match)) {
          if (path.hasPathVariable() && boundNames.contains(path.getPathVariable()))
            return LegacyRoute.RELATIONSHIP_BOUND_BEFORE;
          for (final RelationshipPattern relationship : path.getRelationships())
            // A relationship of its own is matched as the row holds it, a list of them is not (#15593)
            if (relationship.isVariableLength() && relationship.getVariable() != null && boundNames.contains(relationship.getVariable()))
              return LegacyRoute.RELATIONSHIP_BOUND_BEFORE;
        }

    // A part of the pattern that holds no node of the input rows is joined onto them by the optimizer (#15778), unless an ordered
    // index answers a range the input row bounds, which the steps read for each input row
    if (readsARangeFromTheInputRow(segment))
      return LegacyRoute.RANGE_FROM_THE_INPUT_ROW;
    return readsTheLineOfACsv(segment) ? LegacyRoute.LINE_OF_A_CSV : null;
  }

  private boolean readsTheLineOfACsv(final MatchSegment segment) {
    if (!segment.readsInputRows())
      return false;
    for (int i = segment.firstClause(); i <= segment.lastClause(); i++)
      if (LoadCSVRowContext.isReadBy(statement.getClausesInOrder().get(i)))
        return true;
    return false;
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
    return patternRoute(matches, true, Set.of());
  }

  /**
   * @param oneRun     whether the patterns of {@code matches} are planned together: the patterns of one clause have to be connected then, and the filter
   *                   of a relationship may not read a name another hop binds
   * @param boundNames the names the rows the patterns start from bind already
   */
  private static LegacyRoute patternRoute(final List<MatchClause> matches, final boolean oneRun, final Set<String> boundNames) {
    // Multiple MATCH clauses: supported when the patterns form a connected graph via shared variables,
    // or when the pattern that does not connect is a single node (handled via CartesianProduct).
    // Connectivity is read over all the patterns of all the clauses, in any order: a clause may write several
    // comma-separated patterns, and a pattern may reach the rest of the statement only through a later one -
    // `MATCH (t:Tag {..}), (p:Person)<-[:HAS_CREATOR]-(m) MATCH (m)-[:HAS_TAG]->(t)` names t first and reaches p
    // through the second clause, `MATCH (t), (p)<-[]-(m), (m)-[]->(t)` through the third pattern. The logical plan
    // keeps every relationship's MATCH clause (LogicalRelationship#getClauseIndex), so relationship uniqueness stays
    // scoped to each clause, as in a statement of one MATCH clause.
    if (oneRun && matches.size() > 1) {
      final List<PathPattern> pending = new ArrayList<>();
      for (final MatchClause match : matches) {
        if (!match.hasPathPatterns())
          return LegacyRoute.MATCH_WITHOUT_PATTERN;
        pending.addAll(match.getPathPatterns());
      }
      // The ends of a shortest path are found like nodes of their own: it joins no pattern to another
      pending.removeIf(ShortestPathPattern.class::isInstance);

      // Each pattern's variables are collected once: the fixed point below may visit a pattern on every pass
      final List<Set<String>> pendingVariables = new ArrayList<>(pending.size());
      for (final PathPattern path : pending)
        pendingVariables.add(pathVariables(path));

      final Set<String> allVariables = new HashSet<>(boundNames);
      boolean progressed = true;
      while (progressed && !pending.isEmpty()) {
        progressed = false;
        for (int i = 0; i < pending.size(); ) {
          final Set<String> pathVars = pendingVariables.get(i);
          // The first pattern of the statement always connects; every later one must share a variable with
          // what is connected so far
          if (allVariables.isEmpty() || !Collections.disjoint(allVariables, pathVars)) {
            allVariables.addAll(pathVars);
            pending.remove(i);
            pendingVariables.remove(i);
            progressed = true;
          } else
            ++i;
        }
      }
      // Whatever is left shares no variable with the rest of the run: only a single node is supported there (CartesianProduct). A run
      // ends before a clause with such a pattern (MatchSegment), so here the patterns of one clause are apart, and a later clause goes
      // on from them. Each is planned from an anchor of its own then, and none is looked up by a value of the other, as the steps do:
      // onto the rows of an earlier clause it is (planFreeParts)
      for (final PathPattern path : pending)
        if (!path.isSingleNode() && boundNames.isEmpty() && !ShortestPathOrder.hasShortestPath(matches))
          return LegacyRoute.DISCONNECTED_MULTI_HOP;
    }

    // The optimizer pools the WHERE of every MATCH clause and pushes each conjunct onto the scan of the variables it names. A name
    // the WHERE of a clause reads although only a LATER clause binds it is a name of its own there (declared by an EXISTS / COUNT /
    // COLLECT body or a pattern comprehension), so pushing it onto the later scan decided the predicate on the wrong variable (issue
    // #14180). The ordered pipeline evaluates each WHERE on the row as it is at its own clause
    if (matches.size() > 1 && readsANameOnlyALaterClauseBinds(matches))
      return LegacyRoute.NAME_BOUND_BY_LATER_CLAUSE;

    if (oneRun && bindsAGroupNameTwice(matches, boundNames))
      return LegacyRoute.GROUP_NAME_BOUND_TWICE;
    if (oneRun && bindsANameOfASearchTwice(matches, boundNames))
      return LegacyRoute.RELATIONSHIP_BOUND_BEFORE;

    // For Phase 4: Start with simple queries only
    // Disable optimizer for queries with features not yet fully integrated:
    // - Complex write operations after MATCH
    // - Variable-length forms without a native physical capability

    for (final MatchClause match : matches) {
      // Independently planned relationship components cannot evaluate an inline edge expression
      // that may read a sibling component's bindings. Keep that combined shape on the ordered
      // traditional evaluator until correlated component planning exists.
      if (match.hasDisconnectedPathPatterns() && hasInlineRelationshipPredicates(match))
        return LegacyRoute.DISCONNECTED_INLINE_RELATIONSHIP_PREDICATE;

      // Check that there are no unsupported label or property constraints
      if (match.hasPathPatterns()) {
        for (final PathPattern path : match.getPathPatterns()) {
          // The search of a shortest path waits for what the filter of its relationship reads
          if (path instanceof ShortestPathPattern)
            continue;

          // The hop tests the property map and the WHERE of its relationship itself (#5093, #15593), on a row that
          // binds the input names and both its ends: a filter that reads any other name of the pattern waits for a
          // hop the plan may put after it.
          for (int ri = 0; ri < path.getRelationshipCount(); ri++) {
            final RelationshipPattern relP = path.getRelationship(ri);
            if (oneRun && readsAnotherNameOfThePattern(relP, path.getNode(ri), path.getNode(ri + 1), matches, boundNames))
              return LegacyRoute.RELATIONSHIP_FILTER_READS_THE_PATTERN;
          }
        }
      }
    }

    return oneRun && MatchSegment.joinsOnAPath(matches, boundNames) ? LegacyRoute.FILTER_JOINS_ON_A_PATH : null;
  }

  /** Whether a name written inside a quantified group is also one of {@code boundNames}, of another group or of the pattern around it. */
  private static boolean bindsAGroupNameTwice(final List<MatchClause> matches, final Set<String> boundNames) {
    Set<String> ofGroups = null;
    for (final MatchClause match : matches)
      for (final PathPattern path : patternsOf(match))
        for (final RelationshipPattern relationship : path.getRelationships())
          if (relationship instanceof QuantifiedPathPattern group) {
            if (ofGroups == null)
              ofGroups = new HashSet<>();
            for (final String name : group.getGroupVariables())
              if (!ofGroups.add(name) || boundNames.contains(name))
                return true;
          }
    if (ofGroups == null)
      return false;

    for (final MatchClause match : matches)
      for (final PathPattern path : patternsOf(match)) {
        if (path.hasPathVariable() && ofGroups.contains(path.getPathVariable()))
          return true;
        for (final NodePattern node : path.getNodes())
          if (node.getVariable() != null && ofGroups.contains(node.getVariable()))
            return true;
        for (final RelationshipPattern relationship : path.getRelationships())
          if (!(relationship instanceof QuantifiedPathPattern) && relationship.getVariable() != null
              && ofGroups.contains(relationship.getVariable()))
            return true;
      }
    return false;
  }

  /** Whether a name the search of a shortest path binds is also one of {@code boundNames}, or of another pattern of {@code matches}. */
  private static boolean bindsANameOfASearchTwice(final List<MatchClause> matches, final Set<String> boundNames) {
    if (!ShortestPathOrder.hasShortestPath(matches))
      return false;
    final Set<String> ofSearches = new HashSet<>();
    final Set<String> others = new HashSet<>(boundNames);
    for (final MatchClause match : matches)
      for (final PathPattern path : patternsOf(match))
        if (path instanceof ShortestPathPattern search) {
          for (final String name : ShortestPathOrder.namesOf(search))
            if (!ofSearches.add(name))
              return true;
          others.addAll(pathVariables(path));
        } else
          addNamesOf(path, others);
    return !Collections.disjoint(ofSearches, others);
  }

  private static boolean readsANameOnlyALaterClauseBinds(final List<MatchClause> matches) {
    final List<Set<String>> bound = new ArrayList<>(matches.size());
    for (final MatchClause match : matches) {
      final Set<String> variables = new HashSet<>();
      if (match.hasPathPatterns())
        for (final PathPattern path : match.getPathPatterns())
          addNamesOf(path, variables);
      bound.add(variables);
    }

    final Set<String> boundSoFar = new HashSet<>();
    for (int i = 0; i < matches.size() - 1; i++) {
      boundSoFar.addAll(bound.get(i));
      final Set<String> boundLater = new HashSet<>();
      for (int j = i + 1; j < matches.size(); j++)
        boundLater.addAll(bound.get(j));
      boundLater.removeAll(boundSoFar);
      if (boundLater.isEmpty())
        continue;

      // referencesAny() answers yes when the reads cannot all be listed (a body with RETURN *, WITH * or CALL { })
      final MatchClause match = matches.get(i);
      final WhereClause where = match.getWhereClause();
      if (where != null && where.getConditionExpression() != null
          && CypherReferencedVariables.freeOf(where.getConditionExpression()).referencesAny(boundLater))
        return true;
      // the inline property maps of the patterns are predicates the optimizer pools with the WHERE ones
      if (match.hasPathPatterns())
        for (final PathPattern path : match.getPathPatterns())
          if (CypherReferencedVariables.of(path).referencesAny(boundLater))
            return true;
    }
    return false;
  }

  /**
   * Whether the property map or the {@code WHERE} of a relationship reads a name the patterns of {@code matches} bind that is neither
   * its own, nor one of the ends of its hop when that has a fixed length, nor bound before them (#15593). Yes when the names it reads cannot all be listed.
   */
  private static boolean readsAnotherNameOfThePattern(final RelationshipPattern relationship, final NodePattern left,
      final NodePattern right, final List<MatchClause> matches, final Set<String> boundNames) {
    if (!relationship.hasProperties() && !relationship.hasWhereExpression())
      return false;
    final Set<String> others = new HashSet<>();
    for (final MatchClause match : matches)
      if (match.hasPathPatterns())
        for (final PathPattern path : match.getPathPatterns())
          addNamesOf(path, others);
    others.removeAll(boundNames);
    // The map is read before the far node is reached. One that reads a name of its own clause is in the WHERE of the clause by now
    if (relationship.hasProperties())
      for (final Object value : relationship.getProperties().values())
        if (value instanceof Expression expression && CypherReferencedVariables.of(expression).referencesAny(others))
          return true;
    if (!relationship.hasWhereExpression())
      return false;
    others.remove(relationship.getVariable());
    // A hop of variable length tests it at every step of the walk, when only the end the walk started from is bound: either of them
    if (!relationship.isVariableLength()) {
      others.remove(left.getVariable());
      others.remove(right.getVariable());
    }
    return CypherReferencedVariables.freeOf(relationship.getWhereExpression()).referencesAny(others);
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

  private static boolean hasInlineRelationshipPredicates(final MatchClause match) {
    if (!match.hasPathPatterns())
      return false;
    for (final PathPattern path : match.getPathPatterns())
      if (!(path instanceof ShortestPathPattern))
        for (final RelationshipPattern relationship : path.getRelationships())
          if (relationship.hasProperties() || relationship.hasWhereExpression())
            return true;
    return false;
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
