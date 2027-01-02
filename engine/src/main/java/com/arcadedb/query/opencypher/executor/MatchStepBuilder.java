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

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.DatabaseLinks;
import com.arcadedb.query.opencypher.DeferredPatternChecks;
import com.arcadedb.query.opencypher.InlineProperties;
import com.arcadedb.query.opencypher.Labels;
import com.arcadedb.query.opencypher.LinkedPatterns;
import com.arcadedb.query.opencypher.ast.BooleanExpression;
import com.arcadedb.query.opencypher.ast.ComparisonExpression;
import com.arcadedb.query.opencypher.ast.CypherReferencedVariables;
import com.arcadedb.query.opencypher.ast.CypherStatement;
import com.arcadedb.query.opencypher.ast.Direction;
import com.arcadedb.query.opencypher.ast.Expression;
import com.arcadedb.query.opencypher.ast.InExpression;
import com.arcadedb.query.opencypher.ast.ListExpression;
import com.arcadedb.query.opencypher.ast.LiteralExpression;
import com.arcadedb.query.opencypher.ast.LogicalExpression;
import com.arcadedb.query.opencypher.ast.MatchClause;
import com.arcadedb.query.opencypher.ast.NodePattern;
import com.arcadedb.query.opencypher.ast.ParameterExpression;
import com.arcadedb.query.opencypher.ast.PathPattern;
import com.arcadedb.query.opencypher.ast.PropertyAccessExpression;
import com.arcadedb.query.opencypher.ast.QuantifiedPathPattern;
import com.arcadedb.query.opencypher.ast.RelationshipPattern;
import com.arcadedb.query.opencypher.ast.ShortestPathPattern;
import com.arcadedb.query.opencypher.ast.WhereClause;
import com.arcadedb.query.opencypher.executor.operators.InListValues;
import com.arcadedb.query.opencypher.executor.steps.AcyclicPathCheckStep;
import com.arcadedb.query.opencypher.executor.steps.BoundNodeCheckStep;
import com.arcadedb.query.opencypher.executor.steps.BoundRelationshipEndpointStep;
import com.arcadedb.query.opencypher.executor.steps.ExpandPathStep;
import com.arcadedb.query.opencypher.executor.steps.FilterPropertiesStep;
import com.arcadedb.query.opencypher.executor.steps.IndexSeekStep;
import com.arcadedb.query.opencypher.executor.steps.MatchEdgeByIdStep;
import com.arcadedb.query.opencypher.executor.steps.MatchEdgeByIndexStep;
import com.arcadedb.query.opencypher.executor.steps.MatchEdgeByTypeScanStep;
import com.arcadedb.query.opencypher.executor.steps.MatchNodeStep;
import com.arcadedb.query.opencypher.executor.steps.MatchRelationshipStep;
import com.arcadedb.query.opencypher.executor.steps.OptionalMatchStep;
import com.arcadedb.query.opencypher.executor.steps.QuantifiedPathStep;
import com.arcadedb.query.opencypher.executor.steps.ShortestPathStep;
import com.arcadedb.query.opencypher.executor.steps.UniqueKeyAnchor;
import com.arcadedb.query.opencypher.executor.steps.UnsatisfiableMatchStep;
import com.arcadedb.query.opencypher.executor.steps.ZeroLengthPathStep;
import com.arcadedb.query.opencypher.optimizer.statistics.CostModel;
import com.arcadedb.query.opencypher.optimizer.statistics.StatisticsProvider;
import com.arcadedb.query.opencypher.planner.CypherExecutionPlanner;
import com.arcadedb.query.opencypher.planner.ShortestPathOrder;
import com.arcadedb.query.opencypher.temporal.TemporalUtil;
import com.arcadedb.query.opencypher.traversal.QuantifiedPathConditions;
import com.arcadedb.query.opencypher.traversal.QuantifiedPathWalk;
import com.arcadedb.query.opencypher.traversal.ShortestPathSearch;
import com.arcadedb.query.opencypher.optimizer.plan.PhysicalPlan;
import com.arcadedb.index.FloatingKeyBound;
import com.arcadedb.index.TypeIndex;
import com.arcadedb.query.opencypher.query.WithoutKeyIndexes;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.VertexType;
import com.arcadedb.security.SecurityHelper;
import com.arcadedb.query.sql.executor.AbstractExecutionStep;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.MultiValue;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;

/**
 * Builds the steps of one MATCH clause: the scan or seek of each node, the expansion of each hop, the WHERE applied where
 * the earliest step can decide it, and the OPTIONAL wrapping. It picks where a pattern starts - an edge index, a
 * vertex pinned by a UNIQUE key, the indexed end of a variable-length path - and the order of the pattern's independent
 * parts, and hands out the internal names of the anonymous nodes and relationships of the statement.
 * <p>
 * Split out of {@link CypherStepBuilder}, whose three paths each call it for the MATCH clauses they meet.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
final class MatchStepBuilder {
  private final CypherExecutionPlan     plan;
  private final DatabaseInternal        database;
  private final CypherStatement         statement;
  private final PhysicalPlan            physicalPlan;
  private final HopEdgeTrackingAnalyzer hopEdges;
  private final FilterPushdown          filterPushdown;

  // Query-level counter for unique anonymous variable names across MATCH clauses
  private int anonymousVarCounter = 0;

  MatchStepBuilder(final CypherExecutionPlan plan, final DatabaseInternal database, final CypherStatement statement,
      final PhysicalPlan physicalPlan, final HopEdgeTrackingAnalyzer hopEdges, final FilterPushdown filterPushdown) {
    this.plan = plan;
    this.database = database;
    this.statement = statement;
    this.physicalPlan = physicalPlan;
    this.hopEdges = hopEdges;
    this.filterPushdown = filterPushdown;
  }

  /** The next number of the statement's internal names, which no two anonymous nodes or relationships may share. */
  int nextAnonymousId() {
    return anonymousVarCounter++;
  }

  /**
   * Builds execution step for a MATCH clause.
   * Backward-compatible overload without bound variable tracking.
   */
  AbstractExecutionStep buildMatchStep(final MatchClause matchClause, AbstractExecutionStep currentStep,
      final CommandContext context) {
    return buildMatchStep(matchClause, currentStep, context, new HashSet<>());
  }

  /**
   * Builds execution step for a MATCH clause with bound variable tracking.
   *
   * @param matchClause    the MATCH clause to build
   * @param currentStep    current step in the execution chain
   * @param context        command context
   * @param boundVariables set of variable names already bound in previous steps (updated in-place)
   */
  AbstractExecutionStep buildMatchStep(final MatchClause matchClause, AbstractExecutionStep currentStep,
      final CommandContext context, final Set<String> boundVariables) {
    if (!matchClause.hasPathPatterns()) {
      return currentStep;
    }

    // A relationship variable named by two patterns of this clause is a relationship that would be in the row twice, which
    // relationship uniqueness forbids: the clause cannot match, and answers no row (issue #13867). Decided here, before any
    // scan is built, rather than by binding the variable again in the second pattern, which answered the same edge twice.
    // The optimizer decides it alike (CypherOptimizer).
    final String repeatedRelationshipVariable = matchClause.unsatisfiableRepeatedRelationshipVariable();
    if (repeatedRelationshipVariable != null)
      return buildUnsatisfiableMatchStep(matchClause, UnsatisfiableMatchStep.repeatedRelationshipVariable(repeatedRelationshipVariable,
          context), currentStep, context, boundVariables);

    // A conjunct of the WHERE made of literals that is never true (WHERE false) leaves the clause nothing to match, whichever rows
    // reach it: no scan is opened to filter every vertex it reads away (issue #15432)
    if (matchClause.hasWhereClause() && RowIndependentPredicates.hasConjunctThatNeverHolds(
        matchClause.getWhereClause().getConditionExpression(), context))
      return buildUnsatisfiableMatchStep(matchClause, UnsatisfiableMatchStep.whereNeverHolds(labelsOf(matchClause), context),
          currentStep, context, boundVariables);

    final AbstractExecutionStep stepBeforeMatch = currentStep;
    // Handed to every relationship step of this clause BY REFERENCE, never copied: a step built for an early
    // hop has to observe the names later hops add, and it does because planning finishes long before the first
    // row is pulled. Copying it at a call site "to be safe" would give that step a scope missing the very
    // variables the uniqueness rule has to compare against, which is the bug this whole file's #7165 comments
    // are about, reintroduced one hop at a time.
    final Set<String> matchVariables = new HashSet<>();
    // The other half of the relationship-uniqueness scope: see HopEdgeTrackingAnalyzer.clauseRelationshipVariables().
    final Set<String> clauseRelVariables = HopEdgeTrackingAnalyzer.clauseRelationshipVariables(matchClause);
    // The variables the shortestPath() / allShortestPaths() patterns of this clause bind (the path and its relationship list), and
    // the relationship-uniqueness scope the hop steps check: see uniquenessScopeOf()
    final List<String> shortestPathVariables = hasShortestPathPattern(matchClause) ? new ArrayList<>(2) : null;
    final Set<String> uniquenessScope = uniquenessScopeOf(matchVariables, shortestPathVariables);
    final boolean isOptional = matchClause.isOptional();
    // The WHERE conjuncts a node step of this clause already decides on every row it passes on: a later node step does not take
    // them again, and the clause's filter applies only the rest (issue #11102). By identity: the conjuncts are the parsed nodes.
    final Set<BooleanExpression> pushedConjuncts = Collections.newSetFromMap(new IdentityHashMap<>());

    // The WHERE conjuncts that read only what the clauses before this one bound answer the same on every row the patterns produce from
    // one input row: they filter the input rows, once each, before the patterns fan out, where the clause's filter evaluated them once
    // per row produced (issues #15390, #15417)
    if (!isOptional && stepBeforeMatch != null && matchClause.hasWhereClause()) {
      final List<BooleanExpression> inputConjuncts = FilterPushdown.extractInputConjuncts(matchClause, boundVariables,
          statement.isReadOnly());
      if (!inputConjuncts.isEmpty()) {
        BooleanExpression condition = null;
        for (final BooleanExpression conjunct : inputConjuncts)
          condition = condition == null ? conjunct : new LogicalExpression(LogicalExpression.Operator.AND, condition, conjunct);
        final FilterPropertiesStep inputFilter = new FilterPropertiesStep(new WhereClause(condition), context);
        inputFilter.setPrevious(currentStep);
        currentStep = inputFilter;
        pushedConjuncts.addAll(inputConjuncts);
      }
    }

    // Reorder independent (disconnected) comma-separated pattern parts so the expensive edge-bearing
    // component drives the Cartesian product as the outer loop regardless of the written order
    // (issue #5117). The legacy path chains parts left-deep and re-executes every later part once per
    // outer row; writing a cheap standalone node first would otherwise re-run an expensive traversal
    // once per node. The passes that rank independent components are scoped to a leading, non-optional MATCH (no prior input
    // row) so they never interact with input-driven reverse-traversal or OPTIONAL null semantics; the connectivity order of the
    // parts of one component (issue #14373) also applies to a MATCH after another clause and to an OPTIONAL MATCH, whose
    // matches are the same whatever order its patterns are walked in, and which know the variables the earlier clauses bound.
    // Cartesian product is commutative, so the result set is unchanged.
    List<PathPattern> pathPatterns = matchClause.getPathPatterns().size() > 1
        ? reorderIndependentComponents(matchClause.getPathPatterns(), stepBeforeMatch == null && !isOptional ? null : boundVariables)
        : matchClause.getPathPatterns();
    pathPatterns = ShortestPathOrder.ordered(whatAGroupReadsFirst(pathPatterns, boundVariables), matchClause, boundVariables);
    // Issue #15819: the checks taken out of the patterns that are not walked in the order written, and the prefixes of the split ones
    final List<DeferredPatternChecks> deferredChecks = new ArrayList<>(0);
    final Set<PathPattern> reversedPrefixes = Collections.newSetFromMap(new IdentityHashMap<>(0));
    if (DatabaseLinks.hasLinks(database)) {
      pathPatterns = deferChecksOfLinkedPatterns(pathPatterns, boundVariables, deferredChecks);
      pathPatterns = splitWhereBothEndsAreLinked(pathPatterns, matchClause.hasWhereClause() ? matchClause.getWhereClause() : statement.getWhereClause(),
          boundVariables, reversedPrefixes);
    }
    final List<BooleanExpression> postponedConditions = new ArrayList<>(0);
    // Never written back to the parsed clause: the patterns this clause walks back to front go in a copy
    boolean pathPatternsCopied = false;

    // Extract ID filters from WHERE clause (if present) for pushdown optimization
    final WhereClause whereClause = matchClause.hasWhereClause() ? matchClause.getWhereClause() :
        statement.getWhereClause();

    AbstractExecutionStep matchChainStart = null;

    for (int patternIndex = 0; patternIndex < pathPatterns.size(); patternIndex++) {
      // Issue #13621: a chain of fixed-length hops from an unbound node to one the row already holds is walked from the bound end
      // Issue #13603: so is a chain that ends on a node an index seek answers, when it starts from an unconstrained scan
      // Issue #15819: and one that starts from a node only a linked database has, when it ends on one of this database
      final boolean startsInLinkedDatabase = startsInLinkedDatabase(pathPatterns.get(patternIndex), whereClause, boundVariables, matchVariables);
      final boolean reversedChain = startsInLinkedDatabase || reversedPrefixes.contains(pathPatterns.get(patternIndex));
      if (startsInLinkedDatabase || startsFromBoundLastNode(pathPatterns, patternIndex, stepBeforeMatch, whereClause, boundVariables, matchVariables)
          || startsFromIndexedLastNode(pathPatterns.get(patternIndex), isOptional, whereClause, boundVariables, matchVariables,
          context)) {
        if (!pathPatternsCopied) {
          pathPatterns = new ArrayList<>(pathPatterns);
          pathPatternsCopied = true;
        }
        final PathPattern written = pathPatterns.get(patternIndex);
        final PathPattern backwards = PatternGraph.reversed(written);
        pathPatterns.set(patternIndex, written.hasPathVariable() ?
            new PathPattern(backwards.getNodes(), backwards.getRelationships(), written.getPathVariable()) :
            backwards);
      }
      final PathPattern pathPattern = pathPatterns.get(patternIndex);

      if (pathPattern.isSingleNode()) {
        final NodePattern nodePattern = pathPattern.getFirstNode();
        final String variable = nodePattern.getVariable() != null ? nodePattern.getVariable() :
            ("  nd" + nextAnonymousId());
        final boolean variableAlreadyBound = !matchVariables.add(variable) || boundVariables.contains(variable);

        // Optimization: when the variable is already bound from a previous clause AND
        // the new node pattern carries no additional constraints (no labels, no inline
        // properties), no MatchNodeStep is needed - the carried binding already satisfies
        // the empty constraint, as long as it is a node. A binding an earlier OPTIONAL MATCH
        // left null cannot match, so a BoundNodeCheckStep drops such a row instead of letting
        // it through as if the pattern had matched (issue #11761). When the pattern adds
        // labels or inline properties, MatchNodeStep runs so the constraints are checked
        // against the bound vertex (and a null binding is filtered out the same way - issue #4102).
        if (boundVariables.contains(variable)
            && !nodePattern.hasLabels()
            && !nodePattern.hasProperties()) {
          final BoundNodeCheckStep checkStep = new BoundNodeCheckStep(variable, context);
          if (currentStep != null && !(isOptional && matchChainStart == null))
            checkStep.setPrevious(currentStep);
          currentStep = checkStep;
          // The first step of an OPTIONAL chain is registered as its start: OptionalMatchStep feeds every input row
          // into matchChainStart, and the next pattern part re-seats matchChainStart on its own head, so a chain start
          // left null here would orphan this step (issue #6544).
          if (isOptional && matchChainStart == null)
            matchChainStart = checkStep;
          // Handle zero-length named paths: p = (n)
          final String singlePathVar = pathPattern.hasPathVariable() ? pathPattern.getPathVariable() : null;
          if (singlePathVar != null) {
            matchVariables.add(singlePathVar);
            final ZeroLengthPathStep zeroPathStep = new ZeroLengthPathStep(variable, singlePathVar, context);
            zeroPathStep.setPrevious(currentStep);
            currentStep = zeroPathStep;
          }
          continue;
        }

        // OPTIMIZATION: Extract ID filter for this variable to avoid Cartesian product
        final InListValues idFilter = CypherExecutionPlan.extractIdFilter(whereClause, variable);
        // OPTIMIZATION: Extract WHERE predicates referencing only available variables for pushdown
        final BooleanExpression pushdownFilter = filterPushdown.extractPushdownFilter(whereClause, variable,
            boundVariables, matchVariables, pushedConjuncts);
        final MatchNodeStep matchStep = FilterPushdown.takePushdown(new MatchNodeStep(variable, nodePattern, context, idFilter,
            pushdownFilter), pushedConjuncts);
        matchStep.setVariableAlreadyBound(variableAlreadyBound);

        if (isOptional) {
          if (matchChainStart == null) {
            matchChainStart = matchStep;
            currentStep = matchStep;
          } else {
            matchStep.setPrevious(currentStep);
            currentStep = matchStep;
          }
        } else {
          if (currentStep != null) {
            matchStep.setPrevious(currentStep);
          }
          currentStep = matchStep;
        }

        // Handle zero-length named paths: p = (n)
        // Note: matchChainStart must stay pointed at matchStep (the actual chain head that
        // OptionalMatchStep feeds each input row into) - it was already correctly assigned above.
        // Reassigning it to zeroPathStep here would make OptionalMatchStep call
        // zeroPathStep.setPrevious(...) directly, discarding the setPrevious(currentStep) link to
        // matchStep below and leaving zeroPathStep with no previous step (issue #6378).
        final String singlePathVar = pathPattern.hasPathVariable() ? pathPattern.getPathVariable() : null;
        if (singlePathVar != null) {
          matchVariables.add(singlePathVar);
          final ZeroLengthPathStep zeroPathStep = new ZeroLengthPathStep(variable, singlePathVar, context);
          zeroPathStep.setPrevious(currentStep);
          currentStep = zeroPathStep;
        }
      } else if (pathPattern instanceof ShortestPathPattern) {
        final ShortestPathSteps steps = planShortestPath((ShortestPathPattern) pathPattern, matchClause, whereClause, boundVariables,
            matchVariables, shortestPathVariables, pushedConjuncts, currentStep, context);
        currentStep = steps.last();
        if (isOptional && matchChainStart == null)
          matchChainStart = steps.first();
      } else {
        // Issue #740: drive a single-hop pattern from the edge type's own index when the endpoints are
        // unselective and the edge carries a full-key equality filter, mirroring the SQL FETCH FROM INDEX
        // path. Only attempted as the leading (seed) step of a non-optional MATCH whose WHERE clause is
        // re-applied above, so the index seek is always a safe prefilter.
        if (!isOptional && currentStep == null) {
          // A relationship the WHERE clause pins by id is fetched by RID with its endpoints (issue #12134)
          final MatchEdgeByIdStep edgeIdSeed = tryBuildEdgeIdSeed(matchClause, pathPatterns, patternIndex, boundVariables,
              matchVariables, context);
          if (edgeIdSeed != null) {
            currentStep = edgeIdSeed;
            continue;
          }
          final MatchEdgeByIndexStep edgeIndexSeed = tryBuildEdgeIndexScanSeed(matchClause, pathPatterns, patternIndex,
              boundVariables, matchVariables, context);
          if (edgeIndexSeed != null) {
            currentStep = edgeIndexSeed;
            continue;
          }
          // Issue #11874: no index answers the relationship's predicate, which a scan of its types' buckets answers when it
          // requires a property of the relationship, instead of a scan of every vertex and a walk of every edge list
          final MatchEdgeByTypeScanStep edgeTypeScanSeed = tryBuildEdgeTypeScanSeed(matchClause, pathPatterns, patternIndex,
              boundVariables, matchVariables, pushedConjuncts, context);
          if (edgeTypeScanSeed != null) {
            currentStep = edgeTypeScanSeed;
            continue;
          }
        }

        NodePattern sourceNode = pathPattern.getFirstNode();
        String sourceVar = sourceNode.getVariable() != null ? sourceNode.getVariable() :
            ("  src" + nextAnonymousId());
        final String writtenSourceVar = sourceVar;

        final boolean reversedFromIndexedAnchor =
            shouldReverseVariableLengthPathFromIndexedAnchor(matchClause, pathPattern);
        boolean reversed = reversedFromIndexedAnchor;
        if (reversed) {
          sourceNode = pathPattern.getLastNode();
          sourceVar = sourceNode.getVariable();
        }

        // Check if source node variable is already bound (either from previous MATCH or
        // from earlier patterns in this same MATCH clause)
        boolean sourceAlreadyBound = stepBeforeMatch != null &&
            (boundVariables.contains(sourceVar) || matchVariables.contains(sourceVar));

        // OPTIMIZATION: For single-hop patterns where source is unbound but target IS bound,
        // reverse the traversal direction. Instead of scanning all source vertices and checking
        // if each connects to the bound target (O(N)), start from the bound target and follow
        // edges in the reverse direction (O(degree)).
        // Example: OPTIONAL MATCH (c:Comment)-[:COMMENTED_ON]->(q) where q is bound
        // Without reversal: scan all Comments → check if each connects to q (slow!)
        // With reversal: start from q → follow INCOMING COMMENTED_ON edges (fast!)
        // The target is bound by a clause before this MATCH or by an earlier pattern of it, MATCH (q), (c:Comment)-[:COMMENTED_ON]->(q)
        // being no different from MATCH (q) MATCH (c:Comment)-[:COMMENTED_ON]->(q) (issue #14403); a source an earlier pattern
        // bound too is a check between two bound nodes, which stays a walk from the source. So does a hop whose relationship or
        // target reads a variable the walk back binds after it checks them (reversedHopReadsOnlyWhatTheRowHolds).
        // A variable-length hop is walked back the same way when the walk back reaches the same paths (issue #15418)
        if (!reversed && !sourceAlreadyBound && pathPattern.getRelationshipCount() == 1
            && (!pathPattern.getRelationship(0).isVariableLength() || isWalkableBackwards(pathPattern, boundVariables, matchVariables))) {
          final NodePattern targetNode = pathPattern.getLastNode();
          final String targetVar = targetNode.getVariable();
          if (rowHoldsLastNode(pathPatterns, patternIndex, targetVar, stepBeforeMatch, whereClause, boundVariables, matchVariables)
              && (stepBeforeMatch != null || !matchVariables.contains(sourceVar))
              && reversedHopReadsOnlyWhatTheRowHolds(pathPattern, boundVariables, matchVariables)) {
            // Target IS bound - reverse the traversal. Over an edge type declared unidirectional the reversed hop
            // reads the incoming side no vertex stores, which the step answers through the query's lookup
            // (issue #8625): one scan of the type instead of a scan of the source side for every bound target.
            reversed = true;
            sourceNode = targetNode;
            sourceVar = targetVar;
            sourceAlreadyBound = true;
          }
        }

        // Issue #14347: a first relationship an earlier clause bound (a SEARCH, a WITH, an UNWIND, a CALL ... YIELD) starts the
        // pattern from the end of that edge the hop leaves from, instead of a scan of every vertex the source allows, repeated
        // for every row, and a walk of all their edges to find the one the row holds
        final String seedRelationshipVar = !reversed && !sourceAlreadyBound && stepBeforeMatch != null
            && pathPattern.getRelationshipCount() > 0 && isBoundRelationship(pathPattern.getRelationship(0), boundVariables) ?
            pathPattern.getRelationship(0).getVariable() :
            null;

        // Issue #12134: a single hop whose target the WHERE clause pins by id, and whose source it does not, starts from the target:
        // one lookup by RID and a walk of its edges, instead of a scan of every source vertex and a filter on what it reaches.
        // Not when the target's own pattern or the relationship reads a row value (an inline map such as {x: a.x}, a dynamic label,
        // an inline WHERE): matched first, it would read the source before the source is bound and reject the match
        if (!reversed && !sourceAlreadyBound && seedRelationshipVar == null && !isOptional && !pathPattern.hasPathVariable()
            && pathPattern.getRelationshipCount() == 1 && !pathPattern.getRelationship(0).isVariableLength()
            && !(pathPattern.getRelationship(0) instanceof QuantifiedPathPattern)
            && isRowIndependentRelationship(pathPattern.getRelationship(0))) {
          final NodePattern targetNode = pathPattern.getLastNode();
          final String targetVar = targetNode.getVariable();
          if (targetVar != null && !targetVar.equals(sourceVar) && !boundVariables.contains(targetVar)
              && !matchVariables.contains(targetVar) && isRowIndependentPattern(targetNode)
              && CypherExecutionPlan.extractIdFilter(whereClause, targetVar) != null
              && CypherExecutionPlan.extractIdFilter(whereClause, sourceVar) == null) {
            reversed = true;
            sourceNode = targetNode;
            sourceVar = targetVar;
          }
        }

        // Issue #12149: a single hop from an unlabelled, unconstrained source to a target a UNIQUE index pins starts from the
        // target: an index lookup and a walk of its relationships backwards, instead of a scan of every vertex of every type
        // (repeated for every row an UNWIND or a WITH hands over) and an expansion of all of them
        if (!reversed && !sourceAlreadyBound && seedRelationshipVar == null
            && startsFromUniquelyKeyedTarget(pathPattern, sourceNode, sourceVar, whereClause, isOptional, boundVariables,
            matchVariables)) {
          final NodePattern targetNode = pathPattern.getLastNode();
          reversed = true;
          sourceNode = targetNode;
          sourceVar = targetNode.getVariable() != null ? targetNode.getVariable() : ("  tgt" + nextAnonymousId());
        }

        // Issue #15819: a hop whose first node only a linked database has starts from the other one, which this database has
        if (!reversed && !sourceAlreadyBound && seedRelationshipVar == null && pathPattern.getRelationshipCount() == 1
            && !(pathPattern.getRelationship(0) instanceof QuantifiedPathPattern)
            && LinkedPatterns.startsElsewhere(database.getSchema(), pathPattern)
            && !(whereClause != null && LinkedPatterns.isPinnedById(whereClause.getConditionExpression(), sourceVar))
            && pathPattern.getRelationship(0).getPropertiesParameterName() == null
            && pathPattern.getLastNode().getPropertiesParameterName() == null
            && reversedHopReadsOnlyWhatTheRowHolds(pathPattern, boundVariables, matchVariables)) {
          final NodePattern targetNode = pathPattern.getLastNode();
          final String targetVar = targetNode.getVariable() != null ? targetNode.getVariable() : ("  tgt" + nextAnonymousId());
          if (!targetVar.equals(sourceVar) && !boundVariables.contains(targetVar) && !matchVariables.contains(targetVar)) {
            reversed = true;
            sourceNode = targetNode;
            sourceVar = targetVar;
          }
        }

        final boolean rowHoldsSource = sourceAlreadyBound || seedRelationshipVar != null || boundVariables.contains(sourceVar)
            || matchVariables.contains(sourceVar);
        if (!sourceAlreadyBound) {
          matchVariables.add(sourceVar);
        }

        // Always create MatchNodeStep even for bound variables - it handles them
        // correctly (uses bound vertex and validates labels/properties)
        // A source seeded from a bound relationship is bound when its node step runs, which then checks only its labels and
        // inline map: the WHERE stays with the clause's filter
        final boolean sourceBoundWhenMatched = sourceAlreadyBound || seedRelationshipVar != null;
        final InListValues sourceIdFilter = sourceBoundWhenMatched ? null : CypherExecutionPlan.extractIdFilter(whereClause, sourceVar);
        final BooleanExpression sourcePushdown = sourceBoundWhenMatched ? null :
            filterPushdown.extractPushdownFilter(whereClause, sourceVar, boundVariables, matchVariables, pushedConjuncts);
        if (seedRelationshipVar != null) {
          final BoundRelationshipEndpointStep seedStep = new BoundRelationshipEndpointStep(seedRelationshipVar, sourceVar,
              pathPattern.getRelationship(0).getDirection(), context);
          if (isOptional && matchChainStart == null)
            matchChainStart = seedStep;
          else
            seedStep.setPrevious(currentStep);
          currentStep = seedStep;
        }
        final AbstractExecutionStep sourceStep;
        if (reversedFromIndexedAnchor && physicalPlan.getAnchor().getPropertyValue() instanceof InListValues) {
          // The seek decides none of the pushdown: it stays with the clause's filter
          final var anchor = physicalPlan.getAnchor();
          sourceStep = new IndexSeekStep(anchor.getVariable(), anchor.getIndex().getTypeName(),
              anchor.getPropertyName(), anchor.getPropertyValue(), anchor.getIndex().getIndexName(),
              anchor.getIndex().getPropertyNames(),
              anchor.getEstimatedCost(), anchor.getEstimatedCardinality(), context);
        } else {
          final MatchNodeStep nodeStep = FilterPushdown.takePushdown(new MatchNodeStep(sourceVar, sourceNode, context, sourceIdFilter,
              sourcePushdown), pushedConjuncts);
          nodeStep.setVariableAlreadyBound(rowHoldsSource);
          sourceStep = nodeStep;
        }

        if (isOptional) {
          if (matchChainStart == null) {
            matchChainStart = sourceStep;
            currentStep = sourceStep;
          } else {
            sourceStep.setPrevious(currentStep);
            currentStep = sourceStep;
          }
        } else {
          if (currentStep != null) {
            sourceStep.setPrevious(currentStep);
          }
          currentStep = sourceStep;
        }

        final String pathVariable = pathPattern.hasPathVariable() ? pathPattern.getPathVariable() : null;
        if (pathVariable != null) {
          matchVariables.add(pathVariable);
        }

        // Handle zero-length named paths: p = (n) with no relationships
        if (pathVariable != null && pathPattern.getRelationshipCount() == 0) {
          final ZeroLengthPathStep zeroPathStep = new ZeroLengthPathStep(sourceVar, pathVariable, context);
          if (isOptional) {
            if (matchChainStart == null) {
              zeroPathStep.setPrevious(currentStep);
              matchChainStart = zeroPathStep;
            } else
              zeroPathStep.setPrevious(currentStep);
          } else
            zeroPathStep.setPrevious(currentStep);
          currentStep = zeroPathStep;
        }

        // Track current source variable through multi-hop patterns
        // For the first hop, use sourceVar; for subsequent hops, use the previous targetVar
        String currentSourceVar = sourceVar;

        // Smart GAV eligibility: for each anonymous hop, check whether any other hop of the same MATCH
        // clause - this pattern part or another one across a comma - could be the same physical edge. If
        // none can, a null relVar enables the fast path (GAV/CSR). If one can, generate an internal
        // anonymous variable to force edge-loading, so relationship uniqueness has something to compare.
        final boolean[] hopNeedsEdgeTracking = hopEdges.computeHopEdgeTrackingNeeds(pathPatterns, patternIndex);

        for (int i = 0; i < pathPattern.getRelationshipCount(); i++) {
          final RelationshipPattern relPattern = pathPattern.getRelationship(i);
          final NodePattern targetNode = pathPattern.getNode(i + 1);
          // Named edge: keep user variable if actually referenced in the query or if VLP
          // (VLP steps always need the variable for pre-bound path validation).
          // For unreferenced fixed-length edges, treat as anonymous for GAV eligibility.
          // Anonymous edge: null if GAV-eligible, internal var if edge tracking needed.
          final String relVar;
          if (relPattern instanceof QuantifiedPathPattern)
            // A quantified group binds no relationship of its own: its inner relationship variables are
            // group variables bound to lists by QuantifiedPathWalk, and it does its own isomorphism
            // bookkeeping. Handing it a synthetic edge-tracking variable would register a name in
            // matchVariables that nothing ever binds.
            relVar = null;
          else if (relPattern.getVariable() != null && !relPattern.getVariable().isEmpty()) {
            if (relPattern.isVariableLength() || !deferredChecks.isEmpty() || CypherVariableUsage.isEdgeVariableReferenced(statement, relPattern.getVariable())
                || boundVariables.contains(relPattern.getVariable()))
              relVar = relPattern.getVariable();
            else
              relVar = hopNeedsEdgeTracking[i] ? ("  rel" + nextAnonymousId()) : null;
          } else
            relVar = hopNeedsEdgeTracking[i] ? ("  rel" + nextAnonymousId()) : null;
          String targetVar = targetNode.getVariable() != null ? targetNode.getVariable() :
              ("  tgt" + nextAnonymousId());

          // When reversed, swap source/target variables and use the original source as target.
          // This mapping only holds for a single-relationship pattern: the written source is the
          // end of the one reversed hop. Every entry point into `reversed` enforces that (the
          // bound-target reversal above, the id-pinned target one of issue #12134, the uniquely keyed target one of issue #12149 and
          // shouldReverseVariableLengthPathFromIndexedAnchor);
          // reversing a longer pattern requires rebuilding the whole pattern back to front.
          final String effectiveSourceVar;
          final String effectiveTargetVar;
          final NodePattern effectiveTargetNode;
          final Direction directionOverride;
          if (reversed) {
            effectiveSourceVar = currentSourceVar; // already swapped to bound target
            effectiveTargetVar = writtenSourceVar;
            targetVar = effectiveTargetVar;
            effectiveTargetNode = pathPattern.getFirstNode(); // original source becomes target for label filtering
            directionOverride = relPattern.getDirection().reverse();
          } else {
            effectiveSourceVar = currentSourceVar;
            effectiveTargetVar = targetVar;
            effectiveTargetNode = targetNode;
            directionOverride = null;
          }

          // Issue #11699: a target pinned by an equality on every column of a UNIQUE index is one vertex at most. Seeking
          // it before the hop binds both ends, so the hop reads the edges joining the pair off the shorter edge list
          // instead of every edge of the source and a filter on the target. Only from a source that is itself one vertex
          // per row (bound already, or uniquely keyed too), where the seek costs one index lookup per row at most, and with
          // key values readable before the hop: a literal, a parameter, or a variable an earlier clause bound (an UNWIND or WITH
          // row, which the seek reads off the row it runs on). One naming a variable of this pattern has nothing to read yet
          final boolean seekTarget = !isOptional && !reversed && i == 0 && !relPattern.isVariableLength()
              && !(relPattern instanceof QuantifiedPathPattern) && !boundVariables.contains(effectiveTargetVar)
              && !matchVariables.contains(effectiveTargetVar) && (sourceAlreadyBound || isUniquelyKeyed(sourceNode))
              && isUniquelyKeyed(effectiveTargetNode) && readsOnlyEarlierClauses(effectiveTargetNode.getProperties(), boundVariables);

          // Track relationship and target variables for cross-MATCH uniqueness scoping.
          // Only add variables that are NEW to this MATCH clause — already-bound variables
          // (from previous MATCHes or WITH) should not be treated as new match variables,
          // otherwise OPTIONAL MATCH will incorrectly classify them when setting NULLs.
          if (relVar != null && !boundVariables.contains(relVar))
            matchVariables.add(relVar);
          if (!boundVariables.contains(effectiveTargetVar))
            matchVariables.add(effectiveTargetVar);
          if (seekTarget) {
            final MatchNodeStep targetSeek = new MatchNodeStep(effectiveTargetVar, effectiveTargetNode, context);
            targetSeek.setPrevious(currentStep);
            currentStep = targetSeek;
          }

          AbstractExecutionStep nextStep;
          if (relPattern instanceof QuantifiedPathPattern quantified) {
            // GQL Quantified Path Pattern, Phase B (issue #4531): a repeated inner sub-pattern that no
            // variable-length hop can express. Its inner variables surface here as group variables.
            nextStep = quantifiedPathStep(effectiveSourceVar, effectiveTargetVar, effectiveTargetNode, pathPattern, quantified,
                pathPatterns, hopNeedsEdgeTracking[i], boundVariables, matchVariables, uniquenessScope, clauseRelVariables,
                postponedConditions, context);
          } else if (relPattern.isVariableLength()) {
            // DFS, not BFS: DFS's active stack is bounded by maxHops regardless of branching
            // factor, while BFS's frontier queue must hold an entire level's children before it
            // can dequeue the first one - level-order expansion via a single FIFO queue offers no
            // way around that. A MATCH's result order is unspecified without ORDER BY, so this is
            // a pure implementation-strategy change, not a semantic one (#6097).
            final ExpandPathStep expandPath = new ExpandPathStep(effectiveSourceVar, pathVariable, relVar, effectiveTargetVar,
                relPattern, false, effectiveTargetNode, pathPattern.getEffectivePathMode(), uniquenessScope,
                clauseRelVariables, directionOverride, reversed || reversedChain, context);
            // Nothing downstream can tell two paths between the same pair apart: report each end vertex once (#10062)
            if (VariableLengthDistinctEndpoints.applies(statement, pathPattern, relPattern,
                pathPattern.getFirstNode().getVariable(), pathPattern.getLastNode().getVariable(), pathVariable))
              expandPath.withDistinctEndpoints();
            nextStep = expandPath;
          } else {
            // #6311: the names a hop must identity-check its target against are the ones the row already
            // carries when the hop RUNS: everything bound before this MATCH plus everything this MATCH has
            // bound so far (earlier comma-separated patterns, earlier hops). Snapshot them here rather than
            // handing the step the planner's live `boundVariables` set: that set is mutated after the clause
            // is planned - which is what used to supply this clause's own variables - and a following WITH
            // clears it, so the join on a variable shared between two patterns of the SAME MATCH silently
            // degraded into a Cartesian product the moment a `WITH *` followed.
            //
            // The snapshot also carries this hop's own target and relationship names, added just above. That is
            // deliberate and costs nothing: the check reads a name only when the row ALSO already holds a vertex
            // under it, and a name this hop is about to bind for the first time is absent from the row. Excluding
            // them would instead need the set rebuilt per hop in the opposite order, for no gain.
            final Set<String> targetIdentityVars = new HashSet<>(boundVariables);
            targetIdentityVars.addAll(matchVariables);

            // An IN hop over an edge type declared unidirectional reads the incoming side no vertex stores: the step
            // answers it through the query's lookup (issue #8625), so the hop is walked as written. The
            // relationship-uniqueness scope is published once the clause is complete.
            nextStep = new MatchRelationshipStep(effectiveSourceVar, relVar, effectiveTargetVar, relPattern,
                pathVariable, effectiveTargetNode, targetIdentityVars, uniquenessScope, clauseRelVariables,
                directionOverride, reversed || reversedChain, context);
          }

          // Update source for next hop in multi-hop patterns
          currentSourceVar = effectiveTargetVar;

          if (isOptional && matchChainStart == null) {
            matchChainStart = nextStep;
            currentStep = nextStep;
          } else {
            nextStep.setPrevious(currentStep);
            currentStep = nextStep;
          }
        }

        // ACYCLIC over the whole path, which no hop of it sees (issue #14826)
        currentStep = AcyclicPathCheckStep.appendIfNeeded(pathPattern, pathVariable, currentStep, context);
      }
    }

    currentStep = appendFilters(postponedConditions, currentStep, context);
    for (final DeferredPatternChecks deferred : deferredChecks) {
      final FilterPropertiesStep deferredStep = new FilterPropertiesStep(new WhereClause(deferred.predicate()), context);
      deferredStep.setPrevious(currentStep);
      currentStep = deferredStep;
    }

    // Apply WHERE clause scoped to this MATCH: only what no node step of the clause decided already (issue #11102)
    final WhereClause residualWhere = FilterPushdown.residualWhere(matchClause, pushedConjuncts);
    if (residualWhere != null && currentStep != null) {
      final FilterPropertiesStep filterStep = new FilterPropertiesStep(residualWhere, context);

      if (isOptional) {
        filterStep.setPrevious(currentStep);
        currentStep = filterStep;
        if (matchChainStart == null) {
          matchChainStart = filterStep;
        }
      } else {
        filterStep.setPrevious(currentStep);
        currentStep = filterStep;
      }
    }

    // Wrap in OptionalMatchStep if this is an OPTIONAL MATCH
    if (isOptional && matchChainStart != null) {
      final OptionalMatchStep optionalStep =
          new OptionalMatchStep(matchChainStart, currentStep, matchVariables, context);
      rememberOptionalMatches(optionalStep, matchClause);

      if (stepBeforeMatch != null) {
        optionalStep.setPrevious(stepBeforeMatch);
      }
      currentStep = optionalStep;
    }

    // Update bound variables with newly bound variables from this MATCH
    boundVariables.addAll(matchVariables);
    publishUniquenessScope(uniquenessScope, matchVariables, shortestPathVariables);

    return currentStep;
  }

  /**
   * The step of a quantified group, whose variables are added to {@code matchVariables}, for either builder.
   *
   * @param hopNeedsEdgeTracking whether another hop of the clause could walk a relationship of the group again: the ones without a
   *                             variable go on the row then (issue #14097)
   * @param postponedConditions  receives the conditions of the group that read a name the clause binds after it (#15593): they are to
   *                             be tested once the patterns of the clause are matched, see {@link #appendFilters}
   */
  QuantifiedPathStep quantifiedPathStep(final String sourceVariable, final String targetVariable, final NodePattern targetNode,
      final PathPattern path, final QuantifiedPathPattern group, final List<PathPattern> pathPatterns, final boolean hopNeedsEdgeTracking,
      final Set<String> boundVariables, final Set<String> matchVariables, final Set<String> uniquenessScope,
      final Set<String> clauseRelVariables, final List<BooleanExpression> postponedConditions, final CommandContext context) {
    final Set<String> boundLater = new HashSet<>();
    for (final PathPattern other : pathPatterns)
      CypherExecutionPlanner.addNamesOf(other, boundLater);
    boundLater.removeAll(matchVariables);
    final String pathVariable = path.hasPathVariable() ? path.getPathVariable() : null;
    if (pathVariable != null)
      // On the row from the first hop on, but not whole
      boundLater.add(pathVariable);
    boundLater.removeAll(boundVariables);
    group.getGroupVariables().forEach(boundLater::remove);

    final QuantifiedPathConditions conditions = QuantifiedPathConditions.of(group, false, sourceVariable, targetVariable, boundLater);
    QuantifiedPathWalk.Lists lists = QuantifiedPathWalk.Lists.of(group,
        QuantifiedPathWalk.anonymousRelationshipVariables(group, hopNeedsEdgeTracking, this::nextAnonymousId));
    if (conditions.hasPostponed()) {
      lists = lists.allNamed(() -> "  grp" + nextAnonymousId());
      postponedConditions.add(conditions.postponed(false, lists.nodes(), lists.relationships()));
    }
    for (final String[] names : List.of(lists.nodes(), lists.relationships()))
      for (final String name : names)
        if (name != null && !boundVariables.contains(name))
          matchVariables.add(name);
    return new QuantifiedPathStep(sourceVariable, targetVariable, pathVariable, group, lists, conditions, targetNode, uniquenessScope,
        clauseRelVariables, path.getEffectivePathMode(), context);
  }

  /** {@code lastStep} followed by a filter for each of {@code conditions}. */
  static AbstractExecutionStep appendFilters(final List<BooleanExpression> conditions, final AbstractExecutionStep lastStep,
      final CommandContext context) {
    AbstractExecutionStep current = lastStep;
    for (final BooleanExpression condition : conditions) {
      final FilterPropertiesStep filter = new FilterPropertiesStep(new WhereClause(condition), context);
      filter.setPrevious(current);
      current = filter;
    }
    return current;
  }

  /** The steps of a shortest path: the first one of them, which is the only one when nothing is asked of its ends, and the last. */
  record ShortestPathSteps(AbstractExecutionStep first, AbstractExecutionStep last) {
  }

  /**
   * Plans a {@code shortestPath()} or {@code allShortestPaths()} pattern: its two ends are matched first, then the path between them
   * is searched. The names it binds are added to {@code matchVariables}, and the ones the search binds to {@code shortestPathVariables}.
   *
   * @param where the WHERE its conditions are pushed down from
   */
  ShortestPathSteps planShortestPath(final ShortestPathPattern pattern, final MatchClause matchClause, final WhereClause where,
      final Set<String> boundVariables, final Set<String> matchVariables, final List<String> shortestPathVariables,
      final Set<BooleanExpression> pushedConjuncts, final AbstractExecutionStep currentStep, final CommandContext context) {
    final NodePattern sourceNode = pattern.getFirstNode();
    final NodePattern targetNode = pattern.getLastNode();
    final String sourceVar = sourceNode.getVariable() != null ? sourceNode.getVariable() : "  src" + nextAnonymousId();
    final String targetVar = targetNode.getVariable() != null ? targetNode.getVariable() : "  tgt" + nextAnonymousId();
    final String pathVariable = pattern.hasPathVariable() ? pattern.getPathVariable() : null;

    // The path variable is tracked once the ShortestPathStep that binds it is planned: the endpoints' node steps run before
    // it, so a predicate on the path pushed into one of them read an unbound path and dropped every row (issue #11102)
    final AbstractExecutionStep source = planShortestPathEnd(sourceVar, sourceNode, where, boundVariables, matchVariables, pushedConjuncts,
        currentStep, context);
    final AbstractExecutionStep target = planShortestPathEnd(targetVar, targetNode, where, boundVariables, matchVariables, pushedConjuncts,
        source != null ? source : currentStep, context);

    // A WHERE conjunct on the path variable restricts the paths the search may answer, not only the one it found first (issue #13574)
    final String relationshipVariable = ShortestPathSearch.newRelationshipVariableOf(pattern, boundVariables, matchVariables);
    final ShortestPathStep search = new ShortestPathStep(sourceVar, targetVar, pathVariable, pattern,
        FilterPushdown.extractShortestPathPredicate(where, pathVariable, relationshipVariable, boundVariables, matchVariables, matchClause,
            statement), context);
    final AbstractExecutionStep before = target != null ? target : source != null ? source : currentStep;
    if (before != null)
      search.setPrevious(before);
    for (final String variable : new String[] { pathVariable, relationshipVariable })
      if (variable != null) {
        matchVariables.add(variable);
        shortestPathVariables.add(variable);
      }
    return new ShortestPathSteps(source != null ? source : target != null ? target : search, search);
  }

  /**
   * The step that finds an end of a shortest path, or checks what the pattern asks of one that is bound already (#15593); null when
   * there is nothing to check.
   */
  private AbstractExecutionStep planShortestPathEnd(final String variable, final NodePattern node, final WhereClause where,
      final Set<String> boundVariables, final Set<String> matchVariables, final Set<BooleanExpression> pushedConjuncts,
      final AbstractExecutionStep currentStep, final CommandContext context) {
    final boolean bound = boundVariables.contains(variable) || matchVariables.contains(variable);
    if (bound && !node.hasLabels() && !node.hasDynamicLabels() && !node.hasProperties())
      return null;
    final MatchNodeStep step = FilterPushdown.takePushdown(new MatchNodeStep(variable, node, context,
        CypherExecutionPlan.extractIdFilter(where, variable),
        filterPushdown.extractPushdownFilter(where, variable, boundVariables, matchVariables, pushedConjuncts)), pushedConjuncts);
    step.setVariableAlreadyBound(bound);
    if (currentStep != null)
      step.setPrevious(currentStep);
    // OPTIONAL MATCH nulls what its clause binds, and is not to null what the row had before it
    if (!bound)
      matchVariables.add(variable);
    return step;
  }

  /** Whether a pattern of {@code matchClause} is a shortestPath() / allShortestPaths() pattern. */
  static boolean hasShortestPathPattern(final MatchClause matchClause) {
    for (final PathPattern pathPattern : matchClause.getPathPatterns())
      if (pathPattern instanceof ShortestPathPattern)
        return true;
    return false;
  }

  /**
   * The relationship-uniqueness scope the hop steps of a MATCH clause check (their {@code clauseVariables}), handed to them by
   * reference like {@code matchVariables}: the variables the clause binds, less the path and relationship variables of its
   * shortestPath() / allShortestPaths() patterns. A shortest path takes part in no relationship uniqueness with the other patterns
   * of its clause, in either order, so a hop written after it must still be able to bind an edge of the path (issue #14996).
   * <p>
   * {@code matchVariables} itself when the clause has no shortest path ({@code shortestPathVariables} null), so the commonest plan
   * allocates nothing. Otherwise an empty set, which {@link #publishUniquenessScope} fills once the clause is planned: that is
   * before any row is pulled, and {@code matchVariables} keeps meaning "what this clause binds" for every other reader (filter
   * pushdown, the OPTIONAL MATCH null list, the refusal of a relationship variable bound twice, the variables bound for later
   * clauses).
   */
  static Set<String> uniquenessScopeOf(final Set<String> matchVariables, final List<String> shortestPathVariables) {
    return shortestPathVariables == null ? matchVariables : new HashSet<>();
  }

  /**
   * Fills a scope {@link #uniquenessScopeOf} returned, once the clause it belongs to is planned. Nothing to do when the clause has
   * no shortest path ({@code shortestPathVariables} null): the scope is then {@code matchVariables} itself.
   */
  static void publishUniquenessScope(final Set<String> uniquenessScope, final Set<String> matchVariables,
      final List<String> shortestPathVariables) {
    if (shortestPathVariables == null)
      return;
    uniquenessScope.addAll(matchVariables);
    uniquenessScope.removeAll(shortestPathVariables);
  }

  /**
   * Plans a MATCH clause that cannot match by its semantics (issues #13867, #15432): the {@link UnsatisfiableMatchStep} in place of
   * the scans and expansions of its patterns, which would only produce rows to throw away. Under OPTIONAL MATCH it is the
   * whole optional chain, so each input row comes out once with the clause's variables null; under MATCH no row comes out.
   */
  private AbstractExecutionStep buildUnsatisfiableMatchStep(final MatchClause matchClause, final UnsatisfiableMatchStep noMatch,
      final AbstractExecutionStep currentStep, final CommandContext context, final Set<String> boundVariables) {
    final Set<String> matchVariables = new HashSet<>();
    for (final PathPattern pathPattern : matchClause.getPathPatterns()) {
      // No pattern is built for this clause, so the refusal shortestPath() gives a relationship variable bound before it, a
      // query error that no empty answer may hide, is asked here (issue #13944)
      if (pathPattern instanceof ShortestPathPattern shortestPathPattern)
        ShortestPathSearch.newRelationshipVariableOf(shortestPathPattern, boundVariables, matchVariables);
      if (pathPattern.hasPathVariable())
        matchVariables.add(pathPattern.getPathVariable());
      for (final NodePattern node : pathPattern.getNodes())
        if (node.getVariable() != null && !boundVariables.contains(node.getVariable()))
          matchVariables.add(node.getVariable());
      for (final RelationshipPattern relationship : pathPattern.getRelationships())
        if (relationship.getVariable() != null && !relationship.getVariable().isEmpty()
            && !boundVariables.contains(relationship.getVariable()))
          matchVariables.add(relationship.getVariable());
    }

    final AbstractExecutionStep step;
    if (matchClause.isOptional())
      step = new OptionalMatchStep(noMatch, noMatch, matchVariables, context);
    else
      step = noMatch;
    if (currentStep != null)
      step.setPrevious(currentStep);

    boundVariables.addAll(matchVariables);
    return step;
  }

  /** The labels the nodes of the patterns of {@code matchClause} are written with. */
  private static List<String> labelsOf(final MatchClause matchClause) {
    final List<String> labels = new ArrayList<>();
    for (final PathPattern pathPattern : matchClause.getPathPatterns())
      for (final NodePattern node : pathPattern.getNodes())
        if (node.hasLabels())
          labels.addAll(node.getLabels());
    return labels;
  }

  /**
   * Builds a {@link MatchEdgeByIdStep} seed for a single-hop pattern whose named relationship the MATCH's {@code WHERE} clause pins
   * by id, {@code elementId(r) = $id} or {@code id(r) IN $ids} (issue #12134): the edges are fetched by RID and bound with both
   * endpoints, where the plan otherwise scanned every source vertex and walked its edges to filter on the id. Returns {@code null}
   * - deferring to the index seed or the ordinary plan - when a precondition is not met: the same shapes
   * {@link #tryBuildEdgeIndexScanSeed} takes, over relationship types that hold no lightweight edge (which no RID fetches). On
   * success it registers the source, target and edge variables in {@code matchVariables}. The WHERE clause is re-applied above.
   */
  private MatchEdgeByIdStep tryBuildEdgeIdSeed(final MatchClause matchClause, final List<PathPattern> pathPatterns,
      final int patternIndex, final Set<String> boundVariables, final Set<String> matchVariables, final CommandContext context) {
    if (!matchClause.hasWhereClause() || matchClause.getWhereClause() == null)
      return null;
    final PathPattern pathPattern = pathPatterns.get(patternIndex);
    if (pathPattern.hasPathVariable() || pathPattern.getRelationshipCount() != 1)
      return null;

    final RelationshipPattern rel = pathPattern.getRelationship(0);
    if (rel instanceof QuantifiedPathPattern || rel.isVariableLength() || rel.hasWhereExpression()
        || rel.getPropertiesParameterName() != null)
      return null;
    // An undirected hop binds each edge in both orders of its endpoints, a self-loop once, as its expansion does (issue #15225)
    final Direction dir = rel.getDirection();
    if (dir != Direction.OUT && dir != Direction.IN && dir != Direction.BOTH)
      return null;

    final String edgeVar = rel.getVariable();
    if (edgeVar == null || edgeVar.isEmpty() || boundVariables.contains(edgeVar) || matchVariables.contains(edgeVar))
      return null;
    final Map<String, Object> relProperties = rel.hasProperties() ? rel.getProperties() : null;
    if (!EdgeIndexSeedPlanner.isRowIndependent(relProperties))
      return null;

    final BooleanExpression where = matchClause.getWhereClause().getConditionExpression();
    final InListValues ids = IdSeekValues.find(where, edgeVar);
    if (ids == null)
      return null;
    final List<String> types = rel.hasTypes() ? rel.getTypes() : List.of();
    if (!IdSeekValues.relationshipsHaveRecords(context.getDatabase().getSchema(), types))
      return null;

    // One edge per id at most: an endpoint's inline map is checked on it, as an exact index seek checks it
    final NodePattern srcNode = pathPattern.getFirstNode();
    final NodePattern tgtNode = pathPattern.getLastNode();
    if (!isSeedableEndpoint(srcNode, where, true, boundVariables, matchVariables)
        || !isSeedableEndpoint(tgtNode, where, true, boundVariables, matchVariables))
      return null;

    final String effectiveSourceVar = srcNode.getVariable() != null ? srcNode.getVariable() : ("  src" + nextAnonymousId());
    final String effectiveTargetVar = tgtNode.getVariable() != null ? tgtNode.getVariable() : ("  tgt" + nextAnonymousId());
    matchVariables.add(effectiveSourceVar);
    matchVariables.add(effectiveTargetVar);
    matchVariables.add(edgeVar);

    return new MatchEdgeByIdStep(ids, types, dir, effectiveSourceVar, edgeVar, effectiveTargetVar,
        EdgeIndexSeedPlanner.EndpointFilter.of(srcNode), EdgeIndexSeedPlanner.EndpointFilter.of(tgtNode), relProperties, context);
  }

  /**
   * Builds a {@link MatchEdgeByIndexStep} seed for a single-hop pattern whose relationship type has an index whose key, or a
   * leading prefix of it, is covered by equality or {@code IN}-list predicates on the relationship (issue #740), or whose leading
   * column a range bounds (issue #15654). Since issue
   * #11481 every spelling of the lookup qualifies, not only an anonymous-endpoint, single-type, {@code WHERE} one: the predicates
   * come from the MATCH's {@code WHERE} clause and from the relationship's inline property map, a union of types is one seek per
   * type, and an endpoint may carry labels, which the step checks on the vertices of each edge it finds instead of anchoring the
   * plan on a scan of the label (see {@link EdgeIndexSeedPlanner}). Returns {@code null} - deferring to the ordinary vertex-scan +
   * expansion plan - whenever a precondition is not met. On success it also registers the source, target and edge variables in
   * {@code matchVariables}, since the seed step binds all three.
   * <p>
   * Safety: the seek returns every edge whose leading key columns take one of the predicate values - a superset of the rows the
   * MATCH keeps, whether the key is complete or a prefix and whether a column is pinned to one value or to a list. The WHERE clause
   * is re-applied by the {@link FilterPropertiesStep} added above this step, and the inline maps, which nothing above re-applies, are
   * checked by the step itself, so the seek can never let through a row the unoptimised plan would have rejected.
   */
  private MatchEdgeByIndexStep tryBuildEdgeIndexScanSeed(final MatchClause matchClause,
      final List<PathPattern> pathPatterns, final int patternIndex, final Set<String> boundVariables,
      final Set<String> matchVariables, final CommandContext context) {
    final PathPattern pathPattern = pathPatterns.get(patternIndex);
    if (pathPattern.hasPathVariable() || pathPattern.getRelationshipCount() != 1)
      return null;

    final RelationshipPattern rel = pathPattern.getRelationship(0);
    if (rel instanceof QuantifiedPathPattern || rel.isVariableLength() || rel.hasWhereExpression()
        || rel.getPropertiesParameterName() != null || !rel.hasTypes())
      return null;

    // A directed hop maps to the edge's out/in endpoints, an undirected one to both orders of them, which the step binds one after the
    // other (issue #13268)
    final Direction dir = rel.getDirection();
    if (dir != Direction.OUT && dir != Direction.IN && dir != Direction.BOTH)
      return null;

    // A named relationship must still be free; an anonymous one can be pinned by its inline map alone
    final String edgeVar = rel.getVariable();
    final boolean namedEdge = edgeVar != null && !edgeVar.isEmpty();
    if (namedEdge && (boundVariables.contains(edgeVar) || matchVariables.contains(edgeVar)))
      return null;

    // The seed is the first step of the plan: there is no row to evaluate an inline value that reads a variable against
    final Map<String, Object> relProperties = rel.hasProperties() ? rel.getProperties() : null;
    if (!EdgeIndexSeedPlanner.isRowIndependent(relProperties))
      return null;

    // The row-independent equality, IN-list, and range predicates on the relationship. The WHERE clause belongs to this MATCH,
    // so its FilterPropertiesStep re-validates above the seed
    final BooleanExpression where = matchClause.hasWhereClause() && matchClause.getWhereClause() != null ?
        matchClause.getWhereClause().getConditionExpression() : null;
    final Map<String, Object> predicates = new LinkedHashMap<>();
    final Map<String, List<EdgeIndexSeedPlanner.RangeBoundExpr>> rangePredicates = new LinkedHashMap<>();
    if (namedEdge) {
      EdgeIndexSeedPlanner.collectWherePredicates(edgeVar, where, predicates);
      EdgeIndexSeedPlanner.collectWhereRangePredicates(edgeVar, where, rangePredicates);
    }
    EdgeIndexSeedPlanner.collectInlinePredicates(relProperties, predicates);
    if (predicates.isEmpty() && rangePredicates.isEmpty())
      return null;

    final List<EdgeIndexSeedPlanner.TypeSeek> seeks = EdgeIndexSeedPlanner.planSeeks(context.getDatabase().getSchema(),
        rel.getTypes(), predicates, rangePredicates, new StatisticsProvider(database));
    if (seeks == null)
      return null;

    boolean exact = true;
    boolean range = false;
    for (final EdgeIndexSeedPlanner.TypeSeek seek : seeks) {
      exact &= seek.exact();
      range |= seek.isRange();
    }

    // Note that a variable repeated at both endpoints still constrains the hop; see MatchEdgeByIndexStep's class javadoc for why
    // the step, not this test, enforces it (issue #7008).
    final NodePattern srcNode = pathPattern.getFirstNode();
    final NodePattern tgtNode = pathPattern.getLastNode();
    if (!isSeedableEndpoint(srcNode, where, exact, boundVariables, matchVariables)
        || !isSeedableEndpoint(tgtNode, where, exact, boundVariables, matchVariables))
      return null;
    // A range can hold most of its type, so it stands in for a scan of the type (issue #15654): where an endpoint is the cheaper
    // start than that, the walk from it is kept
    if (range && !isCheaperThanTheWalkFromAnEndpoint(matchClause, pathPattern, seeks, boundVariables, matchVariables))
      return null;

    final String effectiveSourceVar = srcNode.getVariable() != null ? srcNode.getVariable()
        : ("  src" + nextAnonymousId());
    final String effectiveTargetVar = tgtNode.getVariable() != null ? tgtNode.getVariable()
        : ("  tgt" + nextAnonymousId());

    // An anonymous relationship gets an internal variable when another hop of this MATCH could bind the same edge, as the
    // ordinary hop builder gives it: the later hops' relationship uniqueness compares against what the clause binds, and a
    // relationship bound under no name was free to be bound again (issue #11585)
    final String seededEdgeVar = namedEdge ? edgeVar
        : hopEdges.computeHopEdgeTrackingNeeds(pathPatterns, patternIndex)[0] ? "  rel" + nextAnonymousId() : null;

    matchVariables.add(effectiveSourceVar);
    matchVariables.add(effectiveTargetVar);
    if (seededEdgeVar != null)
      matchVariables.add(seededEdgeVar);

    return new MatchEdgeByIndexStep(seeks, dir, effectiveSourceVar, seededEdgeVar, effectiveTargetVar,
        EdgeIndexSeedPlanner.EndpointFilter.of(srcNode), EdgeIndexSeedPlanner.EndpointFilter.of(tgtNode), relProperties, context);
  }

  /** Whether the tests {@link #tryBuildEdgeTypeScanSeed} puts to the endpoints let {@code seeks}, one of them a range, be the start. */
  private boolean isCheaperThanTheWalkFromAnEndpoint(final MatchClause matchClause, final PathPattern pathPattern,
      final List<EdgeIndexSeedPlanner.TypeSeek> seeks, final Set<String> boundVariables, final Set<String> matchVariables) {
    final WhereClause where = matchClause.hasWhereClause() ? matchClause.getWhereClause() : null;
    final NodePattern source = pathPattern.getFirstNode();
    final List<String> edgeTypes = new ArrayList<>(seeks.size());
    for (final EdgeIndexSeedPlanner.TypeSeek seek : seeks)
      edgeTypes.add(seek.edgeType());
    return isTypeScannableEndpoint(source, true, where, boundVariables, matchVariables)
        && isTypeScannableEndpoint(pathPattern.getLastNode(), false, where, boundVariables, matchVariables)
        && isTypeScanCheaperThanWalk(source, edgeTypes)
        && !startsFromUniquelyKeyedTarget(pathPattern, source, source.getVariable() != null ? source.getVariable() : "  src", where,
        false, boundVariables, matchVariables);
  }

  /**
   * Whether the seed can bind an endpoint and check what the pattern asks of it by itself (issue #11481). Not when it is bound
   * already: the expansion from a bound vertex is the cheaper plan. Not when it carries a dynamic label, an inline {@code WHERE} or
   * a property map given as a whole parameter, which only a row or a pattern evaluator answers. Its labels are always checked by
   * the seek: anchoring on a scan of the label to then expand every edge is exactly what the index avoids. Its own equalities - an
   * inline map, or one in the {@code WHERE} clause - may be what an index of the label answers better, so they are left to the
   * ordinary plan unless the seek resolves at most one edge per value.
   */
  private boolean isSeedableEndpoint(final NodePattern node, final BooleanExpression where, final boolean exactSeek,
      final Set<String> boundVariables, final Set<String> matchVariables) {
    final String var = node.getVariable();
    if (var != null && (boundVariables.contains(var) || matchVariables.contains(var)))
      return false;
    if (node.hasDynamicLabels() || node.hasWhereExpression() || node.getPropertiesParameterName() != null)
      return false;
    if (node.hasProperties() && (!exactSeek || !EdgeIndexSeedPlanner.isRowIndependent(node.getProperties())))
      return false;
    if (!exactSeek && node.hasLabels() && var != null && where != null) {
      final Map<String, Object> pinned = new LinkedHashMap<>();
      EdgeIndexSeedPlanner.collectWherePredicates(var, where, pinned);
      return pinned.isEmpty();
    }
    return true;
  }

  /**
   * Whether everything a node pattern asks of its node can be checked before any other variable of its hop is bound: no dynamic
   * label, no inline {@code WHERE}, no property map given as a whole parameter and no inline value that reads a variable
   * (issue #12134).
   */
  private static boolean isRowIndependentPattern(final NodePattern node) {
    if (node.hasDynamicLabels() || node.hasWhereExpression() || node.getPropertiesParameterName() != null)
      return false;
    return !node.hasProperties() || EdgeIndexSeedPlanner.isRowIndependent(node.getProperties());
  }

  /** The same for a relationship pattern: no inline {@code WHERE}, no whole-parameter map, no inline value that reads a variable. */
  private static boolean isRowIndependentRelationship(final RelationshipPattern relationship) {
    if (relationship.hasWhereExpression() || relationship.getPropertiesParameterName() != null)
      return false;
    return !relationship.hasProperties() || EdgeIndexSeedPlanner.isRowIndependent(relationship.getProperties());
  }

  /**
   * Builds a {@link MatchEdgeByTypeScanStep} seed for a single-hop pattern no index of its relationship types answers, when the
   * MATCH's {@code WHERE} clause or the relationship's inline property map requires a property of the relationship (issue
   * #11874): such a predicate keeps out every light edge, the one kind of edge the walk finds and a scan of the types' buckets
   * does not (see {@link EdgeTypeScanPlanner}). So does a statement that only aggregates properties of the relationship with
   * aggregates that skip a null, {@code RETURN count(e.w)}: a light edge adds nothing to them. The scan reads the edges of the
   * types instead of every vertex and every edge list, and checks the endpoints' labels and inline properties on the two
   * vertices of each edge it keeps.
   * <p>
   * Returns {@code null} - deferring to the ordinary vertex-scan + expansion plan - whenever a precondition is not met, when the
   * statement writes, or when the source endpoint carries labels whose vertices and their share of the edges cost the walk less
   * than the scan of every edge of the types. On success it registers the variables the step binds in {@code matchVariables}, and
   * the conjuncts of the {@code WHERE} clause that read only the relationship in {@code pushedConjuncts}: the step decides them on
   * every row it passes on, before it loads the endpoints, and the clause's filter leaves them out.
   */
  private MatchEdgeByTypeScanStep tryBuildEdgeTypeScanSeed(final MatchClause matchClause, final List<PathPattern> pathPatterns,
      final int patternIndex, final Set<String> boundVariables, final Set<String> matchVariables,
      final Set<BooleanExpression> pushedConjuncts, final CommandContext context) {
    final PathPattern pathPattern = pathPatterns.get(patternIndex);
    // A statement that writes could meet in the buckets the edges its own writes add behind the scan
    if (!statement.isReadOnly() || pathPattern.hasPathVariable() || pathPattern.getRelationshipCount() != 1)
      return null;

    final RelationshipPattern rel = pathPattern.getRelationship(0);
    if (rel instanceof QuantifiedPathPattern || rel.isVariableLength() || rel.hasWhereExpression()
        || rel.getPropertiesParameterName() != null || !rel.hasTypes())
      return null;

    final String edgeVar = rel.getVariable();
    final boolean namedEdge = edgeVar != null && !edgeVar.isEmpty();
    if (namedEdge && (boundVariables.contains(edgeVar) || matchVariables.contains(edgeVar)))
      return null;

    // The seed is the first step of the plan: there is no row to evaluate an inline value that reads a variable against
    final Map<String, Object> relProperties = rel.hasProperties() ? rel.getProperties() : null;
    if (!EdgeIndexSeedPlanner.isRowIndependent(relProperties))
      return null;

    final WhereClause whereClause = matchClause.hasWhereClause() ? matchClause.getWhereClause() : null;
    final BooleanExpression where = whereClause != null ? whereClause.getConditionExpression() : null;
    if ((relProperties == null || relProperties.isEmpty()) && !(namedEdge
        && (EdgeTypeScanPlanner.requiresAPropertyOf(edgeVar, where) || EdgeTypeScanPlanner.onlyAggregatesAPropertyOf(edgeVar, statement))))
      return null;

    final List<String> edgeTypes = EdgeTypeScanPlanner.scanTypes(database.getSchema(), rel.getTypes());
    if (edgeTypes == null || edgeTypes.isEmpty())
      return null;

    final NodePattern srcNode = pathPattern.getFirstNode();
    final NodePattern tgtNode = pathPattern.getLastNode();
    if (!isTypeScannableEndpoint(srcNode, true, whereClause, boundVariables, matchVariables)
        || !isTypeScannableEndpoint(tgtNode, false, whereClause, boundVariables, matchVariables)
        || !isTypeScanCheaperThanWalk(srcNode, edgeTypes))
      return null;
    // A target a UNIQUE index pins is the cheaper start: one lookup and the relationships of one vertex (issue #12149)
    if (startsFromUniquelyKeyedTarget(pathPattern, srcNode, srcNode.getVariable() != null ? srcNode.getVariable() : "  src",
        whereClause, false, boundVariables, matchVariables))
      return null;

    final String effectiveSourceVar = srcNode.getVariable() != null ? srcNode.getVariable()
        : ("  src" + nextAnonymousId());
    final String effectiveTargetVar = tgtNode.getVariable() != null ? tgtNode.getVariable()
        : ("  tgt" + nextAnonymousId());
    // An anonymous relationship another hop of this MATCH could bind again is tracked as the index seed tracks it (issue #11585)
    final String seededEdgeVar = namedEdge ? edgeVar
        : hopEdges.computeHopEdgeTrackingNeeds(pathPatterns, patternIndex)[0] ? "  rel" + nextAnonymousId() : null;

    matchVariables.add(effectiveSourceVar);
    matchVariables.add(effectiveTargetVar);
    if (seededEdgeVar != null)
      matchVariables.add(seededEdgeVar);

    final List<BooleanExpression> relationshipConjuncts = namedEdge ?
        EdgeTypeScanPlanner.relationshipOnlyConjuncts(edgeVar, where) : List.of();
    pushedConjuncts.addAll(relationshipConjuncts);

    final MatchEdgeByTypeScanStep.Pattern pattern = new MatchEdgeByTypeScanStep.Pattern(edgeTypes, rel.getDirection(),
        effectiveSourceVar, seededEdgeVar, effectiveTargetVar, EdgeIndexSeedPlanner.EndpointFilter.of(srcNode),
        EdgeIndexSeedPlanner.EndpointFilter.of(tgtNode));
    return new MatchEdgeByTypeScanStep(pattern, relProperties, EdgeTypeScanPlanner.and(relationshipConjuncts), context);
  }

  /**
   * Whether the type scan can bind an endpoint and check what the pattern asks of it on the vertex of each edge (issue #11874).
   * Not when it is bound already, or carries a dynamic label, an inline {@code WHERE} or a property map given as a parameter, or
   * an inline value that reads a variable. Nor when it is the source and the pattern narrows it: an inline property map or a
   * {@code WHERE} conjunct of its own (an {@code id()} included) is decided on each vertex of the scan the walk starts from, and
   * the walk then reads only the edges of the vertices that pass, which costs less than reading every edge of the types. The
   * target narrows nothing the walk reads: it is checked on each edge's vertex either way.
   */
  private boolean isTypeScannableEndpoint(final NodePattern node, final boolean source, final WhereClause whereClause,
      final Set<String> boundVariables, final Set<String> matchVariables) {
    final String var = node.getVariable();
    if (var != null && (boundVariables.contains(var) || matchVariables.contains(var)))
      return false;
    if (node.hasDynamicLabels() || node.hasWhereExpression() || node.getPropertiesParameterName() != null)
      return false;
    if (node.hasProperties() && (source || !EdgeIndexSeedPlanner.isRowIndependent(node.getProperties())))
      return false;
    return !source || var == null || whereClause == null || whereClause.getConditionExpression() == null
        || WhereClause.extractForVariables(whereClause.getConditionExpression(), Set.of(var)) == null;
  }

  /**
   * Whether scanning every edge of the types costs no more than the walk the plan would otherwise start from the source endpoint
   * (issue #11874). An unlabelled source is a scan of every vertex, whose edge lists hold every edge of the types: the scan of the
   * types reads less. A labelled one reads the vertices of its labels and their edges of the types, estimated at the labels'
   * share of all vertices.
   * <p>
   * A count is refused to a user who may not read the type. The total over every vertex type is only the denominator of an
   * estimate and reads types the statement never names, so a type the user may not read is left out of it rather than refusing a
   * statement that does not touch it. A type the statement does name (a label of the source, a relationship type) keeps the walk,
   * which refuses the user when it opens the buckets.
   */
  private boolean isTypeScanCheaperThanWalk(final NodePattern source, final List<String> edgeTypes) {
    if (!source.hasLabels())
      return true;
    final Schema schema = database.getSchema();
    long anchorVertices = 0;
    long edges = 0;
    try {
      for (final DocumentType type : Labels.matchingVertexTypes(schema, source.getLabels(), source.isLabelDisjunction()))
        anchorVertices += database.countType(type.getName(), false);
      for (final String edgeType : edgeTypes)
        edges += database.countType(edgeType, true);
    } catch (final SecurityException e) {
      return false;
    }
    long allVertices = 0;
    for (final DocumentType type : schema.getTypes())
      if (type instanceof VertexType && SecurityHelper.isReadable(database, type))
        try {
          allVertices += database.countType(type.getName(), false);
        } catch (final SecurityException e) {
          // readable in part only: one of its buckets refuses the count
        }
    return edges <= anchorVertices + (double) edges * anchorVertices / Math.max(1L, allVertices);
  }

  /**
   * Whether a node pattern pins its node by an equality on every column of a UNIQUE index of its one label, so a seek of it
   * finds one vertex at most (issue #11699).
   */
  boolean isUniquelyKeyed(final NodePattern node) {
    return uniqueKeyIndexOf(node) != null;
  }

  /**
   * {@link #isUniquelyKeyed(NodePattern)}, with one column of the index allowed to be keyed by an IN-list of the
   * {@code WHERE} instead ({@link HopEdgeTrackingAnalyzer#whereInListKeys}): a seek of the node then finds one vertex per key
   * (issue #11715).
   */
  boolean isUniquelyKeyed(final NodePattern node, final Map<String, Set<String>> inListKeys) {
    final Set<String> listed = node.getVariable() != null ? inListKeys.getOrDefault(node.getVariable(), Set.of()) : Set.of();
    if (listed.isEmpty())
      return isUniquelyKeyed(node);
    if (node.getPropertiesParameterName() != null || node.hasDynamicLabels() || !node.hasLabels() || node.getLabels().size() != 1)
      return false;
    final Schema schema = database.getSchema();
    if (!schema.existsType(node.getLabels().getFirst()))
      return false;
    final Set<String> inline = node.hasProperties() ? node.getProperties().keySet() : Set.of();
    for (final TypeIndex index : schema.getType(node.getLabels().getFirst()).getAllIndexes(true)) {
      final List<String> keys = uniqueKeyPropertiesOf(index);
      if (keys == null)
        continue;
      int listedOnly = 0;
      boolean covered = true;
      for (final String key : keys) {
        if (inline.contains(key))
          continue;
        if (listed.contains(key))
          ++listedOnly;
        else
          covered = false;
      }
      if (covered && listedOnly <= 1)
        return true;
    }
    return false;
  }

  /**
   * The properties of a UNIQUE index a lookup can seek by, or null when it is not one now. {@link TypeIndex#isUnique()} is asked last:
   * it fails on an index a concurrent DDL took away, which the last attempt of a read, planned with no key index, must not see.
   */
  private static List<String> uniqueKeyPropertiesOf(final TypeIndex index) {
    final List<String> keys = index.isReadyForQueries() ? WithoutKeyIndexes.keyPropertiesOf(index) : null;
    return keys != null && index.isUnique() ? keys : null;
  }

  /**
   * A UNIQUE index of the one label of a node pattern whose every column the pattern's property map pins by an equality, or null
   * when there is none (issues #11699, #11594).
   */
  private TypeIndex uniqueKeyIndexOf(final NodePattern node) {
    if (!node.hasProperties() || node.getPropertiesParameterName() != null || node.hasDynamicLabels() || !node.hasLabels()
        || node.getLabels().size() != 1)
      return null;
    final Schema schema = database.getSchema();
    if (!schema.existsType(node.getLabels().getFirst()))
      return null;
    for (final TypeIndex index : schema.getType(node.getLabels().getFirst()).getAllIndexes(true)) {
      final List<String> keys = uniqueKeyPropertiesOf(index);
      if (keys != null && node.getProperties().keySet().containsAll(keys))
        return index;
    }
    return null;
  }

  /**
   * The vertex a node pattern pins by an equality on every column of a UNIQUE index, as a key to look up when the count runs
   * (issue #11594), or null when there is no such index or a value of the key is not a literal or a parameter given a scalar
   * value. A null key is not a key: the index holds an entry per record whose key is null, while the equality matches none. Nor is a
   * DOUBLE or FLOAT value of a DECIMAL column, or a FLOAT one of a DOUBLE column, which can equal several keys.
   *
   * @param node    the pattern node, with the equalities of the {@code WHERE} clause added to its property map
   * @param written the node as the pattern writes it, whose own property map is compared through {@link InlineProperties}
   */
  UniqueKeyAnchor uniqueKeyAnchorOf(final NodePattern node, final NodePattern written, final CommandContext context) {
    final TypeIndex index = uniqueKeyIndexOf(node);
    // a document or an edge type holding the key is no vertex: the label walk matches nothing there, as a node pattern must
    if (index != null && !(database.getSchema().getType(node.getLabels().getFirst()) instanceof VertexType))
      return null;
    final List<String> keys = index != null ? WithoutKeyIndexes.keyPropertiesOf(index) : null;
    if (keys == null)
      return null;
    final Object[] key = new Object[keys.size()];
    for (int i = 0; i < key.length; i++) {
      final Object declared = node.getProperties().get(keys.get(i));
      if (!RowIndependentValues.isSeekable(declared))
        return null;
      final Object value = InlineProperties.resolve(declared, null, context);
      if (value == null || value instanceof Collection || value instanceof Map || value.getClass().isArray())
        return null;
      // The = of a WHERE equality reads a RID spelled as text as the id it encodes in a numeric column (issue #11933). The pattern's
      // own map compares through InlineProperties, which does not, so its value is sought as written: the id would find a vertex
      // the map rejects
      final Object indexKey = TemporalUtil.toIndexKey(value);
      final boolean fromWrittenMap = written.hasProperties() && written.getProperties().get(keys.get(i)) == declared;
      key[i] = fromWrittenMap ? indexKey : RidTextKeys.keyFor(indexKey, index.getKeyTypes(), i);
    }
    // A DOUBLE or a FLOAT is equal to every decimal that narrows to it, and a FLOAT to every double, each under a key of its own even in a
    // UNIQUE index: the key pins no single vertex, and the label walk applies the equality (issue #15849)
    if (FloatingKeyBound.hasLooseSlot(index.getKeyTypes(), key))
      return null;
    return new UniqueKeyAnchor(index, key);
  }

  /**
   * Whether every value of a property map can be read before the pattern it belongs to is matched: a value an index seek takes
   * without a row, or one reading only variables {@code boundBefore} holds, which an earlier clause bound for the row the seek
   * runs on (issue #11699). Not a value two evaluations can disagree on, such as one calling {@code rand()}: the seek reads it
   * once and the hop's filter on the vertex found once more.
   */
  private static boolean readsOnlyEarlierClauses(final Map<String, Object> properties, final Set<String> boundBefore) {
    if (properties == null)
      return true;
    for (final Object value : properties.values())
      if (!valueReadsOnlyEarlierClauses(value, boundBefore))
        return false;
    return true;
  }

  /** {@link #readsOnlyEarlierClauses} for one value of a property map, or one side of a {@code WHERE} equality. */
  private static boolean valueReadsOnlyEarlierClauses(final Object value, final Set<String> boundBefore) {
    if (RowIndependentValues.isSeekable(value))
      return true;
    if (!(value instanceof Expression expression) || !RowIndependentValues.isDeterministic(expression))
      return false;
    final CypherReferencedVariables referenced = CypherReferencedVariables.of(expression);
    return referenced.isComplete() && boundBefore.containsAll(referenced.getNames());
  }

  /**
   * Whether the row holds the last node of a pattern when the pattern is planned, so that the pattern can be walked back from it:
   * a clause before the MATCH bound it or, in a MATCH of several patterns, an earlier pattern of it did (issue #14403). In a
   * leading MATCH, not a variable a correlated subquery pins ({@link #pinnedAsACorrelatedSubqueryDoes}).
   */
  private static boolean rowHoldsLastNode(final List<PathPattern> pathPatterns, final int patternIndex, final String lastVar,
      final AbstractExecutionStep stepBeforeMatch, final WhereClause whereClause, final Set<String> boundVariables,
      final Set<String> matchVariables) {
    if (lastVar == null)
      return false;
    if (stepBeforeMatch != null)
      return boundVariables.contains(lastVar) || matchVariables.contains(lastVar);
    return matchVariables.contains(lastVar) && !pinnedAsACorrelatedSubqueryDoes(pathPatterns, patternIndex, lastVar, whereClause);
  }

  /**
   * Whether a single hop walked back from its bound last node checks only what the row holds by then. The walk back checks the
   * last node first (its property map, its dynamic labels), then the relationship (its property map, its inline {@code WHERE}),
   * and binds the written first node last. One of those reading a variable the row does not hold yet, {@code (m)-[:R]->(p {id:
   * m.x})} or {@code (m)-[:R {w: m.x}]->(p)}, would be checked against a null and reject every row, so such a hop keeps the
   * written walk (issue #14403). The inline {@code WHERE} of the relationship may also read the relationship itself.
   */
  private static boolean reversedHopReadsOnlyWhatTheRowHolds(final PathPattern pathPattern, final Set<String> boundVariables,
      final Set<String> matchVariables) {
    final RelationshipPattern relationship = pathPattern.getRelationship(0);
    final NodePattern last = pathPattern.getLastNode();
    if (!relationship.hasProperties() && !relationship.hasWhereExpression() && !last.hasProperties() && !last.hasDynamicLabels()
        && !last.hasWhereExpression())
      return true;

    final Set<String> held = new HashSet<>(boundVariables);
    held.addAll(matchVariables);
    if (!readsOnlyEarlierClauses(relationship.getProperties(), held) || !readsOnlyEarlierClauses(last.getProperties(), held))
      return false;
    if (last.hasDynamicLabels())
      for (final Expression label : last.getDynamicLabels())
        if (!valueReadsOnlyEarlierClauses(label, held))
          return false;
    if (last.hasWhereExpression() && !predicateReadsOnly(last.getWhereExpression(), held))
      return false;
    if (!relationship.hasWhereExpression())
      return true;
    final String relationshipVar = relationship.getVariable();
    if (relationshipVar != null && !relationshipVar.isEmpty())
      held.add(relationshipVar);
    return predicateReadsOnly(relationship.getWhereExpression(), held);
  }

  /**
   * Whether a single variable-length hop from an unbound node to the node the row holds can be walked back from that node (issue
   * #15418): the expansion then starts from the bound node with the direction reversed and hands the path and its relationship
   * list back in the written order ({@link ExpandPathStep}'s {@code reverseResultPath}), where the written walk scans every vertex
   * the first node allows and expands each of them, for every row. The set of paths between two nodes is the same read from either
   * end, so the rows are too.
   * <p>
   * Not for a quantified group, nor over a relationship of no type or of a unidirectional type, whose incoming side no vertex stores,
   * so the walk back would miss what the written walk follows. The written first node becomes the target of the expansion, which
   * checks its labels and property map only: one carrying what only a node step checks (an inline WHERE, dynamic labels, a
   * parameter map), or a map that reads a variable the expansion binds, keeps the written walk.
   */
  private boolean isWalkableBackwards(final PathPattern pathPattern, final Set<String> boundVariables,
      final Set<String> matchVariables) {
    final RelationshipPattern relationship = pathPattern.getRelationship(0);
    if (relationship instanceof QuantifiedPathPattern || !relationship.hasTypes()
        || plan.isAnyEdgeTypeUnidirectional(relationship.getTypes()))
      return false;
    final NodePattern first = pathPattern.getFirstNode();
    if (first.hasWhereExpression() || first.hasDynamicLabels() || first.getPropertiesParameterName() != null)
      return false;
    if (!first.hasProperties())
      return true;
    final Set<String> held = new HashSet<>(boundVariables);
    held.addAll(matchVariables);
    return readsOnlyEarlierClauses(first.getProperties(), held);
  }

  /** Whether a predicate reads no variable but the ones given. */
  private static boolean predicateReadsOnly(final BooleanExpression predicate, final Set<String> held) {
    final CypherReferencedVariables referenced = CypherReferencedVariables.of(predicate);
    return referenced.isComplete() && held.containsAll(referenced.getNames());
  }

  /**
   * Whether the variable is one a correlated subquery pins to the vertex it takes from the outer row. The body of an EXISTS, a
   * COUNT, a pattern predicate or a pattern comprehension is run as {@code MATCH (q), <body> WHERE id(q) = $id}
   * ({@code CorrelatedSubqueryRewriter}): a bare node, with no label, no property and no predicate, in front of the patterns of
   * the body, and its id in the {@code WHERE}. Such a body keeps the written walk: the answers it gives a user denied a type
   * are the ones the edge-list fast path of the same expression gives, which follows the written walk (issue #11891). A bare
   * node the {@code WHERE} does not pin by id is a scan of every vertex, the case the walk back is for.
   */
  private static boolean pinnedAsACorrelatedSubqueryDoes(final List<PathPattern> pathPatterns, final int patternIndex,
      final String variable, final WhereClause whereClause) {
    return CypherExecutionPlan.extractIdFilter(whereClause, variable) != null
        && namedOnlyByBareNodes(pathPatterns, patternIndex, variable);
  }

  /**
   * Whether every pattern before {@code patternIndex} that names the variable names it as a bare node, {@code (q)}: no label,
   * no property, no predicate.
   */
  private static boolean namedOnlyByBareNodes(final List<PathPattern> pathPatterns, final int patternIndex, final String variable) {
    for (int i = 0; i < patternIndex; i++) {
      final PathPattern earlier = pathPatterns.get(i);
      for (final NodePattern node : earlier.getNodes())
        if (variable.equals(node.getVariable())
            && (!earlier.isSingleNode() || node.hasLabels() || node.hasProperties() || node.hasWhereExpression()
            || node.hasDynamicLabels() || node.getPropertiesParameterName() != null))
          return false;
    }
    return true;
  }

  /**
   * Whether a fixed-length relationship of a pattern is one an earlier clause already bound (issue #14347): the row then holds the
   * one edge it can match, so a plan can start from that edge's ends. A variable-length or quantified relationship binds a list.
   */
  private static boolean isBoundRelationship(final RelationshipPattern relationship, final Set<String> boundVariables) {
    if (relationship instanceof QuantifiedPathPattern || relationship.isVariableLength())
      return false;
    final String variable = relationship.getVariable();
    return variable != null && !variable.isEmpty() && boundVariables.contains(variable);
  }

  /**
   * Takes the checks that need the written order out of the patterns that start in a linked database (issue #15819), which are walked from
   * another node when there is one, and adds them to {@code deferred}: they are checked when the clause has bound everything.
   */
  private List<PathPattern> deferChecksOfLinkedPatterns(final List<PathPattern> pathPatterns, final Set<String> boundVariables,
      final List<DeferredPatternChecks> deferred) {
    List<PathPattern> result = pathPatterns;
    for (int i = 0; i < pathPatterns.size(); i++) {
      final PathPattern pattern = pathPatterns.get(i);
      if (pattern instanceof ShortestPathPattern || boundVariables.contains(pattern.getFirstNode().getVariable())
          || !LinkedPatterns.startsElsewhere(database.getSchema(), pattern) && LinkedPatterns.middleToStartFrom(database.getSchema(), pattern) < 0)
        continue;
      final DeferredPatternChecks checks = DeferredPatternChecks.of(pattern, () -> "  dfr" + nextAnonymousId());
      if (checks == null || checks.predicate() == null)
        continue;
      if (result == pathPatterns)
        result = new ArrayList<>(pathPatterns);
      result.set(i, checks.pattern());
      deferred.add(checks);
    }
    return result;
  }

  /**
   * A pattern with both ends in a linked database (issue #15819) becomes the two that go from a node of this one to each end: the node is
   * bound by the first, which is read back to front and added to {@code reversedPrefixes}. A pattern with a path variable or a mode is left
   * as it is, because the path is one, and so is one whose first part reads what the row does not hold yet.
   */
  private List<PathPattern> splitWhereBothEndsAreLinked(final List<PathPattern> pathPatterns, final WhereClause whereClause,
      final Set<String> boundVariables, final Set<PathPattern> reversedPrefixes) {
    List<PathPattern> result = null;
    for (int i = 0; i < pathPatterns.size(); i++) {
      final PathPattern pattern = pathPatterns.get(i);
      final int middle = pattern instanceof ShortestPathPattern || pattern.hasPathVariable() || pattern.getPathMode() != null
          || boundVariables.contains(pattern.getFirstNode().getVariable()) || boundVariables.contains(pattern.getLastNode().getVariable())
          || pattern.getRelationships().stream().anyMatch(QuantifiedPathPattern.class::isInstance)
          || whereClause != null && (LinkedPatterns.isPinnedById(whereClause.getConditionExpression(), pattern.getFirstNode().getVariable())
          || LinkedPatterns.isPinnedById(whereClause.getConditionExpression(), pattern.getLastNode().getVariable())) ?
          -1 :
          LinkedPatterns.middleToStartFrom(database.getSchema(), pattern);
      if (middle > 0 && DeferredPatternChecks.of(pattern, () -> "") instanceof DeferredPatternChecks checks && checks.predicate() == null) {
        if (result == null)
          result = new ArrayList<>(pathPatterns.subList(0, i));
        final List<NodePattern> nodes = new ArrayList<>(pattern.getNodes());
        final String variable = nodes.get(middle).getVariable();
        if (variable == null || variable.isEmpty())
          nodes.set(middle, nodes.get(middle).withVariable("  mid" + nextAnonymousId()));
        final List<RelationshipPattern> relationships = pattern.getRelationships();
        final PathPattern prefix = PatternGraph.reversed(new PathPattern(nodes.subList(0, middle + 1), relationships.subList(0, middle)));
        reversedPrefixes.add(prefix);
        result.add(prefix);
        result.add(new PathPattern(nodes.subList(middle, nodes.size()), relationships.subList(middle, relationships.size())));
      } else if (result != null)
        result.add(pattern);
    }
    return result != null ? result : pathPatterns;
  }

  /** Whether a chain of two hops or more starts from a node only a linked database has (issue #15819), and can be walked back to front. */
  private boolean startsInLinkedDatabase(final PathPattern pathPattern, final WhereClause whereClause, final Set<String> boundVariables,
      final Set<String> matchVariables) {
    if (pathPattern.getRelationshipCount() < 2 || !LinkedPatterns.startsElsewhere(database.getSchema(), pathPattern)
        || pathPattern instanceof ShortestPathPattern || pathPattern.getPathMode() != null)
      return false;
    for (final RelationshipPattern relationship : pathPattern.getRelationships())
      if (relationship instanceof QuantifiedPathPattern)
        return false;
    final NodePattern first = pathPattern.getFirstNode();
    final String firstVar = first.getVariable();
    if (whereClause != null && LinkedPatterns.isPinnedById(whereClause.getConditionExpression(), firstVar))
      return false;
    return (firstVar == null || !boundVariables.contains(firstVar) && !matchVariables.contains(firstVar)) && !first.hasWhereExpression()
        && first.getPropertiesParameterName() == null && reversedChainChecksReadOnlyEarlierClauses(pathPattern, boundVariables, matchVariables);
  }

  /**
   * Whether a chain of two or more fixed-length hops is planned back to front (issue #13621): its first node is new to the row
   * and its last node is one the row already holds, so the written order starts from a scan of every vertex the first node
   * allows, repeated for every input row, and expands all of them to find the few that reach the bound node. Read from the
   * bound node the same chain is a walk of its relationships. The row holds a node when a clause before the MATCH bound it or,
   * in a MATCH of several patterns, an earlier pattern of it did (issue #14403). A last relationship an earlier clause bound
   * counts as a bound last node (issue #14347): the reversed chain starts from the end of that edge. A single hop has its own
   * rules (the bound-target reversal below and issue #12149). A chain with a path variable or a path mode keeps the written
   * order, which is the order of the path it
   * binds, and so does one with a variable-length or quantified hop, whose relationship lists follow the written direction.
   * A first node an index seek or an id answers stays where it is: one lookup per row is no worse than the walk. So does one
   * that carries what only a node step checks (an inline WHERE, dynamic labels, a parameter map of properties), as the
   * reversed chain reaches it through a hop, and so does a chain whose other nodes or relationships read a variable of the chain
   * in a property map or an inline WHERE, which the reversed chain would check before it binds that variable.
   */
  private boolean startsFromBoundLastNode(final List<PathPattern> pathPatterns, final int patternIndex,
      final AbstractExecutionStep stepBeforeMatch, final WhereClause whereClause, final Set<String> boundVariables,
      final Set<String> matchVariables) {
    final PathPattern pathPattern = pathPatterns.get(patternIndex);
    if ((stepBeforeMatch == null && matchVariables.isEmpty()) || pathPattern instanceof ShortestPathPattern
        || pathPattern.hasPathVariable()
        || pathPattern.getPathMode() != null || pathPattern.getRelationshipCount() < 2)
      return false;
    for (final RelationshipPattern relationship : pathPattern.getRelationships())
      if (relationship instanceof QuantifiedPathPattern || relationship.isVariableLength())
        return false;

    final String lastVar = pathPattern.getLastNode().getVariable();
    // Issue #14347: a last relationship an earlier clause bound pins the chain's far end as a bound last node does, unless the
    // first relationship is bound too, which seeds the chain as written
    final boolean lastNodeBound = rowHoldsLastNode(pathPatterns, patternIndex, lastVar, stepBeforeMatch, whereClause, boundVariables,
        matchVariables);
    if (!lastNodeBound && (!isBoundRelationship(pathPattern.getRelationship(pathPattern.getRelationshipCount() - 1), boundVariables)
        || isBoundRelationship(pathPattern.getRelationship(0), boundVariables)))
      return false;

    final NodePattern first = pathPattern.getFirstNode();
    final String firstVar = first.getVariable();
    if (firstVar != null && (boundVariables.contains(firstVar) || matchVariables.contains(firstVar)))
      return false;
    if (first.hasWhereExpression() || first.hasDynamicLabels() || first.getPropertiesParameterName() != null)
      return false;
    if (isUniquelyKeyed(first) && readsOnlyEarlierClauses(first.getProperties(), boundVariables))
      return false;
    if (!reversedChainChecksReadOnlyEarlierClauses(pathPattern, boundVariables, matchVariables))
      return false;
    if (firstVar == null)
      return true;
    final BooleanExpression where = whereClause != null ? whereClause.getConditionExpression() : null;
    return CypherExecutionPlan.extractIdFilter(whereClause, firstVar) == null && !isUniquelyKeyedByWhere(first, firstVar, where, boundVariables);
  }

  /**
   * Whether every map the chain checks may be read when the chain is walked back to front: a property map or an inline
   * {@code WHERE} of a hop or of a node after the first may read only what the row holds when the chain starts. One naming a
   * variable of the chain (`(b {id: a.id})`, `[:R {w: a.x}]`) would be checked before that variable is bound.
   */
  private boolean reversedChainChecksReadOnlyEarlierClauses(final PathPattern pathPattern, final Set<String> boundVariables,
      final Set<String> matchVariables) {
    final Set<String> boundBefore;
    if (matchVariables.isEmpty())
      boundBefore = boundVariables;
    else {
      boundBefore = new HashSet<>(boundVariables);
      boundBefore.addAll(matchVariables);
    }
    for (int i = 0; i < pathPattern.getRelationshipCount(); i++) {
      final RelationshipPattern relationship = pathPattern.getRelationship(i);
      final NodePattern node = pathPattern.getNode(i + 1);
      if (relationship.hasWhereExpression() || node.hasWhereExpression()
          || !readsOnlyEarlierClauses(relationship.getProperties(), boundBefore)
          || !readsOnlyEarlierClauses(node.getProperties(), boundBefore))
        return false;
    }
    return true;
  }

  /**
   * Whether a chain of fixed-length hops is planned back to front because its last node is one an index seek answers (issue
   * #13603): the first node is new to the row, carries labels and nothing else narrows it, so the written order scans every
   * vertex of its labels and expands each of them, repeated for every input row, to find the few that reach the node the last
   * node's index pins. Read from that node the same chain is one seek and a walk of its relationships. This is the anchor a single
   * {@code MATCH} gets from the optimizer when the value is a literal or a parameter, and an indexed seek is always preferred
   * there over an unfiltered scan; here the value may be a variable an earlier clause bound ({@code UNWIND}, {@code WITH}, the
   * variable a {@code CALL} subquery imports), which the optimizer does not plan.
   * <p>
   * The last node must carry one label of a vertex type, and an equality on every column of an index of it (through its inline
   * map or the {@code WHERE} clause) whose values are literals, parameters or variables an earlier clause bound. The seek is
   * estimated as the optimizer estimates it ({@link StatisticsProvider#estimateRowsPerKey}, once per item of an IN-list of a
   * known size), and the chain is reversed only when that is fewer than
   * the vertices of the first node's labels, which the written order starts from. Every hop is typed and of a bidirectional
   * type, so the reversed walk reads a stored incoming list. Not for an
   * OPTIONAL MATCH, a path variable or a path mode, which bind the pattern in the order written, nor for a first node that
   * carries what only a node step checks (an inline WHERE, dynamic labels, a parameter map, properties, an id or a WHERE
   * predicate of its own), nor for a variable-length or quantified hop.
   */
  private boolean startsFromIndexedLastNode(final PathPattern pathPattern, final boolean isOptional, final WhereClause whereClause,
      final Set<String> boundVariables, final Set<String> matchVariables, final CommandContext context) {
    if (isOptional || pathPattern instanceof ShortestPathPattern || pathPattern.hasPathVariable() || pathPattern.getPathMode() != null
        || pathPattern.getRelationshipCount() < 1)
      return false;
    for (final RelationshipPattern relationship : pathPattern.getRelationships()) {
      if (relationship instanceof QuantifiedPathPattern || relationship.isVariableLength() || !relationship.hasTypes())
        return false;
      for (final String type : relationship.getTypes())
        if (!(database.getSchema().getTypeOrNull(type) instanceof EdgeType edgeType) || !edgeType.isBidirectional())
          return false;
    }

    final BooleanExpression where = whereClause != null ? whereClause.getConditionExpression() : null;
    final NodePattern first = pathPattern.getFirstNode();
    final String firstVar = first.getVariable();
    if (firstVar != null && (boundVariables.contains(firstVar) || matchVariables.contains(firstVar)))
      return false;
    if (first.hasWhereExpression() || first.hasDynamicLabels() || first.getPropertiesParameterName() != null || first.hasProperties()
        || (firstVar != null && (CypherExecutionPlan.extractIdFilter(whereClause, firstVar) != null
        || !wherePinnedProperties(firstVar, where, value -> true).isEmpty())))
      return false;

    final NodePattern last = pathPattern.getLastNode();
    final String lastVar = last.getVariable();
    if (lastVar != null && (lastVar.equals(firstVar) || boundVariables.contains(lastVar) || matchVariables.contains(lastVar)))
      return false;
    if (last.hasDynamicLabels() || last.hasWhereExpression() || last.getPropertiesParameterName() != null || !last.hasLabels()
        || last.getLabels().size() != 1 || last.isLabelDisjunction())
      return false;
    final String lastLabel = last.getLabels().getFirst();
    if (!(database.getSchema().getTypeOrNull(lastLabel) instanceof VertexType lastType))
      return false;
    if (!readsOnlyEarlierClauses(last.getProperties(), boundVariables))
      return false;

    // The index the node step will seek, in its order of preference: the inline map, the equalities of the WHERE, an IN-list
    TypeIndex sought = longestKeyIndex(lastType, last.hasProperties() ? last.getProperties().keySet() : Set.of());
    long values = 1;
    if (sought == null && lastVar != null) {
      final Set<String> equal = wherePinnedProperties(lastVar, where, value -> valueReadsOnlyEarlierClauses(value, boundVariables));
      equal.removeAll(whereListedProperties(lastVar, where));
      sought = longestKeyIndex(lastType, equal);
      if (sought == null) {
        values = Long.MAX_VALUE;
        for (final BooleanExpression conjunct : CountPushDownPredicates.conjuncts(where)) {
          if (!(conjunct instanceof InExpression in && in.getExpression() instanceof PropertyAccessExpression property
              && lastVar.equals(property.getVariableName())))
            continue;
          // an IN-list is sought through a single-property index only
          final TypeIndex index = longestKeyIndex(lastType, Set.of(property.getPropertyName()));
          if (index == null)
            continue;
          final long size = listSize(in, index.getKeyTypes(), context);
          // the node step takes the list of the fewest keys, so one of a size only a row knows may be the one it takes
          if (size < 0)
            return false;
          if (size < values) {
            values = size;
            sought = index;
          }
        }
      }
    }
    if (sought == null || !reversedChainChecksReadOnlyEarlierClauses(pathPattern, boundVariables, matchVariables))
      return false;

    // An unlabelled first node is the case of issue #12149, which seeks only a key a UNIQUE index pins: a seek of any other key may
    // read more vertices than the written order's scan of the labels it narrows
    if (!first.hasLabels())
      return false;
    try {
      final long seekRows = CostModel.saturatingCardinalityProduct(values, new StatisticsProvider(database).estimateRowsPerKey(
          sought.getName(), sought.getPropertyNames().size(), database.countType(lastLabel, true)));
      long scanRows = 0;
      for (final DocumentType type : Labels.matchingVertexTypes(database.getSchema(), first.getLabels(), first.isLabelDisjunction()))
        scanRows += database.countType(type.getName(), false);
      return seekRows < scanRows;
    } catch (final SecurityException e) {
      // a type whose buckets the user may not count gives no estimate to compare, so the chain keeps the order it was written in
      return false;
    }
  }

  /**
   * The key index of the type the node step seeks for an equality on these properties: the one with the most columns among those
   * they cover whole, the first of them on a tie ({@code MatchNodeStep.bestKeyIndex}).
   */
  private static TypeIndex longestKeyIndex(final DocumentType type, final Set<String> bound) {
    TypeIndex best = null;
    int columns = 0;
    for (final TypeIndex index : TypeIndex.filterReadyForQueries(type.getAllIndexes(true))) {
      final List<String> keys = WithoutKeyIndexes.keyPropertiesOf(index);
      if (keys != null && keys.size() > columns && bound.containsAll(keys)) {
        best = index;
        columns = keys.size();
      }
    }
    return best;
  }

  /**
   * How many keys the node step seeks for an IN-list, its distinct non-null values ({@link DistinctKeySeek#keysOf}), -1 when
   * only the execution knows (the list is a variable or is computed: {@code range()}, a property of a map) or when an element is
   * no key (a list or a map), which leaves the node step scanning.
   */
  private static long listSize(final InExpression in, final Type[] keyTypes, final CommandContext context) {
    List<Expression> list = in.getList();
    Iterable<?> items = null;
    if (list.size() == 1) {
      if (list.getFirst() instanceof ListExpression literal)
        list = literal.getElements();
      else if (list.getFirst() instanceof ParameterExpression parameter) {
        final Object bound = parameterValue(parameter, context);
        items = bound instanceof Collection<?> collection ? collection :
            MultiValue.isSequenceArray(bound) ? MultiValue.getMultiValueAsList(bound) : null;
        if (items == null)
          return -1L;
      } else
        return -1L;
    }
    if (items == null) {
      final List<Object> values = new ArrayList<>(list.size());
      for (final Expression element : list)
        if (element instanceof LiteralExpression literal)
          values.add(literal.getValue());
        else if (element instanceof ParameterExpression parameter)
          values.add(parameterValue(parameter, context));
        else
          return -1L;
      items = values;
    }
    final List<Object[]> keys = DistinctKeySeek.keysOf(items, keyTypes);
    return keys != null ? keys.size() : -1L;
  }

  private static Object parameterValue(final ParameterExpression parameter, final CommandContext context) {
    return context.getInputParameters() != null ? context.getInputParameters().get(parameter.getParameterName()) : null;
  }

  /**
   * Whether a pattern of one fixed-length hop is better started from its target (issue #12149): the source is unlabelled and
   * unconstrained, so starting from it scans every vertex of every type, while the target is pinned by an equality on every
   * column of a UNIQUE index of its label, through its inline map or through the {@code WHERE} clause (equalities or
   * {@code IN}-lists), whose values are literals, parameters or variables an earlier clause bound (an UNWIND or WITH row). The
   * step that starts the pattern then finds the target through that index, once per row, and the hop walks its relationships
   * backwards.
   * <p>
   * Not over a relationship of no type or of a unidirectional type, whose incoming side no vertex stores, and not for an OPTIONAL
   * MATCH or a path variable, which bind the pattern in the order written. Not when the {@code WHERE} clause pins the source
   * either: the step that starts from it may seek an index of some type, where the walk back from a target with many
   * relationships would read them all.
   */
  private boolean startsFromUniquelyKeyedTarget(final PathPattern pathPattern, final NodePattern sourceNode, final String sourceVar,
      final WhereClause whereClause, final boolean isOptional, final Set<String> boundVariables, final Set<String> matchVariables) {
    if (isOptional || pathPattern.hasPathVariable() || pathPattern.getRelationshipCount() != 1)
      return false;
    final RelationshipPattern rel = pathPattern.getRelationship(0);
    if (rel instanceof QuantifiedPathPattern || rel.isVariableLength() || !rel.hasTypes())
      return false;
    for (final String type : rel.getTypes())
      if (!(database.getSchema().getTypeOrNull(type) instanceof EdgeType edgeType) || !edgeType.isBidirectional())
        return false;

    // the source is a scan of every vertex: no label, no property, no inline predicate, no id, no equality or IN-list of the WHERE
    final BooleanExpression where = whereClause != null ? whereClause.getConditionExpression() : null;
    if (sourceNode.hasLabels() || sourceNode.hasDynamicLabels() || sourceNode.hasProperties() || sourceNode.hasWhereExpression()
        || boundVariables.contains(sourceVar) || matchVariables.contains(sourceVar) || CypherExecutionPlan.extractIdFilter(whereClause, sourceVar) != null
        || !wherePinnedProperties(sourceVar, where, value -> true).isEmpty())
      return false;

    final NodePattern target = pathPattern.getLastNode();
    final String targetVar = target.getVariable();
    if (target.hasDynamicLabels() || target.hasWhereExpression() || target.getPropertiesParameterName() != null)
      return false;
    if (targetVar != null && (targetVar.equals(sourceVar) || boundVariables.contains(targetVar) || matchVariables.contains(targetVar)))
      return false;
    if (isUniquelyKeyed(target) && readsOnlyEarlierClauses(target.getProperties(), boundVariables))
      return true;
    return targetVar != null && isUniquelyKeyedByWhere(target, targetVar, where, boundVariables);
  }

  /**
   * Whether the {@code WHERE} clause pins every column of a UNIQUE index of the node's one label (issue #12149), with the
   * predicates the node step seeks an index with: equalities and {@code IN}-lists whose values are literals, parameters or
   * variables an earlier clause bound.
   */
  private boolean isUniquelyKeyedByWhere(final NodePattern node, final String variable, final BooleanExpression where,
      final Set<String> boundVariables) {
    if (where == null || !node.hasLabels() || node.getLabels().size() != 1
        || !database.getSchema().existsType(node.getLabels().getFirst()))
      return false;
    final Set<String> pinned = wherePinnedProperties(variable, where, value -> valueReadsOnlyEarlierClauses(value, boundVariables));
    if (pinned.isEmpty())
      return false;
    for (final TypeIndex index : database.getSchema().getType(node.getLabels().getFirst()).getAllIndexes(true)) {
      final List<String> keys = uniqueKeyPropertiesOf(index);
      if (keys != null && pinned.containsAll(keys))
        return true;
    }
    return false;
  }

  /** The properties of {@code variable} that an IN-list of the {@code WHERE} clause pins (and no equality does). */
  private static Set<String> whereListedProperties(final String variable, final BooleanExpression where) {
    final Set<String> listed = new HashSet<>();
    if (where == null)
      return listed;
    final Map<String, Object> rowIndependent = new LinkedHashMap<>();
    EdgeIndexSeedPlanner.collectWherePredicates(variable, where, rowIndependent);
    rowIndependent.forEach((name, value) -> {
      if (value instanceof InListValues)
        listed.add(name);
    });
    for (final BooleanExpression conjunct : CountPushDownPredicates.conjuncts(where))
      if (conjunct instanceof InExpression in && in.getExpression() instanceof PropertyAccessExpression property
          && variable.equals(property.getVariableName()))
        listed.add(property.getPropertyName());
    // an equality on the same property, as a conjunct, pins one value whatever the list says
    for (final BooleanExpression conjunct : CountPushDownPredicates.conjuncts(where))
      if (conjunct instanceof ComparisonExpression comparison && comparison.getOperator() == ComparisonExpression.Operator.EQUALS) {
        if (comparison.getLeft() instanceof PropertyAccessExpression left && variable.equals(left.getVariableName()))
          listed.remove(left.getPropertyName());
        else if (comparison.getRight() instanceof PropertyAccessExpression right && variable.equals(right.getVariableName()))
          listed.remove(right.getPropertyName());
      }
    return listed;
  }

  /**
   * The properties of {@code variable} the {@code WHERE} clause pins to a value {@code readable} accepts: the row-independent
   * equalities and {@code IN}-lists, an OR of them included ({@link EdgeIndexSeedPlanner#collectWherePredicates}), and the
   * equalities and {@code IN}-lists among the top-level conjuncts whose values an earlier clause decides.
   */
  private static Set<String> wherePinnedProperties(final String variable, final BooleanExpression where,
      final Predicate<Expression> readable) {
    final Set<String> pinned = new HashSet<>();
    if (where == null)
      return pinned;
    final Map<String, Object> rowIndependent = new LinkedHashMap<>();
    EdgeIndexSeedPlanner.collectWherePredicates(variable, where, rowIndependent);
    pinned.addAll(rowIndependent.keySet());
    for (final BooleanExpression conjunct : CountPushDownPredicates.conjuncts(where)) {
      if (conjunct instanceof ComparisonExpression comparison && comparison.getOperator() == ComparisonExpression.Operator.EQUALS) {
        if (comparison.getLeft() instanceof PropertyAccessExpression left && variable.equals(left.getVariableName())
            && readable.test(comparison.getRight()))
          pinned.add(left.getPropertyName());
        else if (comparison.getRight() instanceof PropertyAccessExpression right && variable.equals(right.getVariableName())
            && readable.test(comparison.getLeft()))
          pinned.add(right.getPropertyName());
      } else if (conjunct instanceof InExpression in && in.getExpression() instanceof PropertyAccessExpression listed
          && variable.equals(listed.getVariableName()) && in.getList() != null && !in.getList().isEmpty()
          && in.getList().stream().allMatch(readable))
        pinned.add(listed.getPropertyName());
    }
    return pinned;
  }

  /**
   * The physical operators do not yet implement variable-length expansion, but their cost-based
   * anchor selection is still useful to the traditional executor. Limit this bridge to a single
   * relationship whose indexed target can be reached through stored incoming adjacency.
   * <p>
   * Two of the conditions below are load-bearing rather than merely conservative:
   * <ul>
   *   <li>a single relationship, because the reversal in {@code buildMatchStep} maps the one hop
   *   back onto the written source node and cannot express a longer reversed pattern;</li>
   *   <li>a single-property index, because {@code NodeIndexSeek} and {@link IndexSeekStep} seek
   *   with a one-element key, which a composite index rejects.</li>
   * </ul>
   * The remaining conditions bound the shapes this bridge has been proven against; see issue #5358
   * for the tracked relaxations and for the native variable-length expansion operator that makes
   * this bridge unnecessary.
   */
  private boolean shouldReverseVariableLengthPathFromIndexedAnchor(final MatchClause matchClause,
      final PathPattern pathPattern) {
    if (physicalPlan == null || physicalPlan.getAnchor() == null || !physicalPlan.getAnchor().useIndex()
        || physicalPlan.getAnchor().isRangeScan() || physicalPlan.getAnchor().isTextSearch() || physicalPlan.getAnchor().getIndex() == null
        || physicalPlan.getAnchor().getIndex().getPropertyNames() == null
        || physicalPlan.getAnchor().getIndex().getPropertyNames().size() != 1)
      return false;
    if (!statement.isReadOnly() || statement.hasUnwindBeforeMatch() || statement.hasWithBeforeMatch()
        || statement.hasSubquery() || statement.hasWriteBeforeMatch()
        || statement.getMatchClauses().size() != 1 || matchClause.isOptional()
        || matchClause.getPathPatterns().size() != 1 || pathPattern.getRelationshipCount() != 1)
      return false;

    if (physicalPlan.getAnchor().getPropertyValue() instanceof InListValues) {
      final NodePattern indexedTarget = pathPattern.getLastNode();
      final String indexedType = physicalPlan.getAnchor().getIndex().getTypeName();
      if (indexedTarget.hasProperties() || indexedTarget.hasDynamicLabels()
          || indexedTarget.getLabels().size() != 1 || indexedType == null
          || !indexedType.equals(indexedTarget.getLabels().getFirst()))
        return false;
    }

    final RelationshipPattern relationship = pathPattern.getRelationship(0);
    if (!relationship.isVariableLength() || !relationship.hasTypes()
        || plan.isAnyEdgeTypeUnidirectional(relationship.getTypes()))
      return false;

    final String sourceVariable = pathPattern.getFirstNode().getVariable();
    final String targetVariable = pathPattern.getLastNode().getVariable();
    return targetVariable != null && !targetVariable.equals(sourceVariable)
        && targetVariable.equals(physicalPlan.getAnchor().getVariable());
  }

  /**
   * Reorders the comma-separated pattern parts of a MATCH so that independent (disconnected)
   * components are evaluated cheapest-to-recompute last (issue #5117).
   * <p>
   * Parts that share at least one node variable belong to the same connected component and keep
   * their written order (intra-component order drives the reverse-traversal / bound-variable
   * optimizations and must be preserved), except that a chain which shares no variable with the parts
   * before it waits for the first part that connects it (issue #14373: {@code (x)-[]->(a), (y)-[]->(b),
   * (x)-[]-(y)} would otherwise build every (x, y) pair before the last part filters them). Independent
   * components are stable-sorted by descending
   * relationship count: an edge-bearing component is more expensive to re-execute and typically more
   * selective, so it must drive the left-deep nested-loop Cartesian product as the outer loop, while
   * cheap standalone-node components become the inner loop that is re-scanned per outer row.
   * <p>
   * The Cartesian product of disconnected parts is commutative, so the returned order yields the same
   * result set. When there is a single connected component whose parts each share a variable with the
   * ones before them the input list is returned unchanged.
   * <p>
   * Safety gate: reordering is only attempted when no part can read a variable another part defines.
   * That can only happen in an inline node/relationship property that is an expression reading a
   * variable no earlier clause bound, a dynamic label or an inline WHERE (e.g. the correlated {@code MATCH (person), (p:Person {name: person.name})...}
   * rewrite emitted by {@code COUNT { ... }}). Such a reference is a data dependency that forbids moving
   * the referencing part ahead of its producer; when any part has one we conservatively keep the written
   * order. The two passes that rank parts by their shape (the labels of a node, the relationships of a
   * component) run only when every part is <i>structurally pure</i>: no inline properties at all. The
   * top-level WHERE is intentionally ignored here because it is re-applied by a filter step after the
   * whole match chain, so it never constrains the safe ordering.
   */
  private static List<PathPattern> reorderIndependentComponents(final List<PathPattern> pathPatterns, final Set<String> outerBound) {
    final int n = pathPatterns.size();

    // Node variables per pattern part (anonymous nodes never bridge two parts). Bail out entirely if
    // any part could read another part's variable.
    final Set<String> earlierClauses = outerBound == null ? Set.of() : outerBound;
    boolean pure = true;
    final List<Set<String>> partVars = new ArrayList<>(n);
    for (final PathPattern part : pathPatterns) {
      if (!isStructurallyPure(part)) {
        if (readsVariables(part, earlierClauses))
          return pathPatterns;
        pure = false;
      }
      final Set<String> vars = new HashSet<>();
      for (final NodePattern node : part.getNodes())
        if (node.getVariable() != null)
          vars.add(node.getVariable());
      partVars.add(vars);
    }

    // Union-find: connect parts sharing at least one node variable.
    final int[] parent = new int[n];
    for (int i = 0; i < n; i++)
      parent[i] = i;
    for (int i = 0; i < n; i++)
      for (int j = i + 1; j < n; j++)
        if (!Collections.disjoint(partVars.get(i), partVars.get(j)))
          parent[find(parent, i)] = find(parent, j);

    // Group parts by component root, preserving first-appearance order within each component.
    final LinkedHashMap<Integer, List<Integer>> components = new LinkedHashMap<>();
    for (int i = 0; i < n; i++)
      components.computeIfAbsent(find(parent, i), k -> new ArrayList<>()).add(i);

    // Parts with constant properties, and every part of a MATCH that follows another clause, are ordered by connectivity only,
    // inside the slots they already hold
    if (!pure || outerBound != null)
      return connectWithinSlots(pathPatterns, components.values(), partVars, earlierClauses);

    // Order the parts inside every component so the most selective occurrence of a shared variable
    // binds first (issue #5116). A node variable may repeat across single-node parts with different
    // label constraints (e.g. (n0), (n0:L1:L5)); chaining the bare occurrence first would bind n0 to
    // every node (full scan) and only afterwards filter by the labels. Stable-sorting the single-node
    // parts by descending label count lifts the labeled occurrence ahead of the bare one, so the
    // variable is bound to the small label class and the bare occurrence is then skipped. Relationship
    // parts (the traversal spine) keep their absolute positions, so this never reorders a traversal.
    for (final Map.Entry<Integer, List<Integer>> entry : components.entrySet()) {
      reorderSingleNodePartsBySelectivity(pathPatterns, entry.getValue());
      entry.setValue(connectedOrder(pathPatterns, entry.getValue(), partVars, Set.of()));
    }

    if (components.size() < 2)
      return rebuild(pathPatterns, components.values()); // single component: only within-part order changed

    // Stable sort components by descending relationship count, then by descending label count so the
    // more selective component drives the Cartesian product as the outer loop. The label-count
    // tie-break makes the chosen order independent of the textual order (issue #5116): two disconnected
    // node components (0 relationships each) that differ only in their label constraints would otherwise
    // be left in written order, so swapping them changed which one re-scanned per outer row. Only when
    // both counts tie do we fall back to the earliest original index.
    final List<List<Integer>> ordered = new ArrayList<>(components.values());
    ordered.sort((a, b) -> {
      final int wa = componentRelationshipCount(pathPatterns, a);
      final int wb = componentRelationshipCount(pathPatterns, b);
      if (wa != wb)
        return Integer.compare(wb, wa);
      final int la = componentLabelCount(pathPatterns, a);
      final int lb = componentLabelCount(pathPatterns, b);
      if (la != lb)
        return Integer.compare(lb, la);
      return Integer.compare(a.get(0), b.get(0));
    });

    return rebuild(pathPatterns, ordered);
  }

  /**
   * Puts the parts a quantified group reads before the part of the group (#16375): its conditions prune the walk then, which may have no
   * upper bound, and are judged on every trail of the graph otherwise. Only parts no node joins to the group are moved, together with
   * the ones they are joined to, and only when they read nothing that is not bound there yet.
   */
  private static List<PathPattern> whatAGroupReadsFirst(final List<PathPattern> pathPatterns, final Set<String> boundVariables) {
    if (pathPatterns.size() < 2)
      return pathPatterns;
    List<PathPattern> ordered = pathPatterns;
    // From the last, so that what a part needs stands before it when the part is moved itself
    for (int i = pathPatterns.size() - 2; i >= 0; i--) {
      final PathPattern reader = pathPatterns.get(i);
      if (reader.getRelationships().stream().noneMatch(QuantifiedPathPattern.class::isInstance))
        continue;
      final CypherReferencedVariables read = CypherReferencedVariables.of(reader);
      if (!read.isComplete())
        continue;
      for (final PathPattern other : CypherExecutionPlanner.patternsApartFrom(reader, ordered, boundVariables)) {
        final int position = ordered.indexOf(reader);
        final Set<String> names = new HashSet<>();
        CypherExecutionPlanner.addNamesOf(other, names);
        names.removeAll(boundVariables);
        if (ordered.indexOf(other) < position || !read.referencesAny(names))
          continue;

        final List<PathPattern> moved = new ArrayList<>(ordered.subList(position, ordered.size()));
        moved.removeAll(CypherExecutionPlanner.patternsApartFrom(other, ordered, boundVariables));
        final Set<String> known = new HashSet<>(boundVariables);
        for (final PathPattern before : ordered.subList(0, position))
          CypherExecutionPlanner.addNamesOf(before, known);
        for (final PathPattern part : moved)
          CypherExecutionPlanner.addNamesOf(part, known);
        boolean readsOnlyKnown = true;
        for (final PathPattern part : moved) {
          final CypherReferencedVariables ofPart = CypherReferencedVariables.of(part);
          readsOnlyKnown &= ofPart.isComplete() && known.containsAll(ofPart.getNames());
        }
        if (!readsOnlyKnown)
          continue;
        final List<PathPattern> reordered = new ArrayList<>(ordered);
        reordered.removeAll(moved);
        reordered.addAll(position, moved);
        ordered = reordered;
      }
    }
    return ordered;
  }

  private static List<PathPattern> rebuild(final List<PathPattern> pathPatterns,
      final Iterable<List<Integer>> ordered) {
    final List<PathPattern> result = new ArrayList<>(pathPatterns.size());
    for (final List<Integer> component : ordered)
      for (final int idx : component)
        result.add(pathPatterns.get(idx));
    return result;
  }

  /**
   * Orders the parts of one connected component so that a chain (a part with a relationship) never waits for a
   * part that connects it (issue #14373): the chains take the chain positions of the component in the order in which each
   * one shares a node variable with the parts placed before it. Left where it is, a chain that shares none would run once per
   * row the earlier parts produced - the Cartesian product of two chains, filtered afterwards by the part that joins them.
   * A single node costs one scan or seek wherever it stands, so every single node keeps its written position; a component
   * that is connected in the order it is written is returned as is. A component with a shortestPath() or a variable-length
   * hop is returned as is too: a shortestPath() needs both of its ends bound, and a variable-length hop walked from one end
   * only would enumerate every path before the other end checks it. After another clause, {@code outerBound} holds the
   * variables the row already has, and counts as placed.
   */
  private static List<Integer> connectedOrder(final List<PathPattern> pathPatterns, final List<Integer> component,
      final List<Set<String>> partVars, final Set<String> outerBound) {
    // two parts of one component always share a variable; after another clause one of them may be the only one that shares
    // a variable the row holds, and then it goes first
    if (component.size() < (outerBound.isEmpty() ? 3 : 2))
      return component;
    final List<Integer> chains = new ArrayList<>(component.size());
    for (final int index : component) {
      final PathPattern part = pathPatterns.get(index);
      if (part instanceof ShortestPathPattern || part.hasVariableLengthRelationships())
        return component;
      if (part.getRelationshipCount() > 0)
        chains.add(index);
    }
    if (chains.size() < 2)
      return component;

    final List<Integer> ordered = new ArrayList<>(component.size());
    final Set<String> bound = new HashSet<>(outerBound);
    for (final int fixed : component) {
      int part = fixed;
      if (pathPatterns.get(fixed).getRelationshipCount() > 0) {
        // the first chain that shares a variable with what is placed, else the first one written
        int pick = 0;
        for (int k = 0; k < chains.size(); k++)
          if (!Collections.disjoint(partVars.get(chains.get(k)), bound)) {
            pick = k;
            break;
          }
        part = chains.remove(pick);
      }
      ordered.add(part);
      bound.addAll(partVars.get(part));
    }
    return ordered.equals(component) ? component : ordered;
  }

  /**
   * {@link #connectedOrder} for a MATCH whose parts carry property maps, which the passes that rank parts by their
   * shape leave alone: the parts of each component are reordered among the positions the component already holds, so
   * the order of the components themselves is the one written.
   */
  private static List<PathPattern> connectWithinSlots(final List<PathPattern> pathPatterns,
      final Iterable<List<Integer>> components, final List<Set<String>> partVars, final Set<String> outerBound) {
    List<PathPattern> result = null;
    for (final List<Integer> slots : components) {
      final List<Integer> ordered = connectedOrder(pathPatterns, slots, partVars, outerBound);
      if (ordered.equals(slots))
        continue;
      if (result == null)
        result = new ArrayList<>(pathPatterns);
      for (int k = 0; k < slots.size(); k++)
        result.set(slots.get(k), pathPatterns.get(ordered.get(k)));
    }
    return result == null ? pathPatterns : result;
  }

  /**
   * A part may read a variable of another part when an inline property is an expression that reads a variable no earlier
   * clause bound ({@code outerBound}), or that is not deterministic or not fully analysable, or when it carries a dynamic
   * label or an inline WHERE: the part then depends on the part that binds the variable and cannot be moved ahead of it.
   * A constant or a parameter (stored as a plain value), and an expression reading only what the row already holds
   * ({@code UNWIND $rows AS r MATCH (a {id: r.a}), ...}), read nothing a part of this MATCH binds.
   */
  private static boolean readsVariables(final PathPattern part, final Set<String> outerBound) {
    for (final NodePattern node : part.getNodes())
      if (node.hasDynamicLabels() || node.hasWhereExpression() || !readsOnlyEarlierClauses(node.getProperties(), outerBound))
        return true;
    for (int i = 0; i < part.getRelationshipCount(); i++) {
      final RelationshipPattern rel = part.getRelationship(i);
      if (rel.hasWhereExpression() || !readsOnlyEarlierClauses(rel.getProperties(), outerBound))
        return true;
      if (rel instanceof QuantifiedPathPattern group && readsVariables(group, outerBound))
        return true;
    }
    return false;
  }

  /** {@link #readsVariables(PathPattern, Set)} of what a quantified group repeats, whose conditions may read its own names as well. */
  private static boolean readsVariables(final QuantifiedPathPattern group, final Set<String> outerBound) {
    final Set<String> known = new HashSet<>(outerBound);
    known.addAll(group.getGroupVariables());
    if (readsVariables(group.getInnerPattern(), known))
      return true;
    if (group.getInnerWhere() == null)
      return false;
    final CypherReferencedVariables read = CypherReferencedVariables.freeOf(group.getInnerWhere());
    return !read.isComplete() || !known.containsAll(read.getNames());
  }

  /**
   * Reorders the single-node parts of a component in place so the ones carrying more labels come
   * first, while relationship-bearing parts keep their absolute positions. Stable within equal label
   * counts, so the outcome is independent of the textual order of otherwise-equivalent occurrences.
   */
  private static void reorderSingleNodePartsBySelectivity(final List<PathPattern> pathPatterns,
      final List<Integer> component) {
    // Collect the positions occupied by single-node parts and the part indices sitting in them.
    final List<Integer> slots = new ArrayList<>();
    final List<Integer> singleNodeParts = new ArrayList<>();
    for (int pos = 0; pos < component.size(); pos++) {
      final int partIndex = component.get(pos);
      if (pathPatterns.get(partIndex).isSingleNode()) {
        slots.add(pos);
        singleNodeParts.add(partIndex);
      }
    }
    if (singleNodeParts.size() < 2)
      return; // nothing to reorder

    // Stable sort the single-node parts by descending label count (most selective first).
    singleNodeParts.sort((a, b) -> Integer.compare(
        pathPatterns.get(b).getFirstNode().getLabels().size(),
        pathPatterns.get(a).getFirstNode().getLabels().size()));

    // Refill the single-node slots in the new order; relationship parts stay where they were.
    for (int i = 0; i < slots.size(); i++)
      component.set(slots.get(i), singleNodeParts.get(i));
  }

  private static int componentLabelCount(final List<PathPattern> pathPatterns, final List<Integer> component) {
    int count = 0;
    for (final int idx : component)
      for (final NodePattern node : pathPatterns.get(idx).getNodes())
        count += node.getLabels().size();
    return count;
  }

  /**
   * A pattern part is <i>structurally pure</i> when it carries no inline node/relationship properties,
   * no dynamic labels, no inline relationship WHERE, and no such thing inside a quantified group. Only these
   * constructs can embed an expression that references another part's variable, so a pure part can never depend on a sibling part and is
   * always safe to reorder. Static labels, relationship types, direction and variable-length bounds do
   * not reference row variables and are ignored.
   */
  private static boolean isStructurallyPure(final PathPattern part) {
    for (final NodePattern node : part.getNodes()) {
      if (node.hasProperties() || node.getPropertiesParameterName() != null || node.hasDynamicLabels()
          || node.hasWhereExpression())
        return false;
    }
    for (int i = 0; i < part.getRelationshipCount(); i++) {
      final RelationshipPattern rel = part.getRelationship(i);
      if (rel.hasProperties() || rel.getPropertiesParameterName() != null || rel.hasWhereExpression())
        return false;
      if (rel instanceof QuantifiedPathPattern group && (group.getInnerWhere() != null || !isStructurallyPure(group.getInnerPattern())))
        return false;
    }
    return true;
  }

  private static int componentRelationshipCount(final List<PathPattern> pathPatterns, final List<Integer> component) {
    int count = 0;
    for (final int idx : component)
      count += pathPatterns.get(idx).getRelationshipCount();
    return count;
  }

  private static int find(final int[] parent, final int x) {
    int root = x;
    while (parent[root] != root)
      root = parent[root];
    // Path compression.
    int node = x;
    while (parent[node] != root) {
      final int next = parent[node];
      parent[node] = root;
      node = next;
    }
    return root;
  }

  /**
   * Lets an OPTIONAL MATCH hand its matches to the next input rows that hold the same values for what it reads, instead of
   * running its chain again for each (issue #11083). Only in a statement that cannot write: nothing can then change what
   * the chain reads between two input rows.
   */
  void rememberOptionalMatches(final OptionalMatchStep optionalStep, final MatchClause matchClause) {
    if (statement.isReadOnly())
      optionalStep.setMemoKey(DistinctSemiJoin.matchMemoKey(matchClause));
  }
}
