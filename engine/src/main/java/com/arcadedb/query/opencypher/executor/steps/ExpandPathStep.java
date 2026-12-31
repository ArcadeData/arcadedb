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
package com.arcadedb.query.opencypher.executor.steps;

import com.arcadedb.exception.TimeoutException;
import com.arcadedb.function.sql.DefaultSQLFunctionFactory;
import com.arcadedb.graph.GraphTraversalProvider;
import com.arcadedb.graph.GraphTraversalProviderRegistry;
import com.arcadedb.graph.GraphViewPins;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.InlineProperties;
import com.arcadedb.query.opencypher.Labels;
import com.arcadedb.query.opencypher.TargetLabels;
import com.arcadedb.query.opencypher.ast.Direction;
import com.arcadedb.query.opencypher.ast.NodePattern;
import com.arcadedb.query.opencypher.ast.RelationshipPattern;
import com.arcadedb.query.opencypher.executor.CypherFunctionFactory;
import com.arcadedb.query.opencypher.executor.ExpressionEvaluator;
import com.arcadedb.query.opencypher.executor.operators.GAVVarLengthExpand;
import com.arcadedb.query.opencypher.traversal.DistinctVertexCounter;
import com.arcadedb.query.opencypher.traversal.GAVDistinctEndpointTraverser;
import com.arcadedb.query.opencypher.traversal.GraphTraverser;
import com.arcadedb.query.opencypher.traversal.TraversalPath;
import com.arcadedb.query.opencypher.ast.PathMode;
import com.arcadedb.query.opencypher.traversal.VariableLengthPathTraverser;
import com.arcadedb.query.sql.executor.AbstractExecutionStep;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.WorkGuard;

import com.arcadedb.graph.Edge;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.function.Predicate;

/**
 * Execution step for variable-length path patterns.
 * Handles patterns like (a)-[*1..3]->(b).
 * <p>
 * Uses specialized traversers (BFS/DFS) to efficiently find paths
 * within the specified hop range.
 */
public class ExpandPathStep extends AbstractExecutionStep implements DistinctEndpointCountStep.Walk {
  private final String sourceVariable;
  private final String pathVariable;
  private final String relationshipVariable;
  private final String targetVariable;
  private final RelationshipPattern pattern;
  private final NodePattern targetNodePattern;
  // CypherExecutionPlan passes false (DFS) for every MATCH-driven instantiation: DFS's active
  // stack is bounded by maxHops regardless of branching factor, while BFS's frontier queue is not
  // (see #6097). Flipping this back to true reintroduces the original OOM risk.
  private final boolean useBFS;
  private final PathMode pathMode;
  /**
   * The variables the owning MATCH clause binds - the scope Cypher's relationship uniqueness rule ranges over.
   * See {@link MatchRelationshipStep}'s field of the same name; the planner passes its live set, complete long
   * before the first row is pulled.
   */
  private final Set<String> clauseVariables;
  /**
   * The other half of the scope: every relationship variable the clause writes, including one an earlier clause
   * already bound and this clause merely names again, which {@link #clauseVariables} deliberately omits.
   */
  private final Set<String> clauseRelationshipVariables;
  private final Direction directionOverride;
  private final boolean reverseResultPath;
  /**
   * Set by the planner when nothing downstream can tell two paths between the same pair of vertices apart (see
   * {@link com.arcadedb.query.opencypher.executor.VariableLengthDistinctEndpoints}): the step then reports each end vertex
   * once per start vertex, found with a visited set, instead of one row per path.
   */
  private boolean distinctEndpoints;
  // The view the last execution walked, for the profile: null when it walked the records
  private volatile String viewName;
  /**
   * Created only when the target node pattern carries Cypher 25 dynamic {@code $(expression)}
   * labels: every other pattern shape resolves its labels statically and must not pay for it.
   */
  private final ExpressionEvaluator dynamicLabelEvaluator;

  public ExpandPathStep(final String sourceVariable, final String pathVariable, final String relationshipVariable,
      final String targetVariable, final RelationshipPattern pattern, final boolean useBFS,
      final NodePattern targetNodePattern, final PathMode pathMode, final Set<String> clauseVariables,
      final Set<String> clauseRelationshipVariables, final CommandContext context) {
    this(sourceVariable, pathVariable, relationshipVariable, targetVariable, pattern, useBFS,
        targetNodePattern, pathMode, clauseVariables, clauseRelationshipVariables, null, false, context);
  }

  public ExpandPathStep(final String sourceVariable, final String pathVariable, final String relationshipVariable,
      final String targetVariable, final RelationshipPattern pattern, final boolean useBFS,
      final NodePattern targetNodePattern, final PathMode pathMode, final Set<String> clauseVariables,
      final Set<String> clauseRelationshipVariables, final Direction directionOverride,
      final boolean reverseResultPath, final CommandContext context) {
    super(context);

    if (!pattern.isVariableLength())
      throw new IllegalArgumentException("ExpandPathStep requires a variable-length relationship pattern");

    this.sourceVariable = sourceVariable;
    this.pathVariable = pathVariable;
    this.relationshipVariable = relationshipVariable;
    this.targetVariable = targetVariable;
    this.pattern = pattern;
    this.targetNodePattern = targetNodePattern;
    this.useBFS = useBFS;
    this.pathMode = pathMode;
    this.clauseVariables = clauseVariables;
    this.clauseRelationshipVariables = clauseRelationshipVariables;
    this.directionOverride = directionOverride;
    this.reverseResultPath = reverseResultPath;
    this.dynamicLabelEvaluator = targetNodePattern != null && targetNodePattern.hasDynamicLabels() ?
        new ExpressionEvaluator(new CypherFunctionFactory(DefaultSQLFunctionFactory.getInstance())) : null;
  }

  /** Reports each end vertex once per start vertex instead of one row per path; the planner decides when that is safe. */
  public ExpandPathStep withDistinctEndpoints() {
    this.distinctEndpoints = true;
    return this;
  }

  public boolean isDistinctEndpoints() {
    return distinctEndpoints;
  }

  @Override
  public String getSourceVariable() {
    return sourceVariable;
  }

  @Override
  public String getTargetVariable() {
    return targetVariable;
  }

  @Override
  public String getWalkName() {
    // The view the last execution walked, as the plan of the step itself names it
    return "EXPAND PATH " + pattern + (viewName != null ? ", provider=" + viewName : "");
  }

  /**
   * {@code count(DISTINCT v)} over every row {@link #syncPull} would produce, for {@code v} its target or its source, counted while
   * the walks run (issue #10557): no row is built per end vertex, and through a view whose node ids the end vertices are counted by,
   * no vertex either. Every row of the previous step is walked exactly as {@link #syncPull} walks it, and an end vertex is counted
   * only when the row would have been produced: the target node pattern (labels, inline properties, dynamic labels), a target an
   * earlier step of the clause bound and a bound relationship list are all honoured. Only for a step in distinct-endpoint mode
   * feeding nothing but that count, which the planner checks.
   */
  @Override
  public long countDistinct(final CommandContext context, final boolean excludeSource, final boolean countSources) {
    if (!distinctEndpoints)
      throw new IllegalStateException("Only a distinct-endpoint expansion counts its end vertices itself");
    checkForPrevious("ExpandPathStep requires a previous step");

    final WorkGuard guard = WorkGuard.forCommandDeadline(context);
    final GAVDistinctEndpointTraverser viewTraverser = createViewTraverser(context);
    // The view tests the labels on the node id. This step hands it at most one static label, and tests the rest on the vertex
    final boolean countableByView = targetNodePattern == null || (!targetNodePattern.hasProperties()
        && !targetNodePattern.hasDynamicLabels() && targetNodePattern.getLabels().size() <= 1);
    final TargetLabels viewLabels = countableByView && targetNodePattern != null ?
        TargetLabels.of(targetNodePattern.getLabels()) : null;
    final DistinctVertexCounter counted = new DistinctVertexCounter(viewTraverser);

    final ResultSet input = prev.syncPull(context, 100);
    while (input.hasNext()) {
      guard.check();
      final Result row = input.next();
      if (!(row.getProperty(sourceVariable) instanceof Vertex source))
        continue;
      final Object boundTargetValue = row.getProperty(targetVariable);
      // A target an earlier clause bound to null or to a value that is not a node cannot be reached (#12728, #13534)
      if (isUnmatchableBoundTarget(row, boundTargetValue))
        continue;
      final Vertex boundTarget = boundTargetValue instanceof Vertex vertex ? vertex : null;
      final boolean boundPath = GraphTraverser.isBoundRelationshipList(row, relationshipVariable);
      final boolean byView = viewTraverser != null && countableByView && boundTarget == null && !boundPath;

      if (countSources) {
        if (counted.contains(source))
          continue;
        final int fromView = byView ? viewTraverser.reachesAny(source, excludeSource, viewLabels) : -1;
        if (fromView == 1 || (fromView < 0 && nextEnd(endpointsOf(row, source, boundPath, viewTraverser), row, source, boundTarget,
            excludeSource) != null))
          counted.add(source);
        continue;
      }

      if (byView && counted.countThroughView(source, excludeSource, viewLabels))
        continue;
      final Iterator<Vertex> endpoints = endpointsOf(row, source, boundPath, viewTraverser);
      for (Vertex target = nextEnd(endpoints, row, source, boundTarget, excludeSource); target != null;
          target = nextEnd(endpoints, row, source, boundTarget, excludeSource))
        counted.add(target);
    }
    return counted.getCount();
  }

  /** The end vertices {@link #syncPull} reaches from {@code source} for {@code row}, before the target pattern is tested. */
  private Iterator<Vertex> endpointsOf(final Result row, final Vertex source, final boolean boundPath,
      final GAVDistinctEndpointTraverser viewTraverser) {
    final VariableLengthPathTraverser traverser = createTraverser(row);
    if (boundPath) {
      final TraversalPath bound = traverser.matchBoundPath(source, row.getProperty(relationshipVariable), reverseResultPath,
          relationshipVariable);
      if (bound == null || hasEdgeConflict(row, reverseResultPath ? bound.reversed() : bound))
        return Collections.emptyIterator();
      return List.of(bound.getEndVertex()).iterator();
    }
    // A start vertex the view does not map (created after its last build) walks the records
    final Iterator<Vertex> fromView = viewTraverser != null ? viewTraverser.traverse(source) : null;
    return fromView != null ? fromView : traverser.traverseDistinctEndpoints(source);
  }

  /** The next end vertex the row would be produced for, or null when there is none. */
  private Vertex nextEnd(final Iterator<Vertex> endpoints, final Result row, final Vertex source, final Vertex boundTarget,
      final boolean excludeSource) {
    while (endpoints.hasNext()) {
      final Vertex target = endpoints.next();
      if (excludeSource && target.getIdentity().equals(source.getIdentity()))
        continue;
      if (acceptsTarget(target, row, boundTarget))
        return target;
    }
    return null;
  }

  @Override
  public ResultSet syncPull(final CommandContext context, final int nRecords) throws TimeoutException {
    checkForPrevious("ExpandPathStep requires a previous step");

    final boolean hasPathVar = pathVariable != null && !pathVariable.isEmpty();
    final boolean hasRelVar = relationshipVariable != null && !relationshipVariable.isEmpty();
    // Bounds this operator's row loop by the command deadline - see WorkGuard for why between-batches is
    // not enough (issue #6266).
    final WorkGuard guard = WorkGuard.forCommandDeadline(context);
    final GAVDistinctEndpointTraverser viewTraverser = distinctEndpoints ? createViewTraverser(context) : null;

    return new ResultSet() {
      private ResultSet prevResults = null;
      private Result lastResult = null;
      private Iterator<TraversalPath> currentPaths = null;
      private Iterator<Vertex> currentEndpoints = null;
      private Vertex boundTarget = null;
      private final List<Result> buffer = new ArrayList<>();
      private int bufferIndex = 0;
      private boolean finished = false;

      @Override
      public boolean hasNext() {
        if (bufferIndex < buffer.size()) {
          return true;
        }

        if (finished) {
          return false;
        }

        // Fetch more results
        fetchMore(nRecords);
        return bufferIndex < buffer.size();
      }

      @Override
      public Result next() {
        if (!hasNext()) {
          throw new NoSuchElementException();
        }
        return buffer.get(bufferIndex++);
      }

      private void fetchMore(final int n) {
        buffer.clear();
        bufferIndex = 0;

        while (buffer.size() < n) {
          guard.check();
          if (currentEndpoints != null && currentEndpoints.hasNext()) {
            final long begin = context.isProfiling() ? System.nanoTime() : 0;
            try {
              if (context.isProfiling())
                rowCount++;

              final Vertex targetVertex = currentEndpoints.next();
              if (!acceptsTarget(targetVertex, lastResult, boundTarget))
                continue;

              final ResultInternal result = new ResultInternal();
              for (final String prop : lastResult.getPropertyNames())
                result.setProperty(prop, lastResult.getProperty(prop));
              result.setProperty(targetVariable, targetVertex);
              buffer.add(result);
            } finally {
              if (context.isProfiling())
                cost += System.nanoTime() - begin;
            }
          } else if (currentPaths != null && currentPaths.hasNext()) {
            // Always use path traversal for correct Cypher edge-based relationship uniqueness
            final long begin = context.isProfiling() ? System.nanoTime() : 0;
            try {
              if (context.isProfiling())
                rowCount++;

              final TraversalPath traversedPath = currentPaths.next();
              final Vertex targetVertex = traversedPath.getEndVertex();
              final TraversalPath path = reverseResultPath ? traversedPath.reversed() : traversedPath;

              if (!acceptsTarget(targetVertex, lastResult, boundTarget))
                continue;

              // Relationship uniqueness: check if any edge in this path is
              // already used by a relationship variable in the current result
              if (hasEdgeConflict(lastResult, path))
                continue;

              final ResultInternal result = new ResultInternal();

              // Copy all properties from previous result
              for (final String prop : lastResult.getPropertyNames()) {
                result.setProperty(prop, lastResult.getProperty(prop));
              }

              // Add path binding - extend existing path if present (multi-segment VLP)
              if (hasPathVar) {
                final Object existingPath = lastResult.getProperty(pathVariable);
                if (existingPath instanceof TraversalPath)
                  // A chain walked back to front grows at its start (issue #15819)
                  result.setProperty(pathVariable, reverseResultPath ?
                      new TraversalPath(path, (TraversalPath) existingPath) :
                      new TraversalPath((TraversalPath) existingPath, path));
                else
                  result.setProperty(pathVariable, path);
              }

              // Add relationship variable as list of edges
              if (hasRelVar)
                result.setProperty(relationshipVariable, new ArrayList<>(path.getEdges()));

              // Add target vertex binding
              result.setProperty(targetVariable, targetVertex);

              buffer.add(result);
            } finally {
              if (context.isProfiling())
                cost += System.nanoTime() - begin;
            }
          } else {
            // Get next source vertex from previous step
            if (prevResults == null) {
              prevResults = prev.syncPull(context, nRecords);
            }

            if (!prevResults.hasNext()) {
              finished = true;
              break;
            }

            lastResult = prevResults.next();
            final Object sourceObj = lastResult.getProperty(sourceVariable);

            // Check if target variable is already bound (e.g., from a previous MATCH). A target an earlier clause bound to null
            // (an OPTIONAL MATCH that found nothing) or to a value that is not a node (a link or a string a WITH projected) is
            // bound too, and no vertex can be reached as it (#12728, #13534)
            final Object targetObj = lastResult.getProperty(targetVariable);
            boundTarget = targetObj instanceof Vertex vertex ? vertex : null;

            if (sourceObj instanceof Vertex && !isUnmatchableBoundTarget(lastResult, targetObj)) {
              final Vertex sourceVertex = (Vertex) sourceObj;
              // A relationship list an earlier clause bound to this variable is the whole path: expanding the
              // graph instead ignored the binding and returned every walk the pattern allows (issue #9828)
              final VariableLengthPathTraverser traverser = createTraverser(lastResult);
              if (distinctEndpoints && !GraphTraverser.isBoundRelationshipList(lastResult, relationshipVariable)) {
                currentPaths = null;
                // A start vertex the view does not map (created after its last build) walks the records
                final Iterator<Vertex> fromView = viewTraverser != null ? viewTraverser.traverse(sourceVertex) : null;
                currentEndpoints = fromView != null ? fromView : traverser.traverseDistinctEndpoints(sourceVertex);
              } else if (GraphTraverser.isBoundRelationshipList(lastResult, relationshipVariable)) {
                final TraversalPath bound = traverser.matchBoundPath(sourceVertex,
                    lastResult.getProperty(relationshipVariable), reverseResultPath, relationshipVariable);
                currentPaths = bound != null ? List.of(bound).iterator() : null;
              } else
                currentPaths = traverser.traversePaths(sourceVertex);
            } else {
              currentPaths = null;
              currentEndpoints = null;
            }
          }
        }
      }

      @Override
      public void close() {
        ExpandPathStep.this.close();
      }
    };
  }

  /**
   * Whether the row binds the target variable to something no vertex can be: null, as an OPTIONAL MATCH that found nothing leaves
   * it (#12728), or a value that is not a node, such as a link or a string a WITH projected (#13534). The walk then has no end to
   * reach for the row, as a bare {@code (m)} over the same binding matches nothing ({@link BoundNodeCheckStep}).
   */
  private boolean isUnmatchableBoundTarget(final Result row, final Object boundTargetValue) {
    return BoundNodeCheckStep.isUnmatchableNodeBinding(row, targetVariable, boundTargetValue);
  }

  /**
   * Whether a vertex the traversal ended at satisfies the target node pattern (labels, inline properties) and, when the target
   * variable is already bound by an earlier step, is that very vertex.
   */
  private boolean acceptsTarget(final Vertex targetVertex, final Result row, final Vertex boundTarget) {
    // Filter by target node label if specified
    if (targetNodePattern != null && (targetNodePattern.hasLabels() || targetNodePattern.hasDynamicLabels())) {
      if (!matchesTargetLabel(targetVertex, row))
        return false;
    }

    // Filter by target node properties if specified
    if (targetNodePattern != null && targetNodePattern.hasProperties()) {
      if (!matchesTargetProperties(targetVertex, row))
        return false;
    }

    // If the target variable is already bound from a previous step, only accept paths that end at the bound vertex
    return boundTarget == null || targetVertex.getIdentity().equals(boundTarget.getIdentity());
  }

  /**
   * The walk of the distinct end vertices through a ready Graph Analytical View that covers the pattern's types and every vertex
   * type, or null to walk the records (issue #10548). Asked at execution, where the plan of this step is built: a view the
   * statement's own uncommitted writes are missing from is never returned, nor is one to a branch of a UNION next to one that
   * writes (issue #15997). A relationship with an inline property map or {@code WHERE} tests what no view stores, and walks the
   * records.
   */
  private GAVDistinctEndpointTraverser createViewTraverser(final CommandContext context) {
    if (!GraphTraversalProviderRegistry.hasAnyProviders() || !GAVVarLengthExpand.isAnswerableByView(pattern)
        || GraphViewPins.withholdsNodes(context))
      return null;
    final String[] types = pattern.hasTypes() ? pattern.getTypes().toArray(new String[0]) : new String[0];
    final GraphTraversalProvider provider = GraphTraversalProviderRegistry.findProvider(context, types);
    if (provider == null)
      return null;
    viewName = provider.getName();
    final Direction direction = directionOverride != null ? directionOverride : pattern.getDirection();
    return new GAVDistinctEndpointTraverser(provider, direction, types, pattern.getEffectiveMinHops(),
        pattern.getEffectiveMaxHops(), pathMode, context);
  }

  /**
   * Creates a traverser for this pattern.
   */
  private VariableLengthPathTraverser createTraverser(final Result currentResult) {
    final String[] types = pattern.hasTypes() ?
        pattern.getTypes().toArray(new String[0]) :
        null;

    // Resolved against this row before the traversal starts: a traverser cannot resolve a parameter or a
    // row-dependent value itself, and resolving here also keeps that work out of the per-edge loop.
    final Map<String, Object> props = InlineProperties.resolveAll(pattern.getProperties(), currentResult, context);

    final Direction direction = directionOverride != null ? directionOverride : pattern.getDirection();

    final VariableLengthPathTraverser traverser = pathMode != null ?
        new VariableLengthPathTraverser(
            direction, types, props,
            pattern.getEffectiveMinHops(), pattern.getEffectiveMaxHops(),
            true, useBFS, pathMode) :
        new VariableLengthPathTraverser(
            direction, types, props,
            pattern.getEffectiveMinHops(), pattern.getEffectiveMaxHops(),
            true, useBFS);

    // Inline WHERE, e.g. -[r:E*1..2 WHERE r.tag = 'ok']->: every traversed relationship must satisfy
    // it, matching the inline property map and the clause-level all(e IN r WHERE ...) spelling. Built
    // per source row so the predicate sees that row's bindings.
    final Predicate<Edge> edgePredicate = pattern.buildInlineWherePredicate(currentResult, context);
    traverser.withEdgePredicate(edgePredicate);
    traverser.withContext(context);
    // Relationships no one reads are followed without loading their records, the rule VarLengthExpand applies (issues #8537, #15725).
    // The pattern's own variable decides: one the planner made up for relationship uniqueness is compared by identity only
    traverser.withEdgesUnread((pattern.getVariable() == null || pattern.getVariable().isEmpty())
        && (pathVariable == null || pathVariable.isEmpty()) && (props == null || props.isEmpty()) && edgePredicate == null);
    return traverser;
  }

  /**
   * Checks if any edge in the traversal path conflicts with an edge already bound by another relationship
   * pattern of the same MATCH clause. A variable bound by a previous clause and not named again by this one is
   * not examined, so it cannot block the traversal even when it references the same edge.
   */
  private boolean hasEdgeConflict(final Result result, final TraversalPath path) {
    if (path.getEdges().isEmpty())
      return false;
    return hasEdgeConflict(result, path, clauseVariables)
        || hasEdgeConflict(result, path, clauseRelationshipVariables);
  }

  @SuppressWarnings("unchecked")
  private boolean hasEdgeConflict(final Result result, final TraversalPath path, final Set<String> scope) {
    for (final String prop : scope) {
      // Skip our own variables
      if (prop.equals(relationshipVariable) || prop.equals(pathVariable) || prop.equals(targetVariable))
        continue;
      // LightEdgeRID.isSameEdge, not RID equality: a parallel lightweight twin shares the RID but is another
      // relationship (issues #9573, #9983)
      final Object val = result.getProperty(prop);
      if (val instanceof Edge edge && path.containsEdge(edge))
        return true;
      if (val instanceof List) {
        for (final Object item : (List<Object>) val)
          if (item instanceof Edge edge && path.containsEdge(edge))
            return true;
      }
    }
    return false;
  }

  /**
   * Applies the target node pattern labels to a traversed end vertex, with the same semantics
   * {@link com.arcadedb.query.opencypher.executor.steps.MatchNodeStep} uses when the node is
   * reached by a scan: a disjunction {@code (n:A|B)} accepts any of the labels, a conjunction
   * {@code (n:A:B)} requires all of them, and Cypher 25 dynamic {@code $(expression)} labels are
   * resolved against the current binding.
   */
  private boolean matchesTargetLabel(final Vertex vertex, final Result currentResult) {
    return Labels.matches(vertex, resolveEffectiveLabels(currentResult), targetNodePattern.isLabelDisjunction());
  }

  /**
   * Returns the labels the target vertex must satisfy, combining the statically written labels with
   * the result of evaluating any dynamic label expression against the current binding. A dynamic
   * expression may yield a single label or a collection of labels, all of which are required.
   */
  private List<String> resolveEffectiveLabels(final Result currentResult) {
    if (dynamicLabelEvaluator == null)
      return targetNodePattern.getLabels();
    return DynamicNodeLabels.resolveForMatch(targetNodePattern, currentResult, dynamicLabelEvaluator, context);
  }

  private boolean matchesTargetProperties(final Vertex vertex, final Result currentResult) {
    return InlineProperties.matches(vertex, targetNodePattern.getProperties(), currentResult, context);
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    final StringBuilder builder = new StringBuilder();
    final String ind = getIndent(depth, indent);
    builder.append(ind);
    builder.append("+ EXPAND PATH ");
    builder.append("(").append(sourceVariable).append(")");
    builder.append(pattern);
    builder.append("(").append(targetVariable).append(")");
    builder.append(" [").append(distinctEndpoints ? "DISTINCT ENDPOINTS" : useBFS ? "BFS" : "DFS");
    if (viewName != null)
      builder.append(", provider=").append(viewName);
    builder.append("]");
    if (context.isProfiling()) {
      builder.append(" (").append(getCostFormatted());
      if (rowCount > 0)
        builder.append(", ").append(getRowCountFormatted());
      builder.append(")");
    }
    return builder.toString();
  }

  private static String getIndent(final int depth, final int indent) {
    return "  ".repeat(Math.max(0, depth * indent));
  }
}
