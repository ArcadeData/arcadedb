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
package com.arcadedb.query.opencypher.executor.operators;

import com.arcadedb.graph.Edge;
import com.arcadedb.graph.EdgeIdentitySet;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.ast.BooleanExpression;
import com.arcadedb.query.opencypher.InlineProperties;
import com.arcadedb.query.opencypher.TargetLabels;
import com.arcadedb.query.opencypher.ast.Direction;
import com.arcadedb.query.opencypher.ast.PathMode;
import com.arcadedb.query.opencypher.ast.RelationshipPattern;
import com.arcadedb.query.opencypher.executor.steps.DistinctEndpointCountStep;
import com.arcadedb.query.opencypher.traversal.DistinctVertexCounter;
import com.arcadedb.query.opencypher.traversal.GAVDistinctEndpointTraverser;
import com.arcadedb.query.opencypher.traversal.GraphTraverser;
import com.arcadedb.query.opencypher.traversal.TraversalPath;
import com.arcadedb.query.opencypher.traversal.VariableLengthPathTraverser;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.WorkGuard;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.function.Predicate;

/**
 * Lazy physical operator for an ordinary variable-length MATCH relationship. It deliberately
 * delegates path enumeration to the same depth-first traverser as the traditional execution step,
 * keeping path modes, inline edge predicates, zero-hop behavior, and edge identity semantics in one
 * implementation while allowing the cost-based planner to choose the anchor and surrounding joins.
 */
public class VarLengthExpand extends AbstractPhysicalOperator implements DistinctEndpointCountStep.Walk {
  public record ExpansionVariables(String source, String relationship, String target, String path) {
  }

  public record TraversalSpec(RelationshipPattern pattern, Direction direction, boolean reverseResultPath,
      PathMode pathMode) {
  }

  private final String sourceVariable;
  private final String relationshipVariable;
  private final String targetVariable;
  private final String pathVariable;
  private final RelationshipPattern pattern;
  private final Direction direction;
  private final boolean reverseResultPath;
  private final PathMode pathMode;
  private TargetLabels targetLabels;
  private Set<String> sameClausePrecedingRelVars;
  private String edgeTrackingVar;
  private boolean distinctEndpoints;

  public VarLengthExpand(final PhysicalOperator child, final ExpansionVariables variables,
      final TraversalSpec traversal, final double estimatedCost, final long estimatedCardinality) {
    super(child, estimatedCost, estimatedCardinality);
    final RelationshipPattern pattern = traversal != null ? traversal.pattern() : null;
    if (pattern == null || !pattern.isVariableLength())
      throw new IllegalArgumentException("VarLengthExpand requires a variable-length relationship pattern");

    if (variables == null)
      throw new IllegalArgumentException("VarLengthExpand requires variable bindings");

    this.sourceVariable = variables.source();
    this.relationshipVariable = variables.relationship();
    this.targetVariable = variables.target();
    this.pathVariable = variables.path();
    this.pattern = pattern;
    this.direction = traversal.direction();
    this.reverseResultPath = traversal.reverseResultPath();
    this.pathMode = traversal.pathMode();
  }

  public void setSameClausePrecedingRelVars(final Set<String> sameClausePrecedingRelVars) {
    this.sameClausePrecedingRelVars = sameClausePrecedingRelVars;
  }

  public void setEdgeTrackingVar(final String edgeTrackingVar) {
    this.edgeTrackingVar = edgeTrackingVar;
  }

  /**
   * Reports each end vertex once per start vertex, found with a visited set, instead of one row per path. The optimizer sets it when
   * nothing downstream can tell two paths between the same pair apart (see
   * {@link com.arcadedb.query.opencypher.executor.VariableLengthDistinctEndpoints}).
   */
  public void setDistinctEndpoints(final boolean distinctEndpoints) {
    this.distinctEndpoints = distinctEndpoints;
  }

  public boolean isDistinctEndpoints() {
    return distinctEndpoints;
  }

  public void setTargetLabels(final TargetLabels targetLabels) {
    this.targetLabels = targetLabels;
  }

  @Override
  public String getTargetVariable() {
    return targetVariable;
  }

  @Override
  public String getSourceVariable() {
    return sourceVariable;
  }

  public String getRelationshipVariable() {
    return relationshipVariable;
  }

  public String getPathVariable() {
    return pathVariable;
  }

  public RelationshipPattern getRelationshipPattern() {
    return pattern;
  }

  public Direction getTraversalDirection() {
    return direction;
  }

  public PathMode getTraversalPathMode() {
    return pathMode;
  }

  public TargetLabels getTargetLabels() {
    return targetLabels;
  }

  /** The relationship variables bound before this pattern in its clause, read-only, or null when there are none. */
  public Set<String> getSameClausePrecedingRelVars() {
    return sameClausePrecedingRelVars == null ? null : Collections.unmodifiableSet(sameClausePrecedingRelVars);
  }

  public String getEdgeTrackingVar() {
    return edgeTrackingVar;
  }

  @Override
  public String getWalkName() {
    return getOperatorType();
  }

  /**
   * {@code count(DISTINCT v)} over every row this operator would produce, for {@code v} its target or its source, counted while
   * the walks run instead of from rows built one per end vertex (issue #10548). Only for an operator in distinct-endpoint mode
   * feeding nothing but that count, which the planner checks. Through a view the vertices are counted by node id, and a start
   * vertex the view does not map is walked through the records, as {@link #execute} does. A source is counted when its walk
   * reaches at least one end vertex, the walk stopping there.
   *
   * @param excludeSource leave each row's start out of its own walk, for a {@code WHERE target <> source}
   * @param countSources  count the sources that reach an end vertex rather than the end vertices
   */
  @Override
  public long countDistinct(final CommandContext context, final boolean excludeSource, final boolean countSources) {
    return countDistinct(context, excludeSource, countSources, null);
  }

  /**
   * This expansion counting only the end vertices that satisfy a condition reading nothing but them, which the rows would be
   * filtered by.
   */
  public DistinctEndpointCountStep.Walk withEndCondition(final BooleanExpression condition) {
    final VarLengthExpand expand = this;
    return new DistinctEndpointCountStep.Walk() {
      @Override
      public long countDistinct(final CommandContext context, final boolean excludeSource, final boolean countSources) {
        return expand.countDistinct(context, excludeSource, countSources, condition);
      }

      @Override
      public String getSourceVariable() {
        return expand.getSourceVariable();
      }

      @Override
      public String getTargetVariable() {
        return expand.getTargetVariable();
      }

      @Override
      public String getWalkName() {
        return expand.getWalkName();
      }

      @Override
      public BooleanExpression getEndCondition() {
        return condition;
      }
    };
  }

  private long countDistinct(final CommandContext context, final boolean excludeSource, final boolean countSources,
      final BooleanExpression endCondition) {
    if (!distinctEndpoints)
      throw new IllegalStateException("Only a distinct-endpoint expansion counts its end vertices itself");
    final WorkGuard guard = WorkGuard.forCommandDeadline(context);
    final GAVDistinctEndpointTraverser viewTraverser = createViewTraverser(context);
    final DistinctVertexCounter counted = new DistinctVertexCounter(viewTraverser);
    // The view counts by node id, which a condition on the end vertex cannot be tested on: its walk is read instead
    final GAVDistinctEndpointTraverser walkedView = endCondition != null ? viewTraverser : null;
    final EndFilter ends = new EndFilter(endCondition, excludeSource, context, guard);
    try (final ResultSet inputResults = child.execute(context, 100)) {
      while (inputResults.hasNext()) {
        guard.check();
        final Result input = inputResults.next();
        if (!(input.getProperty(sourceVariable) instanceof Vertex source))
          continue;
        // A target the pattern bound before this hop: the walk looks for that vertex, which the view's node ids do not test
        final Vertex boundTarget = input.getProperty(targetVariable) instanceof Vertex vertex ? vertex : null;
        if (countSources) {
          if (counted.contains(source))
            continue;
          final int fromView = viewTraverser != null && boundTarget == null && endCondition == null ?
              viewTraverser.reachesAny(source, excludeSource, targetLabels) : -1;
          if (fromView == 1 || (fromView < 0 && ends.next(endsOf(input, source, walkedView, context), source, boundTarget) != null))
            counted.add(source);
          continue;
        }
        if (boundTarget == null && endCondition == null && counted.countThroughView(source, excludeSource, targetLabels))
          continue;
        final Iterator<Vertex> endpoints = endsOf(input, source, walkedView, context);
        for (Vertex target = ends.next(endpoints, source, boundTarget); target != null;
            target = ends.next(endpoints, source, boundTarget))
          counted.add(target);
      }
    }
    return counted.getCount();
  }

  /** The end vertices the walk of a row reaches, through the view when there is one that maps its start, else through the records. */
  private Iterator<Vertex> endsOf(final Result input, final Vertex source, final GAVDistinctEndpointTraverser viewTraverser,
      final CommandContext context) {
    final Iterator<Vertex> fromView = viewTraverser != null ? viewTraverser.traverse(source) : null;
    return fromView != null ? fromView : createTraverser(input, context).traverseDistinctEndpoints(source);
  }

  /**
   * The end vertices the rows of one count would keep. One per count: it holds the row the end condition is tested on, and the
   * number of ends met, which the deadline of the statement is checked by, as one walk may reach every vertex of the graph.
   */
  private final class EndFilter {
    private final BooleanExpression condition;
    private final boolean           excludeSource;
    private final CommandContext    context;
    private final WorkGuard         guard;
    private final ResultInternal    row;
    private int                     met;

    private EndFilter(final BooleanExpression condition, final boolean excludeSource, final CommandContext context,
        final WorkGuard guard) {
      this.condition = condition;
      this.excludeSource = excludeSource;
      this.context = context;
      this.guard = guard;
      this.row = condition != null ? new ResultInternal() : null;
    }

    /** The next end vertex of a walk that the row would keep, or null when there is none. */
    private Vertex next(final Iterator<Vertex> endpoints, final Vertex source, final Vertex boundTarget) {
      while (endpoints.hasNext()) {
        guard.checkPeriodically(++met);
        final Vertex target = endpoints.next();
        if (excludeSource && target.getIdentity().equals(source.getIdentity()))
          continue;
        if (boundTarget != null && !target.getIdentity().equals(boundTarget.getIdentity()))
          continue;
        if (targetLabels != null && !targetLabels.matches(target))
          continue;
        if (condition != null) {
          row.setProperty(targetVariable, target);
          if (!condition.evaluate(row, context))
            continue;
        }
        return target;
      }
      return null;
    }
  }

  @Override
  public ResultSet execute(final CommandContext context, final int nRecords) {
    final WorkGuard guard = WorkGuard.forCommandDeadline(context);
    final ResultSet inputResults = child.execute(context, nRecords);
    final int batchSize = nRecords > 0 ? nRecords : 100;
    final GAVDistinctEndpointTraverser viewTraverser = distinctEndpoints ? createViewTraverser(context) : null;

    return new ResultSet() {
      private Result currentInput;
      private Vertex boundTarget;
      private Iterator<TraversalPath> currentPaths;
      private Iterator<Vertex> currentEndpoints;
      private EdgeIdentitySet usedEdges;
      private final List<Result> buffer = new ArrayList<>();
      private int bufferIndex;
      private boolean finished;

      @Override
      public boolean hasNext() {
        if (bufferIndex < buffer.size())
          return true;
        if (finished)
          return false;
        fetchMore();
        return bufferIndex < buffer.size();
      }

      @Override
      public Result next() {
        if (!hasNext())
          throw new NoSuchElementException();
        return buffer.get(bufferIndex++);
      }

      private void fetchMore() {
        buffer.clear();
        bufferIndex = 0;

        while (buffer.size() < batchSize) {
          guard.check();
          if (currentEndpoints != null && currentEndpoints.hasNext()) {
            final Vertex traversedTarget = currentEndpoints.next();
            if (targetLabels != null && !targetLabels.matches(traversedTarget))
              continue;
            if (boundTarget != null && !traversedTarget.getIdentity().equals(boundTarget.getIdentity()))
              continue;
            final ResultInternal result = VarLengthExpand.copy(currentInput);
            result.setProperty(targetVariable, traversedTarget);
            buffer.add(result);
            continue;
          }
          if (currentPaths != null && currentPaths.hasNext()) {
            final TraversalPath traversedPath = currentPaths.next();
            final Vertex traversedTarget = traversedPath.getEndVertex();
            if (targetLabels != null && !targetLabels.matches(traversedTarget))
              continue;
            if (boundTarget != null && !traversedTarget.getIdentity().equals(boundTarget.getIdentity()))
              continue;
            if (RelationshipBindings.overlaps(usedEdges, traversedPath))
              continue;

            final TraversalPath resultPath = reverseResultPath ? traversedPath.reversed() : traversedPath;
            final ResultInternal result = VarLengthExpand.copy(currentInput);
            if (pathVariable != null && !pathVariable.isEmpty())
              result.setProperty(pathVariable, extendPath(currentInput.getProperty(pathVariable), resultPath));

            final List<Edge> edges = new ArrayList<>(resultPath.getEdges());
            if (relationshipVariable != null && !relationshipVariable.isEmpty())
              result.setProperty(relationshipVariable, edges);
            else if (edgeTrackingVar != null)
              result.setProperty(edgeTrackingVar, edges);
            result.setProperty(targetVariable, traversedTarget);
            buffer.add(result);
            continue;
          }

          if (!inputResults.hasNext()) {
            finished = true;
            break;
          }

          currentInput = inputResults.next();
          final Object source = currentInput.getProperty(sourceVariable);
          final Object target = currentInput.getProperty(targetVariable);
          boundTarget = target instanceof Vertex vertex ? vertex : null;
          usedEdges = RelationshipBindings.collectEdgeIdentities(currentInput, sameClausePrecedingRelVars);
          currentEndpoints = null;
          if (!(source instanceof Vertex vertex))
            currentPaths = null;
          else if (distinctEndpoints && !GraphTraverser.isBoundRelationshipList(currentInput, relationshipVariable)) {
            currentPaths = null;
            // A start vertex the view does not map (created after its last build) walks the records
            final Iterator<Vertex> fromView = viewTraverser != null ? viewTraverser.traverse(vertex) : null;
            currentEndpoints = fromView != null ? fromView : createTraverser(currentInput, context).traverseDistinctEndpoints(vertex);
          } else if (GraphTraverser.isBoundRelationshipList(currentInput, relationshipVariable)) {
            // A relationship list an earlier clause bound to this variable is the whole path (issue #9828)
            final TraversalPath bound = createTraverser(currentInput, context).matchBoundPath(vertex,
                currentInput.getProperty(relationshipVariable), reverseResultPath, relationshipVariable);
            currentPaths = bound != null ? List.of(bound).iterator() : null;
          } else
            currentPaths = createTraverser(currentInput, context).traversePaths(vertex);
        }
      }

      @Override
      public void close() {
        inputResults.close();
      }
    };
  }

  /**
   * The walk of the distinct end vertices through a Graph Analytical View, for one execution, or null to walk the records: see
   * {@link GAVVarLengthExpand}.
   */
  protected GAVDistinctEndpointTraverser createViewTraverser(final CommandContext context) {
    return null;
  }

  protected Direction getDirection() {
    return direction;
  }

  protected RelationshipPattern getPattern() {
    return pattern;
  }

  protected PathMode getPathMode() {
    return pathMode;
  }

  private VariableLengthPathTraverser createTraverser(final Result row, final CommandContext context) {
    final String[] types = pattern.hasTypes() ? pattern.getTypes().toArray(new String[0]) : null;
    final Map<String, Object> properties = InlineProperties.resolveAll(pattern.getProperties(), row, context);
    final VariableLengthPathTraverser traverser = new VariableLengthPathTraverser(
        direction, types, properties, pattern.getEffectiveMinHops(), pattern.getEffectiveMaxHops(),
        true, false, pathMode != null ? pathMode : PathMode.TRAIL);
    final Predicate<Edge> edgePredicate = pattern.buildInlineWherePredicate(row, context);
    traverser.withEdgePredicate(edgePredicate);
    traverser.withContext(context);
    // Relationships no one reads are followed without loading their records (issue #8537)
    traverser.withEdgesUnread((relationshipVariable == null || relationshipVariable.isEmpty())
        && (pathVariable == null || pathVariable.isEmpty()) && (properties == null || properties.isEmpty()) && edgePredicate == null);
    return traverser;
  }

  private static ResultInternal copy(final Result input) {
    return ResultInternal.copyBindings(input, 2);
  }

  private static TraversalPath extendPath(final Object existing, final TraversalPath extension) {
    if (!(existing instanceof TraversalPath path))
      return extension;
    if (sameVertex(path.getEndVertex(), extension.getStartVertex()))
      return new TraversalPath(path, extension);
    if (sameVertex(extension.getEndVertex(), path.getStartVertex()))
      return new TraversalPath(extension, path);
    return extension;
  }

  private static boolean sameVertex(final Vertex left, final Vertex right) {
    return left != null && right != null && left.getIdentity().equals(right.getIdentity());
  }

  /** What {@link #explain} prints after the walk's mode: the view a {@link GAVVarLengthExpand} reads. */
  protected String explainProvider() {
    return "";
  }

  @Override
  public String getOperatorType() {
    return "VarLengthExpand";
  }

  @Override
  public String explain(final int depth) {
    final StringBuilder sb = new StringBuilder();
    sb.append(getIndent(depth)).append("+ ").append(getOperatorType()).append("(").append(sourceVariable).append(")");
    sb.append(direction == Direction.IN ? "<-[" : "-[");
    if (relationshipVariable != null)
      sb.append(relationshipVariable);
    if (pattern.hasTypes())
      sb.append(":").append(String.join("|", pattern.getTypes()));
    sb.append("*");
    if (pattern.getMinHops() != null)
      sb.append(pattern.getMinHops());
    sb.append("..");
    if (pattern.getMaxHops() != null)
      sb.append(pattern.getMaxHops());
    sb.append(direction == Direction.OUT ? "]->" : "]-");
    sb.append("(").append(targetVariable);
    if (targetLabels != null)
      sb.append(":").append(targetLabels);
    sb.append(distinctEndpoints ? ") [DISTINCT ENDPOINTS" : ") [DFS").append(explainProvider()).append(", cost=")
        .append(String.format(Locale.US, "%.2f", estimatedCost));
    sb.append(", rows=").append(estimatedCardinality).append("]\n");
    if (child != null)
      sb.append(child.explain(depth + 1));
    return sb.toString();
  }
}
