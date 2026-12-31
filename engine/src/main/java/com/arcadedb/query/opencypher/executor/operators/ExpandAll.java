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

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.DatabaseLinks;
import com.arcadedb.database.RID;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.GhostEdgeReporter;
import com.arcadedb.graph.IncomingEdgeLookup;
import com.arcadedb.graph.Vertex;
import com.arcadedb.graph.VertexInternal;
import com.arcadedb.query.opencypher.InternalVariables;
import com.arcadedb.query.opencypher.LinkedPatterns;
import com.arcadedb.query.opencypher.TargetLabels;
import com.arcadedb.query.opencypher.ast.Direction;
import com.arcadedb.query.opencypher.executor.SelfLoops;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.graph.EdgeIdentitySet;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.NoSuchElementException;
import java.util.Set;

/**
 * Physical operator that expands relationships from source vertices to target vertices.
 * This is the standard traversal operator used when the target vertex is not yet known.
 *
 * For each input vertex, this operator:
 * 1. Gets all edges matching the pattern (type, direction)
 * 2. Follows each edge to the target vertex
 * 3. Produces output rows with both edge and target vertex
 *
 * Cost: O(M) where M is the number of matching edges
 * Cardinality: input_rows * average_degree
 */
public class ExpandAll extends AbstractPhysicalOperator {
  private final String sourceVariable;
  private final String edgeVariable;
  private final String targetVariable;
  private final Direction direction;
  private final String[] edgeTypes;
  private TargetLabels targetLabels;
  // Same-MATCH-clause relationship variable names that were bound before this hop.
  // Cypher relationship uniqueness applies only within a single MATCH clause, so this
  // scoping prevents blocking valid cross-clause edge reuse.
  private Set<String> sameClausePrecedingRelVars;
  // Synthetic row property name under which to stash this hop's edge when edgeVariable
  // is null but the edge is still needed by later same-clause hops for the uniqueness check.
  private String edgeTrackingVar;
  // See setRelationshipFilter()
  private RelationshipFilter relationshipFilter;

  public ExpandAll(final PhysicalOperator child, final String sourceVariable,
                  final String edgeVariable, final String targetVariable,
                  final Direction direction, final String[] edgeTypes,
                  final double estimatedCost, final long estimatedCardinality) {
    super(child, estimatedCost, estimatedCardinality);
    this.sourceVariable = sourceVariable;
    this.edgeVariable = edgeVariable;
    this.targetVariable = targetVariable;
    this.direction = direction;
    this.edgeTypes = edgeTypes;
  }

  /**
   * Sets the relationship variables bound earlier in the same MATCH clause as this hop.
   * When this hop's edge candidate matches any RID held by these variables, the row is
   * dropped to enforce Cypher relationship uniqueness. Variables from prior MATCH clauses
   * are deliberately excluded so cross-clause edge reuse remains valid.
   */
  public void setSameClausePrecedingRelVars(final Set<String> sameClausePrecedingRelVars) {
    this.sameClausePrecedingRelVars = sameClausePrecedingRelVars;
  }

  public void setEdgeTrackingVar(final String edgeTrackingVar) {
    this.edgeTrackingVar = edgeTrackingVar;
  }

  public String getEdgeTrackingVar() {
    return edgeTrackingVar;
  }

  public Set<String> getSameClausePrecedingRelVars() {
    return sameClausePrecedingRelVars;
  }

  /** Makes the hop keep only the relationships that pass the property map and the {@code WHERE} of their pattern (#15593); null for none. */
  public void setRelationshipFilter(final RelationshipFilter relationshipFilter) {
    this.relationshipFilter = relationshipFilter;
  }

  public RelationshipFilter getRelationshipFilter() {
    return relationshipFilter;
  }

  public void setTargetLabels(final TargetLabels targetLabels) {
    this.targetLabels = targetLabels;
  }

  public TargetLabels getTargetLabels() {
    return targetLabels;
  }

  @Override
  public ResultSet execute(final CommandContext context, final int nRecords) {
    return expand(context, nRecords, child.execute(context, nRecords));
  }

  /**
   * Expands the rows of {@code inputResults} instead of the rows of the child, which is not executed: an operator that
   * decides per row how the hop is answered hands each row it walks to this hop (issue #11715). Closing the result closes
   * {@code inputResults}.
   */
  public ResultSet expand(final CommandContext context, final int nRecords, final ResultSet inputResults) {
    // Bounds this operator's row loop by the command deadline - see WorkGuard for why between-batches is
    // not enough (issue #6266).
    final WorkGuard guard = WorkGuard.forCommandDeadline(context);
    // A hop that reaches the incoming side of a unidirectional edge type asks the query's lookup for it, since no vertex
    // stores it (issue #8625)
    final boolean incomingLookup = IncomingEdgeLookup.isNeeded(context, context.getDatabase(), direction.toArcadeDirection(),
        edgeTypes);
    // The WHERE of the relationship may read the far node, which is then loaded before the test
    final boolean filterReadsTarget = relationshipFilter != null && relationshipFilter.reads(targetVariable);

    return new ResultSet() {
      private Result currentInputResult = null;
      // The source vertex of currentInputResult, read off the row once instead of once per edge
      private Vertex currentSourceVertex = null;
      // The far vertices this execution already reached, see ExpandedVertexCache
      private final ExpandedVertexCache reached = ExpandedVertexCache.of(context);
      private Iterator<Edge> edgeIterator = null;
      // Walked instead of edgeIterator when no edge object is needed: neighbours come straight from
      // the adjacency lists, so no edge record is ever loaded.
      private Iterator<Vertex> vertexIterator = null;
      // Cached set of edge RIDs already bound by same-clause preceding rel vars in
      // the current input row. Computed once per input row, queried per edge.
      private EdgeIdentitySet currentInputUsedEdgeRids = null;
      private RelationshipFilter.RowTest relationshipTest = null; // of the current input row, null without a filter
      private EdgeIdentitySet seenSelfLoops = null; // lazily created for a source vertex that has self-loops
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

        fetchMore(nRecords > 0 ? nRecords : 100);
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

        // The edge is only needed when the query reads it or a later hop has to check it for
        // relationship uniqueness, or its pattern filters it. Otherwise the hop is pure adjacency and the neighbour iterator
        // answers it without materializing a single edge record.
        final boolean edgeNeeded = edgeVariable != null || edgeTrackingVar != null || relationshipFilter != null
            || (sameClausePrecedingRelVars != null && !sameClausePrecedingRelVars.isEmpty());

        if (edgeNeeded)
          reached.startBatch(context.getDatabase());

        while (buffer.size() < n) {
          guard.check();
          if (!edgeNeeded) {
            if (!expandNeighbor())
              break;
            continue;
          }

          // If we've exhausted edges for current input, get next input
          if (edgeIterator == null || !edgeIterator.hasNext()) {
            if (!inputResults.hasNext()) {
              finished = true;
              break;
            }

            currentInputResult = inputResults.next();
            final Vertex sourceVertex = currentInputResult.getProperty(sourceVariable);
            currentSourceVertex = sourceVertex;

            if (sourceVertex == null) {
              continue; // Skip if source vertex is null (OPTIONAL MATCH)
            }

            // Get edges from source vertex. An edge no one reads - an anonymous relationship kept only for the
            // uniqueness checks - is followed on the endpoints its edge-list entry holds, so no edge record is
            // loaded (issue #8537); a relationship the query binds is read the ordinary way
            final Vertex.DIRECTION arcadeDirection = direction.toArcadeDirection();
            edgeIterator = incomingLookup ?
                IncomingEdgeLookup.getEdges(context, sourceVertex, arcadeDirection, edgeTypes) :
                edgeVariable == null && sourceVertex instanceof VertexInternal internal ?
                ((DatabaseInternal) context.getDatabase()).getGraphEngine()
                    .getEdgesKnowingEndpoints(internal, arcadeDirection, edgeTypes) :
                sourceVertex.getEdges(arcadeDirection, edgeTypes).iterator();
            currentInputUsedEdgeRids = collectUsedEdgeRids(currentInputResult);
            seenSelfLoops = null;
            relationshipTest = relationshipFilter != null ?
                relationshipFilter.forRow(currentInputResult, filterReadsTarget ? targetVariable : null, context) : null;
          }

          // Expand edges to target vertices
          if (edgeIterator.hasNext()) {
            final Edge edge = edgeIterator.next();
            // Before the filter, which may answer differently when it is asked again: rand()
            if (direction == Direction.BOTH && isSeenSelfLoop(edge))
              continue;

            // Tested before the far node is loaded, but for a relationship the uniqueness check below drops anyway
            if (relationshipTest != null && !filterReadsTarget && (isAlreadyUsed(edge) || !relationshipTest.test(edge, null)))
              continue;

            final Vertex targetVertex;
            try {
              if (!LinkedPatterns.canReach(context.getDatabase(), edge, currentSourceVertex, direction.toArcadeDirection(), targetLabels))
                continue;
              targetVertex = getTargetVertex(edge, currentSourceVertex, reached);
            } catch (final RecordNotFoundException e) {
              // Ghost edge: a dangling segment pointer to a missing edge/target record (e.g. left by an
              // HA resync or a rolled-back transaction). Skip it - it cannot contribute a row.
              GhostEdgeReporter.reportSkipped(e);
              continue;
            }

            if (targetLabels != null && !targetLabels.matches(targetVertex))
              continue;

            if (filterReadsTarget && !relationshipTest.test(edge, targetVertex))
              continue;

            // Cypher path isomorphism: each relationship in a MATCH pattern must be
            // a distinct edge. The set is empty when no same-clause rel var is bound
            // (single-hop or first hop), so the contains() lookup is O(1) and free.
            if (isAlreadyUsed(edge))
              continue;

            // Copy input result and add edge and target vertex
            final ResultInternal result = ResultInternal.copyBindings(currentInputResult, 2);

            if (edgeVariable != null) {
              result.setProperty(edgeVariable, edge);
            } else if (edgeTrackingVar != null) {
              result.setProperty(edgeTrackingVar, edge);
            }
            if (targetVariable != null) {
              result.setProperty(targetVariable, targetVertex);
            }

            buffer.add(result);
          }
        }
      }

      /**
       * An undirected hop yields each relationship once. A self-loop is stored in both the outgoing and the incoming list of its
       * vertex, so walking both lists reaches it twice; the second sighting is the same relationship, not another one. The set is
       * allocated only for a vertex that actually carries a self-loop, so the common case pays nothing.
       */
      private boolean isSeenSelfLoop(final Edge edge) {
        try {
          if (!edge.getOut().equals(edge.getIn()))
            return false;
        } catch (final RecordNotFoundException e) {
          // A ghost edge: whoever reads it next reports and skips it
          return false;
        }
        if (seenSelfLoops == null)
          seenSelfLoops = new EdgeIdentitySet();
        return !seenSelfLoops.add(edge.getIdentity());
      }

      private boolean isAlreadyUsed(final Edge edge) {
        return currentInputUsedEdgeRids != null && currentInputUsedEdgeRids.contains(edge.getIdentity());
      }

      /**
       * Emits one row from the neighbour iterator, advancing to the next input row when the current
       * source is exhausted. Returns false when there is nothing left to produce.
       */
      private boolean expandNeighbor() {
        while (true) {
          if (vertexIterator != null && vertexIterator.hasNext()) {
            final Vertex targetVertex;
            try {
              targetVertex = vertexIterator.next();
            } catch (final RecordNotFoundException e) {
              // Ghost edge: a dangling pointer to a record that is gone. It cannot contribute a row.
              GhostEdgeReporter.reportSkipped(e);
              continue;
            }

            if (targetLabels != null && !targetLabels.matches(targetVertex))
              continue;

            final ResultInternal result = ResultInternal.copyBindings(currentInputResult, 2);
            if (targetVariable != null)
              result.setProperty(targetVariable, targetVertex);

            buffer.add(result);
            return true;
          }

          if (!inputResults.hasNext()) {
            finished = true;
            return false;
          }

          currentInputResult = inputResults.next();
          final Vertex sourceVertex = currentInputResult.getProperty(sourceVariable);
          if (sourceVertex == null) {
            vertexIterator = null;
            continue; // OPTIONAL MATCH leaves the source unbound
          }

          final Iterator<Vertex> neighbors = targetLabels != null && DatabaseLinks.hasLinks(context.getDatabase()) ?
              LinkedPatterns.neighbours(context, sourceVertex, direction.toArcadeDirection(), edgeTypes, targetLabels.alternatives(), true) :
              incomingLookup ?
              IncomingEdgeLookup.getVertices(context, sourceVertex, direction.toArcadeDirection(), edgeTypes) :
              sourceVertex.getVertices(direction.toArcadeDirection(), edgeTypes).iterator();
          vertexIterator = direction == Direction.BOTH ?
              SelfLoops.deduplicating(neighbors, sourceVertex.getIdentity()) : neighbors;
        }
      }

      @Override
      public void close() {
        inputResults.close();
      }
    };
  }

  /**
   * Collects RIDs of edges already bound to same-clause preceding relationship variables
   * in the input row. Returns null when no relevant binding is present, so the per-edge
   * check stays free in the common single-hop case.
   */
  private EdgeIdentitySet collectUsedEdgeRids(final Result row) {
    return RelationshipBindings.collectEdgeIdentities(row, sameClausePrecedingRelVars);
  }

  @Override
  public String getOperatorType() {
    return "ExpandAll";
  }

  @Override
  public String explain(final int depth) {
    final StringBuilder sb = new StringBuilder();
    final String indent = getIndent(depth);

    sb.append(indent).append("+ ExpandAll");
    sb.append("(").append(sourceVariable);
    sb.append(")-[");
    if (edgeVariable != null && !InternalVariables.isInternal(edgeVariable)) {
      sb.append(edgeVariable);
    }
    if (edgeTypes != null && edgeTypes.length > 0) {
      sb.append(":").append(String.join("|", edgeTypes));
    }
    sb.append("]-");
    sb.append(direction == Direction.OUT ? ">" : direction == Direction.IN ? "<" : "");
    sb.append("(").append(targetVariable);
    if (targetLabels != null)
      sb.append(":").append(targetLabels);
    sb.append(")");
    if (relationshipFilter != null)
      sb.append(" [filter: ").append(relationshipFilter.describe()).append("]");
    sb.append(" [cost=").append(String.format(Locale.US, "%.2f", estimatedCost));
    sb.append(", rows=").append(estimatedCardinality);
    sb.append("]\n");

    if (child != null) {
      sb.append(child.explain(depth + 1));
    }

    return sb.toString();
  }

  public String getSourceVariable() {
    return sourceVariable;
  }

  public String getEdgeVariable() {
    return edgeVariable;
  }

  public String getTargetVariable() {
    return targetVariable;
  }

  public Direction getDirection() {
    return direction;
  }

  public String[] getEdgeTypes() {
    return edgeTypes;
  }

  /**
   * Gets the target vertex from an edge based on direction.
   */
  private Vertex getTargetVertex(final Edge edge, final Vertex sourceVertex, final ExpandedVertexCache reached) {
    // Only the far end is resolved: an edge from getEdgesKnowingEndpoints() answers both endpoints without its
    // record, so neither this nor the RID comparison below loads it (issue #8537).
    // BOTH direction - the far end is the vertex that's not the source
    final boolean farEndIsIn = direction == Direction.OUT || (direction != Direction.IN && edge.getOut()
        .equals(sourceVertex.getIdentity()));
    final RID farEnd = farEndIsIn ? edge.getIn() : edge.getOut();

    Vertex target = reached.get(farEnd);
    if (target == null) {
      target = farEndIsIn ? edge.getInVertex() : edge.getOutVertex();
      reached.put(farEnd, target);
    }
    return target;
  }
}
