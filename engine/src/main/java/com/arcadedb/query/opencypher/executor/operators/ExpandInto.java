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
import com.arcadedb.database.RID;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.EdgeIdentitySet;
import com.arcadedb.graph.GhostEdgeReporter;
import com.arcadedb.graph.IncomingEdgeLookup;
import com.arcadedb.graph.Vertex;
import com.arcadedb.graph.VertexInternal;
import com.arcadedb.query.opencypher.InternalVariables;
import com.arcadedb.query.opencypher.ast.Direction;
import com.arcadedb.query.opencypher.executor.SelfLoops;
import com.arcadedb.query.opencypher.executor.SubqueryPlans;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.utility.MultiIterator;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.NoSuchElementException;
import java.util.Set;

/**
 * Physical operator that walks the relationships between two vertices the plan has already bound.
 * <p>
 * KEY OPTIMIZATION: the edge list is filtered on the neighbour pointer stored beside each edge
 * pointer in the segment ({@code GraphEngine.getEdgesConnectedTo}), so an edge that does not reach
 * the other end is rejected by two primitive comparisons instead of a record load, and the list read
 * is the shorter of the two ends' (issue #11699). On a hub vertex that is the difference between
 * answering a question about one edge and reading its whole edge list.
 * <p>
 * Example query:
 * MATCH (a:Person {id: 1}), (b:Person {id: 2})
 * MATCH (a)-[r:KNOWS]->(b)
 * RETURN r
 * <p>
 * This is an expansion, not an existence check: a pattern relationship matches once per relationship,
 * so two parallel KNOWS edges between the pair yield two rows - whether or not the pattern names the
 * relationship. Answering it once per input row under-counts every cycle and every multigraph pattern
 * (issue #5663).
 * <p>
 * Cost: O(min(degree(source), degree(target))) pointer comparisons plus one record load per emitted
 * row; O(degree(source)) over an edge type that stores no incoming side, read from the source only
 * Cardinality: input rows * the number of relationships joining the pair
 */
public class ExpandInto extends AbstractPhysicalOperator {
  private final String    sourceVariable;
  private final String    targetVariable;
  private final String    edgeVariable;
  private final Direction direction;
  private final String[]  edgeTypes;
  // Same-MATCH-clause relationship variable names that were bound before this hop.
  // See ExpandAll for the rationale.
  private Set<String>     sameClausePrecedingRelVars;
  // Synthetic row property name under which to stash this hop's edge when edgeVariable is null but
  // the edge is still needed by later same-clause hops for the uniqueness check.
  private String          edgeTrackingVar;
  // See setStatementWrites()
  private boolean         statementWrites;
  // See setRelationshipFilter()
  private RelationshipFilter relationshipFilter;

  public ExpandInto(final PhysicalOperator child, final String sourceVariable,
                    final String targetVariable, final String edgeVariable,
                    final Direction direction, final String[] edgeTypes,
                    final double estimatedCost, final long estimatedCardinality) {
    super(child, estimatedCost, estimatedCardinality);
    this.sourceVariable = sourceVariable;
    this.targetVariable = targetVariable;
    this.edgeVariable = edgeVariable;
    this.direction = direction;
    this.edgeTypes = edgeTypes;
  }

  /**
   * Sets the relationship variables bound earlier in the same MATCH clause as this hop.
   * Used to enforce Cypher relationship uniqueness within the clause.
   */
  public void setSameClausePrecedingRelVars(final Set<String> sameClausePrecedingRelVars) {
    this.sameClausePrecedingRelVars = sameClausePrecedingRelVars;
  }

  public void setEdgeTrackingVar(final String edgeTrackingVar) {
    this.edgeTrackingVar = edgeTrackingVar;
  }

  /**
   * Makes the hop load each relationship it binds to a name, as {@link ExpandAll} and the steps do by reaching its other end. The walk
   * of a bound pair hands the relationship over unread, and a DELETE of an earlier row may have removed its record by the time a
   * later clause asks for its ends: {@code UNWIND [1, 1] AS k MATCH (n {id: k})-[r]->(n) DETACH DELETE endNode(r)} (issue #15960).
   * A statement that only reads loads a relationship where it is read. The body of a subquery that only reads may be one of a statement
   * that writes, which the hop asks its context (#15593).
   */
  public void setStatementWrites(final boolean statementWrites) {
    this.statementWrites = statementWrites;
  }

  /** Makes the hop keep only the relationships that pass the property map and the {@code WHERE} of their pattern (#15593); null for none. */
  public void setRelationshipFilter(final RelationshipFilter relationshipFilter) {
    this.relationshipFilter = relationshipFilter;
  }

  public RelationshipFilter getRelationshipFilter() {
    return relationshipFilter;
  }

  @Override
  public ResultSet execute(final CommandContext context, final int nRecords) {
    return expand(context, nRecords, child.execute(context, nRecords));
  }

  /**
   * Expands the pairs of {@code inputResults} instead of the rows of the child, which is not executed: an operator that
   * decides per row how the hop is answered hands this hop the pairs it sought (issue #11715). Closing the result closes
   * {@code inputResults}.
   */
  public ResultSet expand(final CommandContext context, final int nRecords, final ResultSet inputResults) {
    // Bounds this operator's row loop by the command deadline - see WorkGuard for why between-batches is
    // not enough (issue #6266).
    final WorkGuard guard = WorkGuard.forCommandDeadline(context);
    // Both ends are bound, so an edge no vertex stores on its incoming side is still found from the end that stores it
    // (issue #8625)
    final boolean fromEachSource = IncomingEdgeLookup.isIncomingSideMissing(context.getDatabase().getSchema(),
        direction.toArcadeDirection(), edgeTypes);
    final boolean loadsRelationships = edgeVariable != null && (statementWrites || SubqueryPlans.inAStatementThatWrites(context));

    return new ResultSet() {
      private       Result         currentInputResult       = null;
      private       Iterator<Edge> edgeIterator             = null;
      // Edge RIDs already bound by same-clause preceding rel vars in the current input row.
      // Computed at most once per input row, when the pair yields its first relationship, and queried per edge:
      // most rows of a pattern closing a cycle join no relationship at all, and collecting the set for each of
      // them cost about a fifth of the hop (issue #15427).
      private       EdgeIdentitySet currentInputUsedEdgeRids = null;
      private       boolean         usedEdgeRidsCollected    = false;
      private RelationshipFilter.RowTest relationshipTest      = null; // of the current input row, null without a filter
      private final List<Result>   buffer                   = new ArrayList<>();
      private       int            bufferIndex              = 0;
      private       boolean        finished                 = false;

      @Override
      public boolean hasNext() {
        if (bufferIndex < buffer.size())
          return true;

        if (finished)
          return false;

        fetchMore(nRecords > 0 ? nRecords : 100);
        return bufferIndex < buffer.size();
      }

      @Override
      public Result next() {
        if (!hasNext())
          throw new NoSuchElementException();
        return buffer.get(bufferIndex++);
      }

      private void fetchMore(final int n) {
        buffer.clear();
        bufferIndex = 0;

        while (buffer.size() < n) {
          guard.check();
          // Move to the next input row once the current pair has no relationship left to yield
          if (edgeIterator == null || !edgeIterator.hasNext()) {
            if (!inputResults.hasNext()) {
              finished = true;
              break;
            }

            currentInputResult = inputResults.next();

            final Vertex sourceVertex = currentInputResult.getProperty(sourceVariable);
            final Vertex targetVertex = currentInputResult.getProperty(targetVariable);

            // Skip if either vertex is null (OPTIONAL MATCH case)
            if (sourceVertex == null || targetVertex == null) {
              edgeIterator = null;
              continue;
            }

            edgeIterator = fromEachSource ?
                connectingEdgesFromEachSource(sourceVertex, targetVertex) :
                connectingEdges(sourceVertex, targetVertex);
            currentInputUsedEdgeRids = null;
            usedEdgeRidsCollected = false;
            continue;
          }

          final Edge edge = edgeIterator.next();

          if (!usedEdgeRidsCollected) {
            currentInputUsedEdgeRids = collectUsedEdgeRids(currentInputResult);
            usedEdgeRidsCollected = true;
            // The row binds both ends, which the WHERE of the relationship may read
            relationshipTest = relationshipFilter != null ? relationshipFilter.forRow(currentInputResult, null, context) : null;
          }

          // Cypher path isomorphism: each relationship of a MATCH pattern must be a distinct edge.
          // The set is null when no same-clause rel var is bound, so the check is free.
          if (currentInputUsedEdgeRids != null && currentInputUsedEdgeRids.contains(edge.getIdentity()))
            continue;

          if (relationshipTest != null && !relationshipTest.test(edge, null))
            continue;

          if (loadsRelationships)
            try {
              edge.getOut();
            } catch (final RecordNotFoundException e) {
              // Ghost edge, as in ExpandAll: a pointer to a relationship that is gone cannot contribute a row
              GhostEdgeReporter.reportSkipped(e);
              continue;
            }

          final ResultInternal result = ResultInternal.copyBindings(currentInputResult, 2);

          if (edgeVariable != null)
            result.setProperty(edgeVariable, edge);
          else if (edgeTrackingVar != null)
            result.setProperty(edgeTrackingVar, edge);

          buffer.add(result);
        }
      }

      @Override
      public void close() {
        inputResults.close();
      }
    };
  }

  /**
   * Returns the relationships joining the two bound vertices, in the pattern's direction and of the
   * pattern's types, each one exactly once.
   * <p>
   * The engine walks the edge segments of whichever end has the shorter list (issue #11699), rejecting
   * on the neighbour pointer, so only the edges that actually join the pair are materialised.
   * <p>
   * The {@link Vertex#getEdges} branch is for a source handle that is not a {@link VertexInternal},
   * which the plan does not produce today - every vertex an operator binds comes from a scan, a seek
   * or an expansion, and all three yield engine vertices - so it exists to keep the operator total
   * against a handle arriving from elsewhere rather than to serve a known caller. It has to compare
   * the far endpoint of each edge, which is the work the neighbour-pointer filter avoids, so it
   * filters lazily: the operator's batching is what bounds how much of a super-node's edge list is
   * ever walked, and collecting into a list first would take that bound away.
   * <p>
   * An undirected hop walks both adjacency lists of the source, which reaches a self-loop twice - the
   * same relationship, not two of them - so the result is de-duplicated by edge identity.
   */
  private Iterator<Edge> connectingEdges(final Vertex source, final Vertex target) {
    final Vertex.DIRECTION arcadeDirection = direction.toArcadeDirection();
    final Iterator<Edge> connecting;

    if (source instanceof VertexInternal internalSource)
      connecting = ((DatabaseInternal) source.getDatabase()).getGraphEngine()
          .getEdgesConnectedTo(internalSource, arcadeDirection, target.getIdentity(), edgeTypes);
    else
      connecting = reachingTarget(source.getEdges(arcadeDirection, edgeTypes).iterator(), source.getIdentity(),
          target.getIdentity(), arcadeDirection);

    return arcadeDirection == Vertex.DIRECTION.BOTH ? SelfLoops.deduplicatingEdges(connecting) : connecting;
  }

  /**
   * {@link #connectingEdges} for a hop over an edge type declared unidirectional, whose edges are stored on their source
   * vertex only (issue #8625): an incoming relationship of {@code source} is an outgoing one of {@code target}, and an
   * undirected hop is the outgoing relationships of either end towards the other. The outgoing side is always stored,
   * so this is complete for every type.
   */
  private Iterator<Edge> connectingEdgesFromEachSource(final Vertex source, final Vertex target) {
    final Vertex.DIRECTION arcadeDirection = direction.toArcadeDirection();
    if (source instanceof VertexInternal internalSource)
      return IncomingEdgeLookup.getEdgesConnectedTo(internalSource, arcadeDirection, target.getIdentity(), edgeTypes);

    if (arcadeDirection == Vertex.DIRECTION.IN)
      return outgoingEdgesTo(target, source);

    final MultiIterator<Edge> both = new MultiIterator<>();
    both.addIterator(outgoingEdgesTo(source, target));
    both.addIterator(outgoingEdgesTo(target, source));
    return SelfLoops.deduplicatingEdges(both);
  }

  private Iterator<Edge> outgoingEdgesTo(final Vertex from, final Vertex to) {
    if (from instanceof VertexInternal internal)
      return ((DatabaseInternal) from.getDatabase()).getGraphEngine()
          .getEdgesConnectedTo(internal, Vertex.DIRECTION.OUT, to.getIdentity(), edgeTypes);
    return reachingTarget(from.getEdges(Vertex.DIRECTION.OUT, edgeTypes).iterator(), from.getIdentity(), to.getIdentity(),
        Vertex.DIRECTION.OUT);
  }

  /**
   * Lazily keeps the edges whose far endpoint is {@code target}, one at a time. For an undirected hop the far end is
   * the one that is not {@code source}, so a source that is also the target matches only its self-loops (issue #9349).
   */
  private static Iterator<Edge> reachingTarget(final Iterator<Edge> edges, final RID source, final RID target,
      final Vertex.DIRECTION direction) {
    return new Iterator<>() {
      private Edge nextEdge = null;

      @Override
      public boolean hasNext() {
        if (nextEdge != null)
          return true;
        while (edges.hasNext()) {
          final Edge candidate = edges.next();
          final boolean reaches = direction == Vertex.DIRECTION.BOTH ?
              (candidate.getOut().equals(source) && candidate.getIn().equals(target)) ||
                  (candidate.getIn().equals(source) && candidate.getOut().equals(target)) :
              (direction == Vertex.DIRECTION.OUT ? candidate.getIn() : candidate.getOut()).equals(target);
          if (reaches) {
            nextEdge = candidate;
            return true;
          }
        }
        return false;
      }

      @Override
      public Edge next() {
        if (!hasNext())
          throw new NoSuchElementException();
        final Edge result = nextEdge;
        nextEdge = null;
        return result;
      }
    };
  }

  /**
   * Collects the RIDs of the edges already bound to same-clause preceding relationship variables in
   * the input row. Returns null when no relevant binding is present, so the per-edge check stays free
   * in the common single-hop case.
   */
  private EdgeIdentitySet collectUsedEdgeRids(final Result row) {
    return RelationshipBindings.collectEdgeIdentities(row, sameClausePrecedingRelVars);
  }

  @Override
  public String getOperatorType() {
    return "ExpandInto";
  }

  @Override
  public String explain(final int depth) {
    final StringBuilder sb = new StringBuilder();
    final String indent = getIndent(depth);

    sb.append(indent).append("+ ExpandInto");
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
    sb.append("(").append(targetVariable).append(")");
    if (relationshipFilter != null)
      sb.append(" [filter: ").append(relationshipFilter.describe()).append("]");
    sb.append(" [cost=").append(String.format(Locale.US, "%.2f", estimatedCost));
    sb.append(", rows=").append(estimatedCardinality);
    sb.append("] ⭐ BOUND-TARGET\n");

    if (child != null) {
      sb.append(child.explain(depth + 1));
    }

    return sb.toString();
  }

  public String getSourceVariable() {
    return sourceVariable;
  }

  public String getTargetVariable() {
    return targetVariable;
  }

  public String getEdgeVariable() {
    return edgeVariable;
  }

  public Direction getDirection() {
    return direction;
  }

  public String[] getEdgeTypes() {
    return edgeTypes;
  }
}
