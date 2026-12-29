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

import com.arcadedb.database.DatabaseLinks;
import com.arcadedb.database.RID;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.EdgeIdentitySet;
import com.arcadedb.graph.GhostEdgeReporter;
import com.arcadedb.graph.Vertex;
import com.arcadedb.graph.VirtualEdge;
import com.arcadedb.query.opencypher.TargetLabels;
import com.arcadedb.query.opencypher.ast.Direction;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;

import java.util.Locale;
import java.util.NoSuchElementException;
import java.util.Set;

/**
 * Matches a hop whose relationship the row holds already (#15593): {@code MATCH (a)-[r]->(b) MATCH (c)<-[r]-(d)}. The relationship is
 * the only one the hop can match, so no edge list is read: its type, its direction and its filter are tested, and its two ends are
 * bound to the nodes of the hop, or compared with them where the row binds them.
 * <p>
 * A directed hop gives one row at most. An undirected one gives a row for each way round, one for a self-loop. A row that holds no
 * relationship under the name, as an OPTIONAL MATCH that found nothing leaves it, matches nothing (#12621).
 */
public class BoundRelationship extends AbstractPhysicalOperator {
  private final String             relationshipVariable;
  private final String             sourceVariable;
  private final String             targetVariable;
  private final Direction          direction;
  private final String[]           types;
  private final TargetLabels       sourceLabels;
  private final TargetLabels       targetLabels;
  private final RelationshipFilter filter;
  private final Set<String>        sameClausePrecedingRelVars;

  /**
   * @param types        the types the relationship must have one of, empty for any
   * @param sourceLabels the labels the first node of the hop must carry one of, null for any
   * @param targetLabels the same for the second one
   * @param filter       the property map and the WHERE of the relationship, null for none
   * @param sameClausePrecedingRelVars the relationships of the same clause the row binds by now, which this one must differ from
   */
  @SuppressWarnings("PMD.ExcessiveParameterList")
  public BoundRelationship(final PhysicalOperator child, final String relationshipVariable, final String sourceVariable,
      final String targetVariable, final Direction direction, final String[] types, final TargetLabels sourceLabels,
      final TargetLabels targetLabels, final RelationshipFilter filter, final Set<String> sameClausePrecedingRelVars,
      final double estimatedCost, final long estimatedCardinality) {
    super(child, estimatedCost, estimatedCardinality);
    this.relationshipVariable = relationshipVariable;
    this.sourceVariable = sourceVariable;
    this.targetVariable = targetVariable;
    this.direction = direction;
    this.types = types;
    this.sourceLabels = sourceLabels;
    this.targetLabels = targetLabels;
    this.filter = filter;
    this.sameClausePrecedingRelVars = Set.copyOf(sameClausePrecedingRelVars);
  }

  @Override
  public ResultSet execute(final CommandContext context, final int nRecords) {
    final ResultSet input = child.execute(context, nRecords);

    return new ResultSet() {
      private Result next   = null;
      private Result second = null; // the other way round of an undirected hop

      @Override
      public boolean hasNext() {
        if (next == null && second != null) {
          next = second;
          second = null;
        }
        while (next == null && input.hasNext())
          match(input.next());
        return next != null;
      }

      private void match(final Result row) {
        // One made by a function is in no edge list
        if (!(row.getProperty(relationshipVariable) instanceof Edge edge) || edge instanceof VirtualEdge || !isOfAType(edge))
          return;
        final EdgeIdentitySet used = RelationshipBindings.collectEdgeIdentities(row, sameClausePrecedingRelVars);
        if (used != null && used.contains(edge.getIdentity()))
          return;
        try {
          // One deleted since it was bound left the edge lists of its ends too
          if (isGone(edge))
            return;
          final boolean selfLoop = edge.getOut().equals(edge.getIn());
          if (direction != Direction.IN)
            next = bind(row, edge, true);
          if (direction == Direction.IN || direction == Direction.BOTH && !selfLoop) {
            final Result reversed = bind(row, edge, false);
            if (next == null)
              next = reversed;
            else
              second = reversed;
          }
        } catch (final RecordNotFoundException e) {
          // The relationship or one of its ends is gone: it cannot contribute a row
          GhostEdgeReporter.reportSkipped(e);
          next = null;
          second = null;
        }
      }

      /** A lightweight edge has no record to look for: the edge list of its first node tells. */
      private boolean isGone(final Edge edge) {
        return edge.getIdentity().getPosition() >= 0 ? !context.getDatabase().existsRecord(edge.getIdentity())
            : !edge.getOutVertex().isConnectedTo(edge.getIn(), Vertex.DIRECTION.OUT, edge.getTypeName());
      }

      /** The row with the ends of the relationship bound, null when the hop does not match it that way round. */
      private Result bind(final Result row, final Edge edge, final boolean forward) {
        final RID source = forward ? edge.getOut() : edge.getIn();
        final RID target = forward ? edge.getIn() : edge.getOut();
        if (sourceVariable.equals(targetVariable) && !source.equals(target) || !carries(source, sourceLabels) || !carries(target,
            targetLabels))
          return null;
        final boolean sourceIsBound = row.hasProperty(sourceVariable);
        if (sourceIsBound && !isNode(row, sourceVariable, source))
          return null;
        final boolean targetIsBound = row.hasProperty(targetVariable);
        if (targetIsBound && !isNode(row, targetVariable, target))
          return null;

        final ResultInternal bound = ResultInternal.copyBindings(row, 2);
        if (!sourceIsBound)
          bound.setProperty(sourceVariable, forward ? edge.getOutVertex() : edge.getInVertex());
        if (!targetIsBound && !targetVariable.equals(sourceVariable))
          bound.setProperty(targetVariable, forward ? edge.getInVertex() : edge.getOutVertex());
        // The row binds both ends, which the WHERE of the relationship may read
        return filter == null || filter.forRow(bound, null, context).test(edge, null) ? bound : null;
      }

      /** Read off the bucket of the node, which may be in a linked database: it is loaded only once every test on it has passed. */
      private boolean carries(final RID node, final TargetLabels labels) {
        return labels == null || labels.matches(DatabaseLinks.typeOf(context.getDatabase(), node, labels.alternatives()));
      }

      @Override
      public Result next() {
        if (!hasNext())
          throw new NoSuchElementException();
        final Result row = next;
        next = null;
        return row;
      }

      @Override
      public void close() {
        input.close();
      }
    };
  }

  private static boolean isNode(final Result row, final String variable, final RID node) {
    return row.getProperty(variable) instanceof Vertex vertex && node.equals(vertex.getIdentity());
  }

  private boolean isOfAType(final Edge edge) {
    if (types.length == 0)
      return true;
    final DocumentType type = edge.getType();
    if (type != null)
      for (final String name : types)
        if (type.instanceOf(name))
          return true;
    return false;
  }

  public String getRelationshipVariable() {
    return relationshipVariable;
  }

  @Override
  public String getOperatorType() {
    return "BoundRelationship";
  }

  @Override
  public String explain(final int depth) {
    final StringBuilder sb = new StringBuilder();
    sb.append(getIndent(depth)).append("+ BoundRelationship(").append(sourceVariable);
    if (sourceLabels != null)
      sb.append(':').append(sourceLabels);
    sb.append(direction == Direction.IN ? ")<-[" : ")-[").append(relationshipVariable);
    if (types.length > 0)
      sb.append(':').append(String.join("|", types));
    sb.append(direction == Direction.OUT ? "]->(" : "]-(").append(targetVariable);
    if (targetLabels != null)
      sb.append(':').append(targetLabels);
    sb.append(')');
    if (filter != null)
      sb.append(" [filter: ").append(filter.describe()).append(']');
    sb.append(" [cost=").append(String.format(Locale.US, "%.2f", estimatedCost)).append(", rows=").append(estimatedCardinality)
        .append("]\n");
    if (child != null)
      sb.append(child.explain(depth + 1));
    return sb.toString();
  }
}
