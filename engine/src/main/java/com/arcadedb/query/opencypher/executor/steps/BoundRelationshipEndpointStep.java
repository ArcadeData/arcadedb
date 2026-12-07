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

import com.arcadedb.database.RID;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.graph.Edge;
import com.arcadedb.query.opencypher.ast.Direction;
import com.arcadedb.query.sql.executor.AbstractExecutionStep;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;

import java.util.NoSuchElementException;

/**
 * Seeds a relationship pattern from a relationship variable an earlier clause already bound (a {@code SEARCH}, a {@code WITH},
 * an {@code UNWIND}, a {@code CALL ... YIELD}): it binds the pattern's unbound start node to the end of the bound edge the hop
 * leaves from, instead of the scan of every vertex of the start node's label the hop would otherwise start from (issue #14347).
 * <p>
 * A directed hop has one candidate, {@code getOut()} for {@code ->} and {@code getIn()} for {@code <-}; an undirected one tries
 * both orientations, once for a self-loop. The step decides nothing about the match: the {@link MatchNodeStep} that follows
 * checks the start node's labels and properties on the vertex bound here, and the {@link MatchRelationshipStep} after it checks
 * the edge's type, direction, properties and far end, so an edge the pattern rejects still produces no row.
 * <p>
 * A row that binds the relationship to anything but an edge (null, as an OPTIONAL MATCH that found nothing leaves it, or a value
 * a {@code WITH} projected) has no edge to start from and matches nothing, as the hop answers for it (issue #12621). A row that
 * does not carry the name at all is handed on unchanged, so the node step scans for the start node as it did before.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
public class BoundRelationshipEndpointStep extends AbstractExecutionStep {
  private final String    relationshipVariable;
  private final String    sourceVariable;
  private final Direction direction;

  /**
   * @param relationshipVariable the relationship variable the row already binds
   * @param sourceVariable       the pattern's start node, bound by this step to an end of the edge
   * @param direction            the direction of the hop as written, from the start node
   */
  public BoundRelationshipEndpointStep(final String relationshipVariable, final String sourceVariable, final Direction direction,
      final CommandContext context) {
    super(context);
    this.relationshipVariable = relationshipVariable;
    this.sourceVariable = sourceVariable;
    this.direction = direction;
  }

  @Override
  public ResultSet syncPull(final CommandContext context, final int nRecords) throws TimeoutException {
    checkForPrevious("BoundRelationshipEndpointStep requires a previous step");

    final ResultSet prevResults = prev.syncPull(context, nRecords);

    return new ResultSet() {
      // The second orientation of an undirected hop, emitted on the call after the first
      private Result pending = null;
      private Result nextResult = null;

      @Override
      public boolean hasNext() {
        if (nextResult != null)
          return true;
        if (pending != null) {
          nextResult = pending;
          pending = null;
          return true;
        }
        while (nextResult == null && prevResults.hasNext()) {
          final Result row = prevResults.next();
          final long begin = context.isProfiling() ? System.nanoTime() : 0;
          try {
            if (context.isProfiling())
              rowCount++;
            seed(row);
          } finally {
            if (context.isProfiling())
              cost += System.nanoTime() - begin;
          }
        }
        return nextResult != null;
      }

      private void seed(final Result row) {
        if (!row.hasProperty(relationshipVariable)) {
          nextResult = row;
          return;
        }
        if (!(row.getProperty(relationshipVariable) instanceof Edge edge))
          return;

        try {
          switch (direction) {
          case OUT -> nextResult = bind(row, edge.getOut());
          case IN -> nextResult = bind(row, edge.getIn());
          default -> {
            final RID out = edge.getOut();
            final RID in = edge.getIn();
            nextResult = bind(row, out);
            if (!in.equals(out))
              pending = bind(row, in);
          }
          }
        } catch (final RecordNotFoundException e) {
          // An end deleted since the edge was bound: no vertex to start from, so the hop matches nothing
          nextResult = null;
          pending = null;
        }
      }

      private Result bind(final Result row, final RID endpoint) {
        final ResultInternal seeded = ResultInternal.copyBindings(row, 1);
        seeded.setProperty(sourceVariable, context.getDatabase().lookupByRID(endpoint, true).asVertex());
        return seeded;
      }

      @Override
      public Result next() {
        if (!hasNext())
          throw new NoSuchElementException();
        final Result result = nextResult;
        nextResult = null;
        return result;
      }

      @Override
      public void close() {
        prevResults.close();
      }
    };
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    final StringBuilder result = new StringBuilder();
    result.append("  ".repeat(Math.max(0, depth * indent))).append("+ SEED FROM BOUND RELATIONSHIP (").append(relationshipVariable)
        .append(" -> ").append(sourceVariable).append(")");
    if (context.isProfiling())
      result.append(" (").append(getCostFormatted()).append(")");
    return result.toString();
  }
}
