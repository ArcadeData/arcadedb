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

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.graph.Edge;
import com.arcadedb.query.opencypher.ast.Direction;
import com.arcadedb.query.opencypher.executor.EdgeIndexSeedPlanner;
import com.arcadedb.query.opencypher.executor.IdSeekValues;
import com.arcadedb.query.opencypher.executor.operators.InListValues;
import com.arcadedb.query.sql.executor.AbstractExecutionStep;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.schema.Schema;
import com.arcadedb.security.SecurityHelper;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;

/**
 * Leading (seed) execution step that drives a single-hop relationship pattern from the ids its {@code WHERE} clause pins the
 * relationship to - {@code elementId(r) = $id}, {@code id(r) IN $ids} - instead of scanning every vertex and walking every edge list
 * (issue #12134). Each edge is fetched by its RID, checked against the pattern's types, and bound with both endpoints exactly as
 * {@link MatchEdgeByIndexStep} binds the edges an index finds.
 * <p>
 * Planned only over relationship types that hold no lightweight edge: a lightweight edge has no record, so no RID fetches it, and
 * a walk is the only way to find one. The {@code WHERE} clause is still evaluated above this step.
 */
public class MatchEdgeByIdStep extends AbstractExecutionStep {
  private final InListValues                        ids;
  /** The relationship types of the pattern, any of which an edge must be (or extend); empty for any type. */
  private final List<String>                        edgeTypes;
  private final Direction                           direction;
  private final String                              sourceVariable;
  private final String                              relationshipVariable; // may be null when the edge is anonymous
  private final String                              targetVariable;
  private final boolean                             selfLoopOnly;
  private final EdgeIndexSeedPlanner.EndpointFilter sourceFilter;
  private final EdgeIndexSeedPlanner.EndpointFilter targetFilter;
  private final Map<String, Object>                 relationshipProperties;

  public MatchEdgeByIdStep(final InListValues ids, final List<String> edgeTypes, final Direction direction,
      final String sourceVariable, final String relationshipVariable, final String targetVariable,
      final EdgeIndexSeedPlanner.EndpointFilter sourceFilter, final EdgeIndexSeedPlanner.EndpointFilter targetFilter,
      final Map<String, Object> relationshipProperties, final CommandContext context) {
    super(context);
    this.ids = ids;
    this.edgeTypes = edgeTypes == null ? List.of() : edgeTypes;
    this.direction = direction;
    this.sourceVariable = sourceVariable;
    this.relationshipVariable = relationshipVariable;
    this.targetVariable = targetVariable;
    this.selfLoopOnly = sourceVariable != null && sourceVariable.equals(targetVariable);
    this.sourceFilter = sourceFilter != null ? sourceFilter : EdgeIndexSeedPlanner.EndpointFilter.NONE;
    this.targetFilter = targetFilter != null ? targetFilter : EdgeIndexSeedPlanner.EndpointFilter.NONE;
    this.relationshipProperties = relationshipProperties == null || relationshipProperties.isEmpty() ? null : relationshipProperties;
  }

  @Override
  public ResultSet syncPull(final CommandContext context, final int nRecords) throws TimeoutException {
    final WorkGuard guard = WorkGuard.forCommandDeadline(context);

    return new ResultSet() {
      private List<RID>          rids;
      private int                ridIndex    = 0;
      private final List<Result> buffer      = new ArrayList<>();
      private int                bufferIndex = 0;

      @Override
      public boolean hasNext() {
        if (bufferIndex < buffer.size())
          return true;
        if (rids == null) {
          requireReadable(context);
          rids = IdSeekValues.resolve(ids, context);
        }
        if (ridIndex >= rids.size())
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
        final Schema schema = context.getDatabase().getSchema();
        while (buffer.size() < n && ridIndex < rids.size()) {
          guard.check();
          final long begin = context.isProfiling() ? System.nanoTime() : 0;
          try {
            if (context.isProfiling())
              rowCount++;

            final RID rid = rids.get(ridIndex++);
            // The type is read from the bucket of the id: a record that is no relationship of the pattern's types is never loaded, as
            // the walk of the edge lists never meets it
            final DocumentType type = schema.getTypeByBucketId(rid.getBucketId());
            if (!(type instanceof EdgeType) || !isOfPatternType(type))
              continue;
            final Record record;
            try {
              record = context.getDatabase().lookupByRID(rid, true);
            } catch (final RecordNotFoundException e) {
              // no record at that address: no relationship has that id
              continue;
            }
            if (!(record instanceof Edge edge))
              continue;

            // One row for a directed hop; one per order of the endpoints for an undirected one, a self-loop once (issue #15225)
            MatchEdgeByIndexStep.bindEdgeRows(edge, direction, sourceVariable, relationshipVariable, targetVariable, selfLoopOnly,
                relationshipProperties, sourceFilter, targetFilter, context, buffer);
          } finally {
            if (context.isProfiling())
              cost += System.nanoTime() - begin;
          }
        }
      }

      @Override
      public void close() {
        MatchEdgeByIdStep.this.close();
      }
    };
  }

  /**
   * Refuses the user who may not read a relationship type of the pattern, or the label of an endpoint, as the walk this seek replaces
   * does whatever the ids are (issues #12663, #12134), once per execution. The endpoints are bound from the RIDs the edge carries,
   * without loading them, so the type of an endpoint would otherwise never be asked, and the rows of the relationships that end in a
   * type the user may not read would be returned. The plan is not always built for the user who runs it (the cache of Cypher plans
   * belongs to the database), so the check is the step's to make.
   *
   * @throws SecurityException when the current user may not read one of the types
   */
  private void requireReadable(final CommandContext context) {
    final DatabaseInternal database = context.getDatabase();
    final Schema schema = database.getSchema();
    for (int i = 0; i < edgeTypes.size(); i++)
      SecurityHelper.checkReadOnTypeAndSubTypes(database, schema.getTypeOrNull(edgeTypes.get(i)));
    for (final String label : sourceFilter.labels())
      SecurityHelper.checkReadOnTypeAndSubTypes(database, schema.getTypeOrNull(label));
    for (final String label : targetFilter.labels())
      SecurityHelper.checkReadOnTypeAndSubTypes(database, schema.getTypeOrNull(label));
  }

  /** A relationship pattern matches its types and their subtypes; with no type, any relationship. */
  private boolean isOfPatternType(final DocumentType type) {
    if (edgeTypes.isEmpty())
      return true;
    for (final String edgeType : edgeTypes)
      if (type.instanceOf(edgeType))
        return true;
    return false;
  }

  /** {@code MATCH EDGE BY ID (a)-[r:T]->(b) [ids: ...]}. Shared with the cost-based plan's {@code EdgeIndexSeek}, which runs this step. */
  public static String describe(final InListValues ids, final List<String> edgeTypes, final Direction direction,
      final String sourceVariable, final String relationshipVariable, final String targetVariable,
      final EdgeIndexSeedPlanner.EndpointFilter sourceFilter, final EdgeIndexSeedPlanner.EndpointFilter targetFilter) {
    final StringBuilder builder = new StringBuilder("MATCH EDGE BY ID ");
    builder.append("(").append(sourceVariable).append(MatchEdgeByIndexStep.labelsOf(sourceFilter)).append(")");
    final String arrowRel = relationshipVariable != null && !relationshipVariable.isEmpty()
        && !relationshipVariable.startsWith("  ") ? relationshipVariable : "";
    final String types = edgeTypes.isEmpty() ? "" : ":" + String.join("|", edgeTypes);
    if (direction == Direction.IN)
      builder.append("<-[").append(arrowRel).append(types).append("]-");
    else if (direction == Direction.BOTH)
      builder.append("-[").append(arrowRel).append(types).append("]-");
    else
      builder.append("-[").append(arrowRel).append(types).append("]->");
    builder.append("(").append(targetVariable).append(MatchEdgeByIndexStep.labelsOf(targetFilter)).append(")");
    builder.append(" [ids: ").append(ids).append("]");
    return builder.toString();
  }

  @Override
  public String prettyPrint(final int depth, final int indent) {
    final StringBuilder builder = new StringBuilder();
    builder.append("  ".repeat(Math.max(0, depth * indent)));
    builder.append("+ ").append(describe(ids, edgeTypes, direction, sourceVariable, relationshipVariable, targetVariable,
        sourceFilter, targetFilter));
    if (context.isProfiling()) {
      builder.append(" (").append(getCostFormatted());
      if (rowCount > 0)
        builder.append(", ").append(getRowCountFormatted());
      builder.append(")");
    }
    return builder.toString();
  }
}
