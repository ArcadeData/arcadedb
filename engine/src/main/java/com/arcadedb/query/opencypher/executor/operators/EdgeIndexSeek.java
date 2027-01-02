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

import com.arcadedb.query.opencypher.ast.BooleanExpression;
import com.arcadedb.query.opencypher.ast.Direction;
import com.arcadedb.query.opencypher.executor.EdgeIndexSeedPlanner;
import com.arcadedb.query.opencypher.executor.EdgeTypeScanPlanner;
import com.arcadedb.query.opencypher.executor.steps.MatchEdgeByIdStep;
import com.arcadedb.query.opencypher.executor.steps.MatchEdgeByIndexStep;
import com.arcadedb.query.opencypher.executor.steps.MatchEdgeByTypeScanStep;
import com.arcadedb.query.sql.executor.AbstractExecutionStep;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.ParallelRecordScan;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Schema;

import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;

/**
 * The anchor of a cost-based plan that starts from a relationship instead of a node (issue #11481): it seeks the index of the
 * relationship's type for the edges its predicates pin, and binds the edge and both endpoints, checking the endpoints' labels on
 * the way. The expansion chain then goes on from both endpoints.
 * <p>
 * {@code MATCH (n:Entity)-[e:RELATES_TO]->(m:Entity) WHERE e.uuid = $u} used to anchor on a scan of every Entity and expand every
 * one of its edges to find the one the index holds; the step-by-step plan already answered the same lookup with anonymous endpoints
 * from the index, and this operator runs that same step, {@link MatchEdgeByIndexStep}, so both plans seek alike.
 * <p>
 * Built with ids instead of seeks ({@link #byIds}), it fetches the edges the {@code WHERE} clause pins by
 * {@code elementId(r)} / {@code id(r)} by their RID, running {@link MatchEdgeByIdStep} as the step-by-step plan does (issue #12134).
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class EdgeIndexSeek extends AbstractPhysicalOperator implements RelationshipAnchor {
  /** Replaced while the plan is built only, see {@link #answerOrderBy}. */
  private       List<EdgeIndexSeedPlanner.TypeSeek> seeks;
  /** The ids of a seek by id, null for a seek of an index. */
  private final InListValues                        ids;
  /** The relationship types of a seek by id: the seeks name their own types. */
  private final List<String>                        edgeTypes;
  private final Direction                           direction;
  private final String                              sourceVariable;
  private final String                              relationshipVariable;
  private final String                              targetVariable;
  private final EdgeIndexSeedPlanner.EndpointFilter sourceFilter;
  private final EdgeIndexSeedPlanner.EndpointFilter targetFilter;
  private final Schema                              schema;
  /** The property map of the relationship, which the step tests on each edge it finds (#15593); null for none. */
  private final Map<String, Object>                 relationshipProperties;
  /** The conjuncts of the {@code WHERE} clause a range seek decides on each edge (issue #15654), none for a seek of keys. */
  private       List<BooleanExpression>             relationshipConjuncts = List.of();
  private       BooleanExpression                   relationshipFilter;
  /** The scan the ranges give way to when they hold most of the types, null when they never do. */
  private       MatchEdgeByTypeScanStep.Pattern     wideRangeScan;
  /**
   * Whether the last execution read a type in place of its seek, shown by {@link #explain} (issue #13966). A flag rather than the
   * step: the operator lives as long as the cached plan, and must not keep the context and the parameters of a finished execution
   * reachable. Two executions of the cached plan running at once share it, so the last one to write it decides what
   * {@link #explain} shows: it informs, and no row depends on it.
   */
  private volatile boolean                          answeredByTypeScan;
  /** The seeks the last execution read when they were not the planned ones (issue #16308), shown and shared as the flag above is. */
  private volatile List<EdgeIndexSeedPlanner.TypeSeek> narrowerSeeks;

  public EdgeIndexSeek(final List<EdgeIndexSeedPlanner.TypeSeek> seeks, final Map<String, Object> relationshipProperties,
      final Direction direction, final String sourceVariable,
      final String relationshipVariable, final String targetVariable, final EdgeIndexSeedPlanner.EndpointFilter sourceFilter,
      final EdgeIndexSeedPlanner.EndpointFilter targetFilter, final Schema schema, final double estimatedCost,
      final long estimatedCardinality) {
    this(seeks, null, relationshipProperties, List.of(), direction, sourceVariable, relationshipVariable, targetVariable, sourceFilter,
        targetFilter, schema,
        estimatedCost, estimatedCardinality);
  }

  private EdgeIndexSeek(final List<EdgeIndexSeedPlanner.TypeSeek> seeks, final InListValues ids,
      final Map<String, Object> relationshipProperties, final List<String> edgeTypes,
      final Direction direction, final String sourceVariable, final String relationshipVariable, final String targetVariable,
      final EdgeIndexSeedPlanner.EndpointFilter sourceFilter, final EdgeIndexSeedPlanner.EndpointFilter targetFilter,
      final Schema schema, final double estimatedCost, final long estimatedCardinality) {
    super(estimatedCost, estimatedCardinality);
    this.seeks = seeks;
    this.ids = ids;
    this.edgeTypes = edgeTypes;
    this.direction = direction;
    this.sourceVariable = sourceVariable;
    this.relationshipVariable = relationshipVariable;
    this.targetVariable = targetVariable;
    this.sourceFilter = sourceFilter;
    this.targetFilter = targetFilter;
    this.schema = schema;
    this.relationshipProperties = relationshipProperties;
  }

  /** A seek of the edges of {@code edgeTypes} (any type when empty) the ids name, fetched by RID (issue #12134). */
  public static EdgeIndexSeek byIds(final InListValues ids, final Map<String, Object> relationshipProperties,
      final List<String> edgeTypes, final Direction direction,
      final String sourceVariable, final String relationshipVariable, final String targetVariable,
      final EdgeIndexSeedPlanner.EndpointFilter sourceFilter, final EdgeIndexSeedPlanner.EndpointFilter targetFilter,
      final Schema schema, final double estimatedCost, final long estimatedCardinality) {
    return new EdgeIndexSeek(List.of(), ids, relationshipProperties, edgeTypes, direction, sourceVariable, relationshipVariable, targetVariable,
        sourceFilter, targetFilter, schema, estimatedCost, estimatedCardinality);
  }

  @Override
  public ResultSet execute(final CommandContext context, final int nRecords) {
    // The step refuses a user who may not read a type the seek reads, or an endpoint it binds, whatever the keys are, as the walk of
    // its buckets does (issues #11904, #12663): the plan is not always built for the user who runs it
    // The result set closes the step, and with it the index cursor it holds
    return newStep(context).syncPull(context, nRecords > 0 ? nRecords : 100);
  }

  private AbstractExecutionStep newStep(final CommandContext context) {
    return ids != null ? new MatchEdgeByIdStep(ids, edgeTypes, direction, sourceVariable, relationshipVariable, targetVariable,
        sourceFilter, targetFilter, relationshipProperties, context) : newIndexStep(context);
  }

  private MatchEdgeByIndexStep newIndexStep(final CommandContext context) {
    final MatchEdgeByIndexStep step = new MatchEdgeByIndexStep(seeks, direction, sourceVariable, relationshipVariable, targetVariable,
        sourceFilter, targetFilter, relationshipProperties, context).filteredBy(relationshipFilter).giveWayToAScan(wideRangeScan);
    answeredByTypeScan = false;
    narrowerSeeks = null;
    step.onNarrowerSeeks(chosen -> narrowerSeeks = chosen);
    step.onTypeScan(() -> answeredByTypeScan = true);
    return step;
  }

  /**
   * Has a range seek decide {@code conjuncts} of the {@code WHERE} clause, which read only the relationship, on each edge before it
   * binds the endpoints, and give way to {@code wideRangeScan}, null for never, when the ranges hold most of the types (see
   * {@link MatchEdgeByIndexStep#giveWayToAScan}).
   */
  public void decideConjuncts(final List<BooleanExpression> conjuncts, final MatchEdgeByTypeScanStep.Pattern wideRangeScan) {
    this.relationshipConjuncts = conjuncts;
    this.relationshipFilter = EdgeTypeScanPlanner.and(conjuncts);
    this.wideRangeScan = wideRangeScan;
  }

  /** The conjuncts of the {@code WHERE} clause every row of this seek satisfies, compared by identity. */
  public Set<BooleanExpression> getDecidedConjuncts() {
    final Set<BooleanExpression> decided = Collections.newSetFromMap(new IdentityHashMap<>());
    decided.addAll(relationshipConjuncts);
    return decided;
  }

  /** The one seek of this operator when it is a range, whose edges can come in the order of its keys; null otherwise. */
  public EdgeIndexSeedPlanner.TypeSeek getOnlyRangeSeek() {
    return ids == null && seeks.size() == 1 && seeks.getFirst().isRange() ? seeks.getFirst() : null;
  }

  /** Has {@link #getOnlyRangeSeek} return its edges in the order of the keys, which the plan then takes in place of a sort. */
  public void answerOrderBy(final boolean ascending) {
    seeks = List.of(getOnlyRangeSeek().inKeyOrder(ascending));
    wideRangeScan = null;
  }

  /** The variable the expressions run in the workers may read, null when no execution of this seek is served by a parallel scan. */
  public String parallelVariable() {
    return wideRangeScan != null ? MatchEdgeByTypeScanStep.parallelVariable(wideRangeScan) : null;
  }

  /**
   * Plans this execution for a consumer that takes the rows in the workers of a parallel scan, as {@code NodeIndexRangeScan} does for
   * a range of a label (issue #11873).
   *
   * @param sequentialRows takes the rows of the execution when no parallel scan answers it: they serve what was read to decide
   *
   * @return the scan, or null when this execution is served sequentially
   */
  public ParallelRecordScan planParallelRows(final CommandContext context, final List<BooleanExpression> filters,
      final Consumer<ResultSet> sequentialRows) {
    if (wideRangeScan == null)
      return null;
    final MatchEdgeByIndexStep step = newIndexStep(context);
    ParallelRecordScan scan = null;
    boolean planned = false;
    try {
      scan = step.planParallelRows(context, filters);
      planned = true;
    } finally {
      if (!planned || scan != null)
        step.close();
    }
    if (scan == null)
      sequentialRows.accept(step.syncPull(context, 100));
    return scan;
  }

  @Override
  public List<String> getBoundVariables() {
    final List<String> bound = new ArrayList<>(3);
    bound.add(sourceVariable);
    bound.add(targetVariable);
    if (relationshipVariable != null && !relationshipVariable.isEmpty())
      bound.add(relationshipVariable);
    return bound;
  }

  public String getSourceVariable() {
    return sourceVariable;
  }

  public String getTargetVariable() {
    return targetVariable;
  }

  public String getRelationshipVariable() {
    return relationshipVariable;
  }

  public EdgeIndexSeedPlanner.EndpointFilter getSourceFilter() {
    return sourceFilter;
  }

  public EdgeIndexSeedPlanner.EndpointFilter getTargetFilter() {
    return targetFilter;
  }

  @Override
  public String getOperatorType() {
    return ids != null ? "EdgeIdSeek" : "EdgeIndexSeek";
  }

  @Override
  public String explain(final int depth) {
    final StringBuilder sb = new StringBuilder();
    sb.append(getIndent(depth)).append("+ ").append(getOperatorType()).append(' ');
    if (ids != null)
      sb.append(MatchEdgeByIdStep.describe(ids, edgeTypes, direction, sourceVariable, relationshipVariable, targetVariable,
          sourceFilter, targetFilter));
    else {
      // read once: another execution of the cached plan writes it
      final List<EdgeIndexSeedPlanner.TypeSeek> read = narrowerSeeks;
      sb.append(MatchEdgeByIndexStep.describe(schema, read != null ? read : seeks, direction, sourceVariable, relationshipVariable,
          targetVariable, sourceFilter, targetFilter));
      if (relationshipFilter != null)
        sb.append(" [filter: ").append(relationshipFilter.getText()).append("]");
      if (answeredByTypeScan)
        sb.append(MatchEdgeByIndexStep.typeScanNote(read != null ? read : seeks));
    }
    sb.append(" [cost=").append(String.format(Locale.US, "%.2f", estimatedCost));
    sb.append(", rows=").append(estimatedCardinality);
    sb.append("]\n");
    return sb.toString();
  }
}
