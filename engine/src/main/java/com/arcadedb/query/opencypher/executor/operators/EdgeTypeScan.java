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
import com.arcadedb.query.opencypher.executor.EdgeTypeScanPlanner;
import com.arcadedb.query.opencypher.executor.steps.MatchEdgeByTypeScanStep;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.ResultSet;

import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * The anchor of a cost-based plan that starts from a scan of the buckets of a relationship's types (issue #11874), under a
 * predicate that requires a property of the relationship, so no light edge can be an answer, or for a statement that only
 * aggregates properties of the relationship, so no light edge adds to the answer (see
 * {@link com.arcadedb.query.opencypher.executor.EdgeTypeScanPlanner}). It binds each edge that passes the predicate's conjuncts
 * on the relationship and both endpoints, checking the endpoints' labels. The plan's filter above applies the rest of the
 * {@code WHERE} clause; with none left, the scan is the whole plan and an aggregation can consume its rows in the workers of a
 * parallel scan ({@link #newStep}).
 * <p>
 * {@code MATCH (a:P)-[e:K]->(b:P) WHERE e.w = 3} anchored on a scan of every P and an expansion of every one of its edges; the
 * scan of K reads the edges once. It runs the step the step-by-step plan seeds the same pattern with, {@link MatchEdgeByTypeScanStep}.
 */
public class EdgeTypeScan extends AbstractPhysicalOperator implements RelationshipAnchor {
  private final MatchEdgeByTypeScanStep.Pattern pattern;
  /** The property map of the relationship, null for none (#15593). */
  private final Map<String, Object>             relationshipProperties;
  private final List<BooleanExpression>         relationshipConjuncts;
  private final BooleanExpression               relationshipFilter;
  /**
   * Whether the calling thread's last execution scanned in parallel, for the PROFILE that follows it on the same thread: the
   * operator lives as long as the cached plan, see {@link NodeByLabelScan}.
   */
  private final ThreadLocal<Boolean>            servedInParallel = new ThreadLocal<>();

  public EdgeTypeScan(final MatchEdgeByTypeScanStep.Pattern pattern, final Map<String, Object> relationshipProperties,
      final List<BooleanExpression> relationshipConjuncts,
      final double estimatedCost, final long estimatedCardinality) {
    super(estimatedCost, estimatedCardinality);
    this.pattern = pattern;
    this.relationshipProperties = relationshipProperties;
    this.relationshipConjuncts = relationshipConjuncts;
    this.relationshipFilter = EdgeTypeScanPlanner.and(relationshipConjuncts);
  }

  @Override
  public ResultSet execute(final CommandContext context, final int nRecords) {
    return newStep(context).syncPull(context, nRecords > 0 ? nRecords : 100);
  }

  /** The step that runs one execution of this scan, which can also hand its rows to an aggregation in the workers. */
  public MatchEdgeByTypeScanStep newStep(final CommandContext context) {
    servedInParallel.set(false);
    return new MatchEdgeByTypeScanStep(pattern, relationshipProperties, relationshipFilter, context).onParallelScan(
        () -> servedInParallel.set(true));
  }

  /** The variable the expressions run in the workers may read, null when the scan cannot run in parallel. */
  public String parallelVariable() {
    return MatchEdgeByTypeScanStep.parallelVariable(pattern);
  }

  /** The conjuncts of the {@code WHERE} clause every row of this scan satisfies, compared by identity. */
  public Set<BooleanExpression> getDecidedConjuncts() {
    final Set<BooleanExpression> decided = Collections.newSetFromMap(new IdentityHashMap<>());
    decided.addAll(relationshipConjuncts);
    return decided;
  }

  @Override
  public List<String> getBoundVariables() {
    final List<String> bound = new ArrayList<>(3);
    bound.add(pattern.sourceVariable());
    bound.add(pattern.targetVariable());
    final String relationshipVariable = pattern.relationshipVariable();
    if (relationshipVariable != null && !relationshipVariable.isEmpty())
      bound.add(relationshipVariable);
    return bound;
  }

  @Override
  public String getOperatorType() {
    return "EdgeTypeScan";
  }

  @Override
  public String explain(final int depth) {
    final StringBuilder sb = new StringBuilder();
    sb.append(getIndent(depth)).append("+ ").append(getOperatorType()).append(' ');
    sb.append(MatchEdgeByTypeScanStep.describe(pattern, relationshipFilter));
    if (relationshipProperties != null)
      sb.append(" [filter: {").append(String.join(", ", relationshipProperties.keySet())).append("}]");
    if (Boolean.TRUE.equals(servedInParallel.get()))
      sb.append(" [parallel]");
    sb.append(" [cost=").append(String.format(Locale.US, "%.2f", estimatedCost));
    sb.append(", rows=").append(estimatedCardinality);
    sb.append("]\n");
    return sb.toString();
  }
}
