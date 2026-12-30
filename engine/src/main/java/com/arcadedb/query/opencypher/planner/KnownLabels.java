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
package com.arcadedb.query.opencypher.planner;

import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.DatabaseLinks;
import com.arcadedb.query.opencypher.ast.CypherStatement;
import com.arcadedb.query.opencypher.ast.NodePattern;
import com.arcadedb.query.opencypher.executor.CypherExecutionPlan;
import com.arcadedb.query.opencypher.executor.steps.DynamicNodeLabels;
import com.arcadedb.query.opencypher.optimizer.OptimizerDecline;
import com.arcadedb.query.opencypher.query.OpenCypherQueryEngine;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.schema.Schema;

import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;

/**
 * What the dynamic labels of the MATCH patterns of a statement are for one execution, where the parameters alone tell (#15593):
 * {@code MATCH (n:$($label))} is planned as {@code MATCH (n:Person)} is, with its indexes, ranges and statistics. A label that reads the
 * row is not among them: the operator that looks the node up resolves it for each row.
 * <p>
 * The plan is good for these labels only, so it is kept in the plan cache under them ({@link #cacheId()}), and only when each names a
 * type ({@link #isCacheable()}): names of no type are the caller's to make up, and would fill the cache.
 */
public final class KnownLabels {
  /** Of a statement with no such label. */
  public static final KnownLabels NONE = new KnownLabels(Map.of(), null, true, null);

  /** The row labels that read none are evaluated against. */
  private static final Result NO_ROW = new ResultInternal(Map.of());

  private final Map<NodePattern, NodePattern> resolved;
  private final List<List<String>>            cacheId;
  private final boolean                       cacheable;
  private final OptimizerDecline              decline;

  private KnownLabels(final Map<NodePattern, NodePattern> resolved, final List<List<String>> cacheId, final boolean cacheable,
      final OptimizerDecline decline) {
    this.resolved = resolved;
    this.cacheId = cacheId;
    this.cacheable = cacheable;
    this.decline = decline;
  }

  /**
   * Resolves the labels, and asks of their types what is asked of the ones a pattern names: that they hold no time series, and that the
   * user may read them. A label whose value is no label, or a parameter that is missing, is left as it is: the error belongs to the
   * first row that reaches it.
   */
  public static KnownLabels of(final DatabaseInternal database, final CypherStatement statement, final Map<String, Object> parameters) {
    final List<NodePattern> nodes = statement.getNodesWithRowIndependentLabels();
    if (nodes.isEmpty() && !statement.hasLabelsOfTheRun())
      return NONE;

    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    context.setInputParameters(parameters);
    // As a run of the statement has it: a condition inside a label resolves its functions through the context
    CypherExecutionPlan.installFunctionResolver(context, OpenCypherQueryEngine.getExpressionEvaluator().getFunctionFactory());
    final Schema schema = database.getSchema();
    // A label can name a type of a linked database alone
    boolean cacheable = true;
    OptimizerDecline decline = statement.hasLabelsOfTheRun() ? OptimizerDecline.LABEL_KNOWN_ONLY_AS_IT_RUNS : null;
    final boolean linked = DatabaseLinks.hasLinks(schema);
    final Map<NodePattern, NodePattern> resolved = new IdentityHashMap<>();
    final List<List<String>> cacheId = new ArrayList<>(nodes.size());
    for (final NodePattern node : nodes) {
      final List<String> labels = labelsOf(node, context);
      cacheId.add(labels);
      if (labels == null) {
        decline = OptimizerDecline.VALUE_THAT_IS_NO_LABEL;
        continue;
      }
      resolved.put(node, node.withResolvedLabels(labels));
      for (int i = 0; i < labels.size() && cacheable && !linked; i++)
        cacheable = schema.existsType(labels.get(i));
    }
    return new KnownLabels(resolved, cacheId, cacheable, decline);
  }

  private static List<String> labelsOf(final NodePattern node, final BasicCommandContext context) {
    final List<String> labels;
    try {
      labels = DynamicNodeLabels.resolveForMatch(node, NO_ROW, OpenCypherQueryEngine.getExpressionEvaluator(), context);
    } catch (final RuntimeException e) {
      return null;
    }
    DynamicNodeLabels.requireReadable(context.getDatabase(), labels);
    return new ArrayList<>(new LinkedHashSet<>(labels));
  }

  /** The pattern with its labels written out, or {@code node} itself when they are not known. */
  public NodePattern resolve(final NodePattern node) {
    return node.hasDynamicLabels() ? resolved.getOrDefault(node, node) : node;
  }

  /** What tells the plans of one statement made for different labels apart, null for a statement with no such label. */
  public Object cacheId() {
    return cacheId;
  }

  /** Whether a plan made for these labels may be kept. */
  public boolean isCacheable() {
    return cacheable;
  }

  /** Why these labels leave the statement on the steps, or null when they do not. */
  public OptimizerDecline getDecline() {
    return decline;
  }
}
