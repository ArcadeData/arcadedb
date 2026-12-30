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
import com.arcadedb.query.opencypher.executor.steps.DynamicNodeLabels;
import com.arcadedb.query.opencypher.query.OpenCypherQueryEngine;
import com.arcadedb.query.sql.executor.BasicCommandContext;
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
 * The plan is good for these labels only, so it is kept in the plan cache under them ({@link #cacheId()}).
 */
public final class KnownLabels {
  /** Of a statement with no such label. */
  public static final KnownLabels NONE = new KnownLabels(Map.of(), null);

  /** Stands in the cache id for every label that names no type: such a label finds nothing, whatever its name. */
  private static final String NO_TYPE = "";

  private final Map<NodePattern, NodePattern> resolved;
  private final List<List<String>>            cacheId;

  private KnownLabels(final Map<NodePattern, NodePattern> resolved, final List<List<String>> cacheId) {
    this.resolved = resolved;
    this.cacheId = cacheId;
  }

  /**
   * Resolves the labels, and asks of their types what is asked of the ones a pattern names: that they hold no time series, and that the
   * user may read them. A label whose value is no label, or a parameter that is missing, is left as it is: the error belongs to the
   * first row that reaches it.
   */
  public static KnownLabels of(final DatabaseInternal database, final CypherStatement statement, final Map<String, Object> parameters) {
    final List<NodePattern> nodes = statement.getNodesWithRowIndependentLabels();
    if (nodes.isEmpty())
      return NONE;

    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    context.setInputParameters(parameters);
    final Schema schema = database.getSchema();
    final boolean linked = DatabaseLinks.hasLinks(schema);
    final Map<NodePattern, NodePattern> resolved = new IdentityHashMap<>();
    final List<List<String>> cacheId = new ArrayList<>(nodes.size());
    for (final NodePattern node : nodes) {
      final List<String> labels = labelsOf(node, context);
      cacheId.add(labels == null ? null : cacheIdOf(labels, schema, linked));
      if (labels != null)
        resolved.put(node, node.withResolvedLabels(labels));
    }
    return new KnownLabels(resolved, cacheId);
  }

  private static List<String> labelsOf(final NodePattern node, final BasicCommandContext context) {
    final List<String> labels;
    try {
      labels = DynamicNodeLabels.resolveForMatch(node, null, OpenCypherQueryEngine.getExpressionEvaluator(), context);
    } catch (final RuntimeException e) {
      return null;
    }
    DynamicNodeLabels.requireReadable(context.getDatabase(), labels);
    return new ArrayList<>(new LinkedHashSet<>(labels));
  }

  /** A type created later drops every plan, so a plan made for a label without a type is good for any other one. */
  private static List<String> cacheIdOf(final List<String> labels, final Schema schema, final boolean linked) {
    final List<String> id = new ArrayList<>(labels.size());
    for (final String label : labels)
      id.add(linked || schema.existsType(label) ? label : NO_TYPE);
    return id;
  }

  /** The pattern with its labels written out, or {@code node} itself when they are not known. */
  public NodePattern resolve(final NodePattern node) {
    return node.hasDynamicLabels() ? resolved.getOrDefault(node, node) : node;
  }

  /** What tells the plans of one statement made for different labels apart, null for a statement with no such label. */
  public Object cacheId() {
    return cacheId;
  }
}
