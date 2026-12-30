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

import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.GhostEdgeReporter;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.InlineProperties;
import com.arcadedb.query.opencypher.ast.BooleanExpression;
import com.arcadedb.query.opencypher.ast.CypherReferencedVariables;
import com.arcadedb.query.opencypher.ast.RelationshipPattern;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;

import java.util.Map;
import java.util.Set;

/**
 * What the pattern of a fixed-length hop asks of its relationship besides its type (#15593): the property map of
 * {@code -[r:R {w: 1}]->}, compared as every other pattern compares one ({@link InlineProperties}), and the {@code WHERE} of
 * {@code -[r:R WHERE r.w < 5]->}. The hop tests it on each relationship it walks, before it loads the node at the far end, unless
 * the {@code WHERE} reads that node.
 * <p>
 * Immutable, as the operators of a cached plan have to be: {@link #forRow} holds what one input row needs.
 */
public final class RelationshipFilter {
  private final String              relationshipVariable;
  private final Map<String, Object> properties;
  private final BooleanExpression   where;

  private RelationshipFilter(final RelationshipPattern pattern) {
    this.relationshipVariable = pattern.getVariable();
    this.properties = pattern.hasProperties() ? pattern.getProperties() : null;
    this.where = pattern.getWhereExpression();
  }

  /** The filter of a relationship pattern, or null when it asks for nothing but a type. */
  public static RelationshipFilter of(final RelationshipPattern pattern) {
    return pattern != null && (pattern.hasProperties() || pattern.hasWhereExpression()) ? new RelationshipFilter(pattern) : null;
  }

  /** Whether the {@code WHERE} may read the node bound to {@code variable}: yes when its names cannot all be listed. */
  public boolean reads(final String variable) {
    return where != null && variable != null && CypherReferencedVariables.freeOf(where).referencesAny(Set.of(variable));
  }

  /**
   * The test of the relationships of one input row.
   *
   * @param farVariable the name of the far node, when the {@code WHERE} reads it and the row does not bind it; null otherwise
   */
  public RowTest forRow(final Result row, final String farVariable, final CommandContext context) {
    return new RowTest(row, farVariable, context);
  }

  /** The filter as it is written, for an EXPLAIN: the values of the map may be parameters, so only its keys are shown. */
  public String describe() {
    final StringBuilder text = new StringBuilder();
    if (properties != null)
      text.append('{').append(String.join(", ", properties.keySet())).append('}');
    if (where != null)
      text.append(text.isEmpty() ? "" : " ").append("WHERE ").append(where.getText());
    return text.toString();
  }

  /** Not thread-safe: the row the {@code WHERE} reads is one for all the relationships it is evaluated on. */
  public final class RowTest {
    private final Result         row;
    private final String         farVariable;
    private final CommandContext context;
    private final ResultInternal scope;

    private RowTest(final Result row, final String farVariable, final CommandContext context) {
      this.row = row;
      this.farVariable = farVariable;
      this.context = context;
      this.scope = where != null ? ResultInternal.copyBindings(row, 2) : null;
    }

    /**
     * Whether the relationship passes. One whose record is gone does not, as it cannot contribute a row; what the {@code WHERE}
     * throws reaches the caller.
     *
     * @param farNode the node at the far end, read only when this test was given its name
     */
    public boolean test(final Edge edge, final Vertex farNode) {
      try {
        // The record of an edge read off an edge list is loaded only when asked for
        edge.asEdge(true);
      } catch (final RecordNotFoundException e) {
        GhostEdgeReporter.reportSkipped(e);
        return false;
      }
      if (properties != null && !InlineProperties.matches(edge, properties, row, context))
        return false;
      if (where == null)
        return true;
      if (relationshipVariable != null && !relationshipVariable.isEmpty())
        scope.setProperty(relationshipVariable, edge);
      if (farVariable != null)
        scope.setProperty(farVariable, farNode);
      return where.evaluate(scope, context);
    }
  }
}
