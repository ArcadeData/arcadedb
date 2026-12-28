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

import com.arcadedb.graph.Edge;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.InternalVariables;
import com.arcadedb.query.opencypher.executor.steps.AcyclicPathCheckStep;
import com.arcadedb.query.opencypher.optimizer.plan.LogicalPlan;
import com.arcadedb.query.opencypher.optimizer.plan.LogicalPlan.NamedPath;
import com.arcadedb.query.opencypher.optimizer.plan.LogicalRelationship;
import com.arcadedb.query.opencypher.traversal.TraversalPath;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.NoSuchElementException;

/**
 * Binds the named paths of a pattern, such as the {@code p} of {@code MATCH p = (a)-[:R]->(b)-[:S*1..3]->(c)}, from what the operators
 * below it bound: the hops may have run in any order and direction, and the path is put together here in the order it is written
 * (#15593). A path of mode {@code ACYCLIC} that visits a node twice drops its row. The names the hops used only to hand over their
 * relationships are taken off the row.
 */
public class BindPath extends AbstractPhysicalOperator {
  private final Assembly[] paths;
  private final String[]   madeUpNames;

  /** One path, flattened for the row loop: hop {@code i} goes from node {@code i} to node {@code i + 1}. */
  private record Assembly(String variable, boolean acyclic, String[] nodes, String[] hops, boolean[] variableLength) {
    private static Assembly of(final NamedPath path) {
      final int size = path.hops().size();
      final String[] hops = new String[size];
      final boolean[] variableLength = new boolean[size];
      for (int i = 0; i < size; i++) {
        final LogicalRelationship hop = path.hops().get(i);
        variableLength[i] = hop.isVariableLength();
        hops[i] = variableLength[i] ? hop.getPathVariable() : hop.getVariable();
      }
      return new Assembly(path.variable(), path.acyclic(), path.nodes().toArray(new String[0]), hops, variableLength);
    }

    private TraversalPath from(final Result row) {
      final TraversalPath path = new TraversalPath(bound(row, nodes[0], Vertex.class));
      for (int i = 0; i < hops.length; i++)
        if (variableLength[i]) {
          final TraversalPath part = bound(row, hops[i], TraversalPath.class);
          final List<Vertex> vertices = part.getVertices();
          final List<Edge> edges = part.getEdges();
          for (int j = 0; j < edges.size(); j++)
            path.addStep(edges.get(j), vertices.get(j + 1));
        } else
          path.addStep(bound(row, hops[i], Edge.class), bound(row, nodes[i + 1], Vertex.class));
      return path;
    }

    /** The parser names a pattern to have it checked: that name is not the query's. */
    private String explained() {
      if (InternalVariables.isInternal(variable))
        return "ACYCLIC";
      return acyclic ? variable + " ACYCLIC" : variable;
    }

    private <T> T bound(final Result row, final String name, final Class<T> type) {
      final Object value = row.getProperty(name);
      if (!type.isInstance(value))
        throw new IllegalStateException("No " + type.getSimpleName() + " bound to '" + name.trim() + "' for the path '" + variable.trim() + "'");
      return type.cast(value);
    }
  }

  public BindPath(final PhysicalOperator child, final List<NamedPath> namedPaths, final double estimatedCost,
      final long estimatedCardinality) {
    super(child, estimatedCost, estimatedCardinality);
    this.paths = new Assembly[namedPaths.size()];
    final List<String> names = new ArrayList<>();
    for (int i = 0; i < paths.length; i++) {
      paths[i] = Assembly.of(namedPaths.get(i));
      for (final String hop : paths[i].hops)
        if (LogicalPlan.isNameOfAHop(hop))
          names.add(hop);
    }
    this.madeUpNames = names.toArray(new String[0]);
  }

  @Override
  public ResultSet execute(final CommandContext context, final int nRecords) {
    final ResultSet input = child.execute(context, nRecords);
    final boolean ownRows = handsOnRowsOfItsOwn(child);
    return new ResultSet() {
      private Result nextRow;

      @Override
      public boolean hasNext() {
        while (nextRow == null && input.hasNext())
          nextRow = bind(input.next(), ownRows);
        return nextRow != null;
      }

      @Override
      public Result next() {
        if (!hasNext())
          throw new NoSuchElementException();
        final Result row = nextRow;
        nextRow = null;
        return row;
      }

      @Override
      public void close() {
        input.close();
      }
    };
  }

  /**
   * Whether the rows of {@code operator} are made for whoever reads them, and nobody else holds one: an expansion makes one per match. The
   * paths are then put in the row itself, which would otherwise be copied a second time.
   */
  private static boolean handsOnRowsOfItsOwn(final PhysicalOperator operator) {
    PhysicalOperator maker = operator;
    while (maker instanceof FilterOperator)
      maker = maker.getChild();
    return maker instanceof ExpandAll || maker instanceof ExpandInto || maker instanceof VarLengthExpand || maker instanceof SeekOrWalkExpand;
  }

  /** The row with its paths, or null when one of them is no match. */
  private Result bind(final Result row, final boolean ownRow) {
    final ResultInternal result = ownRow && row instanceof ResultInternal own ? own : ResultInternal.copyBindings(row, paths.length);
    for (final Assembly assembly : paths) {
      final TraversalPath path = assembly.from(row);
      if (assembly.acyclic && AcyclicPathCheckStep.repeatsAVertex(path))
        return null;
      // The parser names a path only to have it checked: nothing reads that one
      if (!InternalVariables.isInternal(assembly.variable))
        result.setProperty(assembly.variable, path);
    }
    for (final String name : madeUpNames)
      result.dropBinding(name);
    return result;
  }

  @Override
  public String getOperatorType() {
    return "BindPath";
  }

  @Override
  public String explain(final int depth) {
    final StringBuilder sb = new StringBuilder();
    sb.append(getIndent(depth)).append("+ BindPath(");
    for (int i = 0; i < paths.length; i++)
      sb.append(i > 0 ? ", " : "").append(paths[i].explained());
    sb.append(") [cost=").append(String.format(Locale.US, "%.2f", estimatedCost));
    sb.append(", rows=").append(estimatedCardinality).append("]\n");
    sb.append(child.explain(depth + 1));
    return sb.toString();
  }
}
