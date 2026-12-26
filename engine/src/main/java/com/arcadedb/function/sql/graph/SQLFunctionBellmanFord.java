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
package com.arcadedb.function.sql.graph;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseLinks;
import com.arcadedb.database.Identifiable;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.function.sql.FunctionOptions;
import com.arcadedb.function.sql.math.SQLFunctionMathAbstract;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.GhostEdgeReporter;
import com.arcadedb.graph.GraphEngine;
import com.arcadedb.graph.GraphTraversalProvider;
import com.arcadedb.graph.GraphTraversalProviderRegistry;
import com.arcadedb.graph.GraphViewPins;
import com.arcadedb.graph.IncomingEdgeLookup;
import com.arcadedb.graph.LinkedVertex;
import com.arcadedb.graph.NodeEdgeWeights;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.VertexType;
import com.arcadedb.utility.FileUtils;
import com.arcadedb.utility.MultiIterator;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Bellman-Ford algorithm for finding the shortest path between two nodes, supporting graphs
 * with negative edge weights. Unlike Dijkstra, this algorithm handles negative weights
 * and can detect negative-weight cycles.
 * <p>
 * Syntax: {@code bellmanFord(<sourceVertex>, <destinationVertex>, <weightEdgeFieldName> [, <direction>])}
 * <p>
 * Returns a list of RIDs representing the path from source to destination, or an empty list
 * if no path exists. A negative-weight cycle reachable from the source is refused, as {@code algo.bellmanford} reports it
 * (issue #14891): no shortest path exists then. With direction BOTH every negative edge is walked both ways, so it is such a
 * cycle of two.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class SQLFunctionBellmanFord extends SQLFunctionMathAbstract {
  public static final String NAME = "bellmanFord";

  private static final Set<String> OPTIONS = Set.of("direction");

  public SQLFunctionBellmanFord() {
    super(NAME);
  }

  @Override
  public int getMinArgs() {
    return 3;
  }

  @Override
  public int getMaxArgs() {
    return 4;
  }

  @Override
  public Object execute(final Object self, final Identifiable currentRecord, final Object currentResult,
      final Object[] params, final CommandContext context) {
    checkArity(params);

    final Vertex sourceVertex = SQLFunctionPathFinder.toVertex(params[0], null, "sourceVertex");
    final Vertex destVertex = SQLFunctionPathFinder.toVertex(params[1], null, "destinationVertex");
    final String weightProperty = FileUtils.getStringContent(params[2]);
    final String direction = parseDirectionParam(params);

    // BEFORE THE VERTICES ARE READ: A DATABASE WITHOUT ANY WOULD ANSWER AN EMPTY PATH
    for (final Vertex end : new Vertex[] { sourceVertex, destVertex })
      if (end instanceof LinkedVertex)
        throw DatabaseLinks.notInAlgorithms(end.getIdentity());

    final Database db = context.getDatabase();
    final List<Vertex> vertices = getAllVertices(db);

    if (vertices.isEmpty())
      return new LinkedList<>();

    final int n = vertices.size();
    final Map<Vertex, Integer> vertexIndex = new HashMap<>(n);
    for (int i = 0; i < n; i++)
      vertexIndex.put(vertices.get(i), i);

    final Integer startIdx = vertexIndex.get(sourceVertex);
    final Integer endIdx = vertexIndex.get(destVertex);
    if (startIdx == null || endIdx == null)
      return new LinkedList<>();

    final double[] dist = new double[n];
    final int[] prev = new int[n];
    Arrays.fill(dist, Double.MAX_VALUE);
    Arrays.fill(prev, -1);
    dist[startIdx] = 0.0;

    // Collect all edges based on direction — use CSR + edge properties when available
    final List<int[]> edgeList = new ArrayList<>();
    final List<Double> edgeWeights = new ArrayList<>();
    final Vertex.DIRECTION dir = GraphEngine.parseDirection(direction);

    // Pinned: a node id read for one vertex and the RIDs of its neighbours have to be of the same numbering (issue #10350), the
    // statement's pin when it has one (issue #10415)
    final GraphTraversalProvider provider = GraphViewPins.pin(context, GraphTraversalProviderRegistry.findProvider(db));
    // The columnar path is taken per node and only when edgeWeightsOf() can answer - i.e. when the provider can
    // serve THIS property for every type it holds. Assembling the neighbourhood by hand was wrong in two ways
    // (issue #6301): the neighbour list is merged and sorted across types while the values are served per type,
    // and `direction` defaults to BOTH here, which has no adjacency slice at all - so the hand-rolled version
    // read no property value for any edge and silently unit-weighted the whole graph. Anything the provider
    // cannot answer exactly falls to the edge records below, which are.
    final String weightColumn = weightProperty != null && !weightProperty.isEmpty() ? weightProperty : null;

    for (int i = 0; i < n; i++) {
      final Vertex v = vertices.get(i);

      if (provider != null && weightColumn != null) {
        final int nodeId = provider.getNodeId(v.getIdentity());
        final NodeEdgeWeights edges = nodeId >= 0 ?
            provider.edgeWeightsOf(nodeId, dir, weightColumn, 1.0) : null;
        if (edges != null) {
          final int[] neighborIds = edges.neighbors();
          final double[] weights = edges.weights();
          for (int ni = 0; ni < neighborIds.length; ni++) {
            final var neighborRid = provider.getRID(neighborIds[ni]);
            if (neighborRid == null)
              continue;
            // Find vertex index — look up by RID in the map
            final Vertex neighborVertex;
            try {
              neighborVertex = neighborRid.asVertex();
            } catch (final Exception e) {
              continue;
            }
            final Integer j = vertexIndex.get(neighborVertex);
            if (j == null)
              continue;
            edgeList.add(new int[] { i, j });
            edgeWeights.add(weights[ni]);
          }
          continue;
        }
      }

      // OLTP fallback, completed with the incoming side of the unidirectional edge types as the view above answers it
      // (issue #8629)
      for (final Iterator<Edge> edges = IncomingEdgeLookup.getEdges(context, v, dir); edges.hasNext(); ) {
        final Edge edge = edges.next();
        try {
          final Vertex neighbor;
          if (dir == Vertex.DIRECTION.OUT)
            neighbor = edge.getInVertex();
          else if (dir == Vertex.DIRECTION.IN)
            neighbor = edge.getOutVertex();
          else
            neighbor = edge.getOut().equals(v.getIdentity()) ? edge.getInVertex() : edge.getOutVertex();

          if (neighbor instanceof LinkedVertex)
            throw DatabaseLinks.notInAlgorithms(neighbor.getIdentity());

          final Integer j = vertexIndex.get(neighbor);
          if (j == null)
            continue;

          double w = 1.0;
          if (weightProperty != null && !weightProperty.isEmpty()) {
            final Object wObj = edge.get(weightProperty);
            if (wObj instanceof Number num)
              w = num.doubleValue();
          }
          edgeList.add(new int[] { i, j });
          edgeWeights.add(w);
        } catch (final RecordNotFoundException e) {
          GhostEdgeReporter.reportSkipped(e);
        }
      }
    }

    // Bellman-Ford: V-1 relaxation iterations, then one more pass that relaxes an edge only when a negative-weight cycle is
    // reachable from the source (issue #14891). A pass that relaxes nothing has converged and makes the check pass moot.
    boolean relaxed = true;
    for (int iter = 0; iter < n && relaxed; iter++) {
      relaxed = false;
      for (int e = 0; e < edgeList.size(); e++) {
        final int u = edgeList.get(e)[0];
        final int v = edgeList.get(e)[1];
        final double w = edgeWeights.get(e);
        if (dist[u] != Double.MAX_VALUE && dist[u] + w < dist[v]) {
          dist[v] = dist[u] + w;
          prev[v] = u;
          relaxed = true;
        }
      }
    }
    if (relaxed)
      throw new IllegalArgumentException("bellmanFord(): a negative-weight cycle is reachable from the source vertex, so no "
          + "shortest path exists (with direction BOTH every negative edge is walked both ways, a cycle of two)");

    if (dist[endIdx] == Double.MAX_VALUE)
      return new LinkedList<>();

    // Reconstruct path. A reachable negative cycle was refused above, so prev[] is a tree; the guard stays as a defence
    final LinkedList<Vertex> path = new LinkedList<>();
    int current = endIdx;
    final Set<Integer> visited = new HashSet<>();
    while (current != -1 && current != startIdx) {
      if (!visited.add(current))
        return new LinkedList<>(); // negative cycle detected in path
      path.addFirst(vertices.get(current));
      current = prev[current];
    }
    path.addFirst(vertices.get(startIdx));

    // Return as list of RIDs (consistent with other path functions)
    final LinkedList<Object> result = new LinkedList<>();
    for (final Vertex v : path)
      result.add(v.getIdentity());
    return result;
  }

  @SuppressWarnings("unchecked")
  private List<Vertex> getAllVertices(final Database db) {
    final MultiIterator<Vertex> multiIter = new MultiIterator<>();
    for (final DocumentType type : db.getSchema().getTypes()) {
      if (!(type instanceof VertexType))
        continue;
      multiIter.addIterator((Iterator<Vertex>) (Iterator<?>) db.iterateType(type.getName(), false));
    }
    final List<Vertex> vertices = new ArrayList<>();
    while (multiIter.hasNext())
      vertices.add(multiIter.next());
    return vertices;
  }

  /**
   * The 4th positional param accepts either the direction string (back-compat) or an options map.
   */
  private String parseDirectionParam(final Object[] params) {
    if (params.length <= 3 || params[3] == null)
      return "BOTH";
    if (params[3] instanceof Map<?, ?> rawMap) {
      final FunctionOptions opts = new FunctionOptions(NAME, rawMap, OPTIONS);
      return opts.getString("direction", "BOTH").toUpperCase(Locale.ROOT);
    }
    return params[3].toString().toUpperCase(Locale.ROOT);
  }

  @Override
  public String getSyntax() {
    return """
        bellmanFord(<sourceVertex>, <destinationVertex>, <weightEdgeFieldName>\
         [, <direction> | { direction }])""";
  }
}
