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
import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.graph.CSRVertexIterable;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.EdgeToVertexIterable;
import com.arcadedb.graph.GhostEdgeReporter;
import com.arcadedb.graph.GraphTraversalProvider;
import com.arcadedb.graph.GraphTraversalProviderRegistry;
import com.arcadedb.graph.GraphViewPins;
import com.arcadedb.graph.IncomingEdgeLookup;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.MultiValue;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.function.sql.FunctionOptions;
import com.arcadedb.function.sql.math.SQLFunctionMathAbstract;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.utility.MultiIterator;
import com.arcadedb.utility.Pair;

import com.arcadedb.utility.RidHashSet;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Shortest path algorithm to find the shortest path from one node to another node in a directed graph.
 *
 * @author Luca Garulli (l.garulli--(at)--arcadedata.com)
 */
public class SQLFunctionShortestPath extends SQLFunctionMathAbstract {
  public static final String NAME            = "shortestPath";
  public static final String PARAM_MAX_DEPTH = "maxDepth";

  private static final Set<String> OPTIONS = Set.of("direction", "edgeType", "edgeTypeNames", "maxDepth",
      "edge");
  // The trailing map at position 4 honours only these: a path knob written there is refused by name instead of being
  // validated and then dropped (#8938)
  private static final Set<String> TRAILING_OPTIONS = Set.of("maxDepth", "edge");
  // No edge type named: every type is asked for
  private static final String[]    NO_EDGE_TYPES    = new String[0];

  public SQLFunctionShortestPath() {
    super(NAME);
  }

  @Override
  public int getMinArgs() {
    return 2;
  }

  @Override
  public int getMaxArgs() {
    return 5;
  }

  private static class ShortestPathContext {
    Vertex           sourceVertex;
    Vertex           destinationVertex;
    Vertex.DIRECTION directionLeft  = Vertex.DIRECTION.BOTH;
    Vertex.DIRECTION directionRight = Vertex.DIRECTION.BOTH;

    String   edgeType;
    String[] edgeTypeParam;

    ArrayDeque<Vertex> queueLeft  = new ArrayDeque<>();
    ArrayDeque<Vertex> queueRight = new ArrayDeque<>();

    final RidHashSet    leftVisited  = new RidHashSet();
    final RidHashSet    rightVisited = new RidHashSet();
    final Map<RID, RID> previouses   = new HashMap<>();
    final Map<RID, RID> nexts        = new HashMap<>();

    Vertex current;
    Vertex currentRight;

    /** The query the function runs for, whose lookup answers the incoming side of unidirectional types (#8625). */
    CommandContext commandContext;

    public Integer maxDepth;
    /**
     * option that decides whether or not to return the edge information
     */
    public Boolean edge;

    GraphTraversalProvider provider;
  }

  public List<RID> execute(final Object self, final Identifiable currentRecord, final Object currentResult, final Object[] params,
      final CommandContext context) {

    final ShortestPathContext shortestPathContext = new ShortestPathContext();
    // THE INCOMING SIDE OF A UNIDIRECTIONAL TYPE IS ANSWERED ONLY FOR A PATTERN (A CYPHER shortestPath()), AS FOR in()
    shortestPathContext.commandContext = IncomingEdgeLookup.isWalkingPattern() ? context : null;

    Object source = params[0];
    if (MultiValue.isMultiValue(source)) {
      if (MultiValue.getSize(source) > 1)
        throw new IllegalArgumentException("Only one sourceVertex is allowed");
      source = MultiValue.getFirstValue(source);
      if (source instanceof Result result && result.isElement()) {
        source = result.getElement().get();
      }
    }

    //    source = record.get((String) source);

    if (source instanceof Identifiable identifiable) {
      final Document elem = (Document) identifiable.getRecord();
      if (!(elem instanceof Vertex))
        throw new IllegalArgumentException("The sourceVertex must be a vertex record");

      shortestPathContext.sourceVertex = (Vertex) elem;
    } else {
      throw new IllegalArgumentException("The sourceVertex must be a vertex record");
    }

    Object dest = params[1];
    if (MultiValue.isMultiValue(dest)) {
      if (MultiValue.getSize(dest) > 1)
        throw new IllegalArgumentException("Only one destinationVertex is allowed");
      dest = MultiValue.getFirstValue(dest);
      if (dest instanceof Result result && result.isElement()) {
        dest = result.getElement().get();
      }
    }

    //    dest = record.get((String) dest);

    if (dest instanceof Identifiable identifiable1) {
      final Document elem = (Document) identifiable1.getRecord();
      if (!(elem instanceof Vertex vertex))
        throw new IllegalArgumentException("The destinationVertex must be a vertex record");

      shortestPathContext.destinationVertex = vertex;
    } else {
      throw new IllegalArgumentException("The destinationVertex must be a vertex record");
    }

    if (shortestPathContext.sourceVertex.equals(shortestPathContext.destinationVertex)) {
      final List<RID> result = new ArrayList<>(1);
      result.add(shortestPathContext.destinationVertex.getIdentity());
      return result;
    }

    // Params 2..4 are optional. They can be passed positionally (direction, edgeType(s), {maxDepth,edge}) or consolidated
    // into a single trailing options map at position 2 that also accepts `direction`, `edgeType`, and `edgeTypeNames`.
    if (params.length > 2 && params[2] instanceof Map<?, ?> consolidated) {
      bindOptions(consolidated, shortestPathContext, true);
    } else {
      if (params.length > 2 && params[2] != null)
        shortestPathContext.directionLeft = Vertex.DIRECTION.valueOf(params[2].toString().toUpperCase(Locale.ENGLISH));

      if (params.length > 3) {
        shortestPathContext.edgeType = params[3] == null ? null : "" + params[3];
      }
      if (params.length > 3 && params[3] != null) {
        if (params[3] instanceof List<?> list)
          shortestPathContext.edgeTypeParam = list.toArray(new String[0]);
        else
          shortestPathContext.edgeTypeParam = new String[] { shortestPathContext.edgeType };
      }

      if (params.length > 4 && params[4] instanceof Map<?, ?> additional)
        bindOptions(additional, shortestPathContext, false);
      else if (params.length > 4 && params[4] instanceof Identifiable additionalId)
        bindOptions(additionalId.getRecord().asDocument().toMap(), shortestPathContext, false);
    }

    if (shortestPathContext.directionLeft == Vertex.DIRECTION.OUT)
      shortestPathContext.directionRight = Vertex.DIRECTION.IN;
    else if (shortestPathContext.directionLeft == Vertex.DIRECTION.IN)
      shortestPathContext.directionRight = Vertex.DIRECTION.OUT;

    final Database db = shortestPathContext.sourceVertex.getDatabase();

    // THE INCOMING SIDE OF A UNIDIRECTIONAL TYPE IS NOT STORED, AND A FUNCTION CALLED ON ITS OWN READS WHAT THE VERTICES STORE
    // (ISSUE #8625). The types asked for are all of them when none is named
    final boolean storedSideOnly = !IncomingEdgeLookup.isWalkingPattern() && IncomingEdgeLookup.isAnyUnidirectional(db.getSchema(),
        shortestPathContext.edgeTypeParam != null ? shortestPathContext.edgeTypeParam : NO_EDGE_TYPES);

    // Try CSR-accelerated provider for non-edge path. The view's reverse index holds the side a unidirectional type does not
    // store, so a walk that reads it (IN, BOTH) does not use the view then, or it would answer more than the records do
    // (issue #8939): the same rows with and without a view. Decided before the pin, so no view is pinned or reported as used
    // for nothing
    if (!Boolean.TRUE.equals(shortestPathContext.edge) && (!storedSideOnly || shortestPathContext.directionLeft == Vertex.DIRECTION.OUT)) {
      // Pinned: the search asks it for node ids, neighbours and RIDs until the paths meet, all of the same numbering (issue #10350),
      // the statement's pin when it has one (issue #10415)
      shortestPathContext.provider = GraphViewPins.pin(context,
          GraphTraversalProviderRegistry.findProvider(db, shortestPathContext.edgeTypeParam));
      if (shortestPathContext.provider != null)
        context.setVariable(CommandContext.CSR_ACCELERATED_VAR, true);
    }

    shortestPathContext.queueLeft.add(shortestPathContext.sourceVertex);
    shortestPathContext.leftVisited.add(shortestPathContext.sourceVertex.getIdentity());

    shortestPathContext.queueRight.add(shortestPathContext.destinationVertex);
    shortestPathContext.rightVisited.add(shortestPathContext.destinationVertex.getIdentity());

    // With no maxDepth (the default) the only bound left is graph exhaustion, and arcadedb.command.timeout was
    // never consulted here - only the thread-interrupt check below, which needs an explicit cancel rather than
    // the configured timeout (issue #6459). The deadline is checked once per BFS layer, matching the
    // per-layer granularity already used by the Cypher unconstrained allShortestPaths() BFS.
    final WorkGuard guard = WorkGuard.forCommandDeadline(context);

    if (storedSideOnly) {
      // The function walks what the vertices store, from the source only (issue #8625). The destination end of the bidirectional
      // search below walks the opposite direction, which for a unidirectional type is the side that is not stored: it has nothing to
      // expand, and the search ended on that at once, answering no path for one that follows stored edges, or, with other types
      // asked for too, a longer path than the shortest one. A one-sided search visits more vertices than one from both ends on a
      // long path, which is the price of a correct answer: the destination end cannot see the side that is not stored
      int expansion = 1;
      while (!shortestPathContext.queueLeft.isEmpty()) {
        if (shortestPathContext.maxDepth != null && expansion > shortestPathContext.maxDepth)
          break;
        if (Thread.interrupted())
          throw new CommandExecutionException("The shortestPath() function has been interrupted");
        guard.check();
        final List<RID> found = walkLeft(shortestPathContext);
        if (found != null)
          return found;
        expansion++;
      }
      return new ArrayList<>();
    }

    // Every walkLeft()/walkRight() expands one BFS layer, and the k-th expansion is the one that finds a path of k
    // edges, so `depth` is the number of the expansion about to run and maxDepth bounds the edges on the path, the same
    // as Cypher's *..n and the documented "ignore paths longer than maxDepth". It used to start at the same value but
    // stop one expansion early (maxDepth <= depth), so a path of exactly maxDepth edges was never found (issue #10439).
    int depth = 1;
    while (true) {
      if (shortestPathContext.maxDepth != null && depth > shortestPathContext.maxDepth)
        break;
      if (shortestPathContext.queueLeft.isEmpty() || shortestPathContext.queueRight.isEmpty())
        break;

      if (Thread.interrupted())
        throw new CommandExecutionException("The shortestPath() function has been interrupted");
      guard.check();

      List<RID> neighborIdentity;

      if (shortestPathContext.queueLeft.size() <= shortestPathContext.queueRight.size()) {
        // START EVALUATING FROM LEFT
        neighborIdentity = walkLeft(shortestPathContext);
        if (neighborIdentity != null)
          return neighborIdentity;
        depth++;
        if (shortestPathContext.maxDepth != null && depth > shortestPathContext.maxDepth)
          break;

        if (shortestPathContext.queueLeft.isEmpty())
          break;

        neighborIdentity = walkRight(shortestPathContext);
        if (neighborIdentity != null)
          return neighborIdentity;

      } else {
        // START EVALUATING FROM RIGHT
        neighborIdentity = walkRight(shortestPathContext);
        if (neighborIdentity != null)
          return neighborIdentity;

        depth++;
        if (shortestPathContext.maxDepth != null && depth > shortestPathContext.maxDepth)
          break;

        if (shortestPathContext.queueRight.isEmpty())
          break;

        neighborIdentity = walkLeft(shortestPathContext);
        if (neighborIdentity != null)
          return neighborIdentity;
      }

      depth++;
    }
    return new ArrayList<>();

  }

  /**
   * Reads options from a map into the shortest-path context. When {@code allowPathKnobs} is true the map may also carry
   * {@code direction} / {@code edgeType} / {@code edgeTypeNames}, so callers can use a single consolidated trailing map.
   */
  private void bindOptions(final Map<?, ?> map, final ShortestPathContext ctx, final boolean allowPathKnobs) {
    if (map == null || map.isEmpty())
      return;

    final FunctionOptions opts = new FunctionOptions(NAME, map, allowPathKnobs ? OPTIONS : TRAILING_OPTIONS);

    if (allowPathKnobs) {
      if (opts.containsKey("direction"))
        ctx.directionLeft = Vertex.DIRECTION.valueOf(opts.getString("direction", "BOTH").toUpperCase(Locale.ENGLISH));

      final Object edgeTypes = opts.containsKey("edgeTypeNames") ? opts.get("edgeTypeNames") : opts.get("edgeType");
      if (edgeTypes != null) {
        if (edgeTypes instanceof List<?> list) {
          ctx.edgeTypeParam = list.toArray(new String[0]);
          ctx.edgeType = ctx.edgeTypeParam.length > 0 ? ctx.edgeTypeParam[0] : null;
        } else {
          ctx.edgeType = edgeTypes.toString();
          ctx.edgeTypeParam = new String[] { ctx.edgeType };
        }
      }
    }

    // a null maxDepth is no bound, as it is for astar() and dijkstra(), and a negative one is refused (issue #10788)
    if (opts.get("maxDepth") != null)
      ctx.maxDepth = opts.getNonNegativeInt("maxDepth", 0);
    if (opts.containsKey("edge"))
      ctx.edge = opts.getBoolean("edge", false);
    else if (ctx.edge == null)
      ctx.edge = Boolean.FALSE;
  }

  /**
   * get adjacent vertices and edges
   *
   * @param srcVertex
   * @param direction
   * @param types
   *
   * @return
   *
   * @author Thomas Young (YJJThomasYoung@hotmail.com)
   */
  private Pair<Iterable<Vertex>, Iterable<Edge>> getVerticesAndEdges(final CommandContext commandContext, final Vertex srcVertex,
      final Vertex.DIRECTION direction, final String... types) {
    if (direction == Vertex.DIRECTION.BOTH) {
      final MultiIterator<Vertex> vertexIterator = new MultiIterator<>();
      final MultiIterator<Edge> edgeIterator = new MultiIterator<>();
      final Pair<Iterable<Vertex>, Iterable<Edge>> pair1 = getVerticesAndEdges(commandContext, srcVertex, Vertex.DIRECTION.OUT,
          types);
      final Pair<Iterable<Vertex>, Iterable<Edge>> pair2 = getVerticesAndEdges(commandContext, srcVertex, Vertex.DIRECTION.IN,
          types);
      vertexIterator.addIterator(pair1.getFirst());
      vertexIterator.addIterator(pair2.getFirst());
      edgeIterator.addIterator(pair1.getSecond());
      edgeIterator.addIterator(pair2.getSecond());
      return new Pair<>(vertexIterator, edgeIterator);
    } else if (IncomingEdgeLookup.isNeeded(commandContext, srcVertex.getDatabase(), direction, types)) {
      // The incoming side of a unidirectional edge type comes from the query's lookup (issue #8625)
      final List<Edge> edges = new ArrayList<>();
      IncomingEdgeLookup.getEdges(commandContext, srcVertex, direction, types).forEachRemaining(edges::add);
      return new Pair<>(new EdgeToVertexIterable(edges, direction), edges);
    } else {
      final Iterable<Edge> edges1 = srcVertex.getEdges(direction, types);
      final Iterable<Edge> edges2 = srcVertex.getEdges(direction, types);
      return new Pair<>(new EdgeToVertexIterable(edges1, direction), edges2);
    }
  }

  /**
   * get adjacent vertices and edges
   *
   * @param srcVertex
   * @param direction
   *
   * @return
   *
   * @author Thomas Young (YJJThomasYoung@hotmail.com)
   */
  private Pair<Iterable<Vertex>, Iterable<Edge>> getVerticesAndEdges(final CommandContext commandContext, final Vertex srcVertex,
      final Vertex.DIRECTION direction) {
    return getVerticesAndEdges(commandContext, srcVertex, direction, (String[]) null);
  }

  public String getSyntax() {
    return """
        shortestPath(<sourceVertex>, <destinationVertex>\
         [, <direction> [, <edgeType> [, { maxDepth, edge } ]]]\
         | { direction, edgeType | edgeTypeNames, maxDepth, edge })""";
  }

  /** A neighbor reached across one live edge: the neighbor vertex plus the RIDs of the vertex and the edge. */
  private record Neighbor(Vertex vertex, RID vertexRID, RID edgeRID) {
  }

  /**
   * Advances the (vertex, edge) iterator pair by one in lockstep and resolves the neighbor reached.
   * <p>
   * Read order is load-bearing: the edge iterator is advanced first ({@code getIdentity} never loads the
   * record), then the neighbor vertex is resolved, which lazily loads the edge record. A ghost edge throws
   * there - and because both iterators have advanced exactly once, returning {@code null} (skip) keeps them
   * in lockstep for the next iteration. This relies on {@code getFirst()} being an {@link EdgeToVertexIterable}
   * (see {@link #getVerticesAndEdges}): it is {@code vertexIterator.next()}, not {@code vertex.getIdentity()},
   * that triggers the edge-record load. If that iterable is ever refactored to peek-then-advance (advancing
   * both sides before the deref), the two would desync silently on a ghost - keep the next()-triggers-load
   * coupling.
   *
   * @return the resolved neighbor, or {@code null} if the edge was a ghost (already reported and skipped)
   */
  private static Neighbor advanceNeighbor(final Iterator<Vertex> vertexIterator, final Iterator<Edge> edgeIterator) {
    final RID neighborEdgeIdentity = edgeIterator.next().getIdentity();
    try {
      final Vertex v = vertexIterator.next();
      return new Neighbor(v, v.getIdentity(), neighborEdgeIdentity);
    } catch (final RecordNotFoundException e) {
      GhostEdgeReporter.reportSkipped(e);
      return null;
    }
  }

  protected List<RID> walkLeft(final ShortestPathContext context) {
    final ArrayDeque<Vertex> nextLevelQueue = new ArrayDeque<>();
    if (!Boolean.TRUE.equals(context.edge)) {
      while (!context.queueLeft.isEmpty()) {
        context.current = context.queueLeft.poll();

        final Iterable<Vertex> neighbors = getNeighborVertices(context.current, context.directionLeft,
            context.edgeTypeParam, context.provider, context.commandContext);
        for (final Vertex neighbor : neighbors) {
          final RID neighborIdentity = neighbor.getIdentity();

          if (context.rightVisited.contains(neighborIdentity)) {
            context.previouses.put(neighborIdentity, context.current.getIdentity());
            return computePath(context.previouses, context.nexts, neighborIdentity);
          }
          if (!context.leftVisited.contains(neighborIdentity)) {
            context.previouses.put(neighborIdentity, context.current.getIdentity());

            nextLevelQueue.offer(neighbor);
            context.leftVisited.add(neighborIdentity);
          }

        }
      }
    } else {
      while (!context.queueLeft.isEmpty()) {
        context.current = context.queueLeft.poll();

        final Pair<Iterable<Vertex>, Iterable<Edge>> neighbors;
        if (context.edgeType == null) {
          neighbors = getVerticesAndEdges(context.commandContext, context.current, context.directionLeft);
        } else {
          neighbors = getVerticesAndEdges(context.commandContext, context.current, context.directionLeft, context.edgeTypeParam);
        }
        final Iterator<Vertex> vertexIterator = neighbors.getFirst().iterator();
        final Iterator<Edge> edgeIterator = neighbors.getSecond().iterator();
        while (vertexIterator.hasNext() && edgeIterator.hasNext()) {
          final Neighbor neighbor = advanceNeighbor(vertexIterator, edgeIterator);
          if (neighbor == null)
            continue; // ghost edge: reported and skipped, iterators stay in lockstep
          final Vertex v = neighbor.vertex();
          final RID neighborVertexIdentity = neighbor.vertexRID();
          final RID neighborEdgeIdentity = neighbor.edgeRID();

          if (context.rightVisited.contains(neighborVertexIdentity)) {
            context.previouses.put(neighborVertexIdentity, neighborEdgeIdentity);
            context.previouses.put(neighborEdgeIdentity, context.current.getIdentity());
            return computePath(context.previouses, context.nexts, neighborVertexIdentity);
          }
          if (!context.leftVisited.contains(neighborVertexIdentity)) {
            context.previouses.put(neighborVertexIdentity, neighborEdgeIdentity);
            context.previouses.put(neighborEdgeIdentity, context.current.getIdentity());

            nextLevelQueue.offer(v);
            context.leftVisited.add(neighborVertexIdentity);
          }
        }
      }
    }
    context.queueLeft = nextLevelQueue;
    return null;
  }

  protected List<RID> walkRight(final ShortestPathContext context) {
    final ArrayDeque<Vertex> nextLevelQueue = new ArrayDeque<>();
    if (!Boolean.TRUE.equals(context.edge)) {
      while (!context.queueRight.isEmpty()) {
        context.currentRight = context.queueRight.poll();

        final Iterable<Vertex> neighbors = getNeighborVertices(context.currentRight, context.directionRight,
            context.edgeTypeParam, context.provider, context.commandContext);
        for (final Vertex neighbor : neighbors) {
          final RID neighborIdentity = neighbor.getIdentity();

          if (context.leftVisited.contains(neighborIdentity)) {
            context.nexts.put(neighborIdentity, context.currentRight.getIdentity());
            return computePath(context.previouses, context.nexts, neighborIdentity);
          }
          if (!context.rightVisited.contains(neighborIdentity)) {

            context.nexts.put(neighborIdentity, context.currentRight.getIdentity());

            nextLevelQueue.offer(neighbor);
            context.rightVisited.add(neighborIdentity);
          }

        }
      }
    } else {
      while (!context.queueRight.isEmpty()) {
        context.currentRight = context.queueRight.poll();

        final Pair<Iterable<Vertex>, Iterable<Edge>> neighbors;
        if (context.edgeType == null) {
          neighbors = getVerticesAndEdges(context.commandContext, context.currentRight, context.directionRight);
        } else {
          neighbors = getVerticesAndEdges(context.commandContext, context.currentRight, context.directionRight, context.edgeTypeParam);
        }

        final Iterator<Vertex> vertexIterator = neighbors.getFirst().iterator();
        final Iterator<Edge> edgeIterator = neighbors.getSecond().iterator();
        while (vertexIterator.hasNext() && edgeIterator.hasNext()) {
          final Neighbor neighbor = advanceNeighbor(vertexIterator, edgeIterator);
          if (neighbor == null)
            continue; // ghost edge: reported and skipped, iterators stay in lockstep
          final Vertex v = neighbor.vertex();
          final RID neighborVertexIdentity = neighbor.vertexRID();
          final RID neighborEdgeIdentity = neighbor.edgeRID();

          if (context.leftVisited.contains(neighborVertexIdentity)) {
            context.nexts.put(neighborVertexIdentity, neighborEdgeIdentity);
            context.nexts.put(neighborEdgeIdentity, context.currentRight.getIdentity());
            return computePath(context.previouses, context.nexts, neighborVertexIdentity);
          }
          if (!context.rightVisited.contains(neighborVertexIdentity)) {
            context.nexts.put(neighborVertexIdentity, neighborEdgeIdentity);
            context.nexts.put(neighborEdgeIdentity, context.currentRight.getIdentity());

            nextLevelQueue.offer(v);
            context.rightVisited.add(neighborVertexIdentity);
          }
        }
      }
    }
    context.queueRight = nextLevelQueue;
    return null;
  }

  private static Iterable<Vertex> getNeighborVertices(final Vertex vertex, final Vertex.DIRECTION direction,
      final String[] edgeTypes, final GraphTraversalProvider provider, final CommandContext commandContext) {
    if (provider != null) {
      final int nodeId = provider.getNodeId(vertex.getIdentity());
      if (nodeId >= 0) {
        final int[] neighborIds = provider.getNeighborIds(nodeId, direction, edgeTypes);
        return new CSRVertexIterable(provider, neighborIds);
      }
    }
    if (IncomingEdgeLookup.isNeeded(commandContext, vertex.getDatabase(), direction, edgeTypes)) {
      // The incoming side of a unidirectional edge type comes from the query's lookup (issue #8625)
      final Iterator<Vertex> vertices = IncomingEdgeLookup.getVertices(commandContext, vertex, direction, edgeTypes);
      return () -> vertices;
    }
    return edgeTypes != null ? vertex.getVertices(direction, edgeTypes) : vertex.getVertices(direction);
  }

  private List<RID> computePath(final Map<RID, RID> leftDistances, final Map<RID, RID> rightDistances, final RID neighbor) {
    final List<RID> result = new ArrayList<RID>();

    RID current = neighbor;
    while (current != null) {
      result.addFirst(current);
      current = leftDistances.get(current);
    }

    current = neighbor;
    while (current != null) {
      current = rightDistances.get(current);
      if (current != null) {
        result.add(current);
      }
    }

    return result;
  }
}
