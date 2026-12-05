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
import com.arcadedb.database.Record;
import com.arcadedb.exception.CommandSQLParsingException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.EdgeWeight;
import com.arcadedb.graph.GhostEdgeReporter;
import com.arcadedb.graph.GraphTraversalProvider;
import com.arcadedb.graph.GraphTraversalProviderRegistry;
import com.arcadedb.graph.IncomingEdgeLookup;
import com.arcadedb.graph.NodeEdgeWeights;
import com.arcadedb.graph.RelationshipPattern;
import com.arcadedb.graph.Vertex;
import com.arcadedb.function.sql.FunctionOptions;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.MultiValue;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.utility.FileUtils;

import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedList;
import java.util.Locale;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Set;

/**
 * A*'s algorithm describes how to find the cheapest path from one node to another node in a directed weighted graph with husrestic
 * function.
 * <p>
 * The first parameter is source record. The second parameter is destination record. The third parameter is a name of property that
 * represents 'weight' and fourth parameter represents the map of options.
 * <p>
 * The weight follows {@link EdgeWeight}: an edge without a numeric weight weighs 1, and an edge whose weight is negative,
 * NaN or infinite is not walked (issue #9443).
 * <p>
 * {@code maxDepth} is the number of edges a returned path may have (issue #10527), as it is for {@code shortestPath()}: the answer
 * is the cheapest path of at most that many edges, or an empty list when there is none. A path is returned only when it ends at the
 * destination, so {@code emptyIfMaxDepth}, which used to choose between an empty list and the path to wherever the search stood when
 * it ran out of bound, is accepted and no longer changes the answer.
 *
 * @author Saeed Tabrizi (saeed a_t  nowcando.com)
 */
public class SQLFunctionAstar extends SQLFunctionHeuristicPathFinderAbstract {
  public static final String NAME = "astar";

  // NO EDGE TYPE NAMED: EVERY TYPE. SHARED, AS THE OLTP EXPANSION ASKS FOR IT ONCE PER NODE
  private static final String[] ANY_EDGE_TYPE = new String[0];

  private static final Set<String> OPTIONS = Set.of(PARAM_DIRECTION, PARAM_EDGE_TYPE_NAMES, PARAM_VERTEX_AXIS_NAMES,
      PARAM_PARALLEL, PARAM_MAX_DEPTH, PARAM_EMPTY_IF_MAX_DEPTH, PARAM_TIE_BREAKER, PARAM_D_FACTOR, PARAM_HEURISTIC_FORMULA,
      PARAM_CUSTOM_HEURISTIC_FORMULA);

  private String paramWeightFieldName = "weight";
  // The weight of an edge without the weight property: APOC's defaultWeight when a Cypher caller sets one (issue #12103)
  private double missingWeight        = EdgeWeight.MISSING;
  // A relationship pattern whose alternatives mix directions ('KNOWS>|<LIKES'), which direction + edgeTypeNames cannot say, and
  // the types it follows outgoing and incoming (null: none, empty: every type), worked out once and not per expanded vertex
  private RelationshipPattern relationshipPattern;
  private String[]            patternOutTypes;
  private String[]            patternInTypes;
  // The number of edges between the source and the vertex whose estimate is being asked for: the "depth" a heuristic receives
  private long   currentDepth         = 0;

  /**
   * One way of reaching a vertex: what it cost, how many edges it took, and the label it was reached from. The search settles
   * labels, not vertices (issue #10527): under a bound on the edges, the cheapest way to a vertex and the shortest way to it are two
   * answers, and the dearer one can be the only one that leaves room for the rest of the path.
   */
  private record Label(Vertex vertex, double cost, double estimate, int edges, Label parent, long sequence) {
  }

  public SQLFunctionAstar() {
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

  public LinkedList<RID> execute(final Object self, final Identifiable currentRecord, final Object currentResult,
      final Object[] params, final CommandContext ctx) {
    context = ctx;
    final SQLFunctionAstar astar = this;

    final Document record = currentRecord != null ? (Document) currentRecord.getRecord() : null;

    Object source = params[0];
    if (MultiValue.isMultiValue(source)) {
      if (MultiValue.getSize(source) > 1)
        throw new IllegalArgumentException("Only one sourceVertex is allowed");
      source = MultiValue.getFirstValue(source);
      if (source instanceof Result && ((Result) source).isElement()) {
        source = ((Result) source).getElement().get();
      }
    }

    if (record != null && source instanceof String)
      source = record.get((String) source);

    if (source instanceof Identifiable) {
      final Document elem = (Document) ((Identifiable) source).getRecord();
      if (!(elem instanceof Vertex))
        throw new IllegalArgumentException("The sourceVertex must be a vertex record");

      paramSourceVertex = (Vertex) elem;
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

    if (record != null && dest instanceof String)
      dest = record.get((String) dest);

    if (dest instanceof Identifiable identifiable) {
      final Document elem = (Document) identifiable.getRecord();
      if (!(elem instanceof Vertex vertex)) {
        throw new IllegalArgumentException("The destinationVertex must be a vertex record");
      }
      paramDestinationVertex = vertex;
    } else {
      throw new IllegalArgumentException("The destinationVertex must be a vertex record");
    }

    paramWeightFieldName = FileUtils.getStringContent(params[2]);

    if (params.length > 3) {
      bindAdditionalParams(params[3], astar);
    }
    ctx.setVariable("getNeighbors", 0);
    if (paramSourceVertex == null || paramDestinationVertex == null) {
      return new LinkedList<>();
    }
    return internalExecute(ctx, ctx.getDatabase());

  }

  private LinkedList<RID> internalExecute(final CommandContext ctx, final Database graph) {

    final Vertex start = paramSourceVertex;
    final Vertex goal = paramDestinationVertex;

    // Neither maxDepth (defaults to Long.MAX_VALUE) nor graph exhaustion is a bound the caller controls, so
    // arcadedb.command.timeout has to be consulted from inside this loop like every other graph-driven
    // algorithm (issue #6459) - astar()/dijkstra() previously had no timeout/interrupt check at all.
    final WorkGuard guard = WorkGuard.forCommand(ctx, NAME + "()");

    // One call can run on an instance a previous call used
    route.clear();

    // maxDepth is the number of EDGES a returned path may have, as for shortestPath() (issues #10439, #10527). It used to be read
    // against the number of vertices the loop had polled, which on a graph that branches says nothing about how deep the vertex at
    // hand is: the destination was refused when polled past the count (dijkstra), and a path ending anywhere else was answered
    // (astar). A path is returned only when it runs from the source to the destination, whatever emptyIfMaxDepth says.
    if (paramMaxDepth < 0)
      return getPath();
    final boolean bounded = paramMaxDepth < Long.MAX_VALUE;
    final int maxEdges = (int) Math.min(paramMaxDepth, Integer.MAX_VALUE);

    final PriorityQueue<Label> open = new PriorityQueue<>(
        Comparator.comparingDouble(Label::estimate).thenComparingLong(Label::sequence));
    // The fewest edges among the labels already expanded at a vertex. Labels leave the queue in order of estimate, so a later label
    // at the same vertex costs no less: it is dominated by an expanded one unless it has fewer edges, and without a bound the edges
    // never matter, so the first one expanded settles the vertex
    final Map<Vertex, Integer> expanded = new HashMap<>();
    // The cheapest label pushed so far to each vertex, so a way that is neither cheaper nor shorter is not queued at all
    final Map<Vertex, Label> cheapest = new HashMap<>();
    long sequence = 0;

    // The cost of going from start to start is zero. For the first node, the estimate is completely heuristic.
    currentDepth = 0;
    final Label first = new Label(start, 0.0, getHeuristicCost(start, null, goal, ctx), 0, null, sequence++);
    open.add(first);
    cheapest.put(start, first);

    while (!open.isEmpty()) {
      guard.check();

      final Label current = open.poll();
      final Vertex vertex = current.vertex();

      // Checked before the bound: the destination reached in exactly maxDepth edges is an answer, not a refusal
      if (vertex.getIdentity().equals(goal.getIdentity())) {
        for (Label label = current; label != null; label = label.parent())
          route.add(0, label.vertex());
        return getPath();
      }

      final Integer settled = expanded.get(vertex);
      if (settled != null && (!bounded || settled <= current.edges()))
        continue;
      expanded.put(vertex, current.edges());

      if (current.edges() >= maxEdges)
        continue;

      final int edges = current.edges() + 1;
      // Try CSR + edge property columns first for O(1) neighbor + weight access
      final Map<Vertex, Double> neighborWeights = getNeighborWeightsCSR(vertex, ctx);
      for (final Map.Entry<Vertex, Double> entry : neighborWeights.entrySet()) {
        final Vertex neighbor = entry.getKey();
        // Ignore the neighbor which is already evaluated.
        final Integer neighborSettled = expanded.get(neighbor);
        if (neighborSettled != null && (!bounded || neighborSettled <= edges))
          continue;
        // The distance from start to a neighbor
        final double cost = current.cost() + entry.getValue();
        final Label best = cheapest.get(neighbor);
        if (best != null && cost >= best.cost() && (!bounded || edges >= best.edges()))
          continue;

        currentDepth = edges;
        final Label label = new Label(neighbor, cost, cost + getHeuristicCost(neighbor, vertex, goal, ctx), edges, current, sequence++);
        open.add(label);
        if (best == null || cost < best.cost() || cost == best.cost() && edges < best.edges())
          cheapest.put(neighbor, label);
      }
    }

    return getPath();
  }

  private Vertex getNeighbor(final Vertex current, final Edge neighborEdge, final Database graph) {
    if (neighborEdge.getOut().equals(current.getIdentity())) {
      return toVertex(neighborEdge.getIn());
    }
    return toVertex(neighborEdge.getOut());
  }

  private Vertex toVertex(Identifiable outVertex) {
    if (outVertex == null)
      return null;

    if (!(outVertex instanceof Record))
      outVertex = outVertex.getRecord();

    return (Vertex) outVertex;
  }

  protected Set<Edge> getNeighborEdges(final Vertex node) {
    context.incrementVariable("getNeighbors");

    final Set<Edge> neighbors = new HashSet<Edge>();
    if (node != null) {
      for (final Edge v : node.getEdges(paramDirection, paramEdgeTypeNames)) {
        if (v != null)
          neighbors.add(v);
      }
    }
    return neighbors;
  }

  /**
   * Returns neighbor vertices with their edge weights using CSR + edge property columns when available.
   * Falls back to OLTP edge traversal when GAV doesn't have edge properties or doesn't cover the node.
   */
  protected Map<Vertex, Double> getNeighborWeightsCSR(final Vertex node, final CommandContext ctx) {
    final Map<Vertex, Double> result = new HashMap<>();
    if (node == null)
      return result;

    // Pinned for the statement: the id, the weighted neighbours and their records come from one snapshot, and so does every node
    // the search expands (issue #10415)
    final GraphTraversalProvider provider = relationshipPattern == null ?
        GraphTraversalProviderRegistry.findProvider(ctx, paramEdgeTypeNames) :
        null;
    if (provider != null) {
      final int nodeId = provider.getNodeId(node.getIdentity());
      // edgeWeightsOf() answers null unless the provider can serve THIS property for EVERY type in play, and it
      // is the only thing that pairs a CSR edge with its own weight correctly. Assembling the neighbourhood here
      // got it wrong twice over (issue #6301): the neighbour list is merged and sorted across types while the
      // values are served per type, and a BOTH lookup has no adjacency slice at all, so it found no value for
      // any edge and quietly priced the whole neighbourhood at the old 0 default - free.
      final NodeEdgeWeights edges = nodeId >= 0 ?
          provider.edgeWeightsOf(nodeId, paramDirection, paramWeightFieldName, missingWeight, paramEdgeTypeNames) :
          null;
      if (edges != null) {
        final int[] neighborIds = edges.neighbors();
        final double[] weights = edges.weights();
        for (int i = 0; i < neighborIds.length; i++) {
          // A negative weight breaks the invariant A* settles vertices by, so the edge is not walked (issue #9443)
          if (!EdgeWeight.isWalkable(weights[i]))
            continue;
          final RID neighborRid = provider.getRID(neighborIds[i]);
          if (neighborRid == null)
            continue;
          try {
            // merge-on-MINIMUM, not put: ArcadeDB is a multigraph, so the same ordered pair of vertices can be
            // joined by several edges of the same type, each with its own weight, and the CSR adjacency lists one
            // entry per EDGE. A plain put() kept whichever edge the iteration reached last, which priced the
            // neighbour by creation order and let the search return a genuinely more expensive path while calling
            // it the shortest one (issue #8031). Among parallel edges only the cheapest can appear in an optimal
            // path, so collapsing on the minimum loses nothing this algorithm could have used.
            result.merge(neighborRid.asVertex(), weights[i], Math::min);
          } catch (final Exception e) {
            // deleted vertex - skip
          }
        }
        return result;
      }
    }

    // OLTP fallback. A path search asks about the graph, not about what a vertex stores: the incoming side of a
    // unidirectional edge type comes from the edges that end in the node, as the view above answers it (issue #8629)
    if (relationshipPattern == null)
      addNeighbors(node, ctx, paramDirection, paramEdgeTypeNames != null ? paramEdgeTypeNames : ANY_EDGE_TYPE, result);
    else {
      if (patternOutTypes != null)
        addNeighbors(node, ctx, Vertex.DIRECTION.OUT, patternOutTypes, result);
      if (patternInTypes != null)
        addNeighbors(node, ctx, Vertex.DIRECTION.IN, patternInTypes, result);
    }
    return result;
  }

  private void addNeighbors(final Vertex node, final CommandContext ctx, final Vertex.DIRECTION direction, final String[] types,
      final Map<Vertex, Double> result) {
    for (final Iterator<Edge> edges = IncomingEdgeLookup.getEdges(ctx, node, direction, types); edges.hasNext(); ) {
      final Edge edge = edges.next();
      try {
        final double weight = getDistance(edge);
        if (!EdgeWeight.isWalkable(weight))
          continue;
        final Vertex neighbor = getNeighbor(node, edge, ctx.getDatabase());
        if (neighbor != null)
          // Same multigraph reduction as the CSR arm above (issue #8031).
          result.merge(neighbor, weight, Math::min);
      } catch (final RecordNotFoundException e) {
        GhostEdgeReporter.reportSkipped(e);
      }
    }
  }

  /**
   * Walks only the relationships an APOC relationship pattern follows ({@code 'KNOWS>|<LIKES'}: KNOWS outgoing, LIKES incoming),
   * for the Cypher {@code algo.*} path finders (issue #12103). A pattern whose alternatives share one direction is said with the
   * {@code direction} and {@code edgeTypeNames} options instead, which keep the graph analytical view's fast path.
   * <p>
   * Like every other field of this function, it is state of the call: the instance has to be one the call owns (the
   * {@code algo.*} procedures create a new one each time), never one shared between concurrent calls.
   */
  public SQLFunctionAstar setRelationshipPattern(final RelationshipPattern pattern) {
    this.relationshipPattern = pattern;
    this.patternOutTypes = pattern != null ? pattern.typesFor(Vertex.DIRECTION.OUT) : null;
    this.patternInTypes = pattern != null ? pattern.typesFor(Vertex.DIRECTION.IN) : null;
    return this;
  }

  /**
   * The weight of an edge without the weight property, {@link EdgeWeight#MISSING} unless set (APOC's {@code defaultWeight}).
   * State of the call, as {@link #setRelationshipPattern} is.
   */
  public SQLFunctionAstar setMissingWeight(final double weight) {
    this.missingWeight = weight;
    return this;
  }

  private void bindAdditionalParams(final Object additionalParams, final SQLFunctionAstar astar) {
    if (additionalParams == null)
      return;

    final Map<?, ?> rawMap;
    if (additionalParams instanceof Map<?, ?> map)
      rawMap = map;
    else if (additionalParams instanceof Identifiable identifiable)
      rawMap = ((Document) identifiable.getRecord()).toMap();
    else
      return;

    final FunctionOptions opts = new FunctionOptions(NAME, rawMap, OPTIONS);

    if (opts.containsKey(PARAM_EDGE_TYPE_NAMES))
      astar.paramEdgeTypeNames = stringArray(opts.get(PARAM_EDGE_TYPE_NAMES));
    if (opts.containsKey(PARAM_VERTEX_AXIS_NAMES))
      astar.paramVertexAxisNames = stringArray(opts.get(PARAM_VERTEX_AXIS_NAMES));

    // A null option is no option, as it is for every other one (FunctionOptions answers the default for it)
    if (opts.get(PARAM_DIRECTION) != null) {
      final Object raw = opts.get(PARAM_DIRECTION);
      if (raw instanceof Vertex.DIRECTION direction)
        astar.paramDirection = direction;
      else
        astar.paramDirection = Vertex.DIRECTION.valueOf(raw.toString().toUpperCase(Locale.ENGLISH));
    }

    astar.paramParallel = opts.getBoolean(PARAM_PARALLEL, astar.paramParallel);
    astar.paramMaxDepth = opts.getNonNegativeLong(PARAM_MAX_DEPTH, astar.paramMaxDepth);
    astar.paramEmptyIfMaxDepth = opts.getBoolean(PARAM_EMPTY_IF_MAX_DEPTH, astar.paramEmptyIfMaxDepth);
    astar.paramTieBreaker = opts.getBoolean(PARAM_TIE_BREAKER, astar.paramTieBreaker);
    astar.paramDFactor = opts.getDouble(PARAM_D_FACTOR, astar.paramDFactor);

    final boolean formulaGiven = opts.get(PARAM_HEURISTIC_FORMULA) != null;
    if (formulaGiven) {
      final Object raw = opts.get(PARAM_HEURISTIC_FORMULA);
      if (raw instanceof SQLHeuristicFormula formula)
        astar.paramHeuristicFormula = formula;
      else
        astar.paramHeuristicFormula = SQLHeuristicFormula.valueOf(raw.toString().toUpperCase(Locale.ENGLISH));
    }

    // The option the syntax advertises is now applied instead of being read into a field nothing consulted (issue
    // #6414). Supplying it selects CUSTOM, so a caller does not have to write the formula name twice; naming a
    // different formula alongside it is a contradiction rather than a precedence question, and says so.
    if (opts.containsKey(PARAM_CUSTOM_HEURISTIC_FORMULA)) {
      if (formulaGiven && astar.paramHeuristicFormula != SQLHeuristicFormula.CUSTOM)
        throw new CommandSQLParsingException(
            "Options '" + PARAM_HEURISTIC_FORMULA + "' (" + astar.paramHeuristicFormula + ") and '"
                + PARAM_CUSTOM_HEURISTIC_FORMULA + "' conflict for function '" + NAME
                + "': a custom formula replaces the built-in one, so name only one of them");

      astar.bindCustomHeuristicFunction(opts.getString(PARAM_CUSTOM_HEURISTIC_FORMULA, null), context);
    } else if (astar.paramHeuristicFormula == SQLHeuristicFormula.CUSTOM)
      throw new CommandSQLParsingException(
          "Option '" + PARAM_HEURISTIC_FORMULA + "' of function '" + NAME + "' is CUSTOM but no '"
              + PARAM_CUSTOM_HEURISTIC_FORMULA + "' was given to name the function to call");
  }

  public String getSyntax() {
    return "astar(<sourceVertex>, <destinationVertex>, <weightEdgeFieldName>, [<options>]) \n // options  : {direction:\"OUT\",edgeTypeNames:[] , vertexAxisNames:[] , parallel : false , tieBreaker:true,maxDepth:99999,dFactor:1.0,heuristicFormula:'MANHATTAN',customHeuristicFormula:'custom_Function_Name_here'  }"
        + "\n // customHeuristicFormula names a SQL function called as fn(currentVertex, parentVertex, targetVertex, sourceVertex, depth, dFactor) and returning h(n) as a number";
  }

  @Override
  public Object getResult() {
    return getPath();
  }

  /**
   * The weight of the CHEAPEST edge from {@code node} to {@code target}, not of the first one adjacency happens to
   * list.
   * <p>
   * The mirror image of the neighbourhood assembly in {@link #getNeighborWeightsCSR}: on a multigraph several
   * edges may join the same pair, and this used to {@code break} on the first match, so the distance it reported
   * depended on the order the edges were created in (issue #8031). Every candidate is now weighed and the minimum
   * kept, which is the only one an optimal path can use.
   * <p>
   * The edge-type filter travels with it, which it did not before (PR #8093 review): the neighbourhood assembly
   * restricts itself to {@code paramEdgeTypeNames} and this did not, so with an {@code edgeTypeNames} option in
   * play the heuristic could price a step off an edge of a type the search is forbidden to walk. The empty array
   * the option defaults to means "every type", which is how every other call site here already reads it.
   * <p>
   * {@link Double#POSITIVE_INFINITY} when no walkable edge joins the two (issue #9443): pricing a missing or
   * unwalkable step at the missing-weight default would make it look like a hop the search could take.
   */
  @Override
  protected double getDistance(final Vertex node, final Vertex parent, final Vertex target) {
    double cheapest = Double.POSITIVE_INFINITY;
    for (final Edge next : node.getEdges(paramDirection, paramEdgeTypeNames)) {
      try {
        if (next.getOut().equals(target.getIdentity()) || next.getIn().equals(target.getIdentity())) {
          // getDistance(Edge), the same extraction the neighbourhood assembly uses, so an edge with no weight
          // property costs the same here rather than being priced by a second, drifting copy of the rule.
          final double weight = getDistance(next);
          if (EdgeWeight.isWalkable(weight) && weight < cheapest)
            cheapest = weight;
        }
      } catch (final RecordNotFoundException rnf) {
        GhostEdgeReporter.reportSkipped(rnf);
      }
    }

    return cheapest;
  }

  /**
   * The weight of {@code edge} by the rule every weighted path finder shares, {@link EdgeWeight#of(Object)}, except that an
   * edge without a numeric weight weighs {@link #setMissingWeight the missing weight}, which is {@link EdgeWeight#MISSING}
   * unless a caller set one. The graph analytical view's weight columns say the same, so a search answers alike with and
   * without a view.
   */
  protected double getDistance(final Edge edge) {
    return edge != null && edge.get(paramWeightFieldName) instanceof Number weight ? EdgeWeight.of(weight) : missingWeight;
  }

  @Override
  public boolean aggregateResults() {
    return false;
  }

  @Override
  protected double getHeuristicCost(final Vertex node, Vertex parent, final Vertex target, final CommandContext ctx) {
    double hresult = 0.0;

    // Ahead of every axis test on purpose: a custom formula owns h(n) outright, so it applies whether or not the
    // caller also declared vertex axes, and no tie-breaker is layered on top of its answer.
    if (paramHeuristicFormula == SQLHeuristicFormula.CUSTOM)
      return getCustomHeuristicCost(node, parent, target, currentDepth, ctx);

    if (paramVertexAxisNames.length == 0) {
      return hresult;
    } else if (paramVertexAxisNames.length == 1) {
      final double n = doubleOrDefault(node.get(paramVertexAxisNames[0]), 0.0);
      final double g = doubleOrDefault(target.get(paramVertexAxisNames[0]), 0.0);
      hresult = getSimpleHeuristicCost(n, g, paramDFactor);
    } else if (paramVertexAxisNames.length == 2) {
      final double sx = doubleOrDefault(paramSourceVertex.get(paramVertexAxisNames[0]), 0);
      final double sy = doubleOrDefault(paramSourceVertex.get(paramVertexAxisNames[1]), 0);
      final double nx = doubleOrDefault(node.get(paramVertexAxisNames[0]), 0);
      final double ny = doubleOrDefault(node.get(paramVertexAxisNames[1]), 0);
      final double gx = doubleOrDefault(target.get(paramVertexAxisNames[0]), 0);
      final double gy = doubleOrDefault(target.get(paramVertexAxisNames[1]), 0);

      switch (paramHeuristicFormula) {
      case MANHATTAN:
        hresult = getManhattanHeuristicCost(nx, ny, gx, gy, paramDFactor);
        break;
      case MAXAXIS:
        hresult = getMaxAxisHeuristicCost(nx, ny, gx, gy, paramDFactor);
        break;
      case DIAGONAL:
        hresult = getDiagonalHeuristicCost(nx, ny, gx, gy, paramDFactor);
        break;
      case EUCLIDEAN:
        hresult = getEuclideanHeuristicCost(nx, ny, gx, gy, paramDFactor);
        break;
      case EUCLIDEANNOSQR:
        hresult = getEuclideanNoSQRHeuristicCost(nx, ny, gx, gy, paramDFactor);
        break;
      }
      if (paramTieBreaker) {
        hresult = getTieBreakingHeuristicCost(nx, ny, sx, sy, gx, gy, hresult);
      }

    } else {
      final Map<String, Double> sList = new HashMap<String, Double>();
      final Map<String, Double> cList = new HashMap<String, Double>();
      final Map<String, Double> pList = new HashMap<String, Double>();
      final Map<String, Double> gList = new HashMap<String, Double>();
      parent = parent == null ? node : parent;
      for (int i = 0; i < paramVertexAxisNames.length; i++) {
        final Double s = doubleOrDefault(paramSourceVertex.get(paramVertexAxisNames[i]), 0);
        final Double c = doubleOrDefault(node.get(paramVertexAxisNames[i]), 0);
        final Double g = doubleOrDefault(target.get(paramVertexAxisNames[i]), 0);
        final Double p = doubleOrDefault(parent.get(paramVertexAxisNames[i]), 0);
        if (s != null)
          sList.put(paramVertexAxisNames[i], s);
        if (c != null)
          // THE CURRENT NODE'S OWN COORDINATE, NOT THE SOURCE'S: cList IS THE POSITION EVERY HEURISTIC BELOW MEASURES
          // FROM, AND FILLING IT WITH s MADE h(n) CONSTANT OVER THE WHOLE SEARCH (ISSUE #6385).
          cList.put(paramVertexAxisNames[i], c);
        if (g != null)
          gList.put(paramVertexAxisNames[i], g);
        if (p != null)
          pList.put(paramVertexAxisNames[i], p);
      }
      switch (paramHeuristicFormula) {
      case MANHATTAN:
        hresult = getManhattanHeuristicCost(paramVertexAxisNames, sList, cList, pList, gList, currentDepth, paramDFactor);
        break;
      case MAXAXIS:
        hresult = getMaxAxisHeuristicCost(paramVertexAxisNames, sList, cList, pList, gList, currentDepth, paramDFactor);
        break;
      case DIAGONAL:
        hresult = getDiagonalHeuristicCost(paramVertexAxisNames, sList, cList, pList, gList, currentDepth, paramDFactor);
        break;
      case EUCLIDEAN:
        hresult = getEuclideanHeuristicCost(paramVertexAxisNames, sList, cList, pList, gList, currentDepth, paramDFactor);
        break;
      case EUCLIDEANNOSQR:
        hresult = getEuclideanNoSQRHeuristicCost(paramVertexAxisNames, sList, cList, pList, gList, currentDepth, paramDFactor);
        break;
      }
      if (paramTieBreaker) {
        hresult = getTieBreakingHeuristicCost(paramVertexAxisNames, sList, cList, pList, gList, currentDepth, hresult);
      }

    }

    return hresult;

  }

  @Override
  protected boolean isVariableEdgeWeight() {
    return true;
  }

}
