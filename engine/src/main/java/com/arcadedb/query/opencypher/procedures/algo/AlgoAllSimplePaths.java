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
package com.arcadedb.query.opencypher.procedures.algo;

import com.arcadedb.database.RID;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.GhostEdgeReporter;
import com.arcadedb.graph.RelationshipPattern;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.traversal.TraversalPath;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.utility.NumberUtils;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

/**
 * Procedure: algo.allSimplePaths(startNode, endNode, relTypesAndDirections, maxDepth, [options])
 * <p>
 * Finds all simple paths (paths without repeated nodes) between two nodes. {@code relTypesAndDirections} is APOC's
 * relationship pattern ({@code 'ROAD>|<RAIL'}, {@code '>'}, a blank one for every relationship, issue #12103).
 * </p>
 * <p>
 * The optional 5th argument is a configuration map. Supported keys:
 * <ul>
 *   <li>{@code skipRelTypes} - a relationship type (string) or list of types to exclude from traversal</li>
 *   <li>{@code skipVertexTypes} - a vertex (node) type (string) or list of types to treat as barriers; as
 *   soon as the traversal reaches a vertex of one of these types the branch is pruned immediately</li>
 * </ul>
 * </p>
 * <p>
 * Example Cypher usage:
 * <pre>
 * MATCH (a:Person {name: 'Alice'}), (b:Person {name: 'Bob'})
 * CALL algo.allSimplePaths(a, b, ['KNOWS','FRIEND'], 5, { skipRelTypes: ['FRIEND'], skipVertexTypes: ['Company'] })
 * YIELD path
 * </pre>
 * </p>
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class AlgoAllSimplePaths extends AbstractAlgoProcedure {
  public static final String NAME = "algo.allsimplepaths";

  /** The keys the options map may hold: any other is refused, so a misspelt one cannot fall back to its default (issue #11145). */
  private static final Set<String> OPTION_KEYS = Set.of("skipRelTypes", "skipVertexTypes");

  @Override
  public String getName() {
    return NAME;
  }

  @Override
  public int getMinArgs() {
    return 4;
  }

  @Override
  public int getMaxArgs() {
    return 5;
  }

  @Override
  public String getDescription() {
    return """
        Find all simple paths (without repeated nodes) between two nodes up to a maximum depth, \
        optionally excluding relationship types via { skipRelTypes: [...] } and/or vertex types via \
        { skipVertexTypes: [...] }\
        """;
  }

  @Override
  public List<String> getYieldFields() {
    return List.of("path");
  }

  @Override
  public Stream<Result> execute(final Object[] args, final Result inputRow, final CommandContext context) {
    validateArgs(args);

    final Vertex startNode = extractVertex(args[0], "startNode");
    final Vertex endNode = extractVertex(args[1], "endNode");
    // APOC's relationship pattern (issue #12103): the types walked outgoing and incoming, null for a direction not walked
    final RelationshipPattern pattern = extractRelationshipPattern(args[2], context);
    final String[] outTypes = pattern.typesFor(Vertex.DIRECTION.OUT);
    final String[] inTypes = pattern.typesFor(Vertex.DIRECTION.IN);
    final int maxDepth = NumberUtils.saturateToInt(requiredNumberArg(args, 3, "maxDepth"));
    final Map<String, Object> options = extractConfig(argOrDefault(args, 4, null), "options", OPTION_KEYS);
    final Set<String> skipRelTypes = extractSkipTypes(options, "skipRelTypes", true, context);
    final Set<String> skipVertexTypes = extractSkipTypes(options, "skipVertexTypes", false, context);

    if (maxDepth < 1)
      throw new IllegalArgumentException(getName() + "(): maxDepth must be at least 1");

    final List<List<Object>> allPaths = new ArrayList<>();
    final List<Object> currentPath = new ArrayList<>();
    final Set<RID> visited = new HashSet<>();

    currentPath.add(startNode);
    visited.add(startNode.getIdentity());

    findPaths(new Walk(endNode, outTypes, inTypes, skipRelTypes, skipVertexTypes, allPaths, context, newWorkGuard(context)), startNode,
        maxDepth, currentPath, visited);

    return allPaths.stream().map(pathElements -> {
      // a TraversalPath, the value every Cypher path is, so the path functions read it (issue #9913)
      final ResultInternal result = new ResultInternal();
      result.setProperty("path", TraversalPath.ofWalk(pathElements));
      return result;
    });
  }

  private Set<String> extractSkipTypes(final Map<String, Object> options, final String optionKey, final boolean edgeTypes,
      final CommandContext context) {
    if (options == null || options.isEmpty())
      return Collections.emptySet();

    final Object value = options.get(optionKey);
    if (value == null)
      return Collections.emptySet();

    // Checked against the schema like relTypes (issue #9769): a misspelt type to skip would otherwise skip nothing
    final String[] types = edgeTypes ? extractRelTypes(value, context) : extractNodeLabels(value, context);
    if (types == null || types.length == 0)
      return Collections.emptySet();

    final Set<String> result = new HashSet<>(types.length);
    Collections.addAll(result, types);
    return result;
  }

  /**
   * What every step of one search shares: the vertex it ends at, the types it walks outgoing and incoming ({@code null} for a
   * direction it does not walk, empty for every type), the types it skips, and where the paths found and the work guard live.
   */
  private record Walk(Vertex target, String[] outTypes, String[] inTypes, Set<String> skipRelTypes, Set<String> skipVertexTypes,
                      List<List<Object>> allPaths, CommandContext context, WorkGuard guard) {
  }

  private void findPaths(final Walk walk, final Vertex current, final int remainingDepth, final List<Object> currentPath,
                         final Set<RID> visited) {
    final String[] outTypes = walk.outTypes();
    final String[] inTypes = walk.inTypes();
    final Set<String> skipRelTypes = walk.skipRelTypes();
    final Set<String> skipVertexTypes = walk.skipVertexTypes();
    final CommandContext context = walk.context();

    // Enumerating simple paths is exponential in the graph: `maxDepth` bounds the LENGTH of a path, not how many
    // of them there are, and a dense graph of even modest depth has more than can be counted. One call expands a
    // vertex, which is more than a flag test costs (issue #6302).
    walk.guard().check();

    if (current.getIdentity().equals(walk.target().getIdentity())) {
      walk.allPaths().add(new ArrayList<>(currentPath));
      return;
    }

    if (remainingDepth <= 0)
      return;

    final Iterable<Edge> edges = outTypes == null ? List.of()
        : outTypes.length > 0 ? current.getEdges(Vertex.DIRECTION.OUT, outTypes)
        : current.getEdges(Vertex.DIRECTION.OUT);

    for (final Edge edge : edges) {
      if (!skipRelTypes.isEmpty() && skipRelTypes.contains(edge.getTypeName()))
        continue;

      try {
        final Vertex neighbor = edge.getInVertex();

        // Early pruning: a barrier vertex type halts the expansion of this branch immediately
        if (!skipVertexTypes.isEmpty() && skipVertexTypes.contains(neighbor.getTypeName()))
          continue;

        final RID neighborId = neighbor.getIdentity();

        if (!visited.contains(neighborId)) {
          visited.add(neighborId);
          currentPath.add(edge);
          currentPath.add(neighbor);

          // try-finally so the path/visited bookkeeping is unwound even if the recursion throws,
          // leaving no dirty state for the rest of this branch.
          try {
            findPaths(walk, neighbor, remainingDepth - 1, currentPath, visited);
          } finally {
            currentPath.remove(currentPath.size() - 1);
            currentPath.remove(currentPath.size() - 1);
            visited.remove(neighborId);
          }
        }
      } catch (final RecordNotFoundException e) {
        // Only the outer edge.get*Vertex() above can land here; the recursion has its own per-edge catches.
        GhostEdgeReporter.reportSkipped(e);
      }
    }

    // the incoming side of a unidirectional edge type is on the other end only (issue #8629)
    final Iterable<Edge> inEdges = inTypes == null ? List.of() : edgesOf(context, current, Vertex.DIRECTION.IN, inTypes);

    for (final Edge edge : inEdges) {
      if (!skipRelTypes.isEmpty() && skipRelTypes.contains(edge.getTypeName()))
        continue;

      try {
        final Vertex neighbor = edge.getOutVertex();

        // Early pruning: a barrier vertex type halts the expansion of this branch immediately
        if (!skipVertexTypes.isEmpty() && skipVertexTypes.contains(neighbor.getTypeName()))
          continue;

        final RID neighborId = neighbor.getIdentity();

        if (!visited.contains(neighborId)) {
          visited.add(neighborId);
          currentPath.add(edge);
          currentPath.add(neighbor);

          // try-finally so the path/visited bookkeeping is unwound even if the recursion throws,
          // leaving no dirty state for the rest of this branch.
          try {
            findPaths(walk, neighbor, remainingDepth - 1, currentPath, visited);
          } finally {
            currentPath.remove(currentPath.size() - 1);
            currentPath.remove(currentPath.size() - 1);
            visited.remove(neighborId);
          }
        }
      } catch (final RecordNotFoundException e) {
        // Only the outer edge.get*Vertex() above can land here; the recursion has its own per-edge catches.
        GhostEdgeReporter.reportSkipped(e);
      }
    }
  }
}
