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

import com.arcadedb.database.Database;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.WorkGuard;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.stream.IntStream;
import java.util.stream.Stream;

/**
 * Procedure: algo.maxKCut(k, config?)
 *
 * <p>Approximate Maximum k-Cut: partition the graph into k vertex-disjoint subsets to
 * maximise the total weight of edges crossing between partitions. Uses a greedy local-search
 * heuristic with multiple random restarts: each restart randomly assigns all nodes to k
 * partitions and then iteratively moves nodes to the partition that maximises the local
 * cut contribution, until convergence. The best partition found across all restarts is
 * returned.</p>
 *
 * <p>Parameters:
 * <ul>
 *   <li>{@code k} (int, required) – number of partitions (k ≥ 2; clamped to the node count, since a
 *       cut into more parts than there are nodes can only leave the surplus parts empty)</li>
 *   <li>{@code config} (map, optional):
 *     <ul>
 *       <li>{@code maxIterations} (int, default 100, minimum 1) – local-search passes per restart</li>
 *       <li>{@code restarts} (int, default 3, minimum 1) – number of random restarts</li>
 *       <li>{@code weightProperty} (String, default null) – edge weight property name; every weight must be finite
 *           and non-negative, or the call is refused. A cut whose weight is beyond what a double holds is reported as
 *           Infinity</li>
 *       <li>{@code relTypes} (String, default all)</li>
 *       <li>{@code direction} (String, default BOTH)</li>
 *       <li>{@code seed} (long, default -1)</li>
 *     </ul>
 *   </li>
 * </ul>
 * </p>
 *
 * <p>Example:
 * <pre>
 * CALL algo.maxKCut(3, {restarts: 5})
 * YIELD node, community, cutWeight
 * RETURN node.name, community
 * ORDER BY community
 * </pre>
 * </p>
 *
 * <p>{@code restarts} and {@code maxIterations} multiply CPU work with no graph-derived ceiling, so rather
 * than capping them at a guessed maximum the local search honours thread interruption and the
 * {@code arcadedb.command.timeout} deadline, and a long run stays abortable.</p>
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class AlgoMaxKCut extends AbstractAlgoProcedure {
  /** The keys the config map may hold: any other is refused, so a misspelt one cannot fall back to its default (issue #11145). */
  private static final Set<String> CONFIG_KEYS = Set.of("direction", "maxIterations", "relTypes", "restarts", "seed", "weightProperty");

  @Override
  public String getName() {
    return "algo.maxKCut";
  }

  @Override
  public int getMinArgs() {
    return 1;
  }

  @Override
  public int getMaxArgs() {
    return 2;
  }

  @Override
  public String getDescription() {
    return "Approximate Maximum k-Cut: partitions the graph into k vertex-disjoint subsets to maximise inter-partition edge weight via greedy local search with random restarts";
  }

  @Override
  public List<String> getYieldFields() {
    return List.of("node", "community", "cutWeight");
  }

  @Override
  public Stream<Result> execute(final Object[] args, final Result inputRow, final CommandContext context) {
    validateArgs(args);

    final int rawK = args[0] instanceof Number kn ? extractInt(kn, "k") : 2;
    if (rawK < 2)
      throw new IllegalArgumentException(getName() + "(): k must be ≥ 2, got " + rawK);

    final Map<String, Object> config = extractConfig(argOrDefault(args, 1, null), "config", CONFIG_KEYS);
    final int maxIter = config != null && config.get("maxIterations") instanceof Number n ? extractInt(n, "maxIterations", 1) : 100;
    final int restarts = config != null && config.get("restarts") instanceof Number n ? extractInt(n, "restarts", 1) : 3;
    final String weightProperty = configString(config, "weightProperty");
    final long seed = config != null && config.get("seed") instanceof Number n ? n.longValue() : -1L;
    final String[] relTypes = config != null ? extractRelTypes(config.get("relTypes"), context) : null;
    final Vertex.DIRECTION dir = extractDirection(config != null ? config.get("direction") : null, Vertex.DIRECTION.BOTH);

    final Database db = context.getDatabase();
    final GraphData graph = loadGraph(db, null, relTypes, context);

    final int n = graph.nodeCount;
    if (n == 0)
      return Stream.empty();
    // Clamp to the graph size, same as AlgoHierarchicalClustering's numClusters: a cut into more
    // parts than there are nodes can only leave the surplus parts empty, and the per-node gain array
    // (`new double[k]`, allocated once per node per pass per restart) would otherwise be sized off an
    // unclamped k - a multi-GB allocation attempt for e.g. algo.maxKCut(2000000000) on a tiny graph.
    // The floor of 2 keeps the clamp from undercutting the k >= 2 contract validated above: on a
    // single-node graph a bare Math.min would hand the local search k = 1, i.e. a "cut" into one
    // partition, which is not the degenerate-but-valid answer to what the caller asked for.
    final int k = Math.max(2, Math.min(rawK, n));
    final WorkGuard guard = newWorkGuard(context);
    // Neighbours and weights come from a single walk of the same edges (null weightProperty →
    // all weights = 1.0), so weights[i][j] is guaranteed to be the weight of the edge to
    // neighbors[i][j] - see GraphData.weightedAdjacency and issue #6301, which converted the other
    // weighted algorithms off the same hand-rolled parallel array this one used to build.
    final GraphData.WeightedAdjacency weighted = graph.weightedAdjacency(guard, dir, weightProperty, relTypes);
    // a NaN or infinite weight made the gains and the cut NaN or infinite, and the answer then depended on whether a view
    // served the call; a negative one makes a cut below the -1.0 the search starts from (issue #12957)
    if (weightProperty != null)
      requireFiniteNonNegativeWeights(weighted, weightProperty, guard);
    final int[][] adj = weighted.neighbors();
    // Finite weights can still sum to more than a double holds: the gains and the cut, which is summed over both ends of every
    // edge, then became Infinity, so the search could not tell partitions apart and a cut that fits a double was reported as
    // Infinity. The search runs on the weights brought to a scale where no sum overflows, which picks the same partition, and
    // the cut is scaled back: Infinity only when the cut itself is beyond a double (issue #13634).
    final ScaledWeights scaled = weightProperty != null ?
        weightsSummingWithin(weighted.weights(), Double.MAX_VALUE, graph.memory(), guard) :
        new ScaledWeights(weighted.weights(), 1.0);
    final double[][] adjW = scaled.weights();

    final Random rng = seed >= 0 ? new Random(seed) : new Random();
    int[] bestAssign = new int[n];
    double bestCut = -1.0;

    for (int restart = 0; restart < restarts; restart++) {
      // Random initial assignment
      final int[] assign = new int[n];
      for (int i = 0; i < n; i++)
        assign[i] = rng.nextInt(k);

      // Local search: for each node try all k partitions
      for (int pass = 0; pass < maxIter; pass++) {
        guard.check();
        boolean improved = false;
        for (int i = 0; i < n; i++) {
          // A single pass walks the whole graph, so on a large one the checkpoint belongs inside the pass too.
          guard.checkPeriodically(i);
          final int curPart = assign[i];
          // Compute contribution of each partition choice for node i
          final double[] gain = new double[k];
          for (int j = 0; j < adj[i].length; j++) {
            final int nb = adj[i][j];
            final double w = adjW[i][j];
            final int nbPart = assign[nb];
            for (int p = 0; p < k; p++)
              if (p != nbPart)
                gain[p] += w;
          }
          // Find best partition
          int bestPart = curPart;
          double bestGain = gain[curPart];
          for (int p = 0; p < k; p++) {
            if (gain[p] > bestGain) {
              bestGain = gain[p];
              bestPart = p;
            }
          }
          if (bestPart != curPart) {
            assign[i] = bestPart;
            improved = true;
          }
        }
        if (!improved)
          break;
      }

      // Compute total cut weight
      final double cutWeight = computeCutWeight(n, adj, adjW, assign);
      if (cutWeight > bestCut) {
        bestCut = cutWeight;
        bestAssign = Arrays.copyOf(assign, n);
      }
    }

    // dividing by a power of two is exact, so a cut that was never scaled comes back unchanged
    final double finalCut = bestCut / scaled.scale();
    final int[] finalAssign = bestAssign;
    return IntStream.range(0, n).mapToObj(i -> {
      final ResultInternal r = new ResultInternal();
      r.setProperty("node", graph.getRID(i));
      r.setProperty("community", finalAssign[i]);
      r.setProperty("cutWeight", finalCut);
      return (Result) r;
    });
  }

  private static double computeCutWeight(final int n, final int[][] adj, final double[][] adjW,
      final int[] assign) {
    double cut = 0.0;
    for (int i = 0; i < n; i++)
      for (int j = 0; j < adj[i].length; j++)
        if (assign[i] != assign[adj[i][j]])
          cut += adjW[i][j];
    return cut / 2.0; // each edge counted twice in undirected adjacency
  }
}
