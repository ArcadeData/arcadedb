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
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.WorkGuard;

import java.util.List;
import java.util.stream.IntStream;
import java.util.stream.Stream;

/**
 * Procedure: algo.kcore(relTypes?)
 * <p>
 * Computes the k-core decomposition of the graph using the O(V+E) algorithm by
 * Batagelj &amp; Zaversnik (2003). Each vertex is assigned its <em>core number</em>: the
 * largest k such that it belongs to a subgraph where every vertex has degree ≥ k.
 * </p>
 * <p>
 * Example:
 * <pre>
 * CALL algo.kcore()
 * YIELD node, coreNumber
 * RETURN node.name, coreNumber ORDER BY coreNumber DESC
 * </pre>
 * </p>
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public class AlgoKCore extends AbstractAlgoProcedure {
  public static final String NAME = "algo.kcore";

  @Override
  public String getName() {
    return NAME;
  }

  @Override
  public int getMinArgs() {
    return 0;
  }

  @Override
  public int getMaxArgs() {
    return 1;
  }

  @Override
  public String getDescription() {
    return "Compute k-core decomposition assigning each vertex its core number";
  }

  @Override
  public List<String> getYieldFields() {
    return List.of("node", "coreNumber");
  }

  @Override
  public Stream<Result> execute(final Object[] args, final Result inputRow, final CommandContext context) {
    validateArgs(args);

    final String[] relTypes = extractRelTypes(argOrDefault(args, 0, null), context);

    final Database db = context.getDatabase();
    final WorkGuard guard = newWorkGuard(context);

    final GraphData graph = loadGraph(db, null, relTypes, context);


    final int n = graph.nodeCount;
    if (n == 0)
      return Stream.empty();
    // The core number is defined on the simple undirected graph: a reciprocal or a parallel relationship is one neighbour and a
    // self-loop is none, where the raw BOTH rows list them as extra degree (issue #14776)
    final int[][] adj = graph.adjacency(Vertex.DIRECTION.BOTH, relTypes);
    toSimpleNeighbourSets(adj, guard);

    // Batagelj-Zaversnik O(V+E) k-core algorithm with bucket sort
    final int[] core = new int[n];
    degeneracyOrder(adj, core, graph.memory());

    return IntStream.range(0, n).mapToObj(i -> {
      final ResultInternal r = new ResultInternal();
      r.setProperty("node", graph.getRID(i));
      r.setProperty("coreNumber", core[i]);
      return (Result) r;
    });
  }
}
