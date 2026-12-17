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

import com.arcadedb.TestHelper;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

/**
 * The core number and the rich-club coefficient are defined on the simple undirected graph: {@code algo.kcore} and {@code algo.richClub} must not read
 * the raw {@code BOTH} adjacency, which lists a neighbour once per relationship and per direction and a self-loop twice (a reciprocal pair had core
 * number 2 and a rich-club coefficient of 2.0). Every case runs with and without a Graph Analytical View.
 */
class AlgoKCoreRichClubSimpleGraphTest extends TestHelper {

  /** Triangle 0,1,2 plus 3 -> 0, where 0 <-> 1 is reciprocal, 1 -> 2 is doubled and 2 and 3 have a self-loop. */
  private static final int[][] MIXED = { { 0, 1 }, { 1, 0 }, { 1, 2 }, { 1, 2 }, { 0, 2 }, { 3, 0 }, { 3, 3 }, { 2, 2 } };

  @Override
  protected void beginTest() {
    database.transaction(() -> {
      database.getSchema().createVertexType("P");
      database.getSchema().createEdgeType("K");
    });
  }

  // Regression: #14776, #14777
  @Test
  void aReciprocalPairHasCoreNumberOne() {
    graph(2, new int[][] { { 0, 1 }, { 1, 0 } });
    withAndWithoutView(() -> assertThat(cores()).containsExactly(1, 1));
  }

  // Regression: #14776, #14777
  @Test
  void parallelRelationshipsAreOneNeighbour() {
    graph(2, new int[][] { { 0, 1 }, { 0, 1 }, { 0, 1 } });
    withAndWithoutView(() -> assertThat(cores()).containsExactly(1, 1));
  }

  // Regression: #14776, #14777
  @Test
  void aSelfLoopIsNoNeighbour() {
    graph(1, new int[][] { { 0, 0 } });
    withAndWithoutView(() -> assertThat(cores()).containsExactly(0));
  }

  // Regression: #14776, #14777
  @Test
  void kcoreOfAMultigraphIsTheCoreOfItsSimpleGraph() {
    graph(4, MIXED);
    withAndWithoutView(() -> assertThat(cores()).containsExactly(2, 2, 2, 1));
  }

  // Regression: #14776, #14777
  @Test
  void richClubOfAReciprocalPairIsOne() {
    graph(2, new int[][] { { 0, 1 }, { 1, 0 } });
    withAndWithoutView(() -> {
      final List<double[]> rows = richClub(0);
      assertThat(rows).hasSize(2);
      assertRow(rows.get(0), 0, 2, 1, 1.0);
      assertRow(rows.get(1), 1, 0, 0, 0.0);
    });
  }

  // Regression: #14776, #14777
  @Test
  void parallelRelationshipsDoNotRaiseTheDegreeAboveTheThreshold() {
    // a -> b twice and b -> a: both nodes have one neighbour, below the default minDegree 2, so there is no row (was 3.0)
    graph(2, new int[][] { { 0, 1 }, { 0, 1 }, { 1, 0 } });
    withAndWithoutView(() -> assertThat(richClub(-1)).isEmpty());
  }

  // Regression: #14776, #14777
  @Test
  void richClubOfAMultigraphIsTheRichClubOfItsSimpleGraph() {
    // simple degrees 3, 2, 2, 1; edges 0-1, 1-2, 0-2, 0-3
    graph(4, MIXED);
    withAndWithoutView(() -> {
      final List<double[]> rows = richClub(0);
      assertThat(rows).hasSize(4);
      assertRow(rows.get(0), 0, 4, 4, 2.0 * 4 / 12);
      assertRow(rows.get(1), 1, 3, 3, 1.0);
      assertRow(rows.get(2), 2, 1, 0, 0.0);
      assertRow(rows.get(3), 3, 0, 0, 0.0);
    });
  }

  private void graph(final int nodes, final int[][] edges) {
    database.transaction(() -> {
      final List<MutableVertex> vertices = new ArrayList<>();
      for (int i = 0; i < nodes; i++)
        vertices.add(database.newVertex("P").set("id", i).save());
      for (final int[] e : edges)
        vertices.get(e[0]).newEdge("K", vertices.get(e[1])).save();
    });
  }

  private void withAndWithoutView(final Runnable check) {
    check.run();
    database.command("sql", "CREATE GRAPH ANALYTICAL VIEW gv VERTEX TYPES (P) EDGE TYPES (K) UPDATE MODE OFF").close();
    try {
      check.run();
    } finally {
      database.command("sql", "DROP GRAPH ANALYTICAL VIEW gv").close();
    }
  }

  /** The core numbers, by node id. */
  private List<Integer> cores() {
    final Map<Integer, Integer> byId = new HashMap<>();
    try (final ResultSet rs = database.query("opencypher", "CALL algo.kcore() YIELD node, coreNumber RETURN node.id AS id, coreNumber")) {
      while (rs.hasNext()) {
        final Result r = rs.next();
        byId.put(((Number) r.getProperty("id")).intValue(), ((Number) r.getProperty("coreNumber")).intValue());
      }
    }
    final List<Integer> cores = new ArrayList<>();
    for (int i = 0; i < byId.size(); i++)
      cores.add(byId.get(i));
    return cores;
  }

  /** The rows as {degree, nodeCount, edgeCount, coefficient}, by degree; a negative minDegree uses the default. */
  private List<double[]> richClub(final int minDegree) {
    final String call = minDegree < 0 ? "algo.richClub()" : "algo.richClub(null, " + minDegree + ")";
    final List<double[]> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher",
        "CALL " + call + " YIELD degree, richClubCoefficient, nodeCount, edgeCount RETURN * ORDER BY degree")) {
      while (rs.hasNext()) {
        final Result r = rs.next();
        rows.add(new double[] { ((Number) r.getProperty("degree")).doubleValue(), ((Number) r.getProperty("nodeCount")).doubleValue(),
            ((Number) r.getProperty("edgeCount")).doubleValue(), ((Number) r.getProperty("richClubCoefficient")).doubleValue() });
      }
    }
    return rows;
  }

  private static void assertRow(final double[] row, final int degree, final int nodeCount, final int edgeCount, final double coefficient) {
    assertThat(row[0]).isEqualTo(degree);
    assertThat(row[1]).isEqualTo(nodeCount);
    assertThat(row[2]).isEqualTo(edgeCount);
    assertThat(row[3]).isCloseTo(coefficient, within(1e-9));
  }
}
