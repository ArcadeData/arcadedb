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

import com.arcadedb.TestHelper;
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for issues #14891 and #14892: how the SQL path functions read their vertex arguments, and what
 * {@code bellmanFord()} answers when a negative-weight cycle is reachable from the source.
 */
class SQLPathFunctionArgumentsTest extends TestHelper {
  private final RID[] chain = new RID[3];

  @Override
  protected void beginTest() {
    database.getSchema().createVertexType("V");
    database.getSchema().createEdgeType("R");
    database.transaction(() -> {
      for (int i = 0; i < chain.length; i++)
        chain[i] = database.command("sql", "CREATE VERTEX V SET id = ?", i).next().getIdentity().get();
      for (int i = 0; i < chain.length - 1; i++)
        database.command("sql", "CREATE EDGE R FROM ? TO ? SET w = 1", chain[i], chain[i + 1]);
    });
  }

  /**
   * Issue #14892: a vertex that arrives as a result row ({@code $current}, the form the documentation shows) is that
   * vertex for every path function, not "must be a vertex record" (and not {@code []} for {@code bellmanFord()}).
   */
  @ParameterizedTest
  @ValueSource(strings = { "dijkstra($current, ?, 'w')", "astar($current, ?, 'w')", "shortestPath($current, ?)",
      "cchShortestPath($current, ?, 'w')", "duanSSSP($current, ?, 'w')", "bellmanFord($current, ?, 'w', 'OUT')" })
  void currentRowIsTheSourceVertex(final String call) {
    assertThat(path("SELECT " + call + " AS p FROM V WHERE id = 0", chain[2])).containsExactly(chain);
  }

  @ParameterizedTest
  @ValueSource(strings = { "dijkstra", "astar", "cchShortestPath", "duanSSSP", "bellmanFord" })
  void rowFromALetAndASubqueryAreVertices(final String function) {
    assertThat(path("SELECT " + function + "($a, ?, 'w', {direction: 'OUT'}) AS p LET $a = first((SELECT FROM V WHERE id = 0))", chain[2]))
        .containsExactly(chain);
    assertThat(path("SELECT " + function + "((SELECT FROM V WHERE id = 0), ?, 'w', {direction: 'OUT'}) AS p", chain[2]))
        .containsExactly(chain);
    assertThat(path("SELECT " + function + "(?, (SELECT FROM V WHERE id = 2), 'w', {direction: 'OUT'}) AS p", chain[0]))
        .containsExactly(chain);
  }

  /**
   * The shared argument reader keeps what each function did with a string before issue #14892: astar(), dijkstra(),
   * cchShortestPath() and duanSSSP() read it as the name of a property of the current record, shortestPath() and
   * bellmanFord() never did and still refuse it.
   */
  @Test
  void aStringIsAPropertyNameOnlyWhereItWasBefore() {
    database.transaction(() -> database.command("sql", "UPDATE V SET target = ? WHERE id = 0", chain[2]));

    for (final String function : new String[] { "dijkstra", "astar", "cchShortestPath", "duanSSSP" })
      assertThat(path("SELECT " + function + "(@this, 'target', 'w', {direction: 'OUT'}) AS p FROM V WHERE id = 0"))
          .containsExactly(chain);

    assertThatThrownBy(() -> path("SELECT shortestPath(@this, 'target') AS p FROM V WHERE id = 0"))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("destinationVertex must be a vertex record");
    assertThatThrownBy(() -> path("SELECT bellmanFord(@this, 'target', 'w', 'OUT') AS p FROM V WHERE id = 0"))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("destinationVertex must be a vertex record");
  }

  /** Issue #14892: {@code bellmanFord()} refused nothing, it answered {@code []} for a null or a non-vertex argument. */
  @Test
  void bellmanFordRefusesANonVertexLikeTheOtherPathFunctions() {
    database.getSchema().createDocumentType("D");
    final RID[] holder = new RID[1];
    database.transaction(() -> holder[0] = database.command("sql", "INSERT INTO D SET x = 1").next().getIdentity().get());
    final RID document = holder[0];

    for (final String function : new String[] { "bellmanFord", "dijkstra" }) {
      assertThatThrownBy(() -> path("SELECT " + function + "(?, ?, 'w', 'OUT') AS p", chain[0], document))
          .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("destinationVertex must be a vertex record");
      assertThatThrownBy(() -> path("SELECT " + function + "(null, ?, 'w', 'OUT') AS p", chain[2]))
          .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("sourceVertex must be a vertex record");
      assertThatThrownBy(() -> path("SELECT " + function + "((SELECT FROM V), ?, 'w', 'OUT') AS p", chain[2]))
          .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Only one sourceVertex is allowed");
    }
  }

  /**
   * Issue #14891: {@code a -1-> b -1-> c -(-3)-> b}, {@code c -1-> d}. The cycle b-c-b weighs -2, so no shortest path to
   * d exists. {@code bellmanFord()} answered {@code []} from a and a finite path from b and c; like
   * {@code algo.bellmanford}, which reports {@code negativeCycle} for every source, it now refuses.
   */
  @Test
  void bellmanFordRefusesANegativeCycleReachableFromTheSource() {
    final RID[] v = negativeCycleGraph();
    for (int source = 0; source < 3; source++) {
      final RID from = v[source];
      assertThatThrownBy(() -> path("SELECT bellmanFord(?, ?, 'w', 'OUT') AS p", from, v[3]))
          .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("negative-weight cycle");
    }
    // the cycle is not reachable from d: d to itself is a plain one-vertex path
    assertThat(path("SELECT bellmanFord(?, ?, 'w', 'OUT') AS p", v[3], v[3])).containsExactly(v[3]);
    // against the edges, the cycle is reachable from d too
    assertThatThrownBy(() -> path("SELECT bellmanFord(?, ?, 'w', 'IN') AS p", v[3], v[0]))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("negative-weight cycle");
  }

  /** Issue #14891: walked both ways a negative edge is a negative cycle of two, which the default direction BOTH does. */
  @Test
  void bellmanFordRefusesANegativeEdgeWalkedBothWays() {
    final RID[] v = negativeCycleGraph();
    assertThatThrownBy(() -> path("SELECT bellmanFord(?, ?, 'w') AS p", v[0], v[3]))
        .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("negative-weight cycle");
  }

  private RID[] negativeCycleGraph() {
    final RID[] v = new RID[4];
    database.transaction(() -> {
      for (int i = 0; i < v.length; i++)
        v[i] = database.command("sql", "CREATE VERTEX V SET id = ?", 10 + i).next().getIdentity().get();
      database.command("sql", "CREATE EDGE R FROM ? TO ? SET w = 1", v[0], v[1]);
      database.command("sql", "CREATE EDGE R FROM ? TO ? SET w = 1", v[1], v[2]);
      database.command("sql", "CREATE EDGE R FROM ? TO ? SET w = -3", v[2], v[1]);
      database.command("sql", "CREATE EDGE R FROM ? TO ? SET w = 1", v[2], v[3]);
    });
    return v;
  }

  private List<RID> path(final String sql, final Object... params) {
    try (final ResultSet rs = database.query("sql", sql, params)) {
      final List<RID> result = new ArrayList<>();
      for (final Object item : rs.next().<List<?>>getProperty("p"))
        result.add(((Identifiable) item).getIdentity());
      return result;
    }
  }
}
