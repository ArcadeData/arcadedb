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
import com.arcadedb.graph.olap.GraphAnalyticalView;
import com.arcadedb.graph.olap.GraphAnalyticalViewRegistry;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@code shortestPath()} searches from both ends, the destination end along the opposite direction. The incoming side of a
 * UNIDIRECTIONAL edge type is not stored, so that end had nothing to expand and the search stopped at once: a path that follows the
 * stored edges of such a type, {@code OUT}, was answered empty, unless a Graph Analytical View covered the type (its reverse index
 * holds the incoming side). A search that reads the incoming side ({@code IN}, {@code BOTH}) over a view answered what the records do
 * not, so the same call answered other rows with and without a view. The function walks what the vertices store from the source
 * only (#8625, pinned by {@code UnidirectionalEdgeTest}): that is what it answers now, with or without a view.
 */
class SQLFunctionShortestPathUnidirectionalTest extends TestHelper {

  @Test
  void aPathOverAUnidirectionalTypeIsFoundAndAViewDoesNotChangeTheAnswer() throws Exception {
    database.command("sql", "CREATE VERTEX TYPE V").close();
    database.command("sql", "CREATE PROPERTY V.name STRING").close();
    database.command("sql", "CREATE EDGE TYPE U UNIDIRECTIONAL").close();
    for (final String name : new String[] { "a", "b", "c", "s", "m", "n", "d" })
      write("INSERT INTO V SET name = '" + name + "'");
    // a -> b -> c, and s -> m <- n -> d: s and d are joined only by walking an edge against its direction
    edge("a", "b");
    edge("b", "c");
    edge("s", "m");
    edge("n", "m");
    edge("n", "d");

    final Map<String, Integer> without = new LinkedHashMap<>();
    for (final String[] q : new String[][] { { "a", "c", "OUT" }, { "c", "a", "IN" }, { "a", "c", "BOTH" }, { "c", "a", "BOTH" },
        { "s", "d", "BOTH" }, { "d", "s", "BOTH" }, { "c", "a", "OUT" }, { "a", "c", "IN" } })
      without.put(String.join(",", q), pathLength(q[0], q[1], q[2], ""));

    assertThat(without.get("a,c,OUT")).as("OUT along the stored edges").isEqualTo(3);
    assertThat(without.get("a,c,BOTH")).as("the stored edges are walked by BOTH too").isEqualTo(3);
    // the function walks what the vertices store, from the source only (#8625): c stores no edge, and the IN side is not stored
    assertThat(without.get("c,a,IN")).isEqualTo(0);
    assertThat(without.get("c,a,BOTH")).isEqualTo(0);
    assertThat(without.get("c,a,OUT")).as("no OUT edges lead from c to a").isEqualTo(0);
    assertThat(pathLength("a", "c", "OUT", ", {maxDepth: 1}")).isEqualTo(0);
    assertThat(pathLength("a", "c", "OUT", ", {maxDepth: 2}")).isEqualTo(3);

    database.command("sql", "CREATE GRAPH ANALYTICAL VIEW G UPDATE MODE SYNCHRONOUS").close();
    final GraphAnalyticalView view = GraphAnalyticalViewRegistry.get(database, "G");
    assertThat(view.awaitReady(30, TimeUnit.SECONDS)).isTrue();

    for (final Map.Entry<String, Integer> e : without.entrySet()) {
      final String[] q = e.getKey().split(",");
      assertThat(pathLength(q[0], q[1], q[2], "")).as("%s with a view", e.getKey()).isEqualTo(e.getValue());
    }
  }

  private int pathLength(final String from, final String to, final String direction, final String options) {
    try (final ResultSet rs = database.query("sql", "SELECT shortestPath((SELECT FROM V WHERE name = '" + from + "'), (SELECT FROM V WHERE name = '"
        + to + "'), '" + direction + "', 'U'" + options + ").size() AS l")) {
      return ((Number) rs.next().getProperty("l")).intValue();
    }
  }

  private void edge(final String from, final String to) {
    write("CREATE EDGE U FROM (SELECT FROM V WHERE name = '" + from + "') TO (SELECT FROM V WHERE name = '" + to + "')");
  }

  private void write(final String sql) {
    database.begin();
    database.command("sql", sql).close();
    database.commit();
  }
}
