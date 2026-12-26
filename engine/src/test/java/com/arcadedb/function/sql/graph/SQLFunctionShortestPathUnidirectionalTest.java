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
import com.arcadedb.database.Document;
import com.arcadedb.database.Identifiable;
import com.arcadedb.graph.Vertex;
import com.arcadedb.graph.olap.GraphAnalyticalView;
import com.arcadedb.graph.olap.GraphAnalyticalViewRegistry;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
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

  /**
   * With a regular type next to a unidirectional one and no type named, both ends of the search kept expanding, but the destination
   * end could not see the unidirectional hop into the destination, so the ends met on the longer path made of regular edges only:
   * a valid path, longer than the shortest one, answered with no sign of it.
   */
  @Test
  void theShortestPathEndingWithAUnidirectionalHopIsAnsweredWhenNoTypeIsNamed() throws Exception {
    database.command("sql", "CREATE VERTEX TYPE V").close();
    database.command("sql", "CREATE PROPERTY V.name STRING").close();
    database.command("sql", "CREATE EDGE TYPE A").close();
    database.command("sql", "CREATE EDGE TYPE U UNIDIRECTIONAL").close();
    for (final String name : new String[] { "s", "x", "y", "z", "d" })
      write("INSERT INTO V SET name = '" + name + "'");
    // s -A-> x -U-> d is the shortest path, s -A-> y -A-> z -A-> d is one hop longer
    edge("A", "s", "x");
    edge("U", "x", "d");
    edge("A", "s", "y");
    edge("A", "y", "z");
    edge("A", "z", "d");

    assertThat(path("s", "d", "'OUT'")).as("no type named: every type is asked for").containsExactly("s", "x", "d");
    assertThat(path("s", "d", "'OUT', ['A', 'U']")).containsExactly("s", "x", "d");
    assertThat(path("s", "d", "{direction: 'OUT'}")).containsExactly("s", "x", "d");
    assertThat(path("s", "d", "'OUT', 'A'")).as("only the regular type").containsExactly("s", "y", "z", "d");

    database.command("sql", "CREATE GRAPH ANALYTICAL VIEW G UPDATE MODE SYNCHRONOUS").close();
    assertThat(GraphAnalyticalViewRegistry.get(database, "G").awaitReady(30, TimeUnit.SECONDS)).isTrue();

    assertThat(path("s", "d", "'OUT'")).as("with a view").containsExactly("s", "x", "d");
    assertThat(path("s", "d", "'OUT', ['A', 'U']")).as("with a view").containsExactly("s", "x", "d");
  }

  /** The search that also returns the edges ({edge: true}) never uses a view, and walked from both ends as well. */
  @Test
  void theEdgesOfAPathOverAUnidirectionalTypeAreAnswered() {
    database.command("sql", "CREATE VERTEX TYPE V").close();
    database.command("sql", "CREATE PROPERTY V.name STRING").close();
    database.command("sql", "CREATE EDGE TYPE U UNIDIRECTIONAL").close();
    for (final String name : new String[] { "a", "b", "c" })
      write("INSERT INTO V SET name = '" + name + "'");
    edge("a", "b");
    edge("b", "c");

    final List<String> out = path("a", "c", "'OUT', 'U', {edge: true}");
    assertThat(out).hasSize(5);
    assertThat(out.get(0)).isEqualTo("a");
    assertThat(out.get(1)).isEqualTo("U");
    assertThat(out.get(2)).isEqualTo("b");
    assertThat(out.get(3)).isEqualTo("U");
    assertThat(out.get(4)).isEqualTo("c");
    assertThat(path("a", "c", "'BOTH', 'U', {edge: true}")).hasSize(5);
    assertThat(path("c", "a", "'IN', 'U', {edge: true}")).as("the IN side is not stored").isEmpty();
    assertThat(path("a", "c", "'OUT', 'U', {edge: true, maxDepth: 1}")).isEmpty();
  }

  /**
   * s -> m and d -> m: the destination end used to complete the path through the edge d stores, which the walk from the source
   * cannot follow (m does not store its incoming side). The function walks what the vertices store from the source only (#8625), so
   * there is no path from s, and none with a view either.
   */
  @Test
  void bothDoesNotCompleteAPathFromTheDestinationEnd() throws Exception {
    database.command("sql", "CREATE VERTEX TYPE V").close();
    database.command("sql", "CREATE PROPERTY V.name STRING").close();
    database.command("sql", "CREATE EDGE TYPE U UNIDIRECTIONAL").close();
    for (final String name : new String[] { "s", "m", "d" })
      write("INSERT INTO V SET name = '" + name + "'");
    edge("s", "m");
    edge("d", "m");

    assertThat(path("s", "m", "'BOTH', 'U'")).containsExactly("s", "m");
    assertThat(path("s", "d", "'BOTH', 'U'")).isEmpty();
    assertThat(path("d", "s", "'BOTH', 'U'")).isEmpty();

    database.command("sql", "CREATE GRAPH ANALYTICAL VIEW G UPDATE MODE SYNCHRONOUS").close();
    assertThat(GraphAnalyticalViewRegistry.get(database, "G").awaitReady(30, TimeUnit.SECONDS)).isTrue();

    assertThat(path("s", "d", "'BOTH', 'U'")).as("with a view").isEmpty();
    assertThat(path("d", "s", "'BOTH', 'U'")).as("with a view").isEmpty();
  }

  /** The path as the names of its vertices, and the type names of its edges when it carries them. */
  private List<String> path(final String from, final String to, final String arguments) {
    try (final ResultSet rs = database.query("sql", "SELECT shortestPath((SELECT FROM V WHERE name = '" + from + "'), (SELECT FROM V WHERE name = '"
        + to + "'), " + arguments + ") AS p")) {
      final List<String> names = new ArrayList<>();
      for (final Object rid : (List<?>) rs.next().getProperty("p")) {
        final Document record = ((Identifiable) rid).asDocument();
        names.add(record instanceof Vertex ? record.getString("name") : record.getTypeName());
      }
      return names;
    }
  }

  private void edge(final String type, final String from, final String to) {
    write("CREATE EDGE " + type + " FROM (SELECT FROM V WHERE name = '" + from + "') TO (SELECT FROM V WHERE name = '" + to + "')");
  }

  private int pathLength(final String from, final String to, final String direction, final String options) {
    try (final ResultSet rs = database.query("sql", "SELECT shortestPath((SELECT FROM V WHERE name = '" + from + "'), (SELECT FROM V WHERE name = '"
        + to + "'), '" + direction + "', 'U'" + options + ").size() AS l")) {
      return ((Number) rs.next().getProperty("l")).intValue();
    }
  }

  private void edge(final String from, final String to) {
    edge("U", from, to);
  }

  private void write(final String sql) {
    database.begin();
    database.command("sql", sql).close();
    database.commit();
  }
}
