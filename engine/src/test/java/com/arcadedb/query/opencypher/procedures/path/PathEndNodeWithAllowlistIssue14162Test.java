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
package com.arcadedb.query.opencypher.procedures.path;

import com.arcadedb.TestHelper;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.traversal.TraversalPath;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.StringJoiner;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14162: a node that matches the end-node entry ({@code >X}) of a {@code labelFilter} is an answer and the walk goes on past it
 * whatever the allowlist ({@code +Y}, or a bare label) says, as in APOC. The walk used to stop at an end node the allowlist did not name.
 * Every expected answer is what APOC 5.26.34 returns on the same graph.
 * <pre>
 *   (1:X)-&gt;(2:X)-&gt;(3:X)-&gt;(4:Y)-&gt;(5:X)-&gt;(6:Z)
 * </pre>
 */
class PathEndNodeWithAllowlistIssue14162Test extends TestHelper {
  private static final String START = "MATCH (s:X {id: 1}) ";

  @Override
  protected void beginTest() {
    database.transaction(() -> database.command("opencypher", """
        CREATE (n1:X {id: 1}), (n2:X {id: 2}), (n3:X {id: 3}), (n4:Y {id: 4}), (n5:X {id: 5}), (n6:Z {id: 6}),
               (n1)-[:R]->(n2), (n2)-[:R]->(n3), (n3)-[:R]->(n4), (n4)-[:R]->(n5), (n5)-[:R]->(n6)
        """).close());
  }

  @Test
  void anEndNodeTheAllowlistDoesNotNameIsWalkedPast() {
    for (final String filter : new String[] { "+Y|>X", "Y|>X", ">X|+Y", ">X|Y" })
      assertThat(expandConfig(filter, 1, 5)).as(filter).containsExactlyInAnyOrder("1,2", "1,2,3", "1,2,3,4,5");
    for (final String filter : new String[] { "+Z|>X", ">X|Z" })
      assertThat(expandConfig(filter, 1, 5)).as(filter).containsExactlyInAnyOrder("1,2", "1,2,3");
  }

  @Test
  void theMinimumLevelStillCountsFromTheStart() {
    assertThat(expandConfig("+Y|>X", 2, 4)).containsExactlyInAnyOrder("1,2,3", "1,2,3,4,5");
  }

  @Test
  void aTerminationAndADenylistBesideThem() {
    assertThat(expandConfig("+Y|>X|/Z", 1, 5)).containsExactlyInAnyOrder("1,2", "1,2,3", "1,2,3,4,5", "1,2,3,4,5,6");
    assertThat(expandConfig("+Y|>X|-Z", 1, 5)).containsExactlyInAnyOrder("1,2", "1,2,3", "1,2,3,4,5");
  }

  @Test
  void theOtherProceduresAgree() {
    assertThat(paths("CALL apoc.path.expand(s, 'R>', '>X|Y', 1, 4) YIELD path RETURN path")).containsExactlyInAnyOrder("1,2", "1,2,3", "1,2,3,4,5");
    assertThat(paths("CALL apoc.path.spanningTree(s, {labelFilter: '+Y|>X', minLevel: 1, maxLevel: 5}) YIELD path RETURN path"))
        .containsExactlyInAnyOrder("1,2", "1,2,3", "1,2,3,4,5");
    assertThat(ids("CALL apoc.path.subgraphNodes(s, {labelFilter: '>X|Y', minLevel: 1, maxLevel: 4}) YIELD node RETURN node"))
        .containsExactlyInAnyOrder("2", "3", "5");
  }

  @Test
  void theFiltersThatAlreadyAgreedStillDo() {
    assertThat(expandConfig(">X", 1, 5)).containsExactlyInAnyOrder("1,2", "1,2,3", "1,2,3,4,5");
    assertThat(expandConfig("+X|>X", 1, 5)).containsExactlyInAnyOrder("1,2", "1,2,3");
    assertThat(expandConfig("+X|>Y", 1, 5)).containsExactlyInAnyOrder("1,2,3,4");
  }

  private List<String> expandConfig(final String labelFilter, final int minLevel, final int maxLevel) {
    return paths("CALL apoc.path.expandConfig(s, {labelFilter: '" + labelFilter + "', minLevel: " + minLevel + ", maxLevel: " + maxLevel
        + "}) YIELD path RETURN path");
  }

  private List<String> paths(final String call) {
    final List<String> paths = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", START + call)) {
      while (rs.hasNext()) {
        final TraversalPath path = rs.next().getProperty("path");
        final StringJoiner ids = new StringJoiner(",");
        for (final Vertex node : path.getVertices())
          ids.add(String.valueOf(node.getInteger("id")));
        paths.add(ids.toString());
      }
    }
    return paths;
  }

  private List<String> ids(final String call) {
    final List<String> ids = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", START + call)) {
      while (rs.hasNext())
        ids.add(String.valueOf(((Vertex) rs.next().getProperty("node")).getInteger("id")));
    }
    return ids;
  }
}
