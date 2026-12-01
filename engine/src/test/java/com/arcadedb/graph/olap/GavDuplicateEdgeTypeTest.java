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
package com.arcadedb.graph.olap;

import com.arcadedb.TestHelper;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * An edge type named twice in one request ({@code -[:E|E]->}, {@code out('E', 'E')}) is one set of edges. The view resolved a request
 * into a set only when one of its types had a sub-type, so a request that repeated a type with none walked the slice twice and
 * answered every edge twice, where the records answer it once.
 */
class GavDuplicateEdgeTypeTest extends TestHelper {

  @Test
  void anEdgeTypeNamedTwiceIsWalkedOnce() throws Exception {
    database.command("sql", "CREATE VERTEX TYPE V").close();
    database.command("sql", "CREATE EDGE TYPE E").close();
    for (int i = 1; i <= 3; i++)
      write("INSERT INTO V SET id = " + i);
    write("CREATE EDGE E FROM (SELECT FROM V WHERE id = 1) TO (SELECT FROM V WHERE id = 2)");
    write("CREATE EDGE E FROM (SELECT FROM V WHERE id = 1) TO (SELECT FROM V WHERE id = 3)");
    write("CREATE EDGE E FROM (SELECT FROM V WHERE id = 2) TO (SELECT FROM V WHERE id = 3)");

    final long onRecords = cypherCount("MATCH (a:V)-[:E|E]->(b) RETURN count(*) AS c");
    final long sqlOnRecords = sqlSize("SELECT out('E', 'E').size() AS c FROM V WHERE id = 1");
    assertThat(onRecords).isEqualTo(3L);
    assertThat(sqlOnRecords).isEqualTo(2L);

    database.command("sql", "CREATE GRAPH ANALYTICAL VIEW G UPDATE MODE SYNCHRONOUS").close();
    final GraphAnalyticalView view = GraphAnalyticalViewRegistry.get(database, "G");
    assertThat(view.awaitReady(30, TimeUnit.SECONDS)).isTrue();

    assertThat(cypherCount("MATCH (a:V)-[:E|E]->(b) RETURN count(*) AS c")).as("Cypher, view ready").isEqualTo(onRecords);
    assertThat(sqlSize("SELECT out('E', 'E').size() AS c FROM V WHERE id = 1")).as("SQL out(), view ready").isEqualTo(sqlOnRecords);
    final int first = view.getNodeId(database.query("sql", "SELECT FROM V WHERE id = 1").next().getVertex().get().getIdentity());
    assertThat(view.getNeighborIds(first, Vertex.DIRECTION.OUT, "E", "E")).hasSize(2);
  }

  private long cypherCount(final String query) {
    try (final ResultSet rs = database.query("opencypher", query)) {
      return ((Number) rs.next().getProperty("c")).longValue();
    }
  }

  private long sqlSize(final String query) {
    try (final ResultSet rs = database.query("sql", query)) {
      return ((Number) rs.next().getProperty("c")).longValue();
    }
  }

  private void write(final String sql) {
    database.begin();
    database.command("sql", sql).close();
    database.commit();
  }
}
