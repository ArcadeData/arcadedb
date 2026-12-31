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
package com.arcadedb.query.opencypher;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.graph.olap.GraphAnalyticalView;
import com.arcadedb.graph.olap.GraphAnalyticalViewRegistry;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A relationship type repeated in a type list ({@code -[:R|R]->}) names the type once: over a Graph Analytical View the hop used
 * to read the type's slice once per repetition, so every neighbour came out twice (issue #14111).
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class CypherGAVRepeatedEdgeTypeTest {
  private static final String DB_PATH = "./target/databases/gav-repeated-edge-type";

  private Database database;

  @BeforeEach
  void setUp() {
    final DatabaseFactory factory = new DatabaseFactory(DB_PATH);
    if (factory.exists())
      factory.open().drop();
    database = factory.create();
    database.command("sql", "CREATE VERTEX TYPE A");
    database.command("sql", "CREATE VERTEX TYPE B");
    database.command("sql", "CREATE EDGE TYPE R");
    database.command("sql", "CREATE EDGE TYPE S");
    database.transaction(() -> {
      database.command("opencypher", "CREATE (a:A {id: 1})-[:R]->(:B {id: 2})");
      database.command("opencypher", "MATCH (a:A {id: 1}) CREATE (a)-[:R]->(:B {id: 3}), (a)-[:S]->(:B {id: 4})");
    });
  }

  @AfterEach
  void tearDown() {
    if (database != null && database.isOpen())
      database.drop();
  }

  @Test
  void repeatedTypeAnswersEachNeighbourOnceWithAView() {
    final List<Long> before = ids("MATCH (a:A)-[:R|R]->(b) RETURN b.id AS b ORDER BY b");
    final List<Long> beforeMixed = ids("MATCH (a:A)-[:R|S|S]->(b) RETURN b.id AS b ORDER BY b");
    assertThat(before).containsExactly(2L, 3L);
    assertThat(beforeMixed).containsExactly(2L, 3L, 4L);

    database.command("sql", "CREATE GRAPH ANALYTICAL VIEW v VERTEX TYPES (A, B) EDGE TYPES (R, S) PROPERTIES (id) UPDATE MODE OFF");
    final GraphAnalyticalView view = GraphAnalyticalViewRegistry.get(database, "v");
    assertThat(view.awaitReady(60, TimeUnit.SECONDS)).isTrue();

    assertThat(ids("MATCH (a:A)-[:R|R]->(b) RETURN b.id AS b ORDER BY b")).containsExactly(2L, 3L);
    assertThat(ids("MATCH (a:A)-[:R|S|S]->(b) RETURN b.id AS b ORDER BY b")).containsExactly(2L, 3L, 4L);
    try (final ResultSet rs = database.query("opencypher", "MATCH (a:A)-[:R|R]->(b) RETURN count(b) AS c")) {
      assertThat(((Number) rs.next().getProperty("c")).longValue()).isEqualTo(2L);
    }
  }

  @Test
  void resolveEdgeTypesDropsRepetitions() {
    database.command("sql", "CREATE GRAPH ANALYTICAL VIEW v VERTEX TYPES (A, B) EDGE TYPES (R, S) PROPERTIES (id) UPDATE MODE OFF");
    final GraphAnalyticalView view = GraphAnalyticalViewRegistry.get(database, "v");
    assertThat(view.awaitReady(60, TimeUnit.SECONDS)).isTrue();

    assertThat(view.resolveEdgeTypes("R", "R")).containsExactly("R");
    assertThat(view.resolveEdgeTypes("R", "S", "R")).containsExactly("R", "S");
    // the array itself when nothing repeats and nothing expands
    final String[] distinct = { "R", "S" };
    assertThat(view.resolveEdgeTypes(distinct)).isSameAs(distinct);
  }

  private List<Long> ids(final String query) {
    final List<Long> ids = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query)) {
      while (rs.hasNext())
        ids.add(((Number) rs.next().getProperty("b")).longValue());
    }
    return ids;
  }
}
