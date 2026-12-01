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
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #14097: the relationships of a quantified path pattern whose inner relationship has no variable were not on the row, so a later
 * group or hop of the same MATCH clause could walk one of them again. Neo4j 5.26 answers every count below; naming the inner
 * relationship, which puts its edges on the row, already gave the same answer on ArcadeDB.
 */
class CypherQuantifiedPathPatternAnonymousRelationshipIssue14097Test {
  private Database database;

  @BeforeEach
  void setUp() {
    final DatabaseFactory factory = new DatabaseFactory("./target/databases/cypher-qpp-anonymous-relationship-14097");
    if (factory.exists())
      factory.open().drop();
    database = factory.create();
    database.getSchema().createVertexType("N");
    database.getSchema().createEdgeType("R");
    database.getSchema().createEdgeType("S");
    database.getSchema().createEdgeType("T");
  }

  @AfterEach
  void tearDown() {
    if (database != null) {
      database.drop();
      database = null;
    }
  }

  private void oneEdge() {
    database.transaction(() -> database.command("opencypher", "CREATE (:N {id: 0})-[:R]->(:N {id: 1})"));
  }

  /** Five vertices with loops, parallel relationships and a 2-cycle: the graph the counts below were taken from Neo4j 5.26 on. */
  private void denseGraph() {
    database.transaction(() -> {
      database.command("opencypher", "CREATE (:N {id: 0}), (:N {id: 1}), (:N {id: 2}), (:N {id: 3}), (:N {id: 4})");
      final String[] types = { "R", "R", "R", "S", "R", "S", "R", "T", "R", "S", "S" };
      final int[][] ends = { { 0, 1 }, { 1, 0 }, { 1, 1 }, { 1, 2 }, { 0, 1 }, { 2, 3 }, { 3, 0 }, { 3, 3 }, { 2, 2 }, { 3, 2 }, { 0, 0 } };
      for (int i = 0; i < ends.length; i++)
        database.command("opencypher",
            "MATCH (a:N {id: " + ends[i][0] + "}), (b:N {id: " + ends[i][1] + "}) CREATE (a)-[:" + types[i] + " {w: " + i + "}]->(b)");
    });
  }

  @Test
  void aSecondGroupCannotWalkTheEdgeTheFirstOneUsed() {
    oneEdge();

    // the only relationship goes a to b in the first group, and could only come back in the second: Neo4j answers none
    assertThat(count("MATCH (a:N {id: 0}) ((x)-[:R]-(y)){1} (b) ((u)-[:R]-(v)){1} (c) RETURN count(*) AS n")).isZero();
    assertThat(count("MATCH (a:N {id: 0}) ((x)-[:R]-(y)){1} (b) ((u)-[r2:R]-(v)){1} (c) RETURN count(*) AS n")).isZero();
    assertThat(count("MATCH (a:N {id: 0}) ((x)-[r1:R]-(y)){1} (b) ((u)-[:R]-(v)){1} (c) RETURN count(*) AS n")).isZero();
    assertThat(count("MATCH p = (a:N {id: 0}) ((x)-[:R]-(y)){1} (b) ((u)-[:R]-(v)){1} (c) RETURN count(*) AS n")).isZero();
    assertThat(count("MATCH (a:N {id: 0}) ((x)-[:R]-(y)){1} (b), (b) ((u)-[:R]-(v)){1} (c) RETURN count(*) AS n")).isZero();
  }

  @Test
  void aHopAfterTheGroupCannotWalkTheEdgeTheGroupUsed() {
    oneEdge();

    assertThat(count("MATCH (a:N {id: 0}) ((x)-[:R]-(y)){1} (b)-[:R]-(c) RETURN count(*) AS n")).isZero();
    assertThat(count("MATCH (a:N {id: 0}) ((x)-[:R]-(y)){1} (b)-[s:R]-(c) RETURN count(*) AS n")).isZero();
    assertThat(count("MATCH (a:N {id: 0}) ((x)-[:R]-(y)){1} (b), (b)-[:R]-(c) RETURN count(*) AS n")).isZero();
    assertThat(count("MATCH (b)-[:R]-(c), (a:N {id: 0}) ((x)-[:R]-(y)){1} (b) RETURN count(*) AS n")).isZero();
    assertThat(count("MATCH p = (a:N {id: 0}) ((x)-[:R]-(y)){1} (b)-[:R]-(c) RETURN count(*) AS n")).isZero();
  }

  @Test
  void aSelfLoopIsOneRelationshipForBothGroups() {
    database.transaction(() -> database.command("opencypher", "CREATE (a:N {id: 0})-[:R]->(a)"));

    assertThat(count("MATCH (a:N) ((x)-[:R]->(y)){1} (b) ((u)-[:R]->(v)){1} (c) RETURN count(*) AS n")).isZero();
    assertThat(count("MATCH (a:N) ((x)-[:R]->(y)){1} (b)-[:R]->(c) RETURN count(*) AS n")).isZero();
  }

  /** The same walks in separate MATCH clauses share nothing, an OPTIONAL MATCH answers its null row, and a hop before the group keeps working. */
  @Test
  void theScopeIsTheClauseAndTheHopsBeforeTheGroupStillCount() {
    oneEdge();

    assertThat(count("MATCH (a:N {id: 0}) ((x)-[:R]-(y)){1} (b) MATCH (b) ((u)-[:R]-(v)){1} (c) RETURN count(*) AS n")).isEqualTo(1L);
    assertThat(count("MATCH (a:N {id: 0}) ((x)-[:R]-(y)){1} (b) MATCH (b)-[:R]-(c) RETURN count(*) AS n")).isEqualTo(1L);
    assertThat(count("MATCH (a:N {id: 0})-[:R]-(b) ((u)-[:R]-(v)){1} (c) RETURN count(*) AS n")).isZero();

    final List<Result> optional = rows(
        "MATCH (a:N {id: 0}) OPTIONAL MATCH (a) ((x)-[:R]-(y)){1} (b) ((u)-[:R]-(v)){1} (c) RETURN a.id AS a, c.id AS c");
    assertThat(optional).hasSize(1);
    assertThat(((Number) optional.getFirst().getProperty("a")).longValue()).isZero();
    assertThat((Object) optional.getFirst().getProperty("c")).isNull();
  }

  /** The counts Neo4j 5.26 gives on the dense graph; the group with its relationship named is the unchanged reference. */
  @Test
  void anAnonymousGroupCountsAsTheNamedOneOnADenseGraph() {
    denseGraph();

    assertThat(count("MATCH (a {id: 0}) ((x)-[r1:R]->(y)){1,2} (b) ((u)-[:R]->(v)){1,2} (c) RETURN count(*) AS n")).isEqualTo(16L);
    assertThat(count("MATCH (a {id: 0}) ((x)-[:R]->(y)){1,2} (b) ((u)-[:R]->(v)){1,2} (c) RETURN count(*) AS n")).isEqualTo(16L);
    assertThat(count("MATCH (a {id: 0}) ((x)-[:R]->(y)){1,2} (b) ((u)-[r2:R]->(v)){1,2} (c) RETURN count(*) AS n")).isEqualTo(16L);
    assertThat(count("MATCH (a {id: 0}) ((x)-[:R]->(y)){1,2} (b)-[:R]->(c) RETURN count(*) AS n")).isEqualTo(8L);
    assertThat(count("MATCH (a {id: 0}) ((x)-[:R]->(y)){1,2} (b)-[s:R]->(c) RETURN count(*) AS n")).isEqualTo(8L);
    assertThat(count("MATCH (a {id: 0}) ((x)-[:R]-(y)){1,2} (b) ((u)-[:R]-(v)){1,2} (c) RETURN count(*) AS n")).isEqualTo(63L);
    assertThat(count("MATCH (a {id: 0}) ((x)-[:R|S]-(y)){1,2} (b) ((u)-[:S]->(v)){1,2} (c) RETURN count(*) AS n")).isEqualTo(35L);
    assertThat(count("MATCH (a {id: 0}) ((x)-->(y)){1,2} (b) ((u)-->(v)){1,2} (c) RETURN count(*) AS n")).isEqualTo(76L);
    assertThat(count("MATCH p = (a {id: 0}) ((x)-[:R]->(y)){1,2} (b) ((u)-[:R]->(v)){1,2} (c) RETURN count(DISTINCT p) AS n")).isEqualTo(12L);
  }

  /** The bookkeeping is not a variable of the query: no column of a RETURN * names it, with the group bound or not. */
  @Test
  void theBookkeepingIsNotAVariableOfTheQuery() {
    database.transaction(() -> database.command("opencypher", "CREATE (:N {id: 0})-[:R]->(:N {id: 1})-[:R]->(:N {id: 2})"));

    final List<Result> star = rows("MATCH (a:N {id: 0}) ((x)-[:R]->(y)){1} (b) ((u)-[:R]->(v)){1} (c) RETURN *");
    assertThat(star).hasSize(1);
    assertThat(star.getFirst().getPropertyNames()).containsExactlyInAnyOrder("a", "x", "y", "b", "u", "v", "c");

    final List<Result> withStar = rows("MATCH (a:N {id: 0}) ((x)-[:R]->(y)){1} (b)-[:R]->(c) WITH * RETURN *");
    assertThat(withStar).hasSize(1);
    assertThat(withStar.getFirst().getPropertyNames()).containsExactlyInAnyOrder("a", "x", "y", "b", "c");

    final List<Result> group = rows("MATCH (a:N {id: 0}) ((x)-[:R]->(y)){1} (b) RETURN *");
    assertThat(group).hasSize(1);
    assertThat(group.getFirst().getPropertyNames()).containsExactlyInAnyOrder("a", "x", "y", "b");
  }

  private long count(final String query) {
    final List<Result> rows = rows(query);
    assertThat(rows).hasSize(1);
    return ((Number) rows.getFirst().getProperty("n")).longValue();
  }

  private List<Result> rows(final String query) {
    final List<Result> rows = new ArrayList<>();
    try (final ResultSet resultSet = database.query("opencypher", query)) {
      while (resultSet.hasNext())
        rows.add(resultSet.next());
    }
    return rows;
  }
}
