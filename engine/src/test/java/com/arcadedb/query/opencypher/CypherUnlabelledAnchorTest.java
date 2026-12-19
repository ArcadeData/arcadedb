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

import com.arcadedb.TestHelper;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.sql.executor.QueryStatistics;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The rows of patterns whose nodes have no label or no name (#15730), written out by hand so that they hold whatever plan runs
 * the statement.
 * <p>
 * The graph: {@code 1:A, 2:A, 3:B (extends A), 4:C, 5:C}, with {@code 1-R->2, 2-R->4, 4-R->3, 3-R->3}, a light {@code 2-R->3}, and
 * {@code 1-U->4} of a unidirectional type. Vertex 5 has no relationship and no {@code uuid}.
 */
class CypherUnlabelledAnchorTest extends TestHelper {

  private void createSchema() {
    database.command("sql", "CREATE VERTEX TYPE A");
    database.command("sql", "CREATE VERTEX TYPE B EXTENDS A");
    database.command("sql", "CREATE VERTEX TYPE C");
    database.command("sql", "CREATE VERTEX TYPE X");
    database.command("sql", "CREATE EDGE TYPE R");
    database.command("sql", "CREATE EDGE TYPE U UNIDIRECTIONAL");
    for (final String type : new String[] { "A", "C" }) {
      database.command("sql", "CREATE PROPERTY " + type + ".uuid STRING");
      database.command("sql", "CREATE INDEX ON " + type + " (uuid) NOTUNIQUE");
    }
  }

  private void createGraph() {
    createSchema();
    database.transaction(() -> {
      final MutableVertex v1 = database.newVertex("A").set("id", 1, "uuid", "u1").save();
      final MutableVertex v2 = database.newVertex("A").set("id", 2, "uuid", "u2").save();
      final MutableVertex v3 = database.newVertex("B").set("id", 3, "uuid", "u3").save();
      final MutableVertex v4 = database.newVertex("C").set("id", 4, "uuid", "u1").save();
      database.newVertex("C").set("id", 5).save();
      v1.newEdge("R", v2).set("w", 1).save();
      v2.newEdge("R", v4).set("w", 2).save();
      v4.newEdge("R", v3).set("w", 3).save();
      v3.newEdge("R", v3).set("w", 4).save();
      v2.newLightEdge("R", v3);
      v1.newEdge("U", v4).save();
    });
  }

  static Stream<Arguments> reads() {
    return Stream.of(//
        Arguments.of("MATCH (n) RETURN n.id", List.of("1", "2", "3", "4", "5")),//
        Arguments.of("MATCH (n) WHERE n.id >= 3 RETURN n.id", List.of("3", "4", "5")),//
        Arguments.of("MATCH (n) WHERE n:A RETURN n.id", List.of("1", "2", "3")),//
        Arguments.of("MATCH (n {uuid: 'u1'}) RETURN n.id", List.of("1", "4")),//
        Arguments.of("MATCH (n) WHERE n.uuid IN ['u2', 'u3'] RETURN n.id", List.of("2", "3")),//
        Arguments.of("MATCH ()-[r]->() RETURN type(r)", List.of("R", "R", "R", "R", "R", "U")),//
        Arguments.of("MATCH (a)-[r]->(b) RETURN a.id, type(r), b.id", List.of("1-R-2", "2-R-4", "4-R-3", "3-R-3", "2-R-3", "1-U-4")),//
        Arguments.of("MATCH (a)-[r]-(b) RETURN a.id, b.id",
            List.of("1-2", "2-1", "2-4", "4-2", "4-3", "3-4", "2-3", "3-2", "1-4", "4-1", "3-3")),//
        Arguments.of("MATCH (a)-[:U]->(b) RETURN a.id, b.id", List.of("1-4")),//
        Arguments.of("MATCH (a)<-[:U]-(b) RETURN a.id, b.id", List.of("4-1")),//
        Arguments.of("MATCH (a)-[:R]->(b)-[:R]->(c) RETURN a.id, b.id, c.id", List.of("1-2-4", "1-2-3", "2-4-3", "4-3-3", "2-3-3")),//
        Arguments.of("MATCH (a)<-[:R]-(b)<-[:R]-(c) RETURN c.id, b.id, a.id", List.of("1-2-4", "1-2-3", "2-4-3", "4-3-3", "2-3-3")),//
        Arguments.of("MATCH (:A)-[:R]->(:C) RETURN 1 AS x", List.of("1")),//
        Arguments.of("MATCH (), () RETURN count(*) AS c", List.of("25")),//
        Arguments.of("MATCH (a:A)-[:R]->(b) RETURN a.id, b.id", List.of("1-2", "2-4", "3-3", "2-3")),//
        Arguments.of("MATCH (a:A)-[:R*1..3]->(b) RETURN b.id", List.of("2", "4", "4", "3", "3", "3", "3", "3", "3", "3", "3")),//
        Arguments.of("MATCH (a)-[:R*1..2]->(b) RETURN DISTINCT b.id", List.of("2", "3", "4")),//
        Arguments.of("MATCH (a:A)-[:R*1..3]->(b) RETURN count(DISTINCT b) AS c", List.of("3")),//
        Arguments.of("MATCH (a)-[:R*0..1]->(b) RETURN a.id, b.id",
            List.of("1-1", "2-2", "3-3", "4-4", "5-5", "1-2", "2-4", "4-3", "3-3", "2-3")),//
        Arguments.of("MATCH (a), (b) WHERE a.uuid = b.uuid RETURN a.id, b.id", List.of("1-1", "1-4", "4-1", "4-4", "2-2", "3-3")),//
        Arguments.of("MATCH (a:C) MATCH (b) RETURN a.id, b.id",
            List.of("4-1", "4-2", "4-3", "4-4", "4-5", "5-1", "5-2", "5-3", "5-4", "5-5")),//
        Arguments.of("MATCH (n) WHERE false RETURN n", List.of()),//
        Arguments.of("MATCH ()-[:R]->() WHERE false RETURN 1 AS x", List.of()));
  }

  @ParameterizedTest
  @MethodSource("reads")
  void readsAnswerTheRowsOfTheGraph(final String query, final List<String> expected) {
    createGraph();
    assertThat(rows(query)).as(query).containsExactlyInAnyOrderElementsOf(expected);
  }

  @Test
  void aGraphWithNothingInItAnswersNoRow() {
    // no vertex type at all, then types with no vertex
    for (final boolean withTypes : new boolean[] { false, true }) {
      if (withTypes)
        createSchema();
      for (final String query : new String[] { "MATCH (n) RETURN n", "MATCH ()-[r]->() RETURN r", "MATCH (a), (b) RETURN a, b" })
        assertThat(rows(query)).as(query).isEmpty();
      assertThat(rows("MATCH (n) RETURN count(n) AS c")).containsExactly("0");
    }
  }

  /** The statement reads the graph as it was before its own writes: what it creates is never matched, and it ends. */
  @Test
  void createsOverEveryNodeMatchOnlyTheNodesThereWere() {
    createGraph();
    assertThat(write("MATCH (n) CREATE (:X)").getNodesCreated()).isEqualTo(5);
    assertThat(rows("MATCH (n:X) RETURN count(n) AS c")).containsExactly("5");
  }

  @Test
  void aProductOfEveryNodeConnectsEachPairOnce() {
    createGraph();
    assertThat(write("MATCH (a), (b) CREATE (a)-[:R {made: true}]->(b)").getRelationshipsCreated()).isEqualTo(25);
    assertThat(rows("MATCH (:A)-[r:R]->() WHERE r.made RETURN count(r) AS c")).containsExactly("15");
    assertThat(rows("MATCH (:C)-[r:R]->() WHERE r.made RETURN count(r) AS c")).containsExactly("10");
  }

  @Test
  void everyNodeIsDeletedOnce() {
    createGraph();
    assertThat(write("MATCH (n) DETACH DELETE n").getNodesDeleted()).isEqualTo(5);
    assertThat(rows("MATCH (n) RETURN n")).isEmpty();
    assertThat(database.countType("R", true)).isZero();
    assertThat(database.countType("U", true)).isZero();
  }

  @Test
  void everyNodeIsUpdatedOnce() {
    createGraph();
    assertThat(write("MATCH (n) SET n.seen = true").getPropertiesSet()).isEqualTo(5);
    assertThat(rows("MATCH (n) WHERE n.seen RETURN n.id")).containsExactlyInAnyOrder("1", "2", "3", "4", "5");
  }

  @Test
  void aWriteOfTheKeyThatFindsTheNodeReachesEachNodeOnce() {
    createGraph();
    assertThat(write("MATCH (n) WHERE n.uuid = 'u1' SET n.uuid = 'u2'").getPropertiesSet()).isEqualTo(2);
    assertThat(rows("MATCH (n {uuid: 'u2'}) RETURN n.id")).containsExactlyInAnyOrder("1", "2", "4");
    assertThat(rows("MATCH (n {uuid: 'u1'}) RETURN n.id")).isEmpty();
  }

  private QueryStatistics write(final String query) {
    final QueryStatistics[] statistics = new QueryStatistics[1];
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", query)) {
        while (rs.hasNext())
          rs.next();
        statistics[0] = rs.getStatistics().orElseThrow();
      }
    });
    return statistics[0];
  }

  /** Each row as its values in column order, joined by a dash. */
  private List<String> rows(final String query) {
    final List<String> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        final List<String> values = new ArrayList<>();
        for (final String name : row.getPropertyNames())
          values.add(String.valueOf(row.<Object>getProperty(name)));
        rows.add(String.join("-", values));
      }
    }
    return rows;
  }
}
