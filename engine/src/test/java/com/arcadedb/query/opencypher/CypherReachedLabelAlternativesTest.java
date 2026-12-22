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
import com.arcadedb.graph.olap.GraphAnalyticalView;
import com.arcadedb.query.opencypher.paths.BothPaths;
import com.arcadedb.query.sql.executor.QueryStatistics;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The rows of patterns with label alternatives on a node reached by expansion (#15731), written out by hand so that they hold
 * whatever plan runs the statement.
 * <p>
 * The graph: {@code 1:A, 2:A, 3:B, 4:C, 5:D, 6:B2 (extends B), 7:BC (extends B and C)}, with these {@code R} relationships, each
 * carrying its number as {@code w}: {@code 1: 1-3, 2: 1-3} (parallel), {@code 3: 1-4, 4: 1-5, 5: 1-6, 6: 1-7, 7: 2-3, 8: 3-4,
 * 9: 3-3} (a loop), {@code 10: 4-5, 11: 6-4, 12: 7-5, 13: 7-4, 14: 5-1} (closes a cycle), and these {@code S}: {@code 3-1, 4-1,
 * 7-1, 6-5, 5-4}.
 * <p>
 * {@code B|C} matches the vertices 3, 4, 6 and 7, {@code C|D} matches 4, 5 and 7, {@code A|D} matches 1, 2 and 5.
 */
class CypherReachedLabelAlternativesTest extends TestHelper {

  private void createSchema() {
    database.command("sql", "CREATE VERTEX TYPE A");
    database.command("sql", "CREATE VERTEX TYPE B");
    database.command("sql", "CREATE VERTEX TYPE C");
    database.command("sql", "CREATE VERTEX TYPE D");
    database.command("sql", "CREATE VERTEX TYPE B2 EXTENDS B");
    database.command("sql", "CREATE VERTEX TYPE BC EXTENDS B, C");
    database.command("sql", "CREATE EDGE TYPE R");
    database.command("sql", "CREATE EDGE TYPE S");
  }

  private void createGraph() {
    createSchema();
    database.transaction(() -> {
      final MutableVertex v1 = database.newVertex("A").set("id", 1).save();
      final MutableVertex v2 = database.newVertex("A").set("id", 2).save();
      final MutableVertex v3 = database.newVertex("B").set("id", 3).save();
      final MutableVertex v4 = database.newVertex("C").set("id", 4).save();
      final MutableVertex v5 = database.newVertex("D").set("id", 5).save();
      final MutableVertex v6 = database.newVertex("B2").set("id", 6).save();
      final MutableVertex v7 = database.newVertex("BC").set("id", 7).save();
      v1.newEdge("R", v3).set("w", 1).save();
      v1.newEdge("R", v3).set("w", 2).save();
      v1.newEdge("R", v4).set("w", 3).save();
      v1.newEdge("R", v5).set("w", 4).save();
      v1.newEdge("R", v6).set("w", 5).save();
      v1.newEdge("R", v7).set("w", 6).save();
      v2.newEdge("R", v3).set("w", 7).save();
      v3.newEdge("R", v4).set("w", 8).save();
      v3.newEdge("R", v3).set("w", 9).save();
      v4.newEdge("R", v5).set("w", 10).save();
      v6.newEdge("R", v4).set("w", 11).save();
      v7.newEdge("R", v5).set("w", 12).save();
      v7.newEdge("R", v4).set("w", 13).save();
      v5.newEdge("R", v1).set("w", 14).save();
      v3.newEdge("S", v1).save();
      v4.newEdge("S", v1).save();
      v7.newEdge("S", v1).save();
      v6.newEdge("S", v5).save();
      v5.newEdge("S", v4).save();
    });
  }

  private static Arguments read(final String query, final String... expected) {
    return Arguments.of(query, Map.of(), List.of(expected));
  }

  private static Arguments read(final String query, final Map<String, Object> parameters, final String... expected) {
    return Arguments.of(query, parameters, List.of(expected));
  }

  /** Query, parameters and the literal rows, in a form a both-paths check can reuse. */
  static Stream<Arguments> reads() {
    return Stream.of(//
        // one hop: outgoing (the two parallel relationships to 3 are two rows), incoming, undirected, with the relationship
        read("MATCH (a:A)-[:R]->(b:B|C) RETURN b.id", "3", "3", "3", "4", "6", "7"),//
        read("MATCH (a:D)<-[:R]-(b:B|C) RETURN b.id", "4", "7"),//
        read("MATCH (a:C)-[:R]-(b:B|C) RETURN a.id, b.id", "4-3", "4-6", "4-7", "7-4"),//
        read("MATCH (a:A)-[r:R]->(b:B|C) RETURN b.id, r.w", "3-1", "3-2", "4-3", "6-5", "7-6", "3-7"),//
        // undirected over the loop 3-3, which is one row
        read("MATCH (a:B)-[:R]-(b:B|C) RETURN a.id, b.id", "3-3", "3-4", "6-4", "7-4"),//
        // two hops, alternatives on both
        read("MATCH (a:A)-[:R]->(b:B|C)-[:R]->(c:C|D) RETURN b.id, c.id", "3-4", "3-4", "3-4", "4-5", "6-4", "7-5", "7-4"),//
        // a relationship is not walked twice: the loop 3-3 could serve both hops
        read("MATCH (a:B)-[:R]->(b:B|C)-[:R]->(c:B|C) RETURN a.id, b.id, c.id", "3-3-4"),//
        // the reached node is not used
        read("MATCH (a:A)-[:R]->(:B|C) RETURN a.id", "1", "1", "1", "1", "1", "2"),//
        // variable length: paths with distinct relationships, the ends 3 x8, 4 x10, 6 x2, 7 x2
        read("MATCH (a:A)-[:R*1..3]->(b:B|C) RETURN b.id", "3", "3", "3", "3", "3", "3", "3", "3", "4", "4", "4", "4", "4", "4", "4",
            "4", "4", "4", "6", "6", "7", "7"),//
        read("MATCH (a:A)-[:R*1..3]->(b:B|C) RETURN DISTINCT b.id", "3", "4", "6", "7"),//
        read("MATCH (a:A)-[:R*1..3]->(b:B|C) RETURN count(DISTINCT b) AS c", "4"),//
        // variable length walked from the node written last
        read("MATCH (b:B|C)<-[:R*1..2]-(a:A {id: 1}) RETURN b.id", "3", "3", "3", "3", "4", "4", "4", "4", "4", "6", "7"),//
        // the same node written twice
        read("MATCH (a:A)-[:R]->(b:B|C)-[:S]->(a) RETURN b.id", "3", "3", "4", "7"),//
        read("MATCH (a:A)-[:R]->(b:B|C), (b)-[:S]->(d) RETURN b.id, d.id", "3-1", "3-1", "3-1", "4-1", "6-5", "7-1"),//
        read("MATCH (a:A)-[:R]->(b:B|C)-[:R]->(c)-[:S]->(b) RETURN b.id, c.id", "4-5"),//
        read("MATCH (a:A)-[:R]->(b:B|C)-[:R]->(c)-[:S]->(b:B|C) RETURN b.id, c.id", "4-5"),//
        read("MATCH (a:A)-[:R]->(b:B|C)-[:R]->(b) RETURN b.id", "3", "3", "3"),//
        // a node with no label, or with alternatives of its own, as the start
        read("MATCH (a)-[:R]->(b:B|C) RETURN a.id, b.id", "1-3", "1-3", "1-4", "1-6", "1-7", "2-3", "3-4", "3-3", "6-4", "7-4"),//
        read("MATCH (a:A|D)-[:R]->(b:B|C) RETURN a.id, b.id", "1-3", "1-3", "1-4", "1-6", "1-7", "2-3"),//
        // a filter and an inline map on the reached node
        read("MATCH (a:A)-[:R]->(b:B|C) WHERE b.id > 1 RETURN b.id", "3", "3", "3", "4", "6", "7"),//
        read("MATCH (a:A)-[:R]->(b:B|C) WHERE b.id > 3 RETURN b.id", "4", "6", "7"),//
        read("MATCH (a:A)-[:R]->(b:B|C {id: $id}) RETURN b.id", Map.of("id", 3), "3", "3", "3"),//
        read("MATCH (a:A)-[:R]->(b:B|C {id: $id}) RETURN b.id", Map.of("id", 5)));
  }

  @ParameterizedTest
  @MethodSource("reads")
  void readsAnswerTheRowsOfTheGraph(final String query, final Map<String, Object> parameters, final List<String> expected) {
    createGraph();
    assertThat(rows(query, parameters)).as(query).containsExactlyInAnyOrderElementsOf(expected);
    BothPaths.assertBothPathsAgree(database, query, parameters);
  }

  /**
   * The operators that read a Graph Analytical View test the labels of a reached node on its id, not on its record: they answer the
   * same rows, the vertex 7 that satisfies two alternatives once.
   */
  @ParameterizedTest
  @MethodSource("viewReads")
  void theViewAnswersAsTheRecordsDo(final String query, final String operator, final List<String> expected) {
    createGraph();
    assertThat(profile(query)).as(query).doesNotContain("provider=");
    assertThat(rows(query)).as(query).containsExactlyInAnyOrderElementsOf(expected);

    final GraphAnalyticalView view = GraphAnalyticalView.builder(database).withName("alternatives").build();
    try {
      assertThat(profile(query)).as(query).contains("provider=alternatives").contains(operator);
      assertThat(rows(query)).as(query).containsExactlyInAnyOrderElementsOf(expected);
      BothPaths.assertBothPathsAgree(database, query, Map.of());
    } finally {
      view.drop();
    }
  }

  /** Query, the operator that has to read the view, and the literal rows. */
  static Stream<Arguments> viewReads() {
    return Stream.of(//
        Arguments.of("MATCH (a:A)-[:R]->(b:B|C) RETURN b.id", "GAVExpandAll", List.of("3", "3", "3", "4", "6", "7")),//
        Arguments.of("MATCH (a:C)-[:R]-(b:B|C) RETURN a.id, b.id", "GAVExpandAll", List.of("4-3", "4-6", "4-7", "7-4")),//
        Arguments.of("MATCH (a:A)-[:R]->(b:B|C)-[:S]->(a) RETURN b.id", "GAVExpandInto", List.of("3", "3", "4", "7")),//
        Arguments.of("MATCH (a:A)-[:R]->(b:B|C)-[:R]->(c:C|D) RETURN b.id, c.id", "GAVFusedChain",
            List.of("3-4", "3-4", "3-4", "4-5", "6-4", "7-5", "7-4")),//
        Arguments.of("MATCH (a:A)-[:R*1..3]->(b:B|C) RETURN DISTINCT b.id", "GAVVarLengthExpand", List.of("3", "4", "6", "7")),//
        Arguments.of("MATCH (a:A)-[:R*1..3]->(b:B|C) RETURN count(DISTINCT b) AS c", "DISTINCT ENDPOINT COUNT", List.of("4")));
  }

  /** The distinct ends of a chain of unnamed hops, found without a row per path, with and without a view. */
  @Test
  void theDistinctEndsOfAChainCarryOneOfTheAlternatives() {
    createGraph();
    final String query = "MATCH (a:A)-[:R]->(:B|C)-[:R]->(c:C|D) RETURN DISTINCT c.id";
    assertThat(profile(query)).contains("ExpandToDistinctEnds").doesNotContain("provider=");
    assertThat(rowsOfBothPaths(query)).containsExactlyInAnyOrder("4", "5");

    final GraphAnalyticalView view = GraphAnalyticalView.builder(database).withName("alternatives").build();
    try {
      assertThat(rowsOfBothPaths(query)).containsExactlyInAnyOrder("4", "5");
    } finally {
      view.drop();
    }
  }

  /** A vertex that satisfies two alternatives, by its type or by a composite of two, is one row. */
  @Test
  void aVertexOfTwoAlternativesIsOneRow() {
    createGraph();
    assertThat(rowsOfBothPaths("MATCH (a:A)-[:R]->(b:B|C) WHERE b.id = 7 RETURN b.id")).containsExactly("7");
    assertThat(rowsOfBothPaths("MATCH (a:A)-[:R]->(b:B|C) WHERE b.id = 7 RETURN count(*) AS c")).containsExactly("1");
    assertThat(rowsOfBothPaths("MATCH (a:A)-[:R]->(b:C|B)-[:R]->(c:C|D) WHERE b.id = 7 RETURN c.id")).containsExactlyInAnyOrder("5", "4");
    assertThat(rowsOfBothPaths("MATCH (a:A)-[:R*1..1]->(b:B|C) WHERE b.id = 7 RETURN b.id")).containsExactly("7");
    assertThat(rowsOfBothPaths("MATCH (b:B|C) RETURN b.id")).containsExactlyInAnyOrder("3", "4", "6", "7");

    // a composite type of B and C, made by a statement
    database.transaction(() -> database.command("opencypher", "MATCH (a:A {id: 1}) CREATE (a)-[:R]->(:B:C {id: 8})").close());
    assertThat(rowsOfBothPaths("MATCH (a:A)-[:R]->(b:B|C) WHERE b.id = 8 RETURN b.id")).containsExactly("8");
    assertThat(rowsOfBothPaths("MATCH (a:A)-[:R]->(b:C|B) WHERE b.id >= 7 RETURN b.id")).containsExactlyInAnyOrder("7", "8");
    assertThat(rowsOfBothPaths("MATCH (a:A)-[:R]->(b:B|C) RETURN count(b) AS c")).containsExactly("7");
  }

  /** B and C share the subtype BC, so one loop on a BC could serve both hops, and is walked once. */
  @Test
  void aLoopOnAVertexOfBothLabelsIsWalkedOnce() {
    createGraph();
    database.transaction(() -> database.command("opencypher", "MATCH (n:BC {id: 7}) CREATE (n)-[:R]->(n)").close());
    assertThat(rowsOfBothPaths("MATCH (a:B)-[:R]->(b:C)-[:R]->(c) RETURN a.id, b.id, c.id")).containsExactlyInAnyOrder("3-4-5", "6-4-5",
        "7-4-5", "7-7-5", "7-7-4");
    assertThat(rowsOfBothPaths("MATCH (a:B|D)-[:R]->(b:C|A)-[:R]->(c:C|D) WHERE a.id = 7 RETURN a.id, b.id, c.id")).containsExactlyInAnyOrder(
        "7-4-5", "7-7-5", "7-7-4");
  }

  /** Two hops that meet, or part, at one vertex, and a hop of several relationships, can all walk a relationship of the other hop. */
  @Test
  void hopsOfOppositeDirectionsAndOfVariableLengthShareNoRelationship() {
    createGraph();
    // 2-3 is the one relationship of 2 to a B or a C, and 1-3 are two parallel ones
    assertThat(rowsOfBothPaths("MATCH (a:A)-[:R]->(b:B|C)<-[:R]-(c:A) WHERE b.id = 3 RETURN a.id, c.id")).containsExactlyInAnyOrder("1-1", "1-1",
        "1-2", "1-2", "2-1", "2-1");
    assertThat(rowsOfBothPaths("MATCH (b:B|C)<-[:R]-(a:A)-[:R]->(c:B|C) WHERE a.id = 2 RETURN b.id, c.id")).isEmpty();

    // 2 -> 20 -> 21 -> 22, where the middle relationship can end the first hop or be the second
    database.transaction(() -> database.command("opencypher",
        "MATCH (a:A {id: 2}) CREATE (a)-[:S]->(:A:B {id: 20})-[:S]->(:BC {id: 21})-[:S]->(:C {id: 22})").close());
    assertThat(rowsOfBothPaths("MATCH (a:A)-[:S*1..2]->(b:B|C)-[:S]->(c:C) WHERE c.id > 20 RETURN a.id, b.id, c.id")).containsExactlyInAnyOrder(
        "2-20-21", "2-21-22", "20-21-22");

    // No A is a C or a D, yet the second relationship of the long hop can be the loop the fixed hop walks
    database.transaction(
        () -> database.command("opencypher", "MATCH (a:A {id: 2}) CREATE (a)-[:S]->(d:D {id: 23}) CREATE (d)-[:S]->(d)").close());
    assertThat(rowsOfBothPaths("MATCH (a:A)-[:S*1..2]->(b:C|D)-[:S]->(c:C|D) WHERE c.id > 20 RETURN a.id, b.id, c.id")).containsExactlyInAnyOrder(
        "2-21-22", "20-21-22", "2-23-23");
  }

  /** That A and B share no vertex holds until a type of both is created: the plan of before must not be used after it. */
  @Test
  void aVertexOfBothLabelsCreatedLaterWalksItsLoopOnce() {
    createGraph();
    final String query = "MATCH (a:A)-[:R]->(b:B)-[:R]->(c:B|C) RETURN a.id, b.id, c.id";
    final String[] before = { "1-3-4", "1-3-4", "1-3-3", "1-3-3", "2-3-4", "2-3-3", "1-6-4", "1-7-4" };
    assertThat(rowsOfBothPaths(query)).containsExactlyInAnyOrder(before);
    assertThat(rows(query)).containsExactlyInAnyOrder(before);

    database.transaction(() -> {
      database.command("opencypher", "CREATE (n:A:B {id: 9}) CREATE (n)-[:R]->(n)").close();
      assertThat(rows(query)).containsExactlyInAnyOrder(before);
    });
    assertThat(rowsOfBothPaths(query)).containsExactlyInAnyOrder(before);
  }

  /** An alternative with no type in the schema matches nothing, and does not reject the others. */
  @Test
  void aMissingAlternativeRejectsNothingElse() {
    createGraph();
    assertThat(rowsOfBothPaths("MATCH (a:A)-[:R]->(b:B|Missing) RETURN b.id")).containsExactlyInAnyOrder("3", "3", "3", "6", "7");
    assertThat(rowsOfBothPaths("MATCH (a:A)-[:R]->(b:Missing|B) RETURN b.id")).containsExactlyInAnyOrder("3", "3", "3", "6", "7");
    assertThat(rowsOfBothPaths("MATCH (a:A)-[:R]->(b:Missing|C|Absent) RETURN b.id")).containsExactlyInAnyOrder("4", "7");
    assertThat(rowsOfBothPaths("MATCH (a:A|Missing)-[:R]->(b:C|Missing) RETURN a.id, b.id")).containsExactlyInAnyOrder("1-4", "1-7");
    assertThat(rowsOfBothPaths("MATCH (a:A)-[:R]->(b:Missing|Absent) RETURN b.id")).isEmpty();
  }

  /** The plan of a statement is cached: a type created after it must be found by the next run of the same text. */
  @Test
  void anAlternativeCreatedLaterIsFound() {
    createGraph();
    final String query = "MATCH (a:A)-[:R]->(b:B|Later) RETURN b.id";
    final String twoHops = "MATCH (a:A)-[:R]->(b:B|Later)-[:R]->(c) RETURN b.id, c.id";
    final List<String> before = rowsOfBothPaths(query);
    assertThat(before).containsExactlyInAnyOrder("3", "3", "3", "6", "7");
    assertThat(rowsOfBothPaths(query)).containsExactlyInAnyOrder("3", "3", "3", "6", "7");
    assertThat(rowsOfBothPaths(twoHops)).hasSize(9);

    database.command("sql", "CREATE VERTEX TYPE Later");
    database.transaction(() -> {
      final MutableVertex later = database.newVertex("Later").set("id", 9).save();
      database.query("sql", "SELECT FROM A WHERE id = 1").next().getVertex().orElseThrow().newEdge("R", later).save();
      later.newEdge("R", database.query("sql", "SELECT FROM D").next().getVertex().orElseThrow()).save();
    });
    assertThat(rowsOfBothPaths(query)).containsExactlyInAnyOrder("3", "3", "3", "6", "7", "9");
    assertThat(rowsOfBothPaths(twoHops)).hasSize(10).contains("9-5");
  }

  /** The chain over a view keeps the buckets of the alternatives in its plan: a cached one must not miss a later type or bucket. */
  @Test
  void anAlternativeCreatedLaterIsFoundThroughAView() {
    createGraph();
    final String query = "MATCH (a:A)-[:R]->(b:B|Later)-[:R]->(c) RETURN b.id, c.id";
    final GraphAnalyticalView view = GraphAnalyticalView.builder(database).withName("alternatives")
        .withUpdateMode(GraphAnalyticalView.UpdateMode.SYNCHRONOUS).build();
    try {
      assertThat(view.awaitReady(60, TimeUnit.SECONDS)).isTrue();
      assertThat(profile(query)).contains("provider=alternatives").contains("GAVFusedChain");
      assertThat(rows(query)).hasSize(9);

      database.command("sql", "CREATE VERTEX TYPE Later");
      reachFromTheFirst("Later", 9);
      assertThat(view.awaitReady(60, TimeUnit.SECONDS)).isTrue();
      assertThat(rows(query)).hasSize(10).contains("9-5");
      assertThat(profile(query)).contains("provider=alternatives").contains("GAVFusedChain");

      database.command("sql", "ALTER TYPE B BUCKET +b_later");
      reachFromTheFirst("B BUCKET b_later", 10);
      assertThat(view.awaitReady(60, TimeUnit.SECONDS)).isTrue();
      assertThat(rows(query)).hasSize(11).contains("9-5", "10-5");
      assertThat(profile(query)).contains("provider=alternatives").contains("GAVFusedChain");
    } finally {
      view.drop();
    }
  }

  /** A new vertex between the vertices 1 and 5. */
  private void reachFromTheFirst(final String target, final int id) {
    database.transaction(() -> {
      database.command("sql", "CREATE VERTEX " + target + " SET id = " + id).close();
      database.command("opencypher", "MATCH (a:A {id: 1}), (n {id: $id}), (d:D) CREATE (a)-[:R]->(n)-[:R]->(d)", Map.of("id", id)).close();
    });
  }

  /** The rows of a statement that creates what its own pattern matches are the ones found before it wrote. */
  @Test
  void aWriteThatFeedsItsOwnPatternReadsOnlyWhatWasThere() {
    createGraph();
    assertThat(write("MATCH (a:A)-[:R]->(b:B|C) CREATE (a)-[:R]->(:C)").getRelationshipsCreated()).isEqualTo(6);
    assertThat(rows("MATCH (a:A)-[:R]->(b:B|C) RETURN count(*) AS c")).containsExactly("12");
  }

  /** What a statement writes after the hop, per row of the hop. */
  @Test
  void writesAfterTheHopAreTheSame() {
    createGraph();
    assertThat(write("MATCH (a:A)-[:R]->(b:B|C) SET b.seen = true").getPropertiesSet()).isEqualTo(6);
    assertThat(rows("MATCH (n) WHERE n.seen RETURN n.id")).containsExactlyInAnyOrder("3", "4", "6", "7");

    assertThat(write("MATCH (a:A)-[:R]->(b:B|C) CREATE (b)-[:S]->(:D)").getRelationshipsCreated()).isEqualTo(6);
    assertThat(rows("MATCH (d:D) RETURN count(d) AS c")).containsExactly("7");
    assertThat(database.countType("S", true)).isEqualTo(11);

    // 4 vertices are deleted once each, though 3 is reached by three rows
    assertThat(write("MATCH (a:A)-[:R]->(b:B|C) DETACH DELETE b").getNodesDeleted()).isEqualTo(4);
    assertThat(rows("MATCH (n) RETURN n.id ORDER BY n.id")).hasSize(9);
    assertThat(rows("MATCH (n) WHERE n.id IN [3, 4, 6, 7] RETURN n.id")).isEmpty();
    assertThat(database.countType("R", true)).isEqualTo(2);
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

  private List<String> rows(final String query) {
    return rows(query, Map.of());
  }

  /** The rows of a read-only pin, after both paths were found to agree on them. */
  private List<String> rowsOfBothPaths(final String query) {
    BothPaths.assertBothPathsAgree(database, query, Map.of());
    return rows(query);
  }

  private String profile(final String query) {
    try (final ResultSet rs = database.command("opencypher", "PROFILE " + query)) {
      while (rs.hasNext())
        rs.next();
      return rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
    }
  }

  /** Each row as its values in column order, joined by a dash. */
  private List<String> rows(final String query, final Map<String, Object> parameters) {
    final List<String> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query, parameters)) {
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
