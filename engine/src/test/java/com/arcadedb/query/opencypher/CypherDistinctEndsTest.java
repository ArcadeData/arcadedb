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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.exception.HeapLimitExceededException;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.executor.QueryHeapBudget;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A statement that reads only the distinct far ends of a chain of anonymous hops is answered by ExpandToDistinctEnds, which
 * produces each far end once per input row instead of once per path. Every answer is checked against the same pattern with
 * its intermediate nodes named, which the rewrite never takes and so walks every path, on a graph built to hit the cases
 * relationship uniqueness decides: parallel relationships, self-loops, relationships of two types, lightweight
 * relationships, both directions, labels. And the shapes that can tell how many times a row comes keep the walk.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class CypherDistinctEndsTest extends TestHelper {
  private static final int NODES = 30;

  @Override
  protected void beginTest() {
    database.getSchema().createVertexType("P");
    database.getSchema().createVertexType("Q");
    // The seek on p is what the optimizer plans a pattern with unlabelled nodes from (a label scan sends it to the step plan)
    database.command("sql", "CREATE PROPERTY P.id INTEGER");
    database.command("sql", "CREATE INDEX ON P (id) UNIQUE");
    database.getSchema().createEdgeType("K");
    database.getSchema().createEdgeType("W");
    database.command("sql", "CREATE EDGE TYPE L LIGHTWEIGHT");
    database.transaction(() -> {
      final Random random = new Random(7);
      final MutableVertex[] nodes = new MutableVertex[NODES];
      for (int i = 0; i < NODES; i++)
        nodes[i] = database.newVertex(i % 7 == 0 ? "Q" : "P").set("id", i, "age", 20 + random.nextInt(40), "team", "t" + i % 3).save();
      for (int i = 0; i < NODES * 3; i++) {
        final int a = random.nextInt(NODES);
        final int b = random.nextInt(NODES);
        nodes[a].newEdge(random.nextInt(4) == 0 ? "W" : "K", nodes[b]);
        if (random.nextInt(5) == 0)
          nodes[a].newEdge("L", nodes[b]);
      }
      // Parallel relationships, a parallel pair of lightweight ones, self-loops, a dense pair
      nodes[0].newEdge("K", nodes[1]);
      nodes[0].newEdge("K", nodes[1]);
      nodes[1].newEdge("K", nodes[0]);
      nodes[2].newEdge("L", nodes[3]);
      nodes[2].newEdge("L", nodes[3]);
      nodes[4].newEdge("K", nodes[4]);
      nodes[5].newEdge("K", nodes[5]);
      nodes[5].newEdge("K", nodes[5]);
      nodes[6].newEdge("L", nodes[6]);
    });
  }

  @Test
  void theChainOfAFriendsOfFriendsCountIsAnsweredByDistinctEnds() {
    assertThat(plan("MATCH (p:P)-[:K]-(:P)-[:K]-(:P)-[:K]-(x:P) WHERE p.id = 1 RETURN count(DISTINCT x) AS n")).contains(
        "ExpandToDistinctEnds");
    assertThat(plan("MATCH (p:P)-[:K]-()-[:K]-(x) WHERE p.id = 1 AND x.age > 30 RETURN count(DISTINCT x) AS n")).contains(
        "ExpandToDistinctEnds");
    assertThat(plan("MATCH (p:P)-[:K]-()-[:K]-(x) WHERE p.id = 1 RETURN DISTINCT x.team AS team")).contains("ExpandToDistinctEnds");
  }

  @Test
  void aStatementThatCanCountItsRowsKeepsTheWalk() {
    final String chain = "MATCH (p:P)-[:K]-()-[:K]-(x) WHERE p.id = 1 ";
    for (final String tail : List.of(//
        "RETURN count(x) AS n", //
        "RETURN count(*) AS n", //
        "RETURN collect(DISTINCT x) AS n", //
        "RETURN sum(x.age) AS n", //
        "RETURN x", //
        "RETURN DISTINCT x LIMIT 3", //
        "RETURN count(DISTINCT x) AS n, rand() AS r", //
        "WITH DISTINCT x RETURN count(x) AS n"))
      assertThat(plan(chain + tail)).as(tail).doesNotContain("ExpandToDistinctEnds");

    assertThat(plan("MATCH path = (p:P)-[:K]-()-[:K]-(x) WHERE p.id = 1 AND length(path) = 2 RETURN count(DISTINCT x) AS n")).doesNotContain(
        "ExpandToDistinctEnds");
    assertThat(plan("MATCH (p:P)-[r:K]-()-[:K]-(x) WHERE p.id = 1 RETURN count(DISTINCT r) AS n")).doesNotContain(
        "ExpandToDistinctEnds");
    assertThat(plan("MATCH (p:P) OPTIONAL MATCH (p)-[:K]-()-[:K]-(x) RETURN count(DISTINCT x) AS n")).doesNotContain(
        "ExpandToDistinctEnds");
  }

  /** Every start, every shape: the distinct ends answer what the walk over the named pattern answers. */
  @Test
  void theDistinctEndsAnswerWhatTheWalkAnswers() {
    final String[][] shapes = {
        // anonymous (rewritten), named (walked)
        { "(p:P)-[:K]-()-[:K]-(x)", "(p:P)-[:K]-(a)-[:K]-(x)" },
        { "(p:P)-[:K]-(:P)-[:K]-(:P)-[:K]-(x:P)", "(p:P)-[:K]-(a:P)-[:K]-(b:P)-[:K]-(x:P)" },
        { "(p:P)-[:K]->()-[:K]->()<-[:K]-(x)", "(p:P)-[:K]->(a)-[:K]->(b)<-[:K]-(x)" },
        { "(p:P)-[:K|W]-()-[:K]-()-[:W|K]-(x)", "(p:P)-[:K|W]-(a)-[:K]-(b)-[:W|K]-(x)" },
        { "(p:P)-[:K]-()-[:W]-()-[:K]-(x)", "(p:P)-[:K]-(a)-[:W]-(b)-[:K]-(x)" },
        { "(p:P)-[:L]-()-[:L]-()-[:L]-(x)", "(p:P)-[:L]-(a)-[:L]-(b)-[:L]-(x)" },
        { "(p:P)-[:L|K]-()-[:L|K]-(x)", "(p:P)-[:L|K]-(a)-[:L|K]-(x)" },
        { "(p:P)-[:K]-()-[:K]-()-[:K]-()-[:K]-(x)", "(p:P)-[:K]-(a)-[:K]-(b)-[:K]-(c)-[:K]-(x)" },
        { "(p:P)-[:K]-(:Q)-[:K]-(x)", "(p:P)-[:K]-(a:Q)-[:K]-(x)" } };

    for (final String[] shape : shapes)
      for (int start = 0; start < NODES; start++) {
        final Map<String, Object> id = Map.of("id", start);
        final String where = " WHERE p.id = $id ";
        assertThat(single("MATCH " + shape[0] + where + "RETURN count(DISTINCT x) AS n", id)).as(shape[0] + " from " + start)
            .isEqualTo(single("MATCH " + shape[1] + where + "RETURN count(DISTINCT x) AS n", id));
        assertThat(single("MATCH " + shape[0] + where + "AND x.age > 35 RETURN count(DISTINCT x) AS n", id)).as(shape[0])
            .isEqualTo(single("MATCH " + shape[1] + where + "AND x.age > 35 RETURN count(DISTINCT x) AS n", id));
        assertThat(single("MATCH " + shape[0] + where + "RETURN max(x.age) AS n", id)).as(shape[0])
            .isEqualTo(single("MATCH " + shape[1] + where + "RETURN max(x.age) AS n", id));
      }
  }

  /** Many input rows, grouping keys, a DISTINCT projection, an ORDER BY: still the walk's answer. */
  @Test
  void groupsAndDistinctRowsAnswerWhatTheWalkAnswers() {
    // Labelled intermediates: from a label scan the optimizer plans only a pattern whose nodes all have labels
    final String anonymous = "MATCH (p:P)-[:K]-(:P)-[:K]-(:P)-[:K]-(x:P) ";
    final String named = "MATCH (p:P)-[:K]-(a:P)-[:K]-(b:P)-[:K]-(x:P) ";
    for (final String tail : List.of(//
        "RETURN p.team AS team, count(DISTINCT x) AS n ORDER BY team", //
        "RETURN p.id AS id, count(DISTINCT x) AS n, min(x.age) AS youngest ORDER BY id", //
        "WHERE p.age > 30 RETURN p.team AS team, avg(DISTINCT x.age) AS n ORDER BY team", //
        "RETURN DISTINCT p.id AS id, x.team AS team ORDER BY id, team", //
        "RETURN count(DISTINCT x) AS n")) {
      assertThat(plan(anonymous + tail)).as(tail).contains("ExpandToDistinctEnds");
      assertThat(rows(anonymous + tail)).as(tail).isEqualTo(rows(named + tail)).isNotEmpty();
    }
  }

  /** Inside a transaction the operator reads what the transaction wrote, as the walk does. */
  @Test
  void aTransactionsOwnWritesAreSeen() {
    final String query = "MATCH (p:P)-[:K]-()-[:K]-(x) WHERE p.id = 1 RETURN count(DISTINCT x) AS n";
    assertThat(plan(query)).contains("ExpandToDistinctEnds");
    final long before = single(query, Map.of());
    database.begin();
    try {
      final MutableVertex fresh = database.newVertex("P").set("id", 1_000).save();
      // A new neighbour of a neighbour of 1
      final Result neighbour = database.query("opencypher", "MATCH (p:P {id: 1})-[:K]-(a) RETURN a LIMIT 1").next();
      neighbour.<Vertex>getProperty("a").modify().newEdge("K", fresh);
      assertThat(single(query, Map.of())).isEqualTo(before + 1);
    } finally {
      database.rollback();
    }
    assertThat(single(query, Map.of())).isEqualTo(before);
  }

  /** A fixed-length pattern is that many anonymous hops: -[*2]- is answered like --()-- (issue #15970). */
  @Test
  void aFixedLengthPatternIsAnsweredByDistinctEnds() {
    assertThat(plan("MATCH (p:P)-[:K*2]-(x) WHERE p.id = 1 RETURN count(DISTINCT x) AS n")).contains("ExpandToDistinctEnds");
    assertThat(plan("MATCH (p:P)-[:K*2..2]-(x:P) WHERE p.id = 1 RETURN DISTINCT x.team AS team")).contains(
        "ExpandToDistinctEnds");
    assertThat(plan("MATCH (p:P)-[:K*3]->(x) WHERE p.id = 1 RETURN count(DISTINCT x) AS n")).contains("ExpandToDistinctEnds");
    assertThat(plan("MATCH (p:P)-[*2]-(x) WHERE p.id = 1 RETURN count(DISTINCT x) AS n")).contains("ExpandToDistinctEnds");

    assertThat(plan("MATCH (p:P)-[:K*16]-(x) WHERE p.id = 1 RETURN count(DISTINCT x) AS n")).contains("ExpandToDistinctEnds");

    // A range, a single hop, a relationship list, a property map, an inline WHERE and a length past the cap keep the walk
    for (final String pattern : List.of("(p:P)-[:K*1..3]-(x)", "(p:P)-[:K*1]-(x)", "(p:P)-[r:K*2]-(x)",
        "(p:P)-[:K*2 {since: 2020}]-(x)", "(p:P)-[:K*2 {since: $id}]-(x)", "(p:P)-[e:K*2 WHERE e.since > 1]-(x)", "(p:P)-[:K*17]-(x)",
        "(p:P)-[:K*0..0]-(x)", "(p:P)-[:K*2..3]-(x)"))
      assertThat(plan("MATCH " + pattern + " WHERE p.id = 1 RETURN count(DISTINCT x) AS n")).as(pattern)
          .doesNotContain("ExpandToDistinctEnds");
    assertThat(plan("MATCH path = (p:P)-[:K*2]-(x) WHERE p.id = 1 AND length(path) = 2 RETURN count(DISTINCT x) AS n"))
        .doesNotContain("ExpandToDistinctEnds");
    assertThat(plan("MATCH (p:P)-[:K*2]-(x) WHERE p.id = 1 RETURN count(x) AS n")).doesNotContain("ExpandToDistinctEnds");
  }

  /** Every start, every fixed length: the distinct ends answer what the walk over the named hops answers. */
  @Test
  void theFixedLengthDistinctEndsAnswerWhatTheWalkAnswers() {
    final String[][] shapes = {
        // fixed-length (rewritten), named hops (walked)
        { "(p:P)-[:K*2]-(x)", "(p:P)-[:K]-(a)-[:K]-(x)" },
        { "(p:P)-[:K*3]-(x:P)", "(p:P)-[:K]-(a)-[:K]-(b)-[:K]-(x:P)" },
        { "(p:P)-[:K*2]->(x)", "(p:P)-[:K]->(a)-[:K]->(x)" },
        { "(p:P)<-[:K*2]-(x)", "(p:P)<-[:K]-(a)<-[:K]-(x)" },
        { "(p:P)-[:K|W*2]-(x)", "(p:P)-[:K|W]-(a)-[:K|W]-(x)" },
        { "(p:P)-[:L*2]-(x)", "(p:P)-[:L]-(a)-[:L]-(x)" },
        { "(p:P)-[*2]-(x:Q)", "(p:P)--(a)--(x:Q)" } };

    for (final String[] shape : shapes)
      for (int start = 0; start < NODES; start++) {
        final Map<String, Object> id = Map.of("id", start);
        final String where = " WHERE p.id = $id ";
        assertThat(single("MATCH " + shape[0] + where + "RETURN count(DISTINCT x) AS n", id)).as(shape[0] + " from " + start)
            .isEqualTo(single("MATCH " + shape[1] + where + "RETURN count(DISTINCT x) AS n", id));
        assertThat(single("MATCH " + shape[0] + where + "AND x.age > 35 RETURN count(DISTINCT x) AS n", id)).as(shape[0])
            .isEqualTo(single("MATCH " + shape[1] + where + "AND x.age > 35 RETURN count(DISTINCT x) AS n", id));
      }
  }

  /**
   * A far end the input row already binds is the only end a path may reach, for the fixed-length pattern and for the
   * chain alike: a closed pattern counts its start only when a walk of the length returns to it, and an end bound by an
   * earlier pattern part filters the ends the same way. Both are checked against the named-intermediate walk.
   */
  @Test
  void aBoundFarEndIsTheOnlyEndReached() {
    // A vertex no relationship touches: bound, and never reached
    database.transaction(() -> database.newVertex("P").set("id", 999, "age", 30, "team", "alone").save());
    assertThat(single("MATCH (x:P) WHERE x.id = 999 RETURN count(x) AS n", Map.of())).isEqualTo(1);
    assertThat(plan("MATCH (x:P), (p:P)-[:K*2]-(x) WHERE p.id = $id AND x.id = 999 RETURN count(DISTINCT x) AS n")).contains(
        "ExpandToDistinctEnds");
    for (int start = 0; start < NODES; start++) {
      final Map<String, Object> id = Map.of("id", start);
      assertThat(single("MATCH (p:P)-[:K*2]-(p) WHERE p.id = $id RETURN count(DISTINCT p) AS n", id)).as("closed *2 from " + start)
          .isEqualTo(single("MATCH (p:P)-[:K]-(a)-[:K]-(p) WHERE p.id = $id RETURN count(DISTINCT p) AS n", id));
      assertThat(single("MATCH (p:P)-[:K]-()-[:K]-(p) WHERE p.id = $id RETURN count(DISTINCT p) AS n", id))
          .as("closed chain from " + start)
          .isEqualTo(single("MATCH (p:P)-[:K]-(a)-[:K]-(p) WHERE p.id = $id RETURN count(DISTINCT p) AS n", id));
      assertThat(single("MATCH (x:P), (p:P)-[:K*2]-(x) WHERE p.id = $id AND x.id = $id RETURN count(DISTINCT x) AS n", id))
          .as("bound end from " + start)
          .isEqualTo(single("MATCH (x:P), (p:P)-[:K]-(a)-[:K]-(x) WHERE p.id = $id AND x.id = $id RETURN count(DISTINCT x) AS n", id));
      assertThat(single("MATCH (x:P), (p:P)-[:K*2]-(x) WHERE p.id = $id AND x.id = 999 RETURN count(DISTINCT x) AS n", id))
          .as("unreachable bound end from " + start).isEqualTo(0);
    }
  }

  /**
   * Relationship uniqueness against a relationship bound before the pattern in the same clause: the fixed-length hops
   * must not reuse it, exactly as the named hops do not.
   */
  @Test
  void aPrecedingRelationshipIsNotReused() {
    for (int start = 0; start < NODES; start++) {
      final Map<String, Object> id = Map.of("id", start);
      assertThat(single("MATCH (p:P)-[r:K]-(q), (q)-[:K*2]-(x) WHERE p.id = $id RETURN count(DISTINCT x) AS n", id))
          .as("preceding r from " + start)
          .isEqualTo(single("MATCH (p:P)-[r:K]-(q), (q)-[:K]-(a)-[:K]-(x) WHERE p.id = $id RETURN count(DISTINCT x) AS n", id));
    }
  }

  /** RETURN DISTINCT rows, not only a distinct count: the set of ends itself is the walk's set. */
  @Test
  void distinctRowsAreTheWalksRows() {
    for (int start = 0; start < NODES; start++) {
      final String where = " WHERE p.id = " + start + " RETURN DISTINCT x.id AS id ORDER BY id";
      assertThat(rows("MATCH (p:P)-[:K*2]-(x)" + where)).as("*2 rows from " + start)
          .isEqualTo(rows("MATCH (p:P)-[:K]-(a)-[:K]-(x)" + where));
      assertThat(rows("MATCH (p:P)-[:K*3]-(x)" + where)).as("*3 rows from " + start)
          .isEqualTo(rows("MATCH (p:P)-[:K]-(a)-[:K]-(b)-[:K]-(x)" + where));
    }
  }

  /**
   * A vertex carrying many self-loops: an undirected hop reaches each loop from both adjacency lists, and the
   * distinct-ends walk must still answer what the named walk answers (each loop once per hop), for the
   * fixed-length pattern and for the anonymous chain alike.
   */
  @Test
  void manySelfLoopsAnswerWhatTheWalkAnswers() {
    database.transaction(() -> {
      final MutableVertex looped = database.newVertex("P").set("id", 2_000).save();
      final MutableVertex other = database.newVertex("P").set("id", 2_001).save();
      for (int i = 0; i < 6; i++)
        looped.newEdge("K", looped);
      looped.newEdge("K", other);
      other.newEdge("K", other);
    });
    final String where = " WHERE p.id = 2000 RETURN count(DISTINCT x) AS n";
    assertThat(single("MATCH (p:P)-[:K*4]-(x)" + where, Map.of()))
        .isEqualTo(single("MATCH (p:P)-[:K]-(a)-[:K]-(b)-[:K]-(c)-[:K]-(x)" + where, Map.of()));
    assertThat(single("MATCH (p:P)-[:K]-()-[:K]-()-[:K]-()-[:K]-(x)" + where, Map.of()))
        .isEqualTo(single("MATCH (p:P)-[:K]-(a)-[:K]-(b)-[:K]-(c)-[:K]-(x)" + where, Map.of()));
    assertThat(single("MATCH (p:P)-[:K*4]-(x)" + where, Map.of())).isEqualTo(2);
  }

  /** A node named in the middle of the chain is bound one row per vertex, and the hops after it do not repeat what led there. */
  @Test
  void namedNodesBetweenAnonymousOnesAnswerWhatTheWalkAnswers() {
    // The walk is the same pattern with every relationship named and read, which nothing replaces
    final String[][] shapes = {
        { "(p:P)-[:K]-(a)-[:K]-()-[:K]-(x)", "(p:P)-[r:K]-(a)-[s:K]-(b)-[t:K]-(x)" },
        { "(p:P)-[:K]-()-[:K]-(a)-[:K]-(x)", "(p:P)-[r:K]-(b)-[s:K]-(a)-[t:K]-(x)" },
        { "(p:P)-[:K]-(a)-[:K*2]-(x)", "(p:P)-[r:K]-(a)-[s:K]-(b)-[t:K]-(x)" },
        { "(p:P)-[:K*2]-(a)-[:K]-(x)", "(p:P)-[r:K]-(b)-[s:K]-(a)-[t:K]-(x)" },
        { "(p:P)-[:K|L*2]->(a:P)<-[:L|K]-(x)", "(p:P)-[r:K|L]->(b)-[s:K|L]->(a:P)<-[t:L|K]-(x)" },
        // The hops of one pattern leave from a node bound before the last one
        { "(a:P)-[:K]-(p:P)-[:K]-()-[:K]-(x)", "(a:P)-[r:K]-(p:P)-[s:K]-(b)-[t:K]-(x)" } };
    for (final String[] shape : shapes) {
      assertThat(plan("MATCH " + shape[0] + " WHERE p.id = 1 RETURN DISTINCT a, x")).as(shape[0]).contains("ExpandToDistinctEnds");
      for (int start = 0; start < NODES; start++)
        for (final String condition : List.of("", " AND a.age < x.age", " AND a.age > 30 AND x.team <> 't1'")) {
          final String tail = " WHERE p.id = " + start + condition + " RETURN DISTINCT a.id AS a, x.id AS x";
          final String walkTail = tail + ", type(r) + type(s) + type(t) AS types";
          assertThat(plan("MATCH " + shape[1] + walkTail)).doesNotContain("ExpandToDistinctEnds");
          assertThat(pairs("MATCH " + shape[0] + tail)).as(shape[0] + tail)
              .isEqualTo(pairs("MATCH " + shape[1] + walkTail));
        }
    }
  }

  /**
   * Sparse graphs, where whether a trail exists hangs on single relationships: cycles, bridges, parallel pairs, self-loops. Long
   * chains, each start, against the walk of every path.
   */
  @Test
  void relationshipUniquenessHoldsOnSparseGraphs() {
    final Random random = new Random(15970);
    final int graphs = 25;
    final int size = 7;
    database.transaction(() -> {
      for (int g = 0; g < graphs; g++) {
        final MutableVertex[] nodes = new MutableVertex[size];
        for (int i = 0; i < size; i++)
          nodes[i] = database.newVertex("P").set("id", 10_000 + g * size + i, "age", 30, "team", "s").save();
        final int edges = 5 + random.nextInt(6);
        for (int e = 0; e < edges; e++)
          nodes[random.nextInt(size)].newEdge(random.nextInt(4) == 0 ? "L" : "K", nodes[random.nextInt(size)]);
      }
    });

    for (int length = 2; length <= 6; length++) {
      final StringBuilder walk = new StringBuilder("(p:P)");
      final StringBuilder types = new StringBuilder();
      for (int i = 1; i <= length; i++) {
        walk.append("-[r").append(i).append(":K|L]-").append(i == length ? "(x)" : i == 2 ? "(a)" : "()");
        types.append(i == 1 ? "type(r1)" : " + type(r" + i + ")");
      }
      final String fixed = length == 2 ? "(p:P)-[:K|L*2]-(x)" : "(p:P)-[:K|L*2]-(a)-[:K|L*" + (length - 2) + "]-(x)";
      final String middle = length == 2 ? "p.id" : "a.id";
      for (int start = 10_000; start < 10_000 + graphs * size; start++) {
        final String where = " WHERE p.id = " + start;
        final Set<List<Object>> walked = pairs("MATCH " + walk.toString().replace("(a)", length == 2 ? "(x)" : "(a)") + where
            + " RETURN DISTINCT " + middle + " AS a, x.id AS x, " + types + " AS types");
        assertThat(pairs("MATCH " + fixed + where + " RETURN DISTINCT " + middle + " AS a, x.id AS x")).as(fixed + where)
            .isEqualTo(walked);
        final Set<Object> ends = new HashSet<>();
        for (final List<Object> pair : walked)
          ends.add(pair.get(1));
        assertThat(single("MATCH (p:P)-[:K|L*" + length + "]-(x)" + where + " RETURN count(DISTINCT x) AS n", Map.of())).as(
            length + " hops from " + start).isEqualTo(ends.size());
      }
    }
  }

  /** The incoming side of a unidirectional type is stored by no vertex: the hops ask the query's lookup for it, as the walk does. */
  @Test
  void theIncomingSideOfAUnidirectionalTypeIsFollowed() {
    database.command("sql", "CREATE EDGE TYPE U UNIDIRECTIONAL");
    final Random random = new Random(3);
    database.transaction(() -> {
      final MutableVertex[] nodes = new MutableVertex[12];
      for (int i = 0; i < nodes.length; i++)
        nodes[i] = database.newVertex("P").set("id", 500 + i, "age", 30, "team", "u").save();
      for (int i = 0; i < 20; i++)
        nodes[random.nextInt(nodes.length)].newEdge("U", nodes[random.nextInt(nodes.length)]);
    });
    long found = 0;
    for (int start = 500; start < 512; start++)
      for (final String[] arrows : new String[][] { { "-", "-" }, { "<-", "-" }, { "-", "->" } }) {
        final String where = " WHERE p.id = " + start;
        final long walked = single(
            "MATCH (p:P)" + arrows[0] + "[r:U]" + arrows[1] + "(a)" + arrows[0] + "[s:U]" + arrows[1] + "(x)" + where
                + " WITH x, type(r) + type(s) AS types RETURN count(DISTINCT x) AS n", Map.of());
        final String pattern = "MATCH (p:P)" + arrows[0] + "[:U*2]" + arrows[1];
        assertThat(plan(pattern + "(x)" + where + " RETURN count(DISTINCT x) AS n")).contains("ExpandToDistinctEnds");
        assertThat(single(pattern + "(x)" + where + " RETURN count(DISTINCT x) AS n", Map.of())).as(pattern + where).isEqualTo(walked);
        assertThat(single(pattern + "(p)" + where + " RETURN count(DISTINCT p) AS n", Map.of())).as("closed " + pattern + where)
            .isEqualTo(single("MATCH (p:P)" + arrows[0] + "[r:U]" + arrows[1] + "(a)" + arrows[0] + "[s:U]" + arrows[1] + "(p)" + where
                + " WITH p, type(r) + type(s) AS types RETURN count(DISTINCT p) AS n", Map.of()));
        found += walked;
      }
    assertThat(found).isPositive();
  }

  /** The caller of an embedded query may write between two rows it pulls: what was read for the row before is not reused. */
  @Test
  void aWriteBetweenTwoRowsIsSeenByTheNextOne() {
    database.transaction(() -> {
      final MutableVertex hub = database.newVertex("Q").set("id", 700).save();
      // More rows than the clauses above the operator pull at once
      for (int i = 701; i < 900; i++)
        database.newVertex("P").set("id", i, "age", 1, "team", "w").save().newEdge("W", hub);
    });
    database.begin();
    try (final ResultSet rs = database.query("opencypher",
        "MATCH (p:P)-[:W*2]-(x:P) WHERE p.team = 'w' RETURN DISTINCT p.id AS p, x.id AS x")) {
      final Object first = rs.next().getProperty("p");
      final Vertex hub = database.query("sql", "SELECT FROM Q WHERE id = 700").next().getVertex().get();
      database.newVertex("P").set("id", 5_000, "age", 1, "team", "late").save().newEdge("W", hub);
      final Set<Object> seenByOthers = new HashSet<>();
      while (rs.hasNext()) {
        final Result row = rs.next();
        if (!row.getProperty("p").equals(first))
          seenByOthers.add(row.getProperty("x"));
      }
      assertThat(seenByOthers).contains(5_000);
    } finally {
      database.rollback();
    }
  }

  /** With little memory for what is only kept to go faster, the edge lists are read again and the answers do not change. */
  @Test
  void theAnswersDoNotDependOnWhatIsKeptBetweenRows() {
    final int size = 2_000;
    database.transaction(() -> {
      final Random random = new Random(11);
      final MutableVertex[] nodes = new MutableVertex[size];
      for (int i = 0; i < size; i++)
        nodes[i] = database.newVertex("P").set("id", 20_000 + i, "age", i % 100, "team", i < 20 ? "start" : "m").save();
      for (int i = 0; i < size * 3; i++)
        nodes[random.nextInt(size)].newEdge("K", nodes[random.nextInt(size)]);
    });

    final String query = "MATCH (p:P)-[:K*3]-(x:P) WHERE p.team = 'start' AND x.age < 5 RETURN count(DISTINCT x) AS n, sum(DISTINCT p.id) AS s";
    assertThat(plan(query)).contains("ExpandToDistinctEnds");
    final List<Map<String, Object>> expected = rows(query);
    final Object budget = GlobalConfiguration.QUERY_MAX_HEAP_RAM.getValue();
    try {
      // An eighth of it is less than what the vertices reached take
      GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(1L);
      assertThat(rows(query)).isEqualTo(expected);
    } finally {
      GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(budget);
    }
    assertThat(rows("MATCH (p:P)-[r:K]-(a)-[s:K]-(b)-[t:K]-(x:P) WHERE p.team = 'start' AND x.age < 5 "
        + "WITH p, x, type(r) + type(s) + type(t) AS types RETURN count(DISTINCT x) AS n, sum(DISTINCT p.id) AS s")).isEqualTo(expected);
  }

  /** The records a predicate reads are charged to the query while they are held, and the ones it refuses are not held. */
  @Test
  void theContentOfTheVerticesIsChargedToTheQuery() {
    database.transaction(() -> {
      final MutableVertex start = database.newVertex("P").set("id", 30_000, "age", 1, "team", "big").save();
      final MutableVertex hub = database.newVertex("Q").set("id", 30_001).save();
      start.newEdge("W", hub);
      for (int i = 0; i < 200; i++)
        hub.newEdge("W", database.newVertex("Q").set("id", 31_000 + i, "age", 5, "payload", "x".repeat(32 * 1024)).save());
    });
    final String query = "MATCH (p:P)-[:W*2]->(x) WHERE p.id = 30000 AND x.age = $age RETURN count(DISTINCT x) AS n";
    assertThat(plan(query)).contains("ExpandToDistinctEnds");
    final Object budget = GlobalConfiguration.QUERY_MAX_HEAP_RAM.getValue();
    try {
      // The records take more than 6 MB
      GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(3L);
      assertThat(single(query, Map.of("age", 6))).isZero();
      assertThatThrownBy(() -> single(query, Map.of("age", 5))).hasStackTraceContaining(HeapLimitExceededException.class.getName());
      assertThat(QueryHeapBudget.getReservedBytes()).as("a refused query gives back what it had").isZero();
      GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(64L);
      assertThat(single(query, Map.of("age", 5))).isEqualTo(200);
      assertThat(QueryHeapBudget.getReservedBytes()).isZero();

      // The same for a predicate that reads another vertex of the row too
      final String refusing = "MATCH (p:P)-[:W*2]->(x) WHERE p.id = 30000 AND x.age = p.age RETURN count(DISTINCT x) AS n";
      final String accepting = "MATCH (p:P)-[:W*2]->(x) WHERE p.id = 30000 AND x.age > p.age RETURN count(DISTINCT x) AS n";
      assertThat(plan(refusing)).contains("ExpandToDistinctEnds");
      assertThat(plan(accepting)).contains("ExpandToDistinctEnds");
      GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(3L);
      assertThat(single(refusing, Map.of())).isZero();
      assertThatThrownBy(() -> single(accepting, Map.of())).hasStackTraceContaining(HeapLimitExceededException.class.getName());
      assertThat(QueryHeapBudget.getReservedBytes()).isZero();
      GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(64L);
      assertThat(single(accepting, Map.of())).isEqualTo(200);
    } finally {
      GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(budget);
    }
  }

  /** The ends of one branch are replaced by those of the next one before the next input row: what was read of them is charged too. */
  @Test
  void theContentReadFromTheRowsReturnedIsChargedToTheQuery() {
    database.transaction(() -> {
      final MutableVertex start = database.newVertex("P").set("id", 50_000, "age", 1, "team", "branches").save();
      for (int i = 0; i < 400; i++) {
        final MutableVertex branch = database.newVertex("Q").set("id", 51_000 + i).save();
        final MutableVertex middle = database.newVertex("Q").set("id", 52_000 + i).save();
        start.newEdge("W", branch);
        branch.newEdge("W", middle);
        middle.newEdge("W", database.newVertex("Q").set("id", 53_000 + i, "payload", "x".repeat(64 * 1024)).save());
      }
    });
    final String query = "MATCH (p:P)-[:W]->(b)-[:W*2]->(x) WHERE p.id = 50000 RETURN DISTINCT b.id AS a, x.id AS x";
    assertThat(plan(query)).contains("ExpandToDistinctEnds");
    final Object budget = GlobalConfiguration.QUERY_MAX_HEAP_RAM.getValue();
    try {
      // The ends that are looked at again take 9 MB
      GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(4L);
      assertThatThrownBy(() -> pairs(query)).hasStackTraceContaining(HeapLimitExceededException.class.getName());
      assertThat(QueryHeapBudget.getReservedBytes()).isZero();
      GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(64L);
      assertThat(pairs(query)).hasSize(400);
      assertThat(QueryHeapBudget.getReservedBytes()).isZero();
    } finally {
      GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(budget);
    }
  }

  /** Parallel relationships that must all be told apart, more than is kept: handed out where they were gathered. */
  @Test
  void manyParallelRelationshipsNextToANamedOne() {
    database.transaction(() -> {
      final MutableVertex[] nodes = new MutableVertex[4];
      for (int i = 0; i < nodes.length; i++)
        nodes[i] = database.newVertex("P").set("id", 40_000 + i, "age", 1, "team", "parallel").save();
      nodes[0].newEdge("K", nodes[1]);
      for (int i = 0; i < 10_000; i++)
        nodes[1].newEdge("K", nodes[2]);
      nodes[2].newEdge("K", nodes[3]);
    });
    final Object budget = GlobalConfiguration.QUERY_MAX_HEAP_RAM.getValue();
    try {
      GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(1L);
      final String query = "MATCH (s:P)-[r:K]->(p)-[:K*2]-(x) WHERE s.id = 40000 AND type(r) = 'K' RETURN DISTINCT p.id AS a, x.id AS x";
      assertThat(plan(query)).contains("ExpandToDistinctEnds");
      // Out and back over two of the parallel ones, or on to the last vertex: never back over r
      assertThat(pairs(query)).isEqualTo(Set.of(List.of(40_001, 40_001), List.of(40_001, 40_003)));
    } finally {
      GlobalConfiguration.QUERY_MAX_HEAP_RAM.setValue(budget);
    }
  }

  private Set<List<Object>> pairs(final String query) {
    final Set<List<Object>> result = new HashSet<>();
    try (final ResultSet rs = database.query("opencypher", query)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        result.add(List.of(row.<Object>getProperty("a"), row.<Object>getProperty("x")));
      }
    }
    return result;
  }

  private String plan(final String query) {
    try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query, Map.of("id", 0))) {
      return rs.getExecutionPlan().map(p -> p.prettyPrint(0, 2)).orElse("");
    }
  }

  private long single(final String query, final Map<String, Object> parameters) {
    try (final ResultSet rs = database.query("opencypher", query, parameters)) {
      final Object n = rs.next().getProperty("n");
      return n == null ? -1 : ((Number) n).longValue();
    }
  }

  private List<Map<String, Object>> rows(final String query) {
    final List<Map<String, Object>> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        rows.add(row.toMap());
      }
    }
    return rows;
  }
}
