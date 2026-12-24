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
import com.arcadedb.database.Identifiable;
import com.arcadedb.database.RID;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.LightEdgeRID;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.traversal.TraversalPath;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression tests for what follows a Cypher label write. A label is a type, so a label write rewrites the vertex and its
 * edges under new RIDs: every other reference to the node (another alias, a later row, a list, a path, a row already emitted
 * or buffered, the outer row of a {@code CALL} body) must follow the replacement.
 *
 * The tests of the issues whose setup is compatible are flat in this class, each group preceded by the description of
 * its issue; a nested class keeps its own fixture.
 */
class CypherLabelWriteRebindRegressionTest extends TestHelper {
  /*
   * Issue #11764 (with #11670 and #11763): a label write rewrites the vertex under a new RID, and the row's bindings that held
   * the original - another alias, a list, a path - must follow it, or a later traversal from them misses the relationships
   * the rewrite moved, and a path reports a relationship that is no longer incident to its endpoint.
   */
  // Regression: #11764
  /** #11670, LEFT: no label write, the relationship is found from the node kept in the list. */
  @Test
  void withoutALabelWriteTheListBoundNodeReachesItsRelationship() {
    final List<Result> rows = rows("""
        CREATE (n:Person {id: 73})-[r:KNOWS {id: 10}]->(m:Person {id: 74})
        WITH n AS n1, n AS n2, [n] AS alias2, m
        WITH n1, alias2[0] AS n3, m
        OPTIONAL MATCH (n3)-[r:KNOWS]->(m)
        RETURN n1, n3, r, m""");
    assertThat(rows).hasSize(1);
    assertThat(rows.getFirst().<Object>getProperty("r")).isNotNull();
  }

  // Regression: #11764
  /** #11670, RIGHT: a temporary label set and removed through FOREACH must not lose the relationship. */
  @Test
  void aLabelRoundTripThroughForeachKeepsTheListBoundNodeConnected() {
    final List<Result> rows = rows("""
        CREATE (n:Person {id: 73})-[r:KNOWS {id: 10}]->(m:Person {id: 74})
        WITH n AS n1, n AS n2, [n] AS alias2, m
        FOREACH (x IN [n1] | SET x:__oracle_tmp)
        FOREACH (x IN [n2] | SET x:__oracle_tmp)
        FOREACH (x IN [n1] | REMOVE x:__oracle_tmp)
        FOREACH (x IN [n2] | REMOVE x:__oracle_tmp)
        WITH n1, alias2[0] AS n3, m
        OPTIONAL MATCH (n3)-[r:KNOWS]->(m)
        RETURN n1, n3, r, m""");
    assertThat(rows).hasSize(1);
    final Result row = rows.getFirst();
    assertThat(row.<Object>getProperty("r")).isNotNull();
    assertThat(row.<Object>getProperty("n3")).isNotNull();
    assertThat(identity(row, "n1")).isEqualTo(identity(row, "n3"));

    // The graph still holds the two nodes and the one relationship, none of them carrying the temporary label
    assertThat(count("MATCH (n) RETURN count(n) AS c")).isEqualTo(2L);
    assertThat(count("MATCH ()-[r:KNOWS]->() RETURN count(r) AS c")).isEqualTo(1L);
    assertThat(count("MATCH (n:__oracle_tmp) RETURN count(n) AS c")).isEqualTo(0L);
  }

  // Regression: #11764
  /** A list holding the same node twice: the second iteration binds the record the first one produced. */
  @Test
  void aLaterIterationBindsTheRecordAnEarlierIterationReplaced() {
    database.transaction(() -> database.command("opencypher", "CREATE (:Person {id: 1})-[:KNOWS]->(:Person {id: 2})"));
    rows("""
        MATCH (n:Person {id: 1})
        FOREACH (x IN [n, n] | CREATE (:Seen {ls: labels(x)}) SET x:Tmp)""");
    final List<Result> seen = rows("MATCH (s:Seen) RETURN s.ls AS ls ORDER BY size(s.ls)");
    assertThat(seen).hasSize(2);
    assertThat(seen.get(0).<List<String>>getProperty("ls")).containsExactly("Person");
    assertThat(seen.get(1).<List<String>>getProperty("ls")).containsExactlyInAnyOrder("Person", "Tmp");
  }

  // Regression: #11764
  /**
   * Several rows hold the same node, and each one's FOREACH replaces it again: a row buffered before a later row's
   * replacement is served with the live record, not with the intermediate one the later row deleted.
   */
  @Test
  void aRowServedAfterALaterRowsLabelWriteHoldsTheLiveRecord() {
    database.transaction(() -> database.command("opencypher", "CREATE (:Person {id: 1})-[:KNOWS]->(:Person {id: 2})"));
    final List<Result> rows = rows("""
        MATCH (n:Person {id: 1})
        UNWIND [1, 2, 3] AS i
        WITH n, [n] AS held, i
        FOREACH (x IN [n] | SET x:Tmp REMOVE x:Tmp)
        WITH n, held, i
        OPTIONAL MATCH (h)-[r:KNOWS]->(m) WHERE h = held[0]
        RETURN i, n, held[0] AS h, r""");
    assertThat(rows).hasSize(3);
    final Object live = identity(rows.get(2), "n");
    for (final Result row : rows) {
      assertThat(identity(row, "n")).as("row %s", row).isEqualTo(live);
      assertThat(identity(row, "h")).as("row %s", row).isEqualTo(live);
      assertThat(row.<Object>getProperty("r")).as("row %s", row).isNotNull();
    }
    assertThat(count("MATCH (n:Person) RETURN count(n) AS c")).isEqualTo(2L);
  }

  // Regression: #11764
  /**
   * FOREACH buffers a batch of rows before serving them: a label write of a step downstream (a CALL body) replaces the node
   * the rows still buffered hold, and they are served with the live record.
   */
  @Test
  void aRowBufferedByForeachFollowsALabelWriteOfALaterStep() {
    database.transaction(() -> database.command("opencypher", "CREATE (:Person {id: 1})-[:KNOWS]->(:Person {id: 2})"));
    final List<Result> rows = rows("""
        MATCH (n:Person {id: 1})
        UNWIND [1, 2, 3] AS i
        WITH n, [n] AS held, i
        FOREACH (x IN [i] | SET n.seen = x)
        CALL (n) { SET n:Tmp REMOVE n:Tmp }
        WITH i, n, held
        OPTIONAL MATCH (h)-[r:KNOWS]->() WHERE h = held[0]
        RETURN i, n, held[0] AS h, r""");
    assertThat(rows).hasSize(3);
    final Object live = identity(rows.get(2), "n");
    for (final Result row : rows) {
      assertThat(identity(row, "n")).as("row %s", row).isEqualTo(live);
      assertThat(identity(row, "h")).as("row %s", row).isEqualTo(live);
      assertThat(row.<Object>getProperty("r")).as("row %s", row).isNotNull();
    }
    assertThat(count("MATCH (n:Person) RETURN count(n) AS c")).isEqualTo(2L);
    assertThat(count("MATCH (n:Tmp) RETURN count(n) AS c")).isEqualTo(0L);
  }

  // Regression: #11764
  /**
   * A CALL subquery serves the rows of a batch after running the body of each: a row produced before a later row's body
   * replaced the same node is served with the live record, not the intermediate one that body deleted.
   */
  @Test
  void aRowProducedByCallFollowsALaterRowsLabelWrite() {
    database.transaction(() -> database.command("opencypher", "CREATE (:Person {id: 1})-[:KNOWS]->(:Person {id: 2})"));
    final List<Result> rows = rows("""
        MATCH (n:Person {id: 1})
        UNWIND [1, 2, 3] AS i
        WITH n, [n] AS held, i
        CALL (n) { SET n:Tmp REMOVE n:Tmp }
        WITH i, n, held
        OPTIONAL MATCH (h)-[r:KNOWS]->() WHERE h = held[0]
        RETURN i, n, held[0] AS h, r""");
    assertThat(rows).hasSize(3);
    final Object live = identity(rows.get(2), "n");
    for (final Result row : rows) {
      assertThat(identity(row, "n")).as("row %s", row).isEqualTo(live);
      assertThat(row.<Object>getProperty("r")).as("row %s", row).isNotNull();
    }
  }

  // Regression: #11764
  /** The same through a direct SET/REMOVE, without FOREACH: the alias in the list follows the rewrite. */
  @Test
  void aDirectLabelRoundTripKeepsTheListBoundNodeConnected() {
    final List<Result> rows = rows("""
        CREATE (n:Person {id: 73})-[r:KNOWS {id: 10}]->(m:Person {id: 74})
        WITH n AS n1, [n] AS alias2, m
        SET n1:__oracle_tmp
        REMOVE n1:__oracle_tmp
        WITH n1, alias2[0] AS n3, m
        OPTIONAL MATCH (n3)-[r:KNOWS]->(m)
        RETURN n1, n3, r""");
    assertThat(rows).hasSize(1);
    assertThat(rows.getFirst().<Object>getProperty("r")).isNotNull();
  }

  // Regression: #11764
  /** #11763: after REMOVE on the path's end node, the path's relationship is still incident to it, on both sides. */
  @Test
  void aPathKeepsARelationshipIncidentToItsEndpointAfterALabelWrite() {
    for (final boolean barrier : new boolean[] { false, true }) {
      database.transaction(() -> database.command("opencypher", "MATCH (n) DETACH DELETE n"));
      database.transaction(() -> {
        database.command("opencypher", """
            CREATE (b:l0:l1:l10:l11:l2:l3:l4:l5:l6:l7:l8)-[:rt8]->
                   (a:l0:l1:l11:l2:l3:l4 {klist: ['if', '6qLOL', 'Ad']})""");
        database.command("opencypher", """
            MATCH (a:l0 {klist: ['if', '6qLOL', 'Ad']})
            CREATE (a)-[:rt0]->(a)""");
      });

      final String probeSet = barrier ? """
          FOREACH (probe0 IN CASE WHEN n0 IS NOT NULL AND valueType(n0) STARTS WITH 'NODE' THEN [n0] ELSE [] END |
            SET probe0:__oracle_tmp_node)
          FOREACH (probe1 IN CASE WHEN n1 IS NOT NULL AND valueType(n1) STARTS WITH 'NODE' THEN [n1] ELSE [] END |
            SET probe1:__oracle_tmp_node)
          """ : "";
      final String probeRemove = barrier ? """
          FOREACH (probe0 IN CASE WHEN n0 IS NOT NULL AND valueType(n0) STARTS WITH 'NODE' THEN [n0] ELSE [] END |
            REMOVE probe0:__oracle_tmp_node)
          FOREACH (probe1 IN CASE WHEN n1 IS NOT NULL AND valueType(n1) STARTS WITH 'NODE' THEN [n1] ELSE [] END |
            REMOVE probe1:__oracle_tmp_node)
          """ : "";

      final List<Result> rows = rows("""
          UNWIND ['load_1', 'load_2'] AS alias0
          OPTIONAL MATCH p0 = (n0:l2|l11|l4|l1|l0 {klist: ['if', '6qLOL', 'Ad']})-[:rt8|rt0*1]-(n1)
          WITH *
          WHERE n1 IS NOT NULL
          REMOVE n1:l3
          """ + probeSet + """
          WITH alias0, n0, n1, p0,
               [label IN labels(n0) WHERE label <> '__oracle_tmp_node'] AS n0Labels,
               [label IN labels(n1) WHERE label <> '__oracle_tmp_node'] AS n1Labels,
               n1 = nodes(p0)[size(nodes(p0)) - 1] AS pathEndMatchesN1,
               (n1 = startNode(relationships(p0)[0]) OR n1 = endNode(relationships(p0)[0])) AS edgeTouchesN1
          """ + probeRemove + """
          RETURN alias0, n0Labels, n1Labels, pathEndMatchesN1, edgeTouchesN1""");

      assertThat(rows).as("barrier=%s", barrier).hasSize(4);
      for (final Result row : rows) {
        assertThat(row.<Boolean>getProperty("pathEndMatchesN1")).as("barrier=%s %s", barrier, row).isTrue();
        assertThat(row.<Boolean>getProperty("edgeTouchesN1")).as("barrier=%s %s", barrier, row).isTrue();
      }
    }
  }

  private List<Result> rows(final String query) {
    final List<Result> rows = new ArrayList<>();
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", query)) {
        while (rs.hasNext())
          rows.add(rs.next());
      }
    });
    return rows;
  }

  private long count(final String query) {
    try (final ResultSet rs = database.query("opencypher", query)) {
      return ((Number) rs.next().getProperty("c")).longValue();
    }
  }

  private static Object identity(final Result row, final String column) {
    final Object value = row.getProperty(column);
    return value instanceof Identifiable identifiable ? identifiable.getIdentity() : value;
  }

  /*
   * Issue #10614: a label write rewrites the vertex and every incident edge under new RIDs and deletes the originals. A row
   * that left the write step before a LATER row's label write still held the deleted records - in a path, in a node - and
   * was answered with them: the Bolt serializer failed with "Record #4:0 not found", and HTTP answered RIDs of records that no
   * longer exist. Every row a statement answers must hold the live records, wherever it was buffered when the write ran.
   */
  // Regression: #10614
  /** The reporter's query: row 1 (13) removes nothing, row 2 (27) removes l9 and so rewrites 27 and both relationships. */
  @Test
  void aPathOfAnEarlierRowFollowsALaterRowsLabelRemoval() {
    database.transaction(() -> database.command("opencypher", "CREATE (a {id: 13})-[:rt9]->(b:l9 {id: 27}), (b)-[:rt8]->(a)"));

    final List<Result> rows = rows("""
        MATCH p0 = (n0) <-[:rt7|rt8|rt9*1]-()
        WITH n0 AS n1, p0 AS p1, n0.k4 AS alias2
        WHERE n1.id IN [13, 27]
        REMOVE n1.k10, n1:l9:l7
        RETURN DISTINCT alias2, n1, p1""");

    assertThat(rows).hasSize(2);
    final List<Integer> ids = new ArrayList<>();
    for (final Result row : rows) {
      assertThat(row.<Object>getProperty("alias2")).isNull();
      final Vertex n1 = row.getProperty("n1");
      assertLive(n1);
      ids.add(n1.getInteger("id"));

      final TraversalPath p1 = row.getProperty("p1");
      assertLivePath(p1);
      assertThat(p1.getVertices().getFirst().getIdentity()).isEqualTo(n1.getIdentity());
      assertThat(p1.getVertices().getLast().getInteger("id")).isEqualTo(n1.getInteger("id") == 13 ? 27 : 13);
      assertThat(p1.getEdges().getFirst().getTypeName()).isEqualTo(n1.getInteger("id") == 13 ? "rt8" : "rt9");
    }
    assertThat(ids).containsExactlyInAnyOrder(13, 27);

    // Removing a label a node does not have is a no-op; the one that had it lost it, and the graph kept both relationships
    assertThat(count("MATCH (n:l9) RETURN count(n) AS c")).isZero();
    assertThat(count("MATCH (n) RETURN count(n) AS c")).isEqualTo(2L);
    assertThat(count("MATCH ()-[r]->() RETURN count(r) AS c")).isEqualTo(2L);
  }

  // Regression: #10614
  /**
   * What the clauses after the write read from an earlier row is the live graph too: the node a later row relabelled no
   * longer reports the label, and the relationships of the path still join its nodes. As Neo4j answers: a node is a
   * reference, so every row sees it as it is after the write.
   */
  @Test
  void theClausesAfterTheWriteReadTheLiveRecordsOfAnEarlierRow() {
    database.transaction(() -> database.command("opencypher", "CREATE (a {id: 13})-[:rt9]->(b:l9 {id: 27}), (b)-[:rt8]->(a)"));

    final List<Result> rows = rows("""
        MATCH p0 = (n0)<-[:rt8|rt9]-()
        WITH n0 AS n1, p0 AS p1 ORDER BY n0.id
        REMOVE n1:l9
        WITH n1, p1
        RETURN n1.id AS id,
               [x IN nodes(p1) | labels(x)] AS ls,
               [r IN relationships(p1) WHERE startNode(r) IN nodes(p1) AND endNode(r) IN nodes(p1)] AS joined""");

    assertThat(rows).hasSize(2);
    for (final Result row : rows) {
      final List<List<String>> labels = row.getProperty("ls");
      assertThat(labels).as("row %s", row.<Object>getProperty("id")).hasSize(2);
      for (final List<String> nodeLabels : labels)
        assertThat(nodeLabels).as("row %s", row.<Object>getProperty("id")).doesNotContain("l9");
      assertThat(row.<List<?>>getProperty("joined")).as("row %s", row.<Object>getProperty("id")).hasSize(1);
    }
  }

  // Regression: #10614
  /** The same through SET: row 1's path holds the node row 2 relabels. */
  @Test
  void aPathOfAnEarlierRowFollowsALaterRowsLabelSet() {
    database.transaction(() -> database.command("opencypher", "CREATE (a:A {id: 1})-[:E]->(b:B {id: 2}), (b)-[:E]->(a)"));

    final List<Result> rows = rows("""
        MATCH p = (n)<-[:E]-()
        WITH n, p ORDER BY n.id
        FOREACH (x IN CASE WHEN n.id = 2 THEN [n] ELSE [] END | SET x:Tagged)
        RETURN n, p""");

    assertThat(rows).hasSize(2);
    for (final Result row : rows) {
      assertLive(row.getProperty("n"));
      assertLivePath(row.getProperty("p"));
    }

    final List<Result> direct = rows("""
        MATCH p = (n)<-[:E]-()
        WITH n, p ORDER BY n.id
        SET n:Again
        RETURN n, p""");
    assertThat(direct).hasSize(2);
    for (final Result row : direct) {
      final Vertex n = row.getProperty("n");
      assertLive(n);
      assertThat(n.getTypeName()).contains("Again");
      assertLivePath(row.getProperty("p"));
    }
  }

  // Regression: #10614
  /** The same through MERGE ... ON CREATE SET n:Label: row 1's path holds the node row 2's merge relabels. */
  @Test
  void aPathOfAnEarlierRowFollowsALaterRowsMergeLabelSet() {
    database.transaction(() -> database.command("opencypher", "CREATE (a:A {id: 1})-[:E]->(b:B {id: 2}), (b)-[:E]->(a)"));

    final List<Result> rows = rows("""
        MATCH p = (n)<-[:E]-()
        WITH n, p ORDER BY n.id
        MERGE (n)-[:SEEN]->(:Seen {id: n.id})
          ON CREATE SET n:Tagged
        RETURN n, p""");

    assertThat(rows).hasSize(2);
    for (final Result row : rows) {
      final Vertex n = row.getProperty("n");
      assertLive(n);
      assertThat(n.getTypeName()).contains("Tagged");
      assertLivePath(row.getProperty("p"));
    }

    // A clause after the MERGE reads the live nodes of an earlier row's path too
    database.transaction(() -> database.command("opencypher", "MATCH (n) DETACH DELETE n"));
    database.transaction(() -> database.command("opencypher", "CREATE (a:A {id: 1})-[:E]->(b:B {id: 2}), (b)-[:E]->(a)"));
    final List<Result> read = rows("""
        MATCH p = (n)<-[:E]-()
        WITH n, p ORDER BY n.id
        MERGE (n)-[:SEEN]->(:Seen {id: n.id})
          ON CREATE SET n:Tagged
        WITH n, p
        RETURN n.id AS id, [x IN nodes(p) | labels(x)] AS ls""");
    assertThat(read).hasSize(2);
    for (final Result row : read)
      for (final List<String> nodeLabels : row.<List<List<String>>>getProperty("ls"))
        assertThat(nodeLabels).as("row %s", row.<Object>getProperty("id")).contains("Tagged");
  }

  // Regression: #10614
  /**
   * A row that left the write step in an earlier batch and waits in a barrier (ORDER BY) when a row of a later batch relabels
   * a node it holds: the statement answers it with the live records.
   */
  @Test
  void aRowBufferedDownstreamFollowsALabelWriteOfALaterBatch() {
    database.transaction(() -> database.command("opencypher", "CREATE (a:L {id: 1})-[:E]->(b {id: 2})"));

    final List<Result> rows = rows("""
        UNWIND range(1, 250) AS i
        MATCH p = (a {id: 1})-[:E]->(b)
        WITH i, p, a, CASE WHEN i = 250 THEN a ELSE null END AS target
        REMOVE target:L
        RETURN i, a, p ORDER BY i DESC""");

    assertThat(rows).hasSize(250);
    final RID live = rows.getFirst().<Vertex>getProperty("a").getIdentity();
    for (final Result row : rows) {
      final Vertex a = row.getProperty("a");
      assertLive(a);
      assertThat(a.getIdentity()).as("row %s", row.<Object>getProperty("i")).isEqualTo(live);
      assertLivePath(row.getProperty("p"));
    }
    assertThat(count("MATCH (n:L) RETURN count(n) AS c")).isZero();

    // A single returned node is also the row's element, which is what the HTTP JSON answers with: it is the live one too
    database.transaction(() -> database.command("opencypher", "MATCH (n {id: 1}) SET n:L"));
    final List<Result> single = rows("""
        UNWIND range(1, 250) AS i
        MATCH (a {id: 1})
        WITH i, a, CASE WHEN i = 250 THEN a ELSE null END AS target
        REMOVE target:L
        WITH i, a ORDER BY i DESC
        RETURN a""");
    assertThat(single).hasSize(250);
    final RID liveSingle = single.getFirst().<Vertex>getProperty("a").getIdentity();
    for (final Result row : single) {
      assertThat(row.<Vertex>getProperty("a").getIdentity()).isEqualTo(liveSingle);
      assertThat(row.getElement().orElseThrow().getIdentity()).isEqualTo(liveSingle);
      assertThat(row.toJSON().getString("@rid")).isEqualTo(liveSingle.toString());
    }
  }

  // Regression: #10614
  /**
   * A RETURN DISTINCT projected the rows before a later batch's label write with the original node, and the rows after it
   * with the replacement, so it told the same node apart: once both are live they are one row, as Neo4j answers.
   */
  @Test
  void aDistinctAnswersOnceANodeReplacedBetweenItsRows() {
    database.transaction(() -> database.command("opencypher", "CREATE (:L {id: 1})"));

    final String query = """
        UNWIND range(1, 250) AS i
        MATCH (a {id: 1})
        WITH i, a, CASE WHEN i = 180 THEN a ELSE null END AS target
        REMOVE target:L
        RETURN DISTINCT a""";
    final List<Result> rows = rows(query);
    assertThat(rows).hasSize(1);
    final Vertex a = rows.getFirst().getProperty("a");
    assertLive(a);
    assertThat(rows.getFirst().getElement().orElseThrow().getIdentity()).isEqualTo(a.getIdentity());

    database.transaction(() -> database.command("opencypher", "MATCH (n) SET n:L"));
    final List<Result> profiled = rows("PROFILE " + query);
    assertThat(profiled).hasSize(1);
    assertLive(profiled.getFirst().getProperty("a"));

    // The same over a star: the columns are the variables the row returns
    database.transaction(() -> database.command("opencypher", "MATCH (n) SET n:L"));
    final List<Result> star = rows("""
        UNWIND range(1, 250) AS i
        MATCH (a {id: 1})
        WITH i, a, CASE WHEN i = 180 THEN a ELSE null END AS target
        REMOVE target:L
        WITH a
        RETURN DISTINCT *""");
    assertThat(star).hasSize(1);
    assertLive(star.getFirst().getProperty("a"));
  }

  // Regression: #10614
  /**
   * The DISTINCT collapses the original and the replacement where it runs, before SKIP and LIMIT: a pass over the answered rows
   * could not bring back a row SKIP dropped in place of the duplicate.
   */
  @Test
  void aDistinctCollapsesAReplacedNodeBeforeSkipAndLimit() {
    final String query = """
        UNWIND range(1, 250) AS i
        MATCH (a {id: 1})
        WITH i, a, CASE WHEN i = 180 THEN a ELSE null END AS target
        REMOVE target:L
        RETURN DISTINCT a""";

    database.transaction(() -> database.command("opencypher", "CREATE (:L {id: 1})"));
    assertThat(rows(query + " SKIP 1")).isEmpty();

    database.transaction(() -> database.command("opencypher", "MATCH (n) SET n:L"));
    final List<Result> limited = rows(query + " LIMIT 5");
    assertThat(limited).hasSize(1);
    assertLive(limited.getFirst().getProperty("a"));
  }

  // Regression: #10614
  /** WITH DISTINCT, and a DISTINCT over a list and a path holding the replaced node, collapse the same way. */
  @Test
  void aWithDistinctAndADistinctOverListsAndPathsCollapseAReplacedNode() {
    database.transaction(() -> database.command("opencypher", "CREATE (:L {id: 1})-[:E]->(:M {id: 2})"));

    final List<Result> withDistinct = rows("""
        UNWIND range(1, 250) AS i
        MATCH (a {id: 1})
        WITH i, a, CASE WHEN i = 180 THEN a ELSE null END AS target
        REMOVE target:L
        WITH DISTINCT a
        RETURN a.id AS id""");
    assertThat(withDistinct).hasSize(1);

    database.transaction(() -> database.command("opencypher", "MATCH (n {id: 1}) SET n:L"));
    final List<Result> lists = rows("""
        UNWIND range(1, 250) AS i
        MATCH p = (a {id: 1})-[:E]->(b)
        WITH i, a, p, CASE WHEN i = 180 THEN a ELSE null END AS target
        REMOVE target:L
        RETURN DISTINCT [a] AS held, p""");
    assertThat(lists).hasSize(1);
    final Result row = lists.getFirst();
    assertLivePath(row.getProperty("p"));
    final List<Vertex> held = row.getProperty("held");
    assertLive(held.getFirst());
  }

  // Regression: #10614
  /**
   * A later branch of a write UNION relabels the node an earlier branch returned: the row of the earlier branch is answered
   * with the live record, and UNION (not ALL) answers the node once.
   */
  @Test
  void aRowOfAnEarlierUnionBranchFollowsALaterBranchsLabelWrite() {
    database.transaction(() -> database.command("opencypher", "CREATE (:L {id: 1})-[:E]->(:M {id: 2})"));

    final List<Result> all = rows("""
        MATCH p = (n:L {id: 1})-[:E]->() RETURN n, p
        UNION ALL
        MATCH p = (n:L {id: 1})-[:E]->() REMOVE n:L RETURN n, p""");
    assertThat(all).hasSize(2);
    final RID live = all.get(1).<Vertex>getProperty("n").getIdentity();
    for (final Result row : all) {
      assertLive(row.getProperty("n"));
      assertThat(row.<Vertex>getProperty("n").getIdentity()).isEqualTo(live);
      assertLivePath(row.getProperty("p"));
    }

    database.transaction(() -> database.command("opencypher", "MATCH (n {id: 1}) SET n:L"));
    final List<Result> distinct = rows("""
        MATCH (n:L {id: 1}) RETURN n
        UNION
        MATCH (n:L {id: 1}) REMOVE n:L RETURN n""");
    assertThat(distinct).hasSize(1);
    assertLive(distinct.getFirst().getProperty("n"));
    assertThat(count("MATCH (n:L) RETURN count(n) AS c")).isZero();
  }

  // Regression: #10614
  /** The same for a write UNION inside a CALL body, whose branches run seeded with the outer row. */
  @Test
  void aUnionInsideACallBodyAnswersAReplacedNodeOnce() {
    database.transaction(() -> database.command("opencypher", "CREATE (:L {id: 1})"));

    final List<Result> rows = rows("""
        CALL {
          MATCH (n:L) RETURN n
          UNION
          MATCH (n:L) REMOVE n:L RETURN n
        }
        RETURN n""");
    assertThat(rows).hasSize(1);
    assertLive(rows.getFirst().getProperty("n"));
  }

  // Regression: #10614
  /**
   * A path through a lightweight relationship: relabelling its endpoint re-creates the relationship with an identity of its
   * own (the endpoints are its identity), and the DISTINCT still reads the path before and after the write as one path.
   */
  @Test
  void aDistinctPathThroughALightweightRelationshipCollapsesAcrossTheWrite() {
    database.getSchema().buildEdgeType().withName("Light").withLightweight(true).create();
    database.transaction(() -> database.command("opencypher", "CREATE (:L {id: 1})-[:Light]->(:M {id: 2})"));

    final String query = """
        UNWIND range(1, 250) AS i
        MATCH p = (a {id: 1})-[:Light]->(b)
        WITH i, p, CASE WHEN i = 180 THEN a ELSE null END AS target
        REMOVE target:L
        RETURN DISTINCT p""";
    final List<Result> rows = rows(query);
    assertThat(rows).hasSize(1);
    assertLivePath(rows.getFirst().getProperty("p"));

    database.transaction(() -> database.command("opencypher", "MATCH (n {id: 1}) SET n:L"));
    assertThat(rows(query + " SKIP 1")).isEmpty();
  }

  // Regression: #10614
  /** PROFILE drains the statement as well, and answers the same live rows. */
  @Test
  void aProfiledStatementAnswersTheLiveRecords() {
    database.transaction(() -> database.command("opencypher", "CREATE (a {id: 13})-[:rt9]->(b:l9 {id: 27}), (b)-[:rt8]->(a)"));

    final List<Result> rows = rows("""
        PROFILE MATCH p0 = (n0) <-[:rt8|rt9]-()
        WITH n0 AS n1, p0 AS p1 ORDER BY n1.id
        REMOVE n1:l9
        RETURN n1, p1""");

    assertThat(rows).hasSize(2);
    for (final Result row : rows) {
      assertLive(row.getProperty("n1"));
      assertLivePath(row.getProperty("p1"));
    }
  }

  private void assertLivePath(final TraversalPath path) {
    assertThat(path).isNotNull();
    final List<Vertex> vertices = path.getVertices();
    final List<Edge> edges = path.getEdges();
    assertThat(vertices).hasSize(edges.size() + 1);
    for (final Vertex vertex : vertices)
      assertLive(vertex);
    for (int i = 0; i < edges.size(); i++) {
      final Edge edge = edges.get(i);
      // A lightweight relationship has no record of its own: the endpoints below are what make it live
      if (!(edge.getIdentity() instanceof LightEdgeRID))
        assertLive(edge);
      final RID from = vertices.get(i).getIdentity();
      final RID to = vertices.get(i + 1).getIdentity();
      // Each relationship of the path joins the two nodes it sits between, in either direction
      assertThat(List.of(edge.getOut(), edge.getIn())).containsExactlyInAnyOrder(from, to);
    }
  }

  private void assertLive(final Identifiable record) {
    assertThat(record).isNotNull();
    assertThat(database.existsRecord(record.getIdentity())).as("record %s exists", record.getIdentity()).isTrue();
  }

  /*
   * Issues #6312 and #6313: a Cypher label write has to rewrite the vertex, because ArcadeDB reads a record's type
   * from the bucket it lives in and a label set is a type. The rewrite left every other reference to the node -
   * a second alias in the same row, the same node reached again by a later row of the same clause - pointing at the
   * deleted original, so the next REMOVE either failed to load the record (#6312) or followed its dangling edge-list
   * chunk on the way to deleting it a second time (#6313).
   */
  // Regression: #6312
  @Test
  void removeSurvivesUnwindFanoutOverTheSameNodes() {
    cypher("""
        CREATE (n2:l2:l11 {id:2,klist:['n2v']})-[:rt2]->
               (n1 {id:1,k11:'u'})-[:R {klist:[-1365794787,-485798932]}]->
               (n0 {id:0,k1:'v',klist:[1,2,3]})""");
    cypher("MATCH (n2 {id:2}) CREATE (:l11:l8:l1:l3:l5:l4:l9)-[:t]->(n2)");

    // One matched row, unwound into three by n0.klist: every row removes from the same two nodes, and the
    // first of them replaces n2's record.
    assertThat(countFanout("""
        OPTIONAL MATCH p0 = (n2)-[:rt2]->(n1 {k11:'u'})-[{klist:[-1365794787,-485798932]}]->(n0),
          (:l11:l8:l1:l3:l5:l4:l9)-[]->(n2)
        WITH *
        WHERE n0 IS NOT NULL
        UNWIND coalesce(n0.klist, []) AS alias3
        WITH *
        WHERE n2 IS NOT NULL
        REMOVE n0.k1, n2.klist, n2:l2:l11
        RETURN count(*) AS row_count""")).isEqualTo(3);

    assertThat(rowsFanout("MATCH (n {id:2}) RETURN labels(n) AS v")).containsExactly("[]");
    assertThat(rowsFanout("MATCH (n {id:2}) RETURN n.klist AS v")).containsExactly("null");
    assertThat(rowsFanout("MATCH (n {id:0}) RETURN n.k1 AS v")).containsExactly("null");

    // The relabelled vertex keeps both sides of its topology.
    assertThat(rowsFanout("MATCH (n {id:2})-[:rt2]->(other) RETURN other.id AS v")).containsExactly("1");
    assertThat(rowsFanout("MATCH (source)-[:t]->(n {id:2}) RETURN size(labels(source)) AS v")).containsExactly("7");
  }

  // Regression: #6312
  @Test
  void removeLabelSurvivesTheSameNodeMatchedOnSeveralRows() {
    cypher("CREATE (n0 {k9:true})-[:rt7]->(n1:l1 {tag:'middle'})-[:X]->(n2 {tag:'end'})");
    cypher("MATCH (n1 {tag:'middle'}) CREATE (n1)-[:c]->(:Extra)");

    // Two rowsFanout - the middle node has two outgoing edges - both binding the same n0 and n1.
    assertThat(countFanout("""
        UNWIND ['x'] AS alias0
        OPTIONAL MATCH (n2)<-[]-(n1)<-[:rt7]-(n0), p0=(n2)
        WHERE true
        WITH *
        WHERE n1 IS NOT NULL AND n0 IS NOT NULL
        REMOVE n0.k9, n1:l1
        RETURN count(*) AS row_count""")).isEqualTo(2);

    assertThat(rowsFanout("MATCH (n {tag:'middle'}) RETURN labels(n) AS v")).containsExactly("[]");
    assertThat(rowsFanout("MATCH (n)-[:rt7]->(m) RETURN m.tag AS v")).containsExactly("middle");
    assertThat(rowsFanout("MATCH (n {tag:'middle'})-[r]->(m) RETURN type(r) AS v")).containsExactlyInAnyOrder("X", "c");
    assertThat(rowsFanout("MATCH (n)-[:rt7]->() RETURN n.k9 AS v")).containsExactly("null");
  }

  // Regression: #6312
  @Test
  void removeLabelKeepsEdgeProperties() {
    cypher("CREATE (a:Keep:Drop {name:'a'})-[:E {w:7,tag:'out'}]->(b {name:'b'})");
    cypher("MATCH (a {name:'a'}) CREATE (c {name:'c'})-[:E {w:9,tag:'in'}]->(a)");
    cypher("MATCH (a {name:'a'}) CREATE (a)-[:E {w:11,tag:'loop'}]->(a)");

    cypher("MATCH (a:Drop) REMOVE a:Drop");

    assertThat(rowsFanout("MATCH (n {name:'a'}) RETURN labels(n) AS v")).containsExactly("[Keep]");
    assertThat(rowsFanout("MATCH ()-[r:E]->() RETURN r.tag + '=' + r.w AS v"))
        .containsExactlyInAnyOrder("out=7", "in=9", "loop=11");
    // The self-loop is migrated once, not once per direction.
    assertThat(rowsFanout("MATCH (n {name:'a'})-[r]->(n) RETURN count(r) AS v")).containsExactly("1");
  }

  // Regression: #6312
  @Test
  void addLabelKeepsEdgeProperties() {
    cypher("CREATE (a:Keep {name:'a'})-[:E {w:7,tag:'out'}]->(b {name:'b'})");
    cypher("MATCH (a {name:'a'}) CREATE (c {name:'c'})-[:E {w:9,tag:'in'}]->(a)");

    cypher("MATCH (a:Keep) SET a:Extra");

    assertThat(rowsFanout("MATCH (n {name:'a'}) RETURN labels(n) AS v")).containsExactly("[Extra, Keep]");
    assertThat(rowsFanout("MATCH ()-[r:E]->() RETURN r.tag + '=' + r.w AS v"))
        .containsExactlyInAnyOrder("out=7", "in=9");
  }

  // Regression: #6312
  @Test
  void aBoundPathFollowsItsRelabelledMembers() {
    cypher("CREATE (a:Keep:Drop {name:'a'})-[:E {w:7}]->(b {name:'b'})");

    // The path was bound before the label write, and the write moves one of its nodes. Reading the path
    // afterwards has to answer with the state that write left behind, not with the record it deleted.
    assertThat(writingRows("MATCH p = (a:Drop)-[:E]->(b) REMOVE a:Drop RETURN [n IN nodes(p) | labels(n)] AS v"))
        .containsExactly("[[Keep], []]");
    assertThat(rowsFanout("MATCH (n {name:'a'}) RETURN labels(n) AS v")).containsExactly("[Keep]");
    // The relationship the path carries is re-attached to the replacement, properties and all.
    assertThat(writingRows("MATCH p = (a:Keep)-[:E]->(b) REMOVE a:Keep RETURN [r IN relationships(p) | r.w] AS v"))
        .containsExactly("[7]");
  }

  // Regression: #6312
  @Test
  void aBoundLightweightEdgeFollowsTheEndpointThatMoved() {
    database.getSchema().buildEdgeType().withName("Light").withLightweight(true).create();
    cypher("CREATE (a:Keep:Drop {name:'a'})-[:Light]->(b {name:'b'})");

    // A lightweight edge is stored inside its two vertices, so relabelling one endpoint re-creates it. The row
    // still holding the original has to follow, or it answers with an endpoint that no longer exists.
    assertThat(writingRows("MATCH (a:Drop)-[r:Light]->(b) REMOVE a:Drop RETURN startNode(r).name + '->' + endNode(r).name AS v"))
        .containsExactly("a->b");
    assertThat(rowsFanout("MATCH (n {name:'a'})-[:Light]->(m) RETURN m.name AS v")).containsExactly("b");
  }

  // Regression: #6312
  @Test
  void aCollectedListFollowsItsRelabelledMembers() {
    cypher("CREATE (c:Gone {name:'c'})-[:E2]->(d {name:'d'})");

    assertThat(writingRows("MATCH (c:Gone) WITH collect(c) AS cs, c AS one REMOVE one:Gone RETURN [n IN cs | labels(n)] AS v"))
        .containsExactly("[[]]");
  }

  // Regression: #6312
  @Test
  void mergeOnMatchSetLabelKeepsEdgesAndRedirectsEveryAlias() {
    cypher("CREATE (a:Keep {name:'a'})-[:E {w:7}]->(b {name:'b'})");
    cypher("MATCH (a {name:'a'}) CREATE (c {name:'c'})-[:E {w:9}]->(a)");
    cypher("MATCH (a {name:'a'}) CREATE (a)-[:E {w:11}]->(a)");

    // ON MATCH SET n:Label rewrites the record exactly as a bare SET does. The row also binds the same node
    // under m, from the MATCH that fed the MERGE, and that alias has to follow it too.
    assertThat(writingRows("""
        MATCH (m {name:'a'})
        MERGE (n {name:'a'})
        ON MATCH SET n:Extra
        RETURN labels(m) AS v""")).containsExactly("[Extra, Keep]");

    assertThat(rowsFanout("MATCH (n {name:'a'}) RETURN labels(n) AS v")).containsExactly("[Extra, Keep]");
    // Edge properties survive, and the self-loop is one live edge rather than a dangling one.
    assertThat(rowsFanout("MATCH ()-[r:E]->() RETURN r.w AS v")).containsExactlyInAnyOrder("7", "9", "11");
    assertThat(rowsFanout("MATCH (n {name:'a'})-[r]->(n) RETURN count(r) AS v")).containsExactly("1");
    assertThat(rowsFanout("MATCH (n {name:'a'})-[:E]->(x) RETURN x.name AS v")).containsExactlyInAnyOrder("b", "a");
  }

  // Regression: #6312
  @Test
  void mergeOnMatchSetLabelSurvivesTheSameNodeOnSeveralRows() {
    cypher("CREATE (a:Keep {name:'a'})");

    // Three rowsFanout, all merging onto the same node: the first relabels it, the other two must recognise the
    // replacement rather than write through the record it deleted.
    assertThat(writingRows("""
        UNWIND [1,2,3] AS i
        MERGE (n {name:'a'})
        ON MATCH SET n:Extra
        RETURN labels(n) AS v""")).containsExactly("[Extra, Keep]", "[Extra, Keep]", "[Extra, Keep]");
    assertThat(rowsFanout("MATCH (n {name:'a'}) RETURN labels(n) AS v")).containsExactly("[Extra, Keep]");
  }

  // Regression: #6312
  @Test
  void removeLabelIsIdempotentAcrossRowsAndCountsOnce() {
    cypher("CREATE (a:Gone:Stay {name:'a'})");

    final int[] labelsRemoved = new int[1];
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher",
          "MATCH (a {name:'a'}) UNWIND [1,2,3] AS i REMOVE a:Gone RETURN count(*) AS row_count")) {
        assertThat(rs.hasNext()).isTrue();
        assertThat(((Number) rs.next().getProperty("row_count")).longValue()).isEqualTo(3);
        labelsRemoved[0] = rs.getStatistics().map(s -> s.getLabelsRemoved()).orElse(-1);
      }
    });

    assertThat(labelsRemoved[0]).isEqualTo(1);
    assertThat(rowsFanout("MATCH (n {name:'a'}) RETURN labels(n) AS v")).containsExactly("[Stay]");
  }

  // Regression: #6312
  @Test
  void addLabelIsIdempotentAcrossRowsAndCountsOnce() {
    // The mirror of the REMOVE case: SET runs the same replacement machinery, so a node relabelled on the
    // first row must be recognised as already carrying the label on the next two rather than replaced again.
    cypher("CREATE (a:Stay {name:'a'})");

    final int[] labelsAdded = new int[1];
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher",
          "MATCH (a {name:'a'}) UNWIND [1,2,3] AS i SET a:Extra RETURN count(*) AS row_count")) {
        assertThat(rs.hasNext()).isTrue();
        assertThat(((Number) rs.next().getProperty("row_count")).longValue()).isEqualTo(3);
        labelsAdded[0] = rs.getStatistics().map(s -> s.getLabelsAdded()).orElse(-1);
      }
    });

    assertThat(labelsAdded[0]).isEqualTo(1);
    assertThat(rowsFanout("MATCH (n {name:'a'}) RETURN labels(n) AS v")).containsExactly("[Extra, Stay]");
  }

  private long countFanout(final String query) {
    final long[] value = new long[1];
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", query)) {
        assertThat(rs.hasNext()).isTrue();
        value[0] = ((Number) rs.next().getProperty("row_count")).longValue();
      }
    });
    return value[0];
  }

  private List<String> rowsFanout(final String query) {
    return rowsFanout(query, false);
  }

  /**
   * Same as {@link #rowsFanout(String)} for a query that also writes, which the read-only entry point rejects.
   */
  private List<String> writingRows(final String query) {
    return rowsFanout(query, true);
  }

  private List<String> rowsFanout(final String query, final boolean writes) {
    final List<String> out = new ArrayList<>();
    database.transaction(() -> {
      try (final ResultSet rs = writes ? database.command("opencypher", query) : database.query("opencypher", query)) {
        while (rs.hasNext()) {
          final Result r = rs.next();
          out.add(String.valueOf(r.<Object>getProperty("v")));
        }
      }
    });
    return out;
  }

  private void cypher(final String query) {
    database.transaction(() -> database.command("opencypher", query));
  }

  /*
   * Issue #7022: returning the node itself after a variable-scoped {@code CALL (n0) { }} body removed one of its
   * labels answered {@code RecordNotFoundException: Record #7:0 not found} instead of the relabelled node.
   * <p>
   * A Cypher label is an ArcadeDB type and a type is a set of buckets, so there is no in-place retype: {@code REMOVE
   * n0:l11} rewrites the vertex under the remaining label and deletes the original, which changes its RID. The outer
   * row was left holding the record the body had just deleted, and the first thing that read through it - the final
   * {@code RETURN n0}, or the driver serializing the node it produced - failed on the RID that was gone.
   * <p>
   * The redirect that fixes it is {@code SubqueryStep.executeInnerQuery}'s
   * {@code LabelReplacements.of(context).redirect(outerRow)}, landed for issue #6977; it runs before
   * {@code refreshDocumentBindings}, which would otherwise re-read the outer binding by its dead RID. This class pins
   * the two dimensions of the report that #6977's own tests do not exercise, either of which could regress on its own:
   * the import is a <b>variable scope clause</b> ({@code CALL (n0)}) rather than {@code CALL (*)}, so it travels
   * through a different {@code filterSeedRow} branch, and the outer clause returns the <b>whole node</b> rather than
   * a derived value such as {@code labels(n)}, so nothing but the binding itself can carry the correction.
   * <p>
   * The body aggregates ({@code RETURN collect(...)}), which is what the report used and what makes the shape worth
   * pinning: an aggregating body emits a single row that carries none of the inner bindings, so the outer alias is
   * the only surviving reference to the moved node.
   * <p>
   * Plan coverage: every {@code CALL { }} shape here is declined by {@code CypherOptimizer} today - {@code EXPLAIN}
   * reports "Using Traditional Execution (Non-Optimized) / Reason: Query pattern not yet supported by optimizer" for
   * all of them - so the legacy pipeline is the only path these queries can take, and {@code SubqueryStep} is the only
   * place the redirect can live. Should the optimizer ever learn correlated subqueries, these assertions are what say
   * whether the new path kept the guarantee.
   */
  // Regression: #7022
  @Test
  void theReportedQueryReturnsTheRelabelledNode() {
    cypher("CREATE (:l11:l1 {id: 1})");

    // Verbatim from the report. Reading anything off the returned node is what used to throw: the row still held
    // the record REMOVE deleted, so reloading it answered "Record #7:0 not found".
    final List<String> rowsScopedCall = writingRowsScopedCall("""
        OPTIONAL MATCH (n0)
        WITH * WHERE n0 IS NOT NULL
        CALL (n0) {
          REMOVE n0:l11
          RETURN collect(toStringOrNull(1)) AS alias3
        }
        RETURN n0""", row -> {
      final Vertex node = row.getProperty("n0");
      // asVertex(true) forces a reload from storage, which is the read the reported failure came out of.
      final Vertex reloaded = node.asVertex(true);
      return reloaded.getTypeName() + "/" + reloaded.get("id");
    });

    assertThat(rowsScopedCall).containsExactly("l1/1");
    // The node is where the query said it is, with the label it said it has.
    assertThat(rowsScopedCall("MATCH (n) RETURN labels(n) AS v")).containsExactly("[l1]");
    assertThat(rowsScopedCall("MATCH (n:l1) RETURN n.id AS v")).containsExactly("1");
    assertThat(rowsScopedCall("MATCH (n:l11) RETURN n.id AS v")).isEmpty();
  }

  // Regression: #7022
  @Test
  void theAggregatingBodyKeepsItsOwnColumnAlongsideTheRedirectedNode() {
    cypher("CREATE (:l11:l1 {id: 1})");

    // The body's single aggregated row and the outer row are merged: the column the body produced has to survive
    // the redirect, and the node has to be the live one.
    assertThat(writingRowsScopedCall("""
        OPTIONAL MATCH (n0)
        WITH * WHERE n0 IS NOT NULL
        CALL (n0) {
          REMOVE n0:l11
          RETURN collect(toStringOrNull(1)) AS alias3
        }
        RETURN alias3[0] + '/' + head(labels(n0)) + '/' + n0.id AS v""")).containsExactly("1/l1/1");
  }

  // Regression: #7022
  @Test
  void everyAliasOfTheImportedNodeFollowsTheMove() {
    cypher("CREATE (:l11:l1 {id: 1})");

    // n1 is not imported into the body - only n0 is - but it names the same record, so the redirect has to reach it
    // too or the second alias answers with the vertex the body deleted.
    assertThat(writingRowsScopedCall("""
        MATCH (n0:l11)
        WITH n0, n0 AS n1, [n0] AS boxed
        CALL (n0) {
          REMOVE n0:l11
          RETURN collect(1) AS ignored
        }
        RETURN head(labels(n0)) + '/' + head(labels(n1)) + '/' + head(labels(boxed[0])) + '/' + n1.id AS v"""))
        .containsExactly("l1/l1/l1/1");
  }

  // Regression: #7022
  @Test
  void eachOuterRowFollowsTheNodeItsOwnBodyMoved() {
    cypher("CREATE (:l11:l1 {id: 1}) CREATE (:l11:l1 {id: 2}) CREATE (:l11:l1 {id: 3})");

    // Three distinct nodes, one relabelled per outer row: the redirect has to be per-record, not "the last thing
    // that moved".
    assertThat(writingRowsScopedCall("""
        OPTIONAL MATCH (n0)
        WITH * WHERE n0 IS NOT NULL
        CALL (n0) {
          REMOVE n0:l11
          RETURN collect(toStringOrNull(1)) AS alias3
        }
        RETURN head(labels(n0)) + '/' + n0.id AS v""")).containsExactlyInAnyOrder("l1/1", "l1/2", "l1/3");

    assertThat(rowsScopedCall("MATCH (n:l1) RETURN n.id AS v")).containsExactlyInAnyOrder("1", "2", "3");
  }

  // Regression: #7022
  @Test
  void theRedirectedNodeIsStillAnExpansionAnchorAfterTheCall() {
    cypher("CREATE (:l11:l1 {id: 1})-[:E {w: 7}]->(:l2 {id: 2})");

    // A label write re-creates every incident edge under new RIDs as well. The outer alias has to reach the
    // replacement's edge list, not the deleted vertex's, for a later MATCH to expand from it at all.
    assertThat(writingRowsScopedCall("""
        MATCH (n0:l11)
        CALL (n0) {
          REMOVE n0:l11
          RETURN collect(toStringOrNull(1)) AS alias3
        }
        WITH n0
        MATCH (n0)-[r:E]->(m)
        RETURN n0.id + '-[' + r.w + ']->' + m.id AS v""")).containsExactly("1-[7]->2");
  }

  // Regression: #7022
  @Test
  void theReportedShapeStillTakesTheLegacyPipeline() {
    cypher("CREATE (:l11:l1 {id: 1})");

    // A tripwire, not a requirement: nothing here wants the optimizer to keep declining correlated subqueries. It
    // fires the day CypherOptimizer learns them, which is precisely when the four assertions above stop covering
    // the path the reported query actually runs on - the redirect lives in SubqueryStep, and an optimized plan for
    // a CALL { } body would need its own. Answering it means re-running this class against the new plan and then
    // relaxing this assertion, never the other way round.
    final String plan = rowsScopedCall("""
        EXPLAIN OPTIONAL MATCH (n0)
        WITH * WHERE n0 IS NOT NULL
        CALL (n0) {
          REMOVE n0:l11
          RETURN collect(toStringOrNull(1)) AS alias3
        }
        RETURN n0""", false, row -> String.valueOf(row.<Object>getProperty("executionPlanAsString"))).getFirst();

    assertThat(plan)
        .as("CypherOptimizer declines every correlated CALL { } today, so SubqueryStep is the only place the "
            + "label-write redirect can live and the legacy pipeline is the only path this class covers. If this "
            + "fails the optimizer has learnt the shape: check that the optimized plan still points the outer row "
            + "at the replacement vertex, then update this assertion")
        .contains("Non-Optimized");
  }

  private List<String> rowsScopedCall(final String query) {
    return rowsScopedCall(query, false, row -> String.valueOf(row.<Object>getProperty("v")));
  }

  /**
   * Same as {@link #rowsScopedCall(String)} for a query that also writes, which the read-only entry point rejects.
   */
  private List<String> writingRowsScopedCall(final String query) {
    return rowsScopedCall(query, true, row -> String.valueOf(row.<Object>getProperty("v")));
  }

  private List<String> writingRowsScopedCall(final String query, final Function<Result, String> extractor) {
    return rowsScopedCall(query, true, extractor);
  }

  private List<String> rowsScopedCall(final String query, final boolean writes, final Function<Result, String> extractor) {
    final List<String> out = new ArrayList<>();
    database.transaction(() -> {
      try (final ResultSet rs = writes ? database.command("opencypher", query) : database.query("opencypher", query)) {
        while (rs.hasNext())
          out.add(extractor.apply(rs.next()));
      }
    });
    return out;
  }

  /*
   * Issue #6977: a label write inside a {@code CALL { }} body has to remember what it displaced for the whole
   * statement, not for one plan.
   * <p>
   * A label change rewrites the vertex under a new type, so the original record is deleted and every other reference
   * to it - including the next row of the same clause - has to be redirected to the replacement. {@code SubqueryStep}
   * builds a <b>fresh execution plan for every outer row</b>, so the map that does the redirecting was born and died
   * inside a single row: the second outer row reached the body still holding the vertex the first one had deleted, and
   * the write followed its dangling edge list into
   * {@code VertexNotFoundException: Vertex #x:0 does not exist, so it cannot be deleted}.
   * <p>
   * Two outer rows are all it takes; the report needed {@code CALL db.schema()} only because that is what multiplied
   * one matched row into eight.
   */
  // Regression: #6977
  @Test
  void removeLabelInsideASubqueryOutlivesTheRowItsPlanWasBuiltFor() {
    cypher("CREATE (b:Keep:Drop {name:'b'})-[:E {w:7}]->(a:Other:Drop {name:'a'})");

    // Three outer rowsSubquery, all binding the same node: the first relabels it, the other two must recognise the
    // replacement instead of writing through the record it deleted.
    assertThat(writingRowsSubquery("""
        UNWIND [1,2,3] AS i
        MATCH (n:Other {name:'a'})
        CALL (*) {
          REMOVE n:Drop
          RETURN n AS moved
        }
        RETURN moved.name + '/' + head(labels(moved)) + '/' + size(labels(moved)) AS v"""))
        .containsExactly("a/Other/1", "a/Other/1", "a/Other/1");

    assertThat(rowsSubquery("MATCH (n {name:'a'}) RETURN labels(n) AS v")).containsExactly("[Other]");
    // The relationship is re-attached to the replacement, with its properties, exactly once.
    assertThat(rowsSubquery("MATCH (x)-[r:E]->(y) RETURN x.name + '->' + y.name + '=' + r.w AS v")).containsExactly("b->a=7");
  }

  // Regression: #6977
  @Test
  void theOuterRowFollowsTheNodeTheSubqueryMoved() {
    cypher("CREATE (a:Other:Drop {name:'a'})");

    // The outer binding is the record the body deleted. Reading it after the CALL has to answer with the state the
    // write left behind, not with the vertex that is gone.
    assertThat(writingRowsSubquery("""
        MATCH (n:Other {name:'a'})
        CALL (*) {
          REMOVE n:Drop
          RETURN 1 AS ignored
        }
        RETURN labels(n) AS v""")).containsExactly("[Other]");
  }

  // Regression: #6977
  @Test
  void removeLabelSurvivesTwoLevelsOfNestedSubqueries() {
    cypher("CREATE (a:Other:Drop {name:'a'})");

    // The map reaches the innermost body only if it is inherited at every level. Two levels is where a future
    // change to the isReadOnly()/inherit() chain would silently stop propagating it, and one level would not
    // notice.
    assertThat(writingRowsSubquery("""
        UNWIND [1,2,3] AS i
        MATCH (n:Other {name:'a'})
        CALL (*) {
          CALL (*) {
            REMOVE n:Drop
            RETURN n AS innermost
          }
          RETURN innermost AS moved
        }
        RETURN moved.name + '/' + head(labels(moved)) + '/' + size(labels(moved)) AS v"""))
        .containsExactly("a/Other/1", "a/Other/1", "a/Other/1");

    assertThat(rowsSubquery("MATCH (n {name:'a'}) RETURN labels(n) AS v")).containsExactly("[Other]");
  }

  // Regression: #6977
  @Test
  void setLabelInsideASubqueryOutlivesTheRowItsPlanWasBuiltFor() {
    // The mirror of the REMOVE case: SET n:Label runs the same replacement machinery.
    cypher("CREATE (a:Base {name:'a'})");

    assertThat(writingRowsSubquery("""
        UNWIND [1,2,3] AS i
        MATCH (n:Base {name:'a'})
        CALL (*) {
          SET n:Extra
          RETURN n AS moved
        }
        RETURN labels(moved) AS v""")).containsExactly("[Base, Extra]", "[Base, Extra]", "[Base, Extra]");

    assertThat(rowsSubquery("MATCH (n {name:'a'}) RETURN labels(n) AS v")).containsExactly("[Base, Extra]");
  }

  // Regression: #6977
  @Test
  void mergeOnMatchSetLabelInsideASubqueryOutlivesTheRowItsPlanWasBuiltFor() {
    cypher("CREATE (a:Base {name:'a'})");

    // MERGE re-reads the node from storage on every row, so the body itself always finds the live record. What
    // does not survive on its own is the alias the OUTER row imported: the first row's ON MATCH SET moved the
    // record out from under it.
    assertThat(writingRowsSubquery("""
        MATCH (outer:Base {name:'a'})
        UNWIND [1,2,3] AS i
        CALL (*) {
          MERGE (n:Base {name:'a'})
          ON MATCH SET n:Extra
          RETURN n AS moved
        }
        RETURN labels(moved) + labels(outer) AS v"""))
        .containsExactly("[Base, Extra, Base, Extra]", "[Base, Extra, Base, Extra]", "[Base, Extra, Base, Extra]");

    assertThat(rowsSubquery("MATCH (n {name:'a'}) RETURN labels(n) AS v")).containsExactly("[Base, Extra]");
  }

  // Regression: #6977
  @Test
  void labelIsRemovedOnceAcrossEveryOuterRowOfTheSubquery() {
    cypher("CREATE (a:Other:Drop {name:'a'})");

    final int[] labelsRemoved = new int[1];
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", """
          UNWIND [1,2,3] AS i
          MATCH (n:Other {name:'a'})
          CALL (*) {
            REMOVE n:Drop
            RETURN 1 AS ignored
          }
          RETURN count(*) AS row_count""")) {
        assertThat(rs.hasNext()).isTrue();
        assertThat(((Number) rs.next().getProperty("row_count")).longValue()).isEqualTo(3);
        labelsRemoved[0] = rs.getStatistics().map(s -> s.getLabelsRemoved()).orElse(-1);
      }
    });

    assertThat(labelsRemoved[0]).isEqualTo(1);
  }

  // Regression: #6977
  @Test
  void theReportedSchemaCallAndSubqueryRemovalCompletes() {
    cypher("""
        CREATE (b:l0:l4:l6:l9:l10:l5 {k4: 'kN1omHAd', k8: 'b'})
          -[:rt5 {k3: true}]->
          (a:l11:l4 {k9: false, k8: 'a'})""");

    // CALL db.schema() yields one row per declared type, which fans the single matched row out into as many
    // invocations of the body - the shape the issue was reported with.
    final List<String> rowsSubquery = writingRowsSubquery("""
        CALL db.schema() YIELD name, type
        OPTIONAL MATCH (n5:l11 {k9: false}) <-[:rt5 {k3: true}]-
          (n6:l0&l4&l6&l9&l10&l5 {k4: "kN1omHAd"})
        WITH *
        WHERE n5 IS NOT NULL AND n6 IS NOT NULL
        CALL (*) {
          REMOVE n5:l4
          RETURN n5 AS n20, n6 AS n21
        }
        RETURN n20.k8 + '/' + head(labels(n20)) + '/' + size(labels(n20)) + '/' + n21.k8 AS v""");

    assertThat(rowsSubquery).isNotEmpty();
    assertThat(rowsSubquery).containsOnly("a/l11/1/b");

    assertThat(rowsSubquery("MATCH (n {k8:'a'}) RETURN labels(n) AS v")).containsExactly("[l11]");
    assertThat(rowsSubquery("MATCH (n {k8:'b'})-[r:rt5]->(m) RETURN m.k8 + '=' + r.k3 AS v")).containsExactly("a=true");
  }

  private List<String> rowsSubquery(final String query) {
    return rowsSubquery(query, false);
  }

  /**
   * Same as {@link #rowsSubquery(String)} for a query that also writes, which the read-only entry point rejects.
   */
  private List<String> writingRowsSubquery(final String query) {
    return rowsSubquery(query, true);
  }

  private List<String> rowsSubquery(final String query, final boolean writes) {
    final List<String> out = new ArrayList<>();
    database.transaction(() -> {
      try (final ResultSet rs = writes ? database.command("opencypher", query) : database.query("opencypher", query)) {
        while (rs.hasNext()) {
          final Result r = rs.next();
          out.add(String.valueOf(r.<Object>getProperty("v")));
        }
      }
    });
    return out;
  }

  /*
   * Issue #13881: a CREATE that follows a label write used a node as the end of the relationship it created through the record the row
   * read, which the label write of a LATER row had already replaced, so the statement failed with "source vertex ... was deleted".
   * The MERGE, SET, REMOVE, FOREACH, DELETE and RETURN steps followed a replaced record to its live copy; the CREATE step did not.
   */
  // Regression: #13881
  /** The first row creates the node, the second one matches it and relabels it: the first row's node is replaced after the fact. */
  @Test
  void mergeOnMatchLabelThenCreateRelationshipFromTheNode() {
    final long created = countInTransaction(
        "UNWIND [0, 0] AS i MERGE (m:C {id: i}) ON MATCH SET m:B CREATE (m)-[:R]->(:X) RETURN count(*) AS c");

    assertThat(created).isEqualTo(2);
    assertThat(labelsOf("MATCH (m {id: 0}) RETURN labels(m) AS l")).containsExactly("B", "C");
    assertThat(countInTransaction("MATCH (m:C {id: 0})-[:R]->(:X) RETURN count(*) AS c")).isEqualTo(2);
    assertThat(countInTransaction("MATCH (n:C) RETURN count(*) AS c")).isEqualTo(1);
    assertThat(countInTransaction("MATCH (n:X) RETURN count(*) AS c")).isEqualTo(2);
  }

  // Regression: #13881
  @Test
  void mergeOnMatchLabelThenCreateRelationshipToTheNode() {
    final long created = countInTransaction(
        "UNWIND [0, 0] AS i MERGE (m:C {id: i}) ON MATCH SET m:B CREATE (:X)-[:R]->(m) RETURN count(*) AS c");

    assertThat(created).isEqualTo(2);
    assertThat(countInTransaction("MATCH (:X)-[:R]->(m:B:C {id: 0}) RETURN count(*) AS c")).isEqualTo(2);
    assertThat(countInTransaction("MATCH (n:C) RETURN count(*) AS c")).isEqualTo(1);
  }

  // Regression: #13881
  @Test
  void mergeOnMatchLabelThenCreateRelationshipWithoutAReturn() {
    database.transaction(() -> database.command("opencypher",
        "UNWIND [0, 0] AS i MERGE (m:C {id: i}) ON MATCH SET m:B CREATE (m)-[:R]->(:X)").close());

    assertThat(countInTransaction("MATCH (m:B:C {id: 0})-[:R]->(:X) RETURN count(*) AS c")).isEqualTo(2);
  }

  // Regression: #13881
  /** The node is relabelled by the second row only: a SET with a dynamic label that does not write for the first row. */
  @Test
  void setLabelOfTheSecondRowOnlyThenCreateRelationship() {
    database.transaction(() -> database.command("opencypher", "CREATE (:C {id: 9})").close());

    final long created = countInTransaction("UNWIND [0, 1] AS i MATCH (m:C {id: 9}) SET m:$(CASE WHEN i = 1 THEN 'B' ELSE 'C' END) "
        + "CREATE (m)-[:R]->(:X) RETURN count(*) AS c");

    assertThat(created).isEqualTo(2);
    assertThat(labelsOf("MATCH (m {id: 9}) RETURN labels(m) AS l")).containsExactly("B", "C");
    assertThat(countInTransaction("MATCH (m:B:C {id: 9})-[:R]->(:X) RETURN count(*) AS c")).isEqualTo(2);
  }

  // Regression: #13881
  @Test
  void setLabelOfTheSecondRowOnlyThenWithThenCreateRelationship() {
    database.transaction(() -> database.command("opencypher", "CREATE (:C {id: 9})").close());

    final long created = countInTransaction("UNWIND [0, 1] AS i MATCH (m:C {id: 9}) SET m:$(CASE WHEN i = 1 THEN 'B' ELSE 'C' END) "
        + "WITH m CREATE (m)-[:R]->(:X) RETURN count(*) AS c");

    assertThat(created).isEqualTo(2);
    assertThat(countInTransaction("MATCH (m:B:C {id: 9})-[:R]->(:X) RETURN count(*) AS c")).isEqualTo(2);
  }

  // Regression: #13881
  /** Control: a node that no later row relabels, and a label every row writes, were never a problem. */
  @Test
  void relabelledByEveryRowThenCreateRelationship() {
    database.transaction(() -> database.command("opencypher", "CREATE (:C {id: 9})").close());

    final long created = countInTransaction("UNWIND [0, 1] AS i MATCH (m:C {id: 9}) SET m:B CREATE (m)-[:R]->(:X) RETURN count(*) AS c");

    assertThat(created).isEqualTo(2);
    assertThat(countInTransaction("MATCH (m:B:C {id: 9})-[:R]->(:X) RETURN count(*) AS c")).isEqualTo(2);
  }

  private long countInTransaction(final String query) {
    final List<Long> counts = new ArrayList<>();
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", query)) {
        while (rs.hasNext())
          counts.add(((Number) rs.next().getProperty("c")).longValue());
      }
    });
    return counts.isEmpty() ? 0 : counts.getFirst();
  }

  private List<String> labelsOf(final String query) {
    final List<String> labels = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query)) {
      final Result row = rs.next();
      for (final Object label : (List<?>) row.getProperty("l"))
        labels.add(label.toString());
    }
    labels.sort(String::compareTo);
    return labels;
  }
}
