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
package com.arcadedb.query.opencypher.procedures.refactor;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.executor.LabelReplacements;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@code apoc.refactor.mergeNodes} puts the labels of every absorbed node on the survivor, as APOC does, so a query for an
 * absorbed node's label finds the merged node. Every expected answer is what APOC core 5.26.34 on Neo4j 5.26.34 returned for the
 * same call over the same graph.
 */
class RefactorMergeNodesLabelsTest extends TestHelper {
  @Override
  protected void beginTest() {
    database.transaction(() -> database.command("opencypher",
        "CREATE (a:P {id: 1, name: 'a', x: 1, tags: [1]}), (b:Q {id: 2, name: 'b', y: 2, tags: [2]}), (c:R {id: 3, name: 'c'}), "
            + "(a)-[:T {w: 1}]->(c), (b)-[:T {w: 2}]->(c), (c)-[:U]->(a), (c)-[:U]->(b), (a)-[:S]->(b), (b)-[:V]->(b)"));
  }

  // Regression: #14167
  @Test
  void theSurvivorCarriesTheLabelsOfTheAbsorbedNode() {
    assertThat(merge("[a, b]")).containsExactly("2|P,Q");
    assertThat(nodeCount()).isEqualTo(2);
    assertThat(labelCounts()).containsExactly("P=1", "Q=1", "R=1");
    assertThat(relationships()).containsExactly("S 2>2", "T 2>3", "T 2>3", "U 3>2", "U 3>2", "V 2>2");
  }

  // Regression: #14167
  @Test
  void theFirstNodeIsTheSurvivorWhicheverItIs() {
    assertThat(merge("[b, a]")).containsExactly("1|P,Q");
    assertThat(labelCounts()).containsExactly("P=1", "Q=1", "R=1");
    assertThat(relationships()).containsExactly("S 1>1", "T 1>3", "T 1>3", "U 3>1", "U 3>1", "V 1>1");
  }

  // Regression: #14167
  @Test
  void aNodeOfAnotherLabelMergedIntoTheFirst() {
    assertThat(merge("[a, c]")).containsExactly("3|P,R");
    assertThat(labelCounts()).containsExactly("P=1", "Q=1", "R=1");
    assertThat(relationships()).containsExactly("S 3>2", "T 2>3", "T 3>3", "U 3>2", "U 3>3", "V 2>2");
  }

  // Regression: #14167
  @Test
  void threeNodesOfThreeLabels() {
    assertThat(merge("[a, b, c]")).containsExactly("3|P,Q,R");
    assertThat(nodeCount()).isEqualTo(1);
    assertThat(labelCounts()).containsExactly("P=1", "Q=1", "R=1");
    assertThat(relationships()).containsExactly("S 3>3", "T 3>3", "T 3>3", "U 3>3", "U 3>3", "V 3>3");
  }

  // Regression: #14167
  @Test
  void aQueryForTheAbsorbedLabelFindsTheMergedNode() {
    merge("[a, b]");

    assertThat(count("MATCH (n:Q) RETURN count(n) AS c")).isEqualTo(1);
    assertThat(count("MATCH (n:P:Q) RETURN count(n) AS c")).isEqualTo(1);
    assertThat(count("MATCH (n:P) RETURN count(n) AS c")).isEqualTo(1);
  }

  // Regression: #14167
  @Test
  void theMergedNodeCanBeUsedByTheClausesAfterTheCall() {
    final List<String> rows = new ArrayList<>();
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher",
          "MATCH (a:P {id: 1}), (b:Q {id: 2}) CALL apoc.refactor.mergeNodes([a, b]) YIELD node "
              + "SET node.merged = true WITH node MATCH (node)-[:T]->(c:R) RETURN node.id AS id, node.merged AS m, count(c) AS tc")) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          rows.add(row.getProperty("id") + "|" + row.getProperty("m") + "|" + row.getProperty("tc"));
        }
      }
    });

    assertThat(rows).containsExactly("2|true|2");
    assertThat(count("MATCH (n:Q {merged: true}) RETURN count(n) AS c")).isEqualTo(1);
  }

  // Regression: #14167
  @Test
  void nodesOfTheSameLabelNeedNoRelabelAndKeepTheirIdentity() {
    database.transaction(() -> database.command("opencypher", "CREATE (:P {id: 10}), (:P {id: 11})"));
    final String before = stringOf("MATCH (n:P {id: 10}) RETURN elementId(n) AS c");

    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", "MATCH (a:P {id: 10}), (b:P {id: 11}) CALL apoc.refactor.mergeNodes([a, b]) YIELD node RETURN node")) {
        rs.next();
      }
    });

    assertThat(count("MATCH (n:P) WHERE n.id >= 10 RETURN count(n) AS c")).isEqualTo(1);
    assertThat(count("MATCH (n:P:Q) WHERE n.id >= 10 RETURN count(n) AS c")).isZero();
    // no label to add, so the survivor is not moved: it is the very record it was
    assertThat(stringOf("MATCH (n:P) WHERE n.id >= 10 RETURN elementId(n) AS c")).isEqualTo(before);
  }

  // Regression: #14167
  @Test
  void theAliasOfTheSurvivorFollowsTheMoveInTheClausesAfterTheCall() {
    // the move gives the survivor a new identity: the row's own alias for it must follow, as it does after SET n:Label
    assertThat(rowsOf("MATCH (a:P {id: 1}), (b:Q {id: 2}) CALL apoc.refactor.mergeNodes([a, b]) YIELD node "
        + "MATCH (a)-[:T]->(c:R) RETURN a.id AS id, labels(a) AS labels, count(c) AS tc")).containsExactly("2|[P, Q]|2");
  }

  // Regression: #14167
  @Test
  void theAliasOfTheSurvivorIsAnsweredAsTheLiveNode() {
    assertThat(rowsOf("MATCH (a:P {id: 1}), (b:Q {id: 2}) CALL apoc.refactor.mergeNodes([a, b]) YIELD node "
        + "RETURN a.id AS id, a.y AS y, labels(a) AS labels")).containsExactly("2|2|[P, Q]");
  }

  // Regression: #14167
  @Test
  void anotherWriteProcedureCalledAfterTheMoveReachesTheLiveSurvivorThroughItsAlias() {
    // the relationship is created from the alias the row matched the survivor by, which the move gave a new identity
    assertThat(rowsOf("MATCH (a:P {id: 1}), (b:Q {id: 2}), (c:R {id: 3}) CALL apoc.refactor.mergeNodes([a, b]) YIELD node "
        + "CALL apoc.merge.relationship(a, 'Z', {}, {}, c) YIELD rel RETURN a.id AS id, labels(a) AS labels, type(rel) AS t"))
        .containsExactly("2|[P, Q]|Z");
    assertThat(rowsOf("MATCH (x:P:Q)-[r:Z]->(y:R) RETURN x.id AS a, y.id AS b")).containsExactly("2|3");
    assertThat(nodeCount()).isEqualTo(2);
    assertConsistent();
  }

  // Regression: #14167
  @Test
  void aReadProcedureCalledAfterTheMovePassesTheLiveSurvivorOn() {
    assertThat(rowsOf("MATCH (a:P {id: 1}), (b:Q {id: 2}) CALL apoc.refactor.mergeNodes([a, b]) YIELD node "
        + "CALL db.labels() YIELD label WITH a, count(label) AS n RETURN a.id AS id, labels(a) AS labels, n > 0 AS any"))
        .containsExactly("2|[P, Q]|true");
  }

  // Regression: #14167
  @Test
  void theSurvivorCalledAgainAfterItsMoveIsNotMergedIntoItself() {
    // 'a' and 'node' are one vertex once the first call moved it: merging it with itself would delete it with all its edges
    assertThat(rowsOf("MATCH (a:P {id: 1}), (b:Q {id: 2}), (c:R {id: 3}) CALL apoc.refactor.mergeNodes([a, b]) YIELD node "
        + "CALL apoc.refactor.mergeNodes([a, node]) YIELD node AS again RETURN again.id AS id, labels(again) AS labels, c.id AS cid"))
        .containsExactly("2|[P, Q]|3");
    assertThat(nodeCount()).isEqualTo(2);
    assertThat(labelCounts()).containsExactly("P=1", "Q=1", "R=1");
    assertThat(relationships()).containsExactly("S 2>2", "T 2>3", "T 2>3", "U 3>2", "U 3>2", "V 2>2");
    assertConsistent();
  }

  // Regression: #14167
  @Test
  void aStaleAndALiveHandleOfTheSurvivorAreOneNode() {
    // what a row holds when one call moved the survivor and nothing redirected the handle the row still carried: the stale
    // vertex and the one that replaced it, in one list
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase(database);
    final Vertex[] stale = new Vertex[1];
    final Vertex[] live = new Vertex[1];
    database.transaction(() -> {
      stale[0] = vertexOf("P", 1);
      final Vertex absorbed = vertexOf("Q", 2);
      try (final Stream<Result> rows = new RefactorMergeNodes().execute(new Object[] { List.of(stale[0], absorbed), Map.of() }, null, context)) {
        live[0] = rows.findFirst().orElseThrow().<Vertex>getProperty("node");
      }
      assertThat(live[0].getIdentity()).isNotEqualTo(stale[0].getIdentity());

      try (final Stream<Result> rows = new RefactorMergeNodes().execute(new Object[] { List.of(stale[0], live[0]), Map.of() }, null, context)) {
        assertThat(rows.findFirst().orElseThrow().<Vertex>getProperty("node").getIdentity()).isEqualTo(live[0].getIdentity());
      }
    });
    LabelReplacements.endOfStatement(context);

    assertThat(nodeCount()).isEqualTo(2);
    assertThat(relationships()).containsExactly("S 2>2", "T 2>3", "T 2>3", "U 3>2", "U 3>2", "V 2>2");
    assertConsistent();
  }

  // Regression: #14167
  @Test
  void aSurvivorWithoutEdgesInADirectionReceivesTheEdgesOfTheAbsorbedNode() {
    run("CREATE (:L {id: 20}), (b:M {id: 21}), (:N {id: 22}), (b)-[:E {w: 1}]->(:N {id: 23}), (:N {id: 24})-[:F]->(b)");

    assertThat(rowsOf("MATCH (a:L {id: 20}), (b:M {id: 21}) CALL apoc.refactor.mergeNodes([a, b]) YIELD node "
        + "RETURN node.id AS id, labels(node) AS labels")).containsExactly("21|[L, M]");

    assertThat(rowsOf("MATCH (x:L:M)-[r:E]->(y:N) RETURN x.id AS a, y.id AS b, r.w AS w")).containsExactly("21|23|1");
    assertThat(rowsOf("MATCH (x:N)-[r:F]->(y:L:M) RETURN x.id AS a, y.id AS b")).containsExactly("24|21");
    assertThat(count("MATCH (x:L:M)-[r]-() RETURN count(r) AS c")).isEqualTo(2);
    assertConsistent();
  }

  // Regression: #14167
  @Test
  void aSurvivorWithManyEdgesKeepsAllOfThemWhenItIsMoved() {
    // far more edges than one edge-list chunk holds, on both nodes and in both directions: the edge list of the survivor changes
    // chunks while the absorbed edges are rewired, and the move that follows has to read all of it
    database.transaction(() -> database.command("opencypher",
        "CREATE (a:P {id: 30}), (b:Q {id: 31}) WITH a, b UNWIND range(1, 400) AS i "
            + "CREATE (a)-[:T {i: i}]->(:X {k: i}), (b)-[:T {i: i}]->(:Y {k: i}), (:X {k: -i})-[:U]->(a), (:Y {k: -i})-[:U]->(b)"));
    final long edgesBefore = count("MATCH ()-[r]->() RETURN count(r) AS c");

    assertThat(rowsOf("MATCH (a:P {id: 30}), (b:Q {id: 31}) CALL apoc.refactor.mergeNodes([a, b]) YIELD node "
        + "RETURN node.id AS id, labels(node) AS labels")).containsExactly("31|[P, Q]");

    assertThat(count("MATCH ()-[r]->() RETURN count(r) AS c")).isEqualTo(edgesBefore);
    assertThat(count("MATCH (n:P:Q)-[r:T]->() RETURN count(r) AS c")).isEqualTo(800);
    assertThat(count("MATCH (n:P:Q)<-[r:U]-() RETURN count(r) AS c")).isEqualTo(800);
    assertThat(count("MATCH (n:Q) WHERE n.id >= 30 RETURN count(n) AS c")).isEqualTo(1);
    assertConsistent();
  }

  // Regression: #14167
  @Test
  void theEdgesOfAUnidirectionalTypeSurviveTheMove() {
    database.command("sql", "CREATE EDGE TYPE UNI UNIDIRECTIONAL");
    run("CREATE (a:L {id: 40}), (b:M {id: 41}), (c:N {id: 42}), (a)-[:UNI]->(c), (b)-[:UNI]->(c), (c)-[:UNI]->(a), (c)-[:UNI]->(b)");

    assertThat(rowsOf("MATCH (a:L {id: 40}), (b:M {id: 41}) CALL apoc.refactor.mergeNodes([a, b]) YIELD node "
        + "RETURN node.id AS id, labels(node) AS labels")).containsExactly("41|[L, M]");

    assertThat(count("MATCH (:L:M)-[r:UNI]->(:N) RETURN count(r) AS c")).isEqualTo(2);
    assertThat(count("MATCH (:N)-[r:UNI]->(:L:M) RETURN count(r) AS c")).isEqualTo(2);
    assertThat(count("MATCH (:N)<-[r:UNI]-(:L:M) RETURN count(r) AS c")).isEqualTo(2);
    assertConsistent();
  }

  // Regression: #14167
  @Test
  void theLightweightEdgesSurviveTheMove() {
    database.command("sql", "CREATE EDGE TYPE LW LIGHTWEIGHT");
    run("CREATE (a:L {id: 50}), (b:M {id: 51}), (c:N {id: 52}), (a)-[:LW]->(c), (b)-[:LW]->(c), (c)-[:LW]->(a), (c)-[:LW]->(b)");

    assertThat(rowsOf("MATCH (a:L {id: 50}), (b:M {id: 51}) CALL apoc.refactor.mergeNodes([a, b]) YIELD node "
        + "RETURN node.id AS id, labels(node) AS labels")).containsExactly("51|[L, M]");

    assertThat(count("MATCH (:L:M)-[r:LW]->(:N) RETURN count(r) AS c")).isEqualTo(2);
    assertThat(count("MATCH (:N)-[r:LW]->(:L:M) RETURN count(r) AS c")).isEqualTo(2);
    assertConsistent();
  }

  // Regression: #14167
  @Test
  void parallelRelationshipsCollapseAndTheSurvivorIsMovedWithMergeRels() {
    assertThat(rowsOf("MATCH (a:P {id: 1}), (b:Q {id: 2}) CALL apoc.refactor.mergeNodes([a, b], {mergeRels: true}) YIELD node "
        + "RETURN node.id AS id, labels(node) AS labels")).containsExactly("2|[P, Q]");

    assertThat(labelCounts()).containsExactly("P=1", "Q=1", "R=1");
    // the two T and the two U edges of the survivor and the absorbed node are the same relationships once merged
    assertThat(relationships()).containsExactly("S 2>2", "T 2>3", "U 3>2", "V 2>2");
    assertConsistent();
  }

  // Regression: #14167
  @Test
  void combinedPropertiesAndTheLabelsOfTheAbsorbedNodeReachTheSurvivor() {
    assertThat(rowsOf("MATCH (a:P {id: 1}), (b:Q {id: 2}) CALL apoc.refactor.mergeNodes([a, b], {properties: 'combine'}) YIELD node "
        + "RETURN node.id AS id, node.x AS x, node.y AS y, node.tags AS tags, labels(node) AS labels"))
        .containsExactly("[1, 2]|1|2|[1, 2]|[P, Q]");
    assertThat(count("MATCH (n:Q) WHERE n.x = 1 RETURN count(n) AS c")).isEqualTo(1);
  }

  // Regression: #14167
  @Test
  void nodesWithNoLabelAtAll() {
    run("CREATE ({id: 60}), (:Q {id: 61}), ({id: 62})");

    // the unlabelled survivor gets the label of the absorbed node
    assertThat(rowsOf("MATCH (a {id: 60}), (b:Q {id: 61}) CALL apoc.refactor.mergeNodes([a, b]) YIELD node "
        + "RETURN node.id AS id, labels(node) AS labels")).containsExactly("61|[Q]");
    // and an unlabelled absorbed node adds none, so the survivor stays the record it was
    final String before = stringOf("MATCH (n:Q {id: 61}) RETURN elementId(n) AS c");
    assertThat(rowsOf("MATCH (a:Q {id: 61}), (b {id: 62}) CALL apoc.refactor.mergeNodes([a, b]) YIELD node "
        + "RETURN node.id AS id, labels(node) AS labels")).containsExactly("62|[Q]");
    assertThat(stringOf("MATCH (n:Q) WHERE n.id >= 60 RETURN elementId(n) AS c")).isEqualTo(before);
  }

  // Regression: #14167
  @Test
  void aSurvivorThatAlreadyAnswersToTheLabelOfTheAbsorbedNodeIsNotMoved() {
    database.command("sql", "CREATE VERTEX TYPE Employee");
    database.command("sql", "CREATE VERTEX TYPE Manager EXTENDS Employee");
    run("CREATE (:Manager {id: 70}), (:Employee {id: 71})");
    final String before = stringOf("MATCH (n:Manager) RETURN elementId(n) AS c");

    // a Manager is an Employee already
    assertThat(rowsOf("MATCH (a:Manager {id: 70}), (b:Employee {id: 71}) CALL apoc.refactor.mergeNodes([a, b]) YIELD node "
        + "RETURN node.id AS id, labels(node) AS labels")).containsExactly("71|[Employee, Manager]");
    assertThat(stringOf("MATCH (n:Manager) RETURN elementId(n) AS c")).isEqualTo(before);
  }

  // Regression: #14167
  @Test
  void anEmployeeThatAbsorbsAManagerIsAManagerToo() {
    database.command("sql", "CREATE VERTEX TYPE Employee");
    database.command("sql", "CREATE VERTEX TYPE Manager EXTENDS Employee");
    run("CREATE (:Employee {id: 72}), (:Manager {id: 73})");

    assertThat(rowsOf("MATCH (a:Employee {id: 72}), (b:Manager {id: 73}) CALL apoc.refactor.mergeNodes([a, b]) YIELD node "
        + "RETURN node.id AS id, labels(node) AS labels")).containsExactly("73|[Employee, Manager]");
    assertThat(count("MATCH (n:Manager) RETURN count(n) AS c")).isEqualTo(1);
    assertThat(count("MATCH (n:Employee) RETURN count(n) AS c")).isEqualTo(1);
  }

  // Regression: #14167
  @Test
  void severalRowsOfOneStatementMergeNodesOfDifferentLabelsIntoOneSurvivor() {
    // the second row finds the survivor already moved by the first, and moves it again
    final List<String> rows = rowsOf("MATCH (a:P {id: 1}), (b:Q {id: 2}), (c:R {id: 3}) WITH a, b, c UNWIND [b, c] AS other "
        + "CALL apoc.refactor.mergeNodes([a, other]) YIELD node RETURN node.id AS id, labels(node) AS labels");

    assertThat(rows).hasSize(2);
    assertThat(nodeCount()).isEqualTo(1);
    assertThat(labelCounts()).containsExactly("P=1", "Q=1", "R=1");
    assertThat(relationships()).containsExactly("S 3>3", "T 3>3", "T 3>3", "U 3>3", "U 3>3", "V 3>3");
    assertConsistent();
  }

  // Regression: #14167
  @Test
  void theMergeAndItsMoveAreOneTransactionThatARollbackUndoes() {
    database.begin();
    try (final ResultSet rs = database.command("opencypher",
        "MATCH (a:P {id: 1}), (b:Q {id: 2}) CALL apoc.refactor.mergeNodes([a, b]) YIELD node RETURN node")) {
      rs.next();
    }
    database.rollback();

    assertThat(nodeCount()).isEqualTo(3);
    assertThat(labelCounts()).containsExactly("P=1", "Q=1", "R=1");
    assertThat(count("MATCH (n:P:Q) RETURN count(n) AS c")).isZero();
    assertThat(relationships()).containsExactly("S 1>2", "T 1>3", "T 2>3", "U 3>1", "U 3>2", "V 2>2");
  }

  // Regression: #14167
  @Test
  void aCollectedGroupOfNodesOfDifferentLabelsIsMerged() {
    // the shape an entity resolver sends: the group of nodes that share a key, collected, and merged into its first node
    assertThat(rowsOf("MATCH (n) WHERE n.id IN [1, 2, 3] WITH n ORDER BY n.id WITH collect(n) AS ns "
        + "CALL apoc.refactor.mergeNodes(ns) YIELD node RETURN node.id AS id, labels(node) AS labels")).containsExactly("3|[P, Q, R]");
    assertThat(nodeCount()).isEqualTo(1);
    assertThat(relationships()).containsExactly("S 3>3", "T 3>3", "T 3>3", "U 3>3", "U 3>3", "V 3>3");
    assertConsistent();
  }

  // Regression: #14167
  @Test
  void aMoveTheDegreeLimitRefusesLeavesTheGraphAsItWas() {
    // the limit refuses the label write of a vertex with too many edges: the merge it ends is undone with its statement
    database.getConfiguration().setValue(GlobalConfiguration.OPENCYPHER_LABEL_WRITE_DEGREE_LIMIT, 3);
    try {
      assertThatThrownBy(() -> database.command("opencypher",
          "MATCH (a:P {id: 1}), (b:Q {id: 2}) CALL apoc.refactor.mergeNodes([a, b]) YIELD node RETURN node"))
          .hasMessageContaining("labelWriteDegreeLimit");
    } finally {
      database.getConfiguration().setValue(GlobalConfiguration.OPENCYPHER_LABEL_WRITE_DEGREE_LIMIT, 0);
    }

    assertThat(nodeCount()).isEqualTo(3);
    assertThat(labelCounts()).containsExactly("P=1", "Q=1", "R=1");
    assertThat(relationships()).containsExactly("S 1>2", "T 1>3", "T 2>3", "U 3>1", "U 3>2", "V 2>2");
    assertConsistent();
  }

  private void run(final String cypher) {
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", cypher)) {
        while (rs.hasNext())
          rs.next();
      }
    });
  }

  /** The rows of a write statement, each as its columns joined by {@code |}. */
  private List<String> rowsOf(final String cypher) {
    final List<String> rows = new ArrayList<>();
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher", cypher)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          final List<String> columns = new ArrayList<>();
          for (final String name : row.getPropertyNames()) {
            final Object value = row.getProperty(name);
            if (value instanceof List<?> list) {
              final List<String> items = list.stream().map(String::valueOf).collect(Collectors.toList());
              if (name.equals("labels"))
                items.sort(null);
              columns.add(items.toString());
            } else
              columns.add(String.valueOf(value));
          }
          rows.add(String.join("|", columns));
        }
      }
    });
    return rows;
  }

  private String stringOf(final String query) {
    try (final ResultSet rs = database.query("opencypher", query)) {
      return rs.next().getProperty("c").toString();
    }
  }

  private Vertex vertexOf(final String label, final int id) {
    try (final ResultSet rs = database.query("opencypher", "MATCH (n:" + label + " {id: " + id + "}) RETURN n")) {
      return rs.next().getVertex().orElseThrow();
    }
  }

  /** No adjacency entry is left pointing at a deleted node or edge. */
  private void assertConsistent() {
    try (final ResultSet rs = database.command("sql", "CHECK DATABASE")) {
      final Result check = rs.next();
      assertThat(check.<Number>getProperty("totalErrors").longValue()).as("CHECK DATABASE: %s", check.toJSON()).isZero();
    }
  }

  private List<String> merge(final String nodes) {
    final List<String> rows = new ArrayList<>();
    database.transaction(() -> {
      try (final ResultSet rs = database.command("opencypher",
          "MATCH (a:P {id: 1}), (b:Q {id: 2}), (c:R {id: 3}) CALL apoc.refactor.mergeNodes(" + nodes + ", {}) YIELD node "
              + "RETURN node.id AS id, labels(node) AS labels")) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          final List<String> labels = new ArrayList<>(row.<List<String>>getProperty("labels"));
          labels.sort(null);
          rows.add(row.getProperty("id") + "|" + String.join(",", labels));
        }
      }
    });
    return rows;
  }

  private long nodeCount() {
    return count("MATCH (n) RETURN count(n) AS c");
  }

  private long count(final String query) {
    try (final ResultSet rs = database.query("opencypher", query)) {
      return rs.next().<Number>getProperty("c").longValue();
    }
  }

  private List<String> labelCounts() {
    final List<String> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", "MATCH (n) UNWIND labels(n) AS l RETURN l, count(*) AS c ORDER BY l")) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        rows.add(row.getProperty("l") + "=" + row.<Number>getProperty("c").longValue());
      }
    }
    return rows;
  }

  private List<String> relationships() {
    final List<String> rows = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", "MATCH (x)-[r]->(y) RETURN type(r) AS t, x.id AS x, y.id AS y ORDER BY t, x, y")) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        rows.add(row.getProperty("t") + " " + row.getProperty("x") + ">" + row.getProperty("y"));
      }
    }
    return rows;
  }
}
