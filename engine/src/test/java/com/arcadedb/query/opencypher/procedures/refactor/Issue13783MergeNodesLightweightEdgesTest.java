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

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.event.BeforeRecordDeleteListener;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.exception.RecordVetoedException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Issue #13783: {@code apoc.refactor.mergeNodes} refused to merge a node that carried an edge of a LIGHTWEIGHT type ("Lightweight
 * edges cannot be modified") and rolled the whole merge back. A lightweight edge has no record to re-point, so it is rewired by
 * replacing it with one between the new endpoints, as Neo4j moves the relationship onto the survivor.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class Issue13783MergeNodesLightweightEdgesTest {
  private Database database;

  @BeforeEach
  void setup() {
    final DatabaseFactory factory = new DatabaseFactory("./target/databases/test-issue-13783-merge-nodes-lightweight");
    if (factory.exists())
      factory.open().drop();
    database = factory.create();
    database.command("sql", "CREATE EDGE TYPE LW LIGHTWEIGHT");
  }

  @AfterEach
  void teardown() {
    if (database != null) {
      if (database.isTransactionActive())
        database.rollback();
      database.drop();
    }
  }

  private List<Result> run(final String cypher) {
    database.begin();
    final List<Result> rows = database.command("opencypher", cypher).stream().toList();
    database.commit();
    return rows;
  }

  private void merge(final String config) {
    run("MATCH (n:P) WITH n ORDER BY n.k WITH collect(n) AS ns CALL apoc.refactor.mergeNodes(ns, " + config + ") YIELD node RETURN node");
  }

  private long count(final String match) {
    // the matched rows themselves, not a count(*) a fused operator could answer from the adjacency
    return database.query("opencypher", match + " RETURN 1 AS one").stream().count();
  }

  private List<String> keys(final String match) {
    return database.query("opencypher", match + " RETURN x.k AS k ORDER BY k").stream().map(r -> r.<String>getProperty("k")).toList();
  }

  private void assertNoAbsorbedNodeLeft() {
    assertThat(keys("MATCH (x:P)")).containsExactly("a");
    // no adjacency entry is left pointing at a deleted node or edge
    try (final ResultSet rs = database.command("sql", "CHECK DATABASE")) {
      final Result check = rs.next();
      assertThat(check.<Number>getProperty("totalErrors").longValue()).as("CHECK DATABASE: %s", check.toJSON()).isZero();
    }
  }

  @Test
  void outgoingLightweightEdgeOfTheAbsorbedNodeMovesToTheSurvivor() {
    run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (c:C), (b)-[:LW]->(c)");

    merge("{properties:'discard'}");

    assertNoAbsorbedNodeLeft();
    // read from both ends: the survivor's outgoing list and the far node's incoming list agree
    assertThat(keys("MATCH (x:P)-[:LW]->(:C)")).containsExactly("a");
    assertThat(keys("MATCH (:C)<-[:LW]-(x)")).containsExactly("a");
    assertThat(count("MATCH ()-[r:LW]->()")).isEqualTo(1L);
  }

  @Test
  void incomingLightweightEdgeOfTheAbsorbedNodeMovesToTheSurvivor() {
    run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (c:C), (c)-[:LW]->(b)");

    merge("{properties:'discard'}");

    assertNoAbsorbedNodeLeft();
    assertThat(keys("MATCH (:C)-[:LW]->(x)")).containsExactly("a");
    assertThat(keys("MATCH (x:P)<-[:LW]-(:C)")).containsExactly("a");
    assertThat(count("MATCH ()-[r:LW]->()")).isEqualTo(1L);
  }

  @Test
  void unidirectionalLightweightEdgesMoveBothWays() {
    database.command("sql", "CREATE EDGE TYPE LU UNIDIRECTIONAL LIGHTWEIGHT");
    run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (c:C {id:1}), (d:C {id:2}), (b)-[:LU]->(c), (d)-[:LU]->(b)");

    merge("{properties:'discard'}");

    assertNoAbsorbedNodeLeft();
    assertThat(keys("MATCH (x:P)-[:LU]->(:C {id:1})")).containsExactly("a");
    assertThat(keys("MATCH (:C {id:2})-[:LU]->(x)")).containsExactly("a");
    assertThat(keys("MATCH (x:P)<-[:LU]-(:C)")).containsExactly("a");
    assertThat(count("MATCH ()-[r:LU]->()")).isEqualTo(2L);
  }

  @Test
  void twinLightweightEdgesAreAllKeptWithoutMergeRels() {
    run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (c:C), (a)-[:LW]->(c), (b)-[:LW]->(c), (b)-[:LW]->(c)");

    merge("{properties:'discard'}");

    assertNoAbsorbedNodeLeft();
    assertThat(count("MATCH (:P)-[r:LW]->(:C)")).isEqualTo(3L);
    assertThat(count("MATCH (:C)<-[r:LW]-(:P)")).isEqualTo(3L);
  }

  @Test
  void parallelLightweightEdgesCollapseWithMergeRels() {
    run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (c:C), (a)-[:LW]->(c), (b)-[:LW]->(c), (b)-[:LW]->(c), (c)-[:LW]->(b)");

    merge("{properties:'discard', mergeRels:true}");

    assertNoAbsorbedNodeLeft();
    assertThat(count("MATCH (:P)-[r:LW]->(:C)")).isEqualTo(1L);
    assertThat(count("MATCH (:C)<-[r:LW]-(:P)")).isEqualTo(1L);
    assertThat(count("MATCH (:C)-[r:LW]->(:P)")).isEqualTo(1L);
  }

  @Test
  void lightweightEdgeBetweenMergedNodesBecomesALoop() {
    run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (a)-[:LW]->(b), (b)-[:LW]->(a), (b)-[:LW]->(b)");

    merge("{properties:'discard'}");

    assertNoAbsorbedNodeLeft();
    assertThat(count("MATCH (x:P)-[r:LW]->(y:P) WHERE x = y")).isEqualTo(3L);
    assertThat(count("MATCH ()-[r:LW]->()")).isEqualTo(3L);
  }

  @Test
  void createdLightweightLoopsBecomeOneWithMergeRelsAndTheSurvivorsOwnLoopStays() {
    // as theSurvivorsOwnLoopStaysAndTheLoopOfAnAbsorbedNodeMergesWithTheRest of #13720 for record-backed edges: the loop the
    // survivor had is not merged with the loops the merge creates, and those become one
    run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (a)-[:LW]->(a), (a)-[:LW]->(b), (b)-[:LW]->(a), (b)-[:LW]->(b)");

    merge("{properties:'discard', mergeRels:true}");

    assertNoAbsorbedNodeLeft();
    assertThat(count("MATCH ()-[r:LW]->()")).isEqualTo(2L);

    run("MATCH (n) DETACH DELETE n");
    run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (a)-[:LW]->(b), (b)-[:LW]->(a), (b)-[:LW]->(b)");

    merge("{properties:'discard', mergeRels:true}");

    assertThat(count("MATCH ()-[r:LW]->()")).isEqualTo(1L);
  }

  @Test
  void loopsCreatedAcrossThreeMergedNodesBecomeOne() {
    // b->c becomes a loop only once c is absorbed too, after b's edges were rewired onto a
    run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (c:P {k:'c'}), (a)-[:LW]->(a), (b)-[:LW]->(c), (c)-[:LW]->(a), (b)-[:LW]->(b)");

    merge("{properties:'discard', mergeRels:true}");

    assertNoAbsorbedNodeLeft();
    assertThat(count("MATCH ()-[r:LW]->()")).isEqualTo(2L);
  }

  @Test
  void threeNodesWithMixedEdgesAndPropertiesMergeIntoOne() {
    database.command("sql", "CREATE EDGE TYPE R");
    run("CREATE (a:P {k:'a', x:1}), (b:P {k:'b', y:2}), (c:P {k:'c', z:3}), (d:C {id:1}), (e:C {id:2}), "
        + "(a)-[:LW]->(d), (b)-[:LW]->(d), (b)-[:R {w:1}]->(e), (e)-[:LW]->(c), (c)-[:R {w:2}]->(d)");

    merge("{properties:'discard'}");

    assertNoAbsorbedNodeLeft();
    final Result survivor = database.query("opencypher", "MATCH (x:P) RETURN x.x AS x, x.y AS y, x.z AS z").next();
    assertThat(survivor.<Number>getProperty("x").longValue()).isEqualTo(1L);
    assertThat(survivor.<Number>getProperty("y").longValue()).isEqualTo(2L);
    assertThat(survivor.<Number>getProperty("z").longValue()).isEqualTo(3L);
    assertThat(count("MATCH (:P)-[r:LW]->(:C {id:1})")).isEqualTo(2L);
    assertThat(count("MATCH (:C {id:2})-[r:LW]->(:P)")).isEqualTo(1L);
    assertThat(count("MATCH (:P)-[r:R]->(:C)")).isEqualTo(2L);
    assertThat(count("MATCH ()-[r]->()")).isEqualTo(5L);
  }

  @Test
  void aUniqueLightweightTypeCollapsesWithMergeRelsAndStillRefusesTheDuplicateWithout() {
    database.command("sql", "CREATE EDGE TYPE LU LIGHTWEIGHT UNIQUE");
    run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (c:C), (a)-[:LU]->(c), (b)-[:LU]->(c), (c)-[:LU]->(b), (a)-[:LU]->(a), (b)-[:LU]->(b)");

    merge("{properties:'discard', mergeRels:true}");

    assertNoAbsorbedNodeLeft();
    assertThat(count("MATCH (:P)-[r:LU]->(:C)")).isEqualTo(1L);
    assertThat(count("MATCH (:C)-[r:LU]->(:P)")).isEqualTo(1L);
    assertThat(count("MATCH (x:P)-[r:LU]->(y:P) WHERE x = y")).isEqualTo(1L);

    run("MATCH (n) DETACH DELETE n");
    run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (c:C), (a)-[:LU]->(c), (b)-[:LU]->(c)");

    // without mergeRels the merge would hold the pair the type forbids, as a record-backed UNIQUE type refuses it too
    assertThatThrownBy(() -> merge("{properties:'discard'}")).hasStackTraceContaining(DuplicatedKeyException.class.getSimpleName());
    if (database.isTransactionActive())
      database.rollback();
    assertThat(keys("MATCH (x:P)")).containsExactly("a", "b");
    assertThat(count("MATCH (:P)-[r:LU]->(:C)")).isEqualTo(2L);
  }

  @Test
  void aVetoedDeleteOfALightweightEdgeRefusesTheMergeInsteadOfDoublingTheEdge() {
    final BeforeRecordDeleteListener veto = record -> !(record instanceof Edge edge) || !"LW".equals(edge.getTypeName());
    run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (c:C), (b)-[:LW]->(c)");

    database.getEvents().registerListener(veto);
    try {
      assertThatThrownBy(() -> merge("{properties:'discard'}")).hasStackTraceContaining(RecordVetoedException.class.getSimpleName());
      if (database.isTransactionActive())
        database.rollback();
    } finally {
      database.getEvents().unregisterListener(veto);
    }

    // rolled back: nothing merged, the edge is where it was and is there once
    assertThat(keys("MATCH (x:P)")).containsExactly("a", "b");
    assertThat(keys("MATCH (x:P)-[:LW]->(:C)")).containsExactly("b");
    assertThat(count("MATCH ()-[r:LW]->()")).isEqualTo(1L);
  }

  @Test
  @SuppressWarnings("deprecation")
  void aLightweightEdgeOfARegularTypeStaysLightweight() {
    // Vertex.newLightEdge still creates a lightweight edge of a type that does not declare LIGHTWEIGHT
    database.command("sql", "CREATE EDGE TYPE R");
    run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (c:C)");
    database.transaction(() -> {
      final Vertex b = database.query("opencypher", "MATCH (x:P {k:'b'}) RETURN x").next().<Vertex>getProperty("x");
      final Vertex c = database.query("opencypher", "MATCH (x:C) RETURN x").next().<Vertex>getProperty("x");
      b.newLightEdge("R", c);
      b.newLightEdge("R", b);
      b.newLightEdge("R", b);
    });

    merge("{properties:'discard', mergeRels:true}");

    assertNoAbsorbedNodeLeft();
    assertThat(count("MATCH (:P)-[r:R]->(:C)")).isEqualTo(1L);
    // the two loops of the absorbed node are the loops the merge created: they become one
    assertThat(count("MATCH (x:P)-[r:R]->(y:P) WHERE x = y")).isEqualTo(1L);
    // still lightweight: no record was created for any of them
    assertThat(database.countType("R", true)).isZero();
  }

  private Vertex vertex(final String k) {
    return database.query("opencypher", "MATCH (x:P {k:'" + k + "'}) RETURN x").next().<Vertex>getProperty("x");
  }

  @Test
  @SuppressWarnings("deprecation")
  void aRecordBackedAndALightweightLoopBecomeOneWhenTheLoopsOfTheSurvivorAreNotPreserved() {
    database.command("sql", "CREATE EDGE TYPE R");
    run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (a)-[:R {w:1}]->(a)");
    database.transaction(() -> vertex("b").newLightEdge("R", vertex("a")));

    merge("{properties:'discard', mergeRels:true, preserveExistingSelfRels:false}");

    assertNoAbsorbedNodeLeft();
    assertThat(count("MATCH (x:P)-[r:R]->(y:P) WHERE x = y")).as("one loop of the type, whichever way each was stored").isEqualTo(1L);
    assertThat(count("MATCH (x:P)-[r:R {w:1}]->(y:P) WHERE x = y")).as("the record-backed one stays, with its properties").isEqualTo(1L);
  }

  @Test
  @SuppressWarnings("deprecation")
  void theLightweightLoopsOfTheSurvivorBecomeOneWhenNeitherOptionKeepsThem() {
    database.command("sql", "CREATE EDGE TYPE R");
    run("CREATE (a:P {k:'a'}), (b:P {k:'b'})");
    database.transaction(() -> {
      vertex("a").newLightEdge("R", vertex("a"));
      vertex("a").newLightEdge("R", vertex("a"));
    });

    merge("{properties:'discard', mergeRels:true, preserveExistingSelfRels:false, produceSelfRel:false}");

    assertNoAbsorbedNodeLeft();
    assertThat(count("MATCH (x:P)-[r:R]->(y:P) WHERE x = y")).isEqualTo(1L);
  }

  @Test
  @SuppressWarnings("deprecation")
  void aLoopTheMergeCreatedIsDroppedAndTheLightweightLoopsTheSurvivorHadBecomeOne() {
    database.command("sql", "CREATE EDGE TYPE R");
    run("CREATE (a:P {k:'a'}), (b:P {k:'b'})");
    database.transaction(() -> {
      vertex("a").newLightEdge("R", vertex("a"));
      vertex("a").newLightEdge("R", vertex("a"));
      vertex("b").newLightEdge("R", vertex("a"));
    });

    merge("{properties:'discard', mergeRels:true, preserveExistingSelfRels:false, produceSelfRel:false}");

    assertNoAbsorbedNodeLeft();
    assertThat(count("MATCH (x:P)-[r:R]->(y:P) WHERE x = y")).isEqualTo(1L);
  }

  @Test
  @SuppressWarnings("deprecation")
  void theLightweightLoopsOfTheSurvivorStayWhenTheyArePreserved() {
    database.command("sql", "CREATE EDGE TYPE R");
    run("CREATE (a:P {k:'a'}), (b:P {k:'b'})");
    database.transaction(() -> {
      vertex("a").newLightEdge("R", vertex("a"));
      vertex("a").newLightEdge("R", vertex("a"));
      vertex("b").newLightEdge("R", vertex("a"));
    });

    merge("{properties:'discard', mergeRels:true, produceSelfRel:false}");

    assertThat(count("MATCH (x:P)-[r:R]->(y:P) WHERE x = y")).isEqualTo(2L);
  }

  @Test
  void aVetoedDeleteOfAParallelRelationshipRefusesTheMerge() {
    database.command("sql", "CREATE EDGE TYPE R");
    final BeforeRecordDeleteListener veto = record -> !(record instanceof Edge edge) || !"R".equals(edge.getTypeName());
    run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (c:C), (a)-[:R]->(c), (b)-[:R]->(c)");

    database.getEvents().registerListener(veto);
    try {
      assertThatThrownBy(() -> merge("{properties:'discard', mergeRels:true}")).hasStackTraceContaining(
          RecordVetoedException.class.getSimpleName());
      if (database.isTransactionActive())
        database.rollback();
    } finally {
      database.getEvents().unregisterListener(veto);
    }

    assertThat(keys("MATCH (x:P)")).containsExactly("a", "b");
    assertThat(count("MATCH (:P)-[r:R]->(:C)")).isEqualTo(2L);
  }

  @Test
  void theReproducerOfTheIssue() {
    run("CREATE (a:P {k:1}), (b:P {k:2}), (c:C), (b)-[:LW]->(c)");

    merge("{properties:'discard'}");

    assertThat(count("MATCH (:P {k:1})-[r:LW]->(:C)")).isEqualTo(1L);
    assertThat(count("MATCH (x:P)")).isEqualTo(1L);
  }
}
