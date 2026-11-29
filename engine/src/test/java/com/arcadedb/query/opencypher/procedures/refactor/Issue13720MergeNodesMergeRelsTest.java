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
import com.arcadedb.query.sql.executor.Result;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13720: {@code apoc.refactor.mergeNodes(nodes, {mergeRels: true})} collapses the relationships that are the same after
 * the merge (same type, same direction, same node at the other end) into one, as APOC does. neo4j-graphrag's
 * {@code SinglePropertyExactMatchResolver} relies on it: two entities extracted from the same chunk must leave the merged entity
 * with one {@code FROM_CHUNK} edge to that chunk. Every expectation below was read from a live Neo4j 5.26.33 with APOC.
 */
class Issue13720MergeNodesMergeRelsTest {
  private Database database;

  @BeforeEach
  void setup() {
    final DatabaseFactory factory = new DatabaseFactory("./target/databases/test-issue-13720-merge-rels");
    if (factory.exists())
      factory.open().drop();
    database = factory.create();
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
    return database.query("opencypher", match + " RETURN count(r) AS c").next().<Long>getProperty("c");
  }

  private static long num(final Result row, final String name) {
    return row.<Number>getProperty(name).longValue();
  }

  @Test
  void parallelRelationshipsOfTwoMergedNodesBecomeOneWithTheProperties() {
    run("CREATE (a1:P {k:'a1'}), (a2:P {k:'a2'}), (c:C {id:'c'}), (a1)-[:FROM_CHUNK {w1:1}]->(c), (a2)-[:FROM_CHUNK {w2:2}]->(c), "
        + "(c)-[:BACK {b1:1}]->(a1), (c)-[:BACK {b2:2}]->(a2)");

    merge("{properties:'discard', mergeRels:true}");

    assertThat(count("MATCH (:P)-[r:FROM_CHUNK]->(:C)")).isEqualTo(1L);
    assertThat(count("MATCH (:P)<-[r:BACK]-(:C)")).isEqualTo(1L);
    final Result from = database.query("opencypher", "MATCH (:P)-[r:FROM_CHUNK]->(:C) RETURN r.w1 AS w1, r.w2 AS w2").next();
    assertThat(num(from, "w1")).isEqualTo(1L);
    assertThat(num(from, "w2")).isEqualTo(2L);
    final Result back = database.query("opencypher", "MATCH (:P)<-[r:BACK]-(:C) RETURN r.b1 AS b1, r.b2 AS b2").next();
    assertThat(num(back, "b1")).isEqualTo(1L);
    assertThat(num(back, "b2")).isEqualTo(2L);
  }

  @Test
  void relationshipsWithoutPropertiesCollapseToo() {
    run("CREATE (a1:P {k:'a1'}), (a2:P {k:'a2'}), (c:C), (a1)-[:LINK]->(c), (a2)-[:LINK]->(c), (a2)-[:LINK]->(c)");

    merge("{mergeRels:true}");

    assertThat(count("MATCH (:P)-[r:LINK]->(:C)")).isEqualTo(1L);
  }

  @Test
  void withoutMergeRelsEveryRelationshipIsKept() {
    run("CREATE (a1:P {k:'a1'}), (a2:P {k:'a2'}), (c:C), (a1)-[:FROM_CHUNK {w:1}]->(c), (a2)-[:FROM_CHUNK {w:2}]->(c)");
    merge("{properties:'discard'}");
    assertThat(count("MATCH (:P)-[r:FROM_CHUNK]->(:C)")).isEqualTo(2L);

    run("MATCH (n) DETACH DELETE n");
    run("CREATE (a1:P {k:'a1'}), (a2:P {k:'a2'}), (c:C), (a1)-[:FROM_CHUNK {w:1}]->(c), (a2)-[:FROM_CHUNK {w:2}]->(c)");
    merge("{properties:'discard', mergeRels:false}");
    assertThat(count("MATCH (:P)-[r:FROM_CHUNK]->(:C)")).isEqualTo(2L);
  }

  @Test
  void parallelRelationshipsAlreadyOnTheSurvivorCollapse() {
    run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (c:C), (a)-[:R {p:1}]->(c), (a)-[:R {q:2}]->(c)");

    merge("{properties:'discard', mergeRels:true}");

    assertThat(count("MATCH (:P)-[r:R]->(:C)")).isEqualTo(1L);
    final Result r = database.query("opencypher", "MATCH (:P)-[r:R]->(:C) RETURN r.p AS p, r.q AS q").next();
    assertThat(num(r, "p")).isEqualTo(1L);
    assertThat(num(r, "q")).isEqualTo(2L);
  }

  @Test
  void differentTypesAndOppositeDirectionsStayApart() {
    run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (c:C), (a)-[:R]->(c), (b)-[:Q]->(c), (c)-[:R]->(b)");

    merge("{mergeRels:true}");

    assertThat(count("MATCH (:P)-[r:R]->(:C)")).isEqualTo(1L);
    assertThat(count("MATCH (:P)-[r:Q]->(:C)")).isEqualTo(1L);
    assertThat(count("MATCH (:P)<-[r:R]-(:C)")).isEqualTo(1L);
  }

  @Test
  void onlyRelationshipsToTheSameNodeCollapse() {
    run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (e:P {k:'e'}), (c:C {id:1}), (d:C {id:2}), (a)-[:R {p:1}]->(c), (b)-[:R {q:2}]->(c), "
        + "(e)-[:R {r:3}]->(d), (e)-[:R {s:4}]->(c)");

    merge("{properties:'discard', mergeRels:true}");

    assertThat(count("MATCH (:P)-[r:R]->(:C {id:1})")).isEqualTo(1L);
    assertThat(count("MATCH (:P)-[r:R]->(:C {id:2})")).isEqualTo(1L);
    final Result r = database.query("opencypher", "MATCH (:P)-[r:R]->(:C {id:1}) RETURN r.p AS p, r.q AS q, r.s AS s").next();
    assertThat(num(r, "p")).isEqualTo(1L);
    assertThat(num(r, "q")).isEqualTo(2L);
    assertThat(num(r, "s")).isEqualTo(4L);
  }

  @Test
  void relationshipsBetweenTheMergedNodesBecomeOneSelfRelationship() {
    run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (a)-[:L {p:1}]->(b), (b)-[:L {q:2}]->(a), (a)-[:L {r:3}]->(b)");

    merge("{properties:'discard', mergeRels:true}");

    assertThat(count("MATCH (:P)-[r:L]->(:P)")).isEqualTo(1L);
  }

  @Test
  void theSurvivorsOwnLoopStaysAndTheLoopOfAnAbsorbedNodeMergesWithTheRest() {
    run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (a)-[:L {p:1}]->(a), (a)-[:L {q:2}]->(b)");
    merge("{properties:'discard', mergeRels:true}");
    // the survivor's loop is not merged with the loop the merge creates
    assertThat(count("MATCH (:P)-[r:L]->(:P)")).isEqualTo(2L);

    run("MATCH (n:P) DETACH DELETE n");
    run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (b)-[:L {p:1}]->(b), (a)-[:L {q:2}]->(b)");
    merge("{properties:'discard', mergeRels:true}");
    assertThat(count("MATCH (:P)-[r:L]->(:P)")).isEqualTo(1L);
  }

  @Test
  void loopsCreatedAcrossThreeMergedNodesBecomeOneAndTheSurvivorsLoopStays() {
    // b->c becomes a loop only once c is absorbed too, after its first rewiring onto a
    run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (c:P {k:'c'}), (a)-[:L {own:1}]->(a), (b)-[:L {p:1}]->(c), (c)-[:L {q:2}]->(a), "
        + "(b)-[:L {r:3}]->(b)");

    merge("{properties:'discard', mergeRels:true}");

    assertThat(count("MATCH (:P)-[r:L]->(:P)")).isEqualTo(2L);
    assertThat(count("MATCH (:P)-[r:L]->(:P) WHERE r.own = 1")).isEqualTo(1L);
    final Result merged = database.query("opencypher", "MATCH (:P)-[r:L]->(:P) WHERE r.own IS NULL RETURN r.p AS p, r.q AS q, r.r AS r")
        .next();
    assertThat(num(merged, "p")).isEqualTo(1L);
    assertThat(num(merged, "q")).isEqualTo(2L);
    assertThat(num(merged, "r")).isEqualTo(3L);
  }

  @Test
  void mergeRelsIsReadAsApocReadsABooleanOption() {
    for (final String value : List.of("'true'", "'TRUE'", "1")) {
      run("MATCH (n) DETACH DELETE n");
      run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (c:C), (a)-[:R]->(c), (b)-[:R]->(c)");
      merge("{mergeRels:" + value + "}");
      assertThat(count("MATCH (:P)-[r:R]->(:C)")).as(value).isEqualTo(1L);
    }
    for (final String value : List.of("'false'", "0", "null")) {
      run("MATCH (n) DETACH DELETE n");
      run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (c:C), (a)-[:R]->(c), (b)-[:R]->(c)");
      merge("{mergeRels:" + value + "}");
      assertThat(count("MATCH (:P)-[r:R]->(:C)")).as(value).isEqualTo(2L);
    }
  }

  /** A unidirectional type keeps no incoming list: the survivor's incoming relationships of it come from the lookup only. */
  @Test
  void unidirectionalRelationshipsCollapseInBothDirections() {
    database.command("sql", "CREATE EDGE TYPE U UNIDIRECTIONAL");
    run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (c:C), (a)-[:U {p:1}]->(c), (b)-[:U {q:2}]->(c), (c)-[:U {x:1}]->(a), "
        + "(c)-[:U {y:2}]->(b)");

    merge("{properties:'discard', mergeRels:true}");

    assertThat(count("MATCH (:P)-[r:U]->(:C)")).isEqualTo(1L);
    assertThat(count("MATCH (:P)<-[r:U]-(:C)")).isEqualTo(1L);
    final Result in = database.query("opencypher", "MATCH (:P)<-[r:U]-(:C) RETURN r.x AS x, r.y AS y").next();
    assertThat(num(in, "x")).isEqualTo(1L);
    assertThat(num(in, "y")).isEqualTo(2L);
  }

  /** A lightweight relationship has no record: the parallel ones on the survivor collapse by deleting all but one. */
  @Test
  void parallelLightweightRelationshipsOfTheSurvivorCollapse() {
    database.command("sql", "CREATE EDGE TYPE LW LIGHTWEIGHT");
    run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (c:C), (d:C), (a)-[:LW]->(c), (a)-[:LW]->(c), (a)-[:LW]->(c), (a)-[:LW]->(d)");

    merge("{mergeRels:true}");

    assertThat(count("MATCH (:P)-[r:LW]->(:C)")).isEqualTo(2L);
    assertThat(database.query("opencypher", "MATCH (c:C)<-[:LW]-(:P) RETURN count(DISTINCT c) AS c").next().<Long>getProperty("c"))
        .isEqualTo(2L);
  }

  @Test
  void thePropertiesPolicyResolvesConflictingRelationshipValues() {
    for (final String policy : List.of("discard", "overwrite", "combine")) {
      run("MATCH (n) DETACH DELETE n");
      run("CREATE (a:P {k:'a'}), (b:P {k:'b'}), (c:C), (a)-[:R {w:1}]->(c), (b)-[:R {w:2}]->(c)");

      merge("{properties:'" + policy + "', mergeRels:true}");

      assertThat(count("MATCH (:P)-[r:R]->(:C)")).as(policy).isEqualTo(1L);
      final Object w = database.query("opencypher", "MATCH (:P)-[r:R]->(:C) RETURN r.w AS w").next().getProperty("w");
      switch (policy) {
      // which of two conflicting values APOC keeps is not defined (it follows Neo4j's relationship order): one of the two
      case "discard", "overwrite" -> assertThat(((Number) w).longValue()).as(policy).isIn(1L, 2L);
      default -> assertThat(((List<?>) w).stream().map(Number.class::cast).map(Number::longValue).toList()).as(policy)
          .containsExactlyInAnyOrder(1L, 2L);
      }
    }
  }

  /** neo4j-graphrag's SinglePropertyExactMatchResolver: the merged entity keeps one edge to the chunk, and the others it had. */
  @Test
  void entityResolverShape() {
    run("CREATE (d:Document {id:'0', path:'path'}), (c:Chunk {id:'0:0'}), (c)-[:FROM_DOCUMENT]->(d), "
        + "(alice1:__Entity__:P {k:'0:0:1', name:'Alice'}), (alice2:__Entity__:P {k:'0:0:2', name:'Alice'}), "
        + "(sweden:__Entity__:Country {id:'0:0:3', name:'Sweden'}), (alice1)-[:LIVES_IN]->(sweden), "
        + "(alice1)-[:FROM_CHUNK]->(c), (alice2)-[:FROM_CHUNK]->(c), (sweden)-[:FROM_CHUNK]->(c)");

    final List<Result> rows = run("MATCH (n:__Entity__) WITH n.name AS name, n UNWIND labels(n) AS lab WITH name, lab, n "
        + "WHERE NOT lab IN ['__Entity__'] WITH name, lab, collect(n) AS entities "
        + "CALL apoc.refactor.mergeNodes(entities, {properties:'discard', mergeRels:true}) YIELD node RETURN count(node) AS c");
    assertThat(rows).hasSize(1);
    assertThat(num(rows.getFirst(), "c")).isEqualTo(2L);

    assertThat(count("MATCH (:P {name:'Alice'})-[r:FROM_CHUNK]->(:Chunk)")).isEqualTo(1L);
    assertThat(count("MATCH (:P {name:'Alice'})-[r:LIVES_IN]->(:Country {name:'Sweden'})")).isEqualTo(1L);
    assertThat(count("MATCH (:Country {name:'Sweden'})-[r:FROM_CHUNK]->(:Chunk)")).isEqualTo(1L);
    assertThat(database.query("opencypher", "MATCH (n:__Entity__) RETURN count(n) AS c").next().<Long>getProperty("c")).isEqualTo(2L);
  }
}
