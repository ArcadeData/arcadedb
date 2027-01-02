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
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.graph.olap.GraphAnalyticalViewRegistry;
import com.arcadedb.query.opencypher.paths.BothPaths;
import com.arcadedb.query.opencypher.paths.Outcome;
import com.arcadedb.query.opencypher.paths.Verdict;
import com.arcadedb.query.opencypher.traversal.TraversalPath;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Named paths planned by the optimizer (#15593): the hops run in the order it picks, and the path is put together once in the order the
 * query wrote. The statements are run on both execution paths and compared, some of them against rows written down here.
 * <p>
 * The graph: 12 {@code A} and 12 {@code B} with id 0 to 11 and {@code v = id % 3}; {@code C} extends {@code B}, with ids 100 to 102. Every
 * {@code A} whose id is no multiple of 3 has two {@code R} to {@code B}, the one with id 4 a third, parallel to its first; every
 * {@code B} with an odd id has an {@code S} to a {@code C}. The {@code T} join {@code A} to {@code A}: 0 to 7 in a chain, 2 back to 1,
 * 1 to itself, and a second one from 3 to 4. Each relationship has a {@code w} of its own.
 */
class CypherPathVariablePlanTest extends TestHelper {
  private static final int NODES = 12;

  @Override
  protected void beginTest() {
    createGraph(database);
  }

  private static void createGraph(final Database database) {
    for (final String type : new String[] { "A", "B" }) {
      database.command("sql", "CREATE VERTEX TYPE " + type);
      database.command("sql", "CREATE PROPERTY " + type + ".id INTEGER");
      database.command("sql", "CREATE INDEX ON " + type + " (id) UNIQUE");
    }
    database.command("sql", "CREATE VERTEX TYPE C EXTENDS B");
    database.command("sql", "CREATE VERTEX TYPE N");
    for (final String type : new String[] { "R", "S", "T" })
      database.command("sql", "CREATE EDGE TYPE " + type);
    database.transaction(() -> {
      final MutableVertex[] as = new MutableVertex[NODES];
      final MutableVertex[] bs = new MutableVertex[NODES];
      final MutableVertex[] cs = new MutableVertex[3];
      for (int i = 0; i < NODES; i++) {
        as[i] = database.newVertex("A").set("id", i).set("v", i % 3).save();
        bs[i] = database.newVertex("B").set("id", i).set("v", i % 3).save();
      }
      for (int i = 0; i < cs.length; i++)
        cs[i] = database.newVertex("C").set("id", 100 + i).set("v", i).save();
      for (int i = 0; i < NODES; i++) {
        if (i % 3 != 0) {
          as[i].newEdge("R", bs[(i * 5) % NODES]).set("w", i).save();
          as[i].newEdge("R", bs[(i * 7 + 1) % NODES]).set("w", 20 + i).save();
        }
        if (i % 2 == 1)
          bs[i].newEdge("S", cs[i % 3]).set("w", 40 + i).save();
      }
      as[4].newEdge("R", bs[8]).set("w", 60).save();
      for (int i = 0; i < 7; i++)
        as[i].newEdge("T", as[i + 1]).set("w", 70 + i).save();
      as[2].newEdge("T", as[1]).set("w", 80).save();
      as[1].newEdge("T", as[1]).set("w", 81).save();
      as[3].newEdge("T", as[4]).set("w", 82).save();
    });
  }

  /** The nodes and the relationships of the path, in its order, whatever end the plan starts from. */
  @Test
  void aPathHoldsWhatThePatternWroteInItsOrder() {
    assertThat(paths("MATCH p = (a:A {id: 0}) RETURN p")).containsExactly("0");
    assertThat(paths("MATCH p = (a:A {id: 0})-[:T]->(b) RETURN p")).containsExactly("0 70 1");
    assertThat(paths("MATCH p = (b)<-[:T]-(a:A {id: 0}) RETURN p")).containsExactly("1 70 0");
    assertThat(paths("MATCH p = (a)-[:T]->(b:A {id: 1}) RETURN p")).containsExactlyInAnyOrder("0 70 1", "2 80 1", "1 81 1");
    assertThat(paths("MATCH p = (a:A {id: 2})-[:T]-(b) RETURN p")).containsExactlyInAnyOrder("2 72 3", "2 80 1", "2 71 1");
    assertThat(paths("MATCH p = (a)-[:T]->(b)-[:T]->(c:A {id: 4}) RETURN p")).containsExactlyInAnyOrder("2 72 3 73 4", "2 72 3 82 4");
    assertThat(paths("MATCH p = (a)-[:T]->(b:A {id: 1})-[:T]->(c) RETURN p"))
        .containsExactlyInAnyOrder("0 70 1 71 2", "0 70 1 81 1", "1 81 1 71 2", "2 80 1 71 2", "2 80 1 81 1");
    assertThat(paths("MATCH p = (a)<-[:T]-(b:A {id: 3})-[:T]->(c) RETURN p")).containsExactlyInAnyOrder("4 73 3 82 4", "4 82 3 73 4");
    // a part of variable length at either end, walked from the node an index finds
    assertThat(paths("MATCH p = (a:A {id: 0})-[:T]->(b)-[:T*0..1]->(c) RETURN p")).containsExactlyInAnyOrder("0 70 1", "0 70 1 71 2", "0 70 1 81 1");
    assertThat(paths("MATCH p = (a)-[:T*2..2]->(b)-[:T]->(c:A {id: 5}) RETURN p"))
        .containsExactlyInAnyOrder("2 72 3 73 4 74 5", "2 72 3 82 4 74 5");
    assertThat(paths("MATCH p = (c:A {id: 5})<-[:T]-(b)<-[:T*2..2]-(a) RETURN p"))
        .containsExactlyInAnyOrder("5 74 4 73 3 72 2", "5 74 4 82 3 72 2");
    assertThat(paths("MATCH p = ACYCLIC (a)-[:T]->(b:A {id: 1})-[:T]->(c) RETURN p")).containsExactly("0 70 1 71 2");
  }

  @ParameterizedTest
  @ValueSource(strings = {
      // one node
      "MATCH p = (a:A) RETURN p",
      "MATCH p = (n) RETURN p",
      "MATCH p = (a:A {id: 3}) RETURN p, a, length(p)",
      "MATCH p = (a:A) WHERE a.id > 8 RETURN p",
      "MATCH p = (a:A) WHERE length(p) = 0 RETURN p",
      "MATCH p = (a:A) WHERE length(p) = 1 RETURN p",
      "MATCH p = (n:N) RETURN p",
      "MATCH p = (:A) RETURN p",
      "MATCH p = (a:A), q = (b:B) WHERE a.id = b.id RETURN p, q",
      "MATCH p = (a:A) RETURN p ORDER BY a.id DESC LIMIT 3",
      // fixed hops, each direction, each start
      "MATCH p = (a:A)-[:R]->(b:B) RETURN p",
      "MATCH p = (a:A)<-[:T]-(b:A) RETURN p",
      "MATCH p = (a:A)-[:T]-(b:A) RETURN p",
      "MATCH p = (a:A)-->(b) RETURN p",
      "MATCH p = ()-[:R]->() RETURN p",
      "MATCH p = (a)-[r:T]->(b) RETURN p, r, a, b",
      "MATCH p = (a:A {id: 4})-[:R]->(b)-[:S]->(c) RETURN p",
      "MATCH p = (a)-[:R]->(b:B {id: 8}) RETURN p",
      "MATCH p = (a)-[:R]->(b)-[:S]->(c:C {id: 101}) RETURN p",
      "MATCH p = (c:C {id: 101})<-[:S]-(b)<-[:R]-(a) RETURN p",
      "MATCH p = (a)-[:R]->(b:B {id: 1})-[:S]->(c) RETURN p",
      "MATCH p = (a)-[r1:R]->(b)<-[r2:R]-(c) RETURN p, r1, r2",
      "MATCH p = (a)-[:R]->(b)<-[:R]-(c) RETURN p",
      "MATCH p = (a:A)-[:T]-(b)-[:T]-(c) RETURN p",
      "MATCH p = (a:A)-[:T]->(b)-[:T]->(c)-[:T]->(d) RETURN p",
      "MATCH p = (a:A)-[:T]->(b)-[:T]->(c)-[:T]->(d:A {id: 4}) RETURN p",
      "MATCH p = (a)-[:T]->(b)-[:T]->(c:A {id: 3})-[:T]->(d) RETURN p",
      "MATCH p = (a:A)-[:T {w: 82}]->(b) RETURN p",
      "MATCH p = (a:A)-[r:T WHERE r.w > 75]->(b)-[:T]->(c) RETURN p",
      // a pattern that comes back to a node it wrote
      "MATCH p = (a)-[:T]->(a) RETURN p",
      "MATCH p = (a)-[:T]->(b)-[:T]->(a) RETURN p",
      "MATCH p = (a)-[:T]-(b)-[:T]-(a) RETURN p",
      "MATCH p = (a:A {id: 1})-[:T]->(b), (b)-[:T]->(a) RETURN p",
      "MATCH p = (a)-[:T]->(b)-[:T]->(a)-[:R]->(c) RETURN p",
      // variable length, alone and beside fixed hops
      "MATCH p = (a:A)-[:T*1..3]->(b) RETURN p",
      "MATCH p = (a:A)-[:T*0..2]-(b) RETURN p",
      "MATCH p = (a)-[:T*]->(b:A {id: 4}) RETURN p",
      "MATCH p = (a:A)-[:T*1..2]->(b)-[:R]->(c) RETURN p",
      "MATCH p = (a:A)-[:T]->(b)-[:T*0..2]->(c) RETURN p",
      "MATCH p = (a)-[:T*0..2]->(b)-[:R]->(c:B {id: 8}) RETURN p",
      "MATCH p = (c:B {id: 8})<-[:R]-(b)<-[:T*0..2]-(a) RETURN p",
      "MATCH p = (a:A {id: 0})-[:T*1..2]->(b)-[:T*1..2]->(c) RETURN p",
      "MATCH p = (a)-[:T*1..2]->(b)-[:T*1..2]->(c:A {id: 5}) RETURN p",
      "MATCH p = (a)-[:T*1..2]-(b:A {id: 3})-[:T*1..2]-(c) RETURN p",
      "MATCH p = (a:A)-[rs:T*1..2]->(b)-[r:R]->(c) RETURN p, rs, r",
      "MATCH p = (a:A)-[:T*0..0]->(b)-[:T]->(c) RETURN p",
      "MATCH p = (a:A)-[:T*1..2]->(b)-[:T]->(a) RETURN p",
      // ACYCLIC, named by the query and by the parser
      "MATCH p = ACYCLIC (a:A)-[:T]->(b)-[:T]->(c) RETURN p",
      "MATCH p = ACYCLIC (a:A)-[:T]-(b)-[:T*1..2]-(c) RETURN p",
      "MATCH ACYCLIC (a:A)-[:T]-(b)-[:T*1..2]-(c) RETURN a.id, b.id, c.id",
      "MATCH ACYCLIC (a:A)-[:T]->(b)-[:T]->(c) RETURN a.id, b.id, c.id",
      "MATCH p = ACYCLIC (a:A)-[:T*1..3]->(b) RETURN p",
      "MATCH p = ACYCLIC (a:A)-[:T]->(b)-[:T]->(c) RETURN count(*)",
      "MATCH p = TRAIL (a:A)-[:T]-(b)-[:T*1..2]-(c) RETURN p",
      // several paths
      "MATCH p = (a:A)-[:R]->(b), q = (b)-[:S]->(c) RETURN p, q",
      "MATCH p = (a:A)-[:R]->(b) MATCH q = (b)-[:S]->(c) RETURN p, q",
      "MATCH p = (a:A)-[:T]->(b), q = (b)-[:T]->(c) WHERE length(p) = length(q) RETURN p, q",
      "MATCH p = (a:A)-[:T]->(b), (b)-[:R]->(c) RETURN p, c.id",
      "MATCH p = (a:A {id: 1})-[:R]->(b), q = (c:C) RETURN p, q",
      // a WHERE on the path, alone and beside others
      "MATCH p = (a:A)-[:T]->(b)-[:T]->(c) WHERE all(n IN nodes(p) WHERE n.id < 4) RETURN p",
      "MATCH p = (a:A)-[:T]->(b)-[:T]->(c) WHERE size(relationships(p)) = 2 AND b.id = 3 RETURN p",
      "MATCH p = (a:A)-[:T]->(b)-[:T]->(c) WHERE nodes(p)[0].id = 1 OR c.id = 4 RETURN p",
      "MATCH p = (a:A)-[:T]->(b) WHERE any(r IN relationships(p) WHERE r.w = 82) RETURN p",
      "MATCH p = (a:A)-[:T]->(b) WHERE p IS NULL RETURN p",
      "MATCH p = (a:A)-[:T]->(b)-[:T]->(c) WHERE a.id = 2 AND c.v = 1 RETURN p",
      "MATCH p = (a:A)-[:T]->(b) WHERE EXISTS { WITH p MATCH (x:A {id: length(p)}) RETURN x } RETURN p",
      // what reads the path
      "MATCH p = (a:A)-[:T]->(b)-[:R]->(c) RETURN nodes(p), relationships(p), length(p)",
      "MATCH p = (a:A)-[:T]->(b) RETURN *",
      "MATCH p = (a:A)-[:T]->()-[:T]->(b) RETURN *",
      "MATCH p = (a:A)-[:T]->(b) WITH * RETURN p",
      "MATCH p = (a:A)-[:T]->()-[:T]->(b) WITH * RETURN *",
      "MATCH p = (a:A)-[:T]->(b) WITH p AS q RETURN q, length(q)",
      "MATCH p = (a:A)-[:T]->(b) RETURN count(p), count(DISTINCT p)",
      "MATCH p = (a:A)-[:T]->(b) RETURN DISTINCT length(p), a.v",
      "MATCH p = (a:A)-[:T]->(b) WITH a, collect(p) AS ps RETURN a.id, size(ps)",
      "MATCH p = (a:A)-[:T]->(b) RETURN p ORDER BY length(p), a.id, b.id, relationships(p)[0].w",
      "MATCH p = (a:A)-[:T]->(b) UNWIND nodes(p) AS n RETURN n.id",
      "MATCH p = (a:A)-[:T]->(b) RETURN p LIMIT 4",
      "MATCH p = (a:A)-[:T]->(b) RETURN p SKIP 3 LIMIT 4",
      "MATCH p = (a:A)-[:T]->(b) RETURN [n IN nodes(p) | n.id] AS ids",
      "MATCH p = (a:A)-[:T]->(b) RETURN p AS x UNION MATCH p = (a:A)<-[:T]-(b) RETURN p AS x",
      "MATCH p = (a:A)-[:T]->(b) CALL (p) { RETURN length(p) AS l } RETURN p, l",
      "MATCH p = (a:A)-[:T]->(b) CALL (*) { RETURN length(p) AS l } RETURN a.id, l",
      // a path nobody reads
      "MATCH p = (a:A)-[:T]->(b)-[:T]->(c) RETURN a.id, c.id",
      "MATCH p = (a:A) RETURN a.id",
      "MATCH p = (a:A)-[:T]->(b) RETURN count(*)",
      "MATCH p = (a:A)-[:T*1..2]->(b) RETURN a.id, b.id",
      "MATCH p = (a:A)-[:T*1..2]->(b) RETURN DISTINCT b.id",
      "MATCH p = (a:A)-[:T]->(b), q = (b)-[:R]->(c) RETURN q",
      // after another clause
      "UNWIND [1, 1, 3, null, 500] AS k MATCH p = (a:A {id: k})-[:T]->(b) RETURN k, p",
      "UNWIND [1, 3] AS k MATCH p = (a:A {id: k}) RETURN k, p",
      "MATCH (a:A) WITH a WHERE a.v = 1 MATCH p = (a)-[:T]->(b)-[:T]->(c) RETURN p",
      "MATCH (c:C) WITH c MATCH p = (a:A)-[:R]->(b)-[:S]->(c) RETURN p",
      "MATCH (a:A), (b:A) WITH a, b MATCH p = (a)-[:T]->(b) RETURN p",
      "MATCH (a:A) WITH a MATCH p = (a) RETURN p",
      "MATCH p = (a:A)-[:T]->(b) WITH p, b MATCH q = (b)-[:R]->(c) RETURN p, q",
      "MATCH p = (a:A)-[:T]->(b) WITH p, b MATCH (b)-[:R]->(c) WHERE length(p) = 1 AND c.id > 4 RETURN p, c.id",
      // the filter of a variable-length hop reads the path of an earlier clause
      "MATCH p = (a:A)-[:T]->(b) MATCH (b)-[:T*1..2 {w: 71 + length(p)}]->(c) RETURN p, c.id",
      "MATCH (x:A) OPTIONAL MATCH p = (x)-[:T]->(b), (b)-[r:T*1..2 WHERE r.w > length(p)]->(c) RETURN x.id, c.id",
      // the property map of a hop of the path reads it: the parser names the relationship for that test
      "MATCH p = (a:A)-[:T {w: 80 + length(p)}]->(b) RETURN p",
      "MATCH p = (a:A)-[:T {w: 70 + length(p)}]->(b)-[:T]->(c) RETURN p",
      "MATCH p = (a:A)-[:T]->(b), q = (b)-[:T {w: 70 + length(p)}]->(c) RETURN p, q",
      // the distinct far ends of the other pattern are known only once the path let the row through
      "MATCH p = (a:A), (a)-[:T]->()-[:T]->(c) WHERE nodes(p)[0].id = 2 RETURN DISTINCT c.id",
      // a path read before the MATCH clauses are over
      "MATCH p = (a:A)-[:T]->(b) WHERE nodes(p)[0].id > 1 MATCH (b)-[:R]->(c) RETURN p, c.id",
      "MATCH p = (a:A)-[:T]->(b) WHERE length(p) = 1 MATCH (c:C) RETURN a.id, c.id",
      "MATCH p = (a:A)-[:T]->(b) MATCH (b)-[:R]->(c) WHERE nodes(p)[0].id < c.id RETURN p, c.id",
      "MATCH p = (a:A)-[:T]->(b) MATCH (b)-[:T]->(c) MATCH (d:B {id: length(p)}) WHERE c.id > 2 RETURN p, c.id, d.id",
      "MATCH p = (a:A)-[:T]->(b) MATCH (d:B) WHERE d.id = length(p) RETURN p, d.id",
      "MATCH p = (a:A)-[:T]->(b) MATCH (b), (d:B) WHERE d.id > length(p) + 9 RETURN p, d.id",
      "MATCH (x:B {id: 1}) WITH x MATCH p = (x)-[:S]->(c), (d:B) WHERE d.id = length(p) RETURN p, d.id",
      "MATCH (x:A) OPTIONAL MATCH p = (x)-[:T]->(b), (d:B {id: length(p)}) RETURN x.id, p, d.id",
      "MATCH ACYCLIC (a:A)-[:T]->(b)-[:T]->(c) MATCH (c)-[:R]->(d) RETURN a.id, d.id",
      "MATCH (a:A) CALL (a) { MATCH p = (a)-[:T]->(b) WHERE length(p) = 1 MATCH (b)-[:R]->(c) RETURN p, c } RETURN p, c.id",
      // OPTIONAL MATCH
      "MATCH (a:A) OPTIONAL MATCH p = (a)-[:R]->(b) RETURN a.id, p",
      "MATCH (a:A) OPTIONAL MATCH p = (a)-[:R]->(b)-[:S]->(c) RETURN a.id, p, c.id",
      "MATCH (a:A) OPTIONAL MATCH p = (a)-[:T]->(b) WHERE length(p) = 2 RETURN a.id, p",
      "MATCH (a:A) OPTIONAL MATCH p = (a)-[:T]->(b) WHERE length(p) = 1 AND b.id > 3 RETURN a.id, p",
      "MATCH (a:A) OPTIONAL MATCH p = (a) RETURN p",
      "MATCH (a:A) OPTIONAL MATCH p = (a)-[:R]->(b) RETURN *",
      "MATCH (a:A) OPTIONAL MATCH p = (a)-[:R]->(b) RETURN a.id, b.id",
      "MATCH p = (a:A)-[:R]->(b) OPTIONAL MATCH q = (b)-[:S]->(c) RETURN p, q",
      "OPTIONAL MATCH p = (n:N)-[:R]->(b) RETURN p",
      "MATCH (a:A)-[:T]-(x) OPTIONAL MATCH p = (a)-[:R]->(b) RETURN a.id, x.id, p",
      // the body of a subquery
      "MATCH (a:A) CALL (a) { MATCH p = (a)-[:T]->(b) RETURN p } RETURN a.id, p",
      "MATCH (a:A) CALL (a) { MATCH p = (a)-[:T]->(b)-[:R]->(c) RETURN p, c } RETURN p, c.id",
      "MATCH (a:A) RETURN a.id, COLLECT { MATCH p = (a)-[:T]->(b) RETURN length(p) } AS l",
      "MATCH (a:A) WHERE EXISTS { MATCH p = (a)-[:T]->(b) WHERE length(p) = 1 } RETURN a.id",
      "MATCH (a:A) RETURN a.id, COUNT { MATCH p = (a)-[:T]->(b)-[:T]->(c) RETURN p } AS n"
  })
  void theTwoPathsReturnTheSameRows(final String query) {
    assertAgree(query, BothPaths.compare((DatabaseInternal) database, query, Map.of()));
  }

  /** A view holds no relationship records: a path that is read is not walked through one, one that is not read may be. */
  @ParameterizedTest
  @ValueSource(strings = {
      "MATCH p = (a:A)-[:T]->(b)-[:T]->(c) RETURN p",
      "MATCH p = (a:A)-[:R]->(b)-[:S]->(c) RETURN length(p)",
      "MATCH p = (a:A)-[:T]->(b) RETURN p",
      "MATCH p = (a:A)-[:T]->(b)-[:T]->(c) RETURN a.id, c.id",
      "MATCH p = (a:A)-[:T]->(b)-[:T]->(c), (c)-[:R]->(d) RETURN p, d.id",
      "MATCH p = (a:A)-[:T]->()-[:T]->() RETURN nodes(p)",
      "MATCH p = (a:A)-[:T*1..2]->(b)-[:R]->(c) RETURN p",
      "MATCH ACYCLIC (a:A)-[:T]->(b)-[:T]->(c) RETURN a.id, c.id",
      "MATCH (a:A) OPTIONAL MATCH p = (a)-[:T]->(b)-[:T]->(c) RETURN a.id, p",
      // the view walks the hops of the other pattern, and hands on what the path needs of them
      "MATCH (x:A)-[:T]->(a)-[:T]->(c), p = (a) RETURN p, c.id",
      "MATCH p = (b:A)-[:T]->(b) MATCH (b)-[:T]->()-[:T]->(c) RETURN p, c.id"
  })
  void theTwoPathsReturnTheSameRowsBesideAView(final String query) {
    database.command("sql",
        "CREATE GRAPH ANALYTICAL VIEW v VERTEX TYPES (A, B, C) EDGE TYPES (R, S, T) PROPERTIES (id, v) UPDATE MODE OFF");
    assertThat(GraphAnalyticalViewRegistry.get(database, "v").awaitReady(60, TimeUnit.SECONDS)).isTrue();

    assertAgree(query, BothPaths.compare((DatabaseInternal) database, query, Map.of()));
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "MATCH p = (a:A)-[:T]->(b) SET a.x = length(p)",
      "MATCH p = (a:A)-[:T]->(b) SET a.v = 9 RETURN p",
      "MATCH p = (a:A)-[:T]->(b)-[:R]->(c) SET b.v = 9, c.v = 8 RETURN p, [n IN nodes(p) | n.v] AS vs",
      "MATCH p = (a:A)-[r:T]->(b) SET r.w = r.w + 100 RETURN p, relationships(p)[0].w AS w",
      "MATCH p = (a:A {id: 5})-[r:T]->(b) DELETE r RETURN length(p)",
      "MATCH p = (a:A {id: 5})-[:T]->(b) DETACH DELETE p",
      "MATCH p = (a:A)-[:R]->(b)-[:S]->(c) DETACH DELETE p",
      "MATCH p = (a:A {id: 9}) DELETE p",
      "MATCH p = (a:A)-[:T]->(b) UNWIND nodes(p) AS n SET n.seen = true",
      "MATCH p = (a:A)-[:T]->(b) CREATE (:N {l: length(p), a: a.id, b: b.id})",
      "MATCH p = (a:A)-[:T]->(b) WITH p, a MERGE (n:N {a: a.id}) SET n.l = length(p)",
      "MATCH (a:A) CALL (a) { MATCH p = (a)-[:R]->(b) RETURN sum(length(p)) AS s } SET a.s = s",
      "MATCH p = (a:A)-[:T]->(b) SET a.x = b.id",
      "MATCH p = (a:A)-[:T]->(b) WHERE length(p) = 1 MATCH (b)-[:R]->(c) SET c.x = 1",
      "MATCH p = (a:A)-[:T]->(b) WHERE length(p) = 1 MATCH (b)-[:R]->(c) MERGE (n:N {l: length(p)})",
      "MATCH p = (a:A) SET a.x = length(p) RETURN p"
  })
  void theTwoPathsLeaveTheSameGraph(final String query) {
    assertAgree(query, BothPaths.compareWrites(CypherPathVariablePlanTest::createGraph, query, Map.of()));
  }

  /** A path is assembled where something reads it, or may; an ACYCLIC one is needed for its check. */
  @ParameterizedTest
  @ValueSource(strings = {
      "MATCH p = (a:A)-[:T]->(b) RETURN p",
      "MATCH p = (a:A) RETURN length(p)",
      "MATCH p = (a:A)-[:T]->(b) WHERE length(p) > 0 RETURN a.id",
      "MATCH p = (a:A)-[:T]->(b) RETURN *",
      "MATCH p = (a:A)-[:T]->(b) RETURN a.id ORDER BY length(p)",
      "MATCH p = (a:A)-[:T]->(b) WITH *, 1 AS one RETURN p",
      "MATCH p = (a:A)-[:T]->(b) MATCH (c:B {id: length(p)}) RETURN c.id",
      "MATCH p = (a:A)-[:T]->(b) RETURN EXISTS { MATCH (b)-[:T]->(c) WHERE c.id > length(p) } AS e",
      "MATCH p = ACYCLIC (a:A)-[:T]->(b)-[:T]->(c) RETURN count(*)",
      "MATCH ACYCLIC (a:A)-[:T]->(b)-[:T]->(c) RETURN a.id, c.id",
      "MATCH p = (a:A)-[:T]->(b) SET a.x = 1"
  })
  void aPathSomethingReadsIsAssembled(final String query) {
    assertThat(plan(query)).contains("BindPath");
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "MATCH p = (a:A)-[:T]->(b) RETURN a.id, b.id",
      "MATCH p = (a:A) RETURN a.id",
      "MATCH p = (a:A)-[:T]->(b)-[:T]->(c) WHERE c.v = 1 RETURN a.id",
      "MATCH p = (a:A)-[:T]->(b) WITH *, 1 AS one RETURN a.id, one",
      "MATCH p = (a:A)-[:T]->(b) WITH a RETURN a.id",
      "MATCH p = (a:A)-[:T]->(b)-[:T*1..2]->(c) RETURN c.id"
  })
  void aPathNothingReadsIsNotAssembled(final String query) {
    assertThat(plan(query)).doesNotContain("BindPath");
  }

  /** The patterns of a path nothing reads keep the operators that hold no relationship. */
  @Test
  void aPathNothingReadsCostsNoPlan() throws Exception {
    assertThat(plan("MATCH p = (a:A)-[:T*1..3]->(b) RETURN DISTINCT b.id")).contains("DISTINCT ENDPOINTS");
    assertThat(plan("MATCH p = (a:A)-[:T*1..3]->(b) RETURN DISTINCT b.id, length(p)")).doesNotContain("DISTINCT ENDPOINTS");
    assertThat(plan("MATCH p = (a:A)-[:T]->()-[:T]->(b) RETURN count(DISTINCT b)")).contains("ExpandToDistinctEnds");

    database.command("sql", "CREATE GRAPH ANALYTICAL VIEW v VERTEX TYPES (A, B, C) EDGE TYPES (R, S, T)");
    assertThat(GraphAnalyticalViewRegistry.get(database, "v").awaitReady(60, TimeUnit.SECONDS)).isTrue();
    assertThat(plan("MATCH p = (a:A)-[:R]->(b)-[:S]->(c) RETURN a.id, c.id")).contains("GAV");
    assertThat(plan("MATCH p = (a:A)-[:R]->(b)-[:S]->(c) RETURN p")).doesNotContain("GAV").contains("BindPath");
  }

  /** A predicate on a path may let few nodes of a label through: reading them all by an index, one by one, is no way to their first three. */
  @Test
  void aPredicateOnAPathIsNoReasonToReadALabelByItsIndex() {
    assertThat(plan("MATCH p = (a:A) RETURN p ORDER BY a.id LIMIT 3")).contains("NodeIndexRangeScan");
    assertThat(plan("MATCH p = (a:A) WHERE length(p) = 1 RETURN p ORDER BY a.id LIMIT 3")).contains("NodeByLabelScan");
  }

  /**
   * The filter of a variable-length hop that reads another name of its pattern is tested once that name is bound, whichever end the walk
   * starts from.
   */
  @ParameterizedTest
  @CsvSource(delimiter = '|', value = {
      "MATCH p = (a:A)-[:T]->(b), (b)-[r:T*1..2 WHERE r.w > length(p)]->(c) RETURN a.id, c.id | 28",
      "MATCH p = (a:A), (a)-[r:T*1..2 WHERE r.w > length(p)]->(c) RETURN a.id, c.id | 23",
      "MATCH p = (a:A)-[:T]->(b)-[r:T*1..2 WHERE r.w > a.id]->(c {id: 3}) RETURN p | 4",
      "MATCH p = (a:A)-[r1:T]->(b)-[r:T*1..2 WHERE r.w > r1.w]->(c {id: 4}) RETURN p | 4",
      "MATCH (a:A)-[:T]->(b)-[r:T*1..2 WHERE r.w > a.id]->(c {id: 3}) RETURN a.id | 4",
      "MATCH (a:A)-[r:T*1..2 WHERE r.w > a.id]->(c {id: 3}) RETURN a.id | 2" })
  void aWalkWaitsForWhatItsFilterReads(final String query, final int rows) {
    assertThat(plan(query)).contains("Physical Plan");
    try (final ResultSet rs = database.query("opencypher", query)) {
      assertThat(rs.stream().count()).isEqualTo(rows);
    }
  }

  /** A name in backticks may look like one the plan makes up for a hop: it is the query's, and stays on the row. */
  @Test
  void aNameOfTheQueryIsNotTakenForOneOfThePlan() {
    try (final ResultSet rs = database.query("opencypher", "MATCH p = (a:A {id: 0})-[`  __hop_user`:T]->(b) RETURN p, `  __hop_user` AS r")) {
      assertThat(rs.next().<Edge>getProperty("r").getInteger("w")).isEqualTo(70);
    }
  }

  /** A path one clause reads is not carried unread through the clauses after it: they start from the rows its reader let through. */
  @Test
  void aPathIsReadBeforeTheNextClauseRuns() {
    assertThat(plan("MATCH p = (a:A)-[:T]->(b) WHERE nodes(p)[0].id = 1 MATCH (c:B) RETURN c.id"))
        .contains("OPTIMIZED MATCH (physical operators, clause 0)", "OPTIMIZED MATCH (physical operators, clause 1)");
    assertThat(plan("MATCH p = (a:A)-[:T]->(b) MATCH (c:B {id: length(p)}) RETURN c.id")).contains("clause 1");
    // nothing reads this one before the clauses are over: they are planned together, from the end the index finds
    assertThat(plan("MATCH p = (a:A)-[:T]->(b) MATCH (b)-[:R]->(c:B {id: 3}) RETURN p")).contains("NodeIndexSeek(c:B)")
        .doesNotContain("OPTIMIZED MATCH (physical operators");
  }

  /**
   * A path joined to a pattern of its clause that shares no node with it is bound before that pattern is read, whose nodes are looked up
   * by it: read above the product of the two, it would be tested on every pair of them.
   */
  @ParameterizedTest
  @CsvSource(delimiter = '|', value = {
      "MATCH p = (a:A)-[:T]->(b), (d:B {id: length(p)}) RETURN p, d.id | 10",
      "MATCH p = (a:A)-[:T]->(b), (d:B) WHERE d.id = length(p) RETURN p, d.id | 10",
      "MATCH (d:B), p = (a:A)-[:T]->(b) WHERE a.id = 3 AND d.id = length(p) RETURN d.id | 2",
      "MATCH p = (a:A)-[:T]->(b), (c:C) WHERE length(p) = c.id - 100 RETURN p, c.id | 10",
      "MATCH p = (a:A), q = (d:B) WHERE length(p) = length(q) AND a.id = d.id RETURN p, q | 12",
      "OPTIONAL MATCH p = (a:A)-[:T]->(b), (d:B) WHERE d.id = length(p) RETURN d.id | 10" })
  void aPathFindsTheNodesItIsJoinedTo(final String query, final int rows) {
    // The path is bound under the join, not above it
    assertThat(plan(query)).containsPattern("(?s)Join.*BindPath");
    try (final ResultSet rs = database.query("opencypher", query)) {
      assertThat(rs.stream().count()).isEqualTo(rows);
    }
  }

  /** The same join written in the next clause: it starts from the rows that hold the path, unless a node joins it to them. */
  @Test
  void aPathFindsTheNodesOfTheNextClause() {
    for (final String query : new String[] {
        "MATCH p = (a:A)-[:T]->(b) MATCH (d:B) WHERE d.id = length(p) RETURN d.id",
        "MATCH p = (a:A)-[:T]->(b) MATCH (b), (d:B) WHERE d.id = length(p) RETURN d.id" })
      assertThat(plan(query)).as(query).contains("BindPath", "OPTIMIZED MATCH (physical operators, clause 1)");
    assertThat(plan("MATCH p = (a:A)-[:T]->(b) MATCH (b)-[:R]->(d) WHERE d.id = length(p) RETURN d.id")).contains("BindPath")
        .doesNotContain("clause 1");
  }

  /** The statements are valid: one both paths refuse is no agreement. */
  private static void assertAgree(final String query, final Outcome outcome) {
    assertThat(outcome.verdict()).as("%s: %s", query, outcome.detail()).isIn(Verdict.AGREE, Verdict.COUNT_ONLY);
  }

  private String plan(final String query) {
    try (final ResultSet rs = database.command("opencypher", "EXPLAIN " + query)) {
      return rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
    }
  }

  /** Each path of the rows as the ids of its nodes with the {@code w} of its relationships between them. */
  private List<String> paths(final String query) {
    final List<String> paths = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        final TraversalPath path = row.getProperty("p");
        final StringBuilder text = new StringBuilder();
        final List<Vertex> nodes = path.getVertices();
        final List<Edge> relationships = path.getEdges();
        for (int i = 0; i < nodes.size(); i++) {
          if (i > 0)
            text.append(' ').append(relationships.get(i - 1).getInteger("w")).append(' ');
          text.append(nodes.get(i).getInteger("id"));
        }
        paths.add(text.toString());
      }
    }
    return paths;
  }
}
