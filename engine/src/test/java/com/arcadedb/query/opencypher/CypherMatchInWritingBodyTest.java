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
import com.arcadedb.database.Database;
import com.arcadedb.function.CypherFunctionRegistry;
import com.arcadedb.function.FunctionRegistry;
import com.arcadedb.function.StatelessFunction;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.olap.GraphAnalyticalViewRegistry;
import com.arcadedb.query.opencypher.paths.BothPaths;
import com.arcadedb.query.opencypher.paths.Outcome;
import com.arcadedb.query.opencypher.paths.Verdict;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.StringJoiner;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A {@code MATCH} in the body of a {@code CALL { }}, {@code EXISTS { }}, {@code COUNT { }} or {@code COLLECT { }} of a statement that
 * writes (#15593): the rows are pinned as literals before the bodies move from the legacy steps to the optimizer, and the rows and the
 * graph each path leaves are compared. Each expected row is the values of the row joined by a dash, in the order of the RETURN columns, a
 * list sorted.
 * <p>
 * The fixture:
 * <pre>
 * A (id unique index): 1, 2, 3, 4, code the same as id
 * T (id unique index): id and code 1 'a', 2 'b', 3 'c', 5 'x'
 * U (k1, k2 index):    (1, 1), (1, 2), (2, 1)
 * R:                   A1-&gt;A2 (n 1), A2-&gt;A3 (n 2), A1-&gt;A3 (n 3), A3-&gt;A1 (n 4), A3-&gt;A3 (n 5)
 * N:                   a type of nodes, empty
 * </pre>
 */
@Timeout(value = CypherMatchInWritingBodyTest.HANG_DETECTOR_MINUTES, unit = TimeUnit.MINUTES,
    threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class CypherMatchInWritingBodyTest extends TestHelper {
  /** A write that feeds the read of its own body may never end: a hang detector, not a latency bound. */
  static final int HANG_DETECTOR_MINUTES = 2;

  /** A query and the rows it returns, in any order. */
  record Pin(String query, String... rows) {
    @Override
    public String toString() {
      return query;
    }
  }

  /** Bodies that only read. */
  static Stream<Pin> bodiesThatRead() {
    return Stream.of(//
        // The four kinds
        new Pin("MATCH (a:A) WHERE EXISTS { MATCH (a)-[:R]->(b) WHERE b.id = 3 } SET a.x = 1 RETURN a.id", "1", "2", "3"),
        new Pin("MATCH (a:A) SET a.x = COUNT { MATCH (a)-[r:R]->(b) WHERE r.n > 1 } RETURN a.id, a.x", "1-1", "2-1", "3-2", "4-0"),
        new Pin("MATCH (a:A) SET a.x = COLLECT { MATCH (a)-[:R]->(b) RETURN b.id } RETURN a.id, a.x", "1-[2, 3]", "2-[3]", "3-[1, 3]",
            "4-[]"),
        new Pin("MATCH (a:A) CALL (a) { MATCH (a)-[:R]->(b) RETURN b.id AS i } CREATE (:N {v: i}) RETURN a.id, i", "1-2", "1-3", "2-3",
            "3-1", "3-3"),
        new Pin("MATCH (a:A) CALL { WITH a MATCH (a)-[:R]->(b) RETURN b } SET b.x = a.id RETURN a.id, b.id", "1-2", "1-3", "2-3", "3-1",
            "3-3"),
        // Looked up by a value of the row: indexed, not indexed, in a list, by nothing of the row
        new Pin("MATCH (a:A) CALL (a) { MATCH (t:T {id: a.id}) RETURN t } SET t.x = a.id RETURN a.id, t.name", "1-a", "2-b", "3-c"),
        new Pin("MATCH (a:A) CALL (a) { MATCH (t:T {code: a.code}) RETURN t } SET t.x = a.id RETURN a.id, t.name", "1-a", "2-b", "3-c"),
        new Pin("UNWIND [{ids: [1, 9]}, {ids: []}, {ids: [5, 3]}] AS r CALL (r) { MATCH (t:T) WHERE t.id IN r.ids RETURN t } "
            + "SET t.x = 1 RETURN t.name", "a", "c", "x"),
        new Pin("MATCH (a:A) WHERE EXISTS { MATCH (t:T) WHERE t.name = 'b' } SET a.x = 1 RETURN a.id", "1", "2", "3", "4"),
        // A body sees what the statement wrote for the rows before: a property, by a scan, by an indexed and by an unindexed key
        new Pin("UNWIND [1, 2, 3] AS k MATCH (a:A {id: k}) SET a.x = COUNT { MATCH (b:A) WHERE b.x >= 0 } RETURN k, a.x", "1-0", "2-1",
            "3-2"),
        new Pin("UNWIND [1, 2, 3] AS k MATCH (a:A {id: k}) SET a.code = COUNT { MATCH (b:A {code: k}) WHERE b.id > 0 } RETURN k, a.code",
            "1-1", "2-1", "3-1"),
        new Pin("UNWIND [2, 3, 4] AS k MATCH (a:A {id: k}) SET a.code = 1 SET a.x = COUNT { MATCH (b:A {code: a.code}) WHERE b.id > 0 } "
            + "RETURN k, a.x", "2-4", "3-4", "4-4"),
        new Pin("UNWIND [1, 2, 3] AS k CALL (k) { WITH k, COLLECT { MATCH (n:N) RETURN n.v } AS l CREATE (:N {v: k}) RETURN l } RETURN k, l",
            "1-[]", "2-[1]", "3-[1, 2]"),
        new Pin("UNWIND [6, 7, 8] AS k CALL (k) { WITH k, EXISTS { MATCH (t:T {id: k - 1}) WHERE t.name = 'new' } AS e "
            + "CREATE (:T {id: k, name: 'new'}) RETURN e } RETURN k, e", "6-false", "7-true", "8-true"),
        // ...a relationship, and a node that is gone
        new Pin("UNWIND [1, 2, 3] AS k MATCH (a:A {id: 4}), (b:A {id: k}) CALL (a, b) { "
            + "WITH a, b, COLLECT { MATCH (a)-[:R]->(c) RETURN c.id } AS l CREATE (a)-[:R]->(b) RETURN l } RETURN k, l", "1-[]", "2-[1]",
            "3-[1, 2]"),
        new Pin("UNWIND [1, 2, 3] AS k CALL (k) { WITH k, COLLECT { MATCH (t:T) WHERE t.id < 4 RETURN t.id } AS l MATCH (t:T {id: k}) "
            + "DELETE t RETURN l } RETURN k, l", "1-[1, 2, 3]", "2-[2, 3]", "3-[3]"),
        // ...in a type the statement created
        new Pin("UNWIND [1, 2, 3] AS k CALL (k) { WITH k, COUNT { MATCH (n:Fresh) WHERE n.v > 0 } AS c CREATE (:Fresh {v: k}) RETURN c } "
            + "RETURN k, c", "1-0", "2-1", "3-2"),
        new Pin("MATCH (a:A) WHERE a.id < 4 WITH a ORDER BY a.id CALL (a) { WITH a, COLLECT { MATCH (x)-[:FRESH]->(y) RETURN y.id } AS l "
            + "CREATE (a)-[:FRESH]->(a) RETURN l } RETURN a.id, l", "1-[]", "2-[1]", "3-[1, 2]"),
        // A row that holds a node the statement deleted, or moved to another label
        new Pin("MATCH (a:A {id: 1}) SET a:T RETURN labels(a), COLLECT { MATCH (a)-[:R]->(b) RETURN b.id } AS l", "[A, T]-[2, 3]"),
        new Pin("MATCH (a:A) REMOVE a:A SET a:N RETURN a.id, COLLECT { MATCH (a)-[:R]->(b:N) RETURN b.id } AS l", "1-[2, 3]", "2-[3]",
            "3-[1, 3]", "4-[]"),
        new Pin("CREATE (n:N {v: 1})-[:R]->(m:N {v: 2}) RETURN COLLECT { MATCH (n)-[:R]->(b) RETURN b.v } AS l", "[2]"),
        // UNION branches and bodies in bodies
        new Pin("MATCH (a:A) CALL (a) { MATCH (a)-[:R]->(b) RETURN b.id AS i UNION MATCH (t:T {code: a.code}) RETURN t.id AS i } "
            + "CREATE (:N {v: i}) RETURN a.id, i", "1-2", "1-3", "1-1", "2-3", "2-2", "3-1", "3-3"),
        new Pin("MATCH (a:A) WHERE EXISTS { MATCH (a)-[:R]->(b) WHERE EXISTS { MATCH (b)-[r:R]->(c) WHERE r.n = 4 } } SET a.x = 1 "
            + "RETURN a.id", "1", "2", "3"),
        // Several runs of MATCH clauses
        new Pin("MATCH (a:A) CALL (a) { MATCH (a)-[:R]->(b) WITH b MATCH (b)-[:R]->(a) RETURN b.id AS i } CREATE (:N {v: i}) RETURN a.id, i",
            "1-3", "3-1", "3-3"),
        // A MERGE, a FOREACH and a DELETE that ask a body
        new Pin("UNWIND [1, 6] AS k MERGE (t:T {id: k}) ON CREATE SET t.x = COUNT { MATCH (o:T) WHERE o.code < k } "
            + "ON MATCH SET t.x = -1 RETURN k, t.x", "1--1", "6-4"),
        new Pin("MATCH (a:A) WHERE NOT EXISTS { MATCH (a)<-[r:R]-(b) WHERE r.n > 0 } DELETE a RETURN count(*)", "1"),
        new Pin("UNWIND [1, 1] AS k MATCH (a:A {id: 3}) CALL (a) { MATCH (a)-[r:R]->(a) RETURN r } DETACH DELETE endNode(r) RETURN count(*)",
            "2"));
  }

  /** Bodies of a CALL that write. */
  static Stream<Pin> bodiesThatWrite() {
    return Stream.of(//
        new Pin("UNWIND [{id: 1, x: 7}, {id: 3, x: 8}, {id: 9, x: 9}] AS r CALL (r) { MATCH (t:T {id: r.id}) SET t.x = r.x RETURN t } "
            + "RETURN t.name, t.x", "a-7", "c-8"),
        new Pin("UNWIND [{id: 1, x: 7}, {id: 3, x: 8}] AS r CALL (r) { MATCH (t:T {code: r.id}) SET t.x = r.x } RETURN r.id", "1", "3"),
        new Pin("UNWIND [{id: 1, x: 7}] AS r CALL { WITH r MATCH (t:T {id: r.id}) SET t.x = r.x RETURN t.x AS x } RETURN x", "7"),
        new Pin("MATCH (a:A) CALL (a) { MATCH (a)-[r:R]->(b) SET b.x = coalesce(b.x, 0) + r.n RETURN count(b) AS c } RETURN a.id, c", "1-2",
            "2-1", "3-2", "4-0"),
        new Pin("MATCH (a:A) CALL (a) { MATCH (t:T {id: a.id}) CREATE (a)-[:L]->(t) } RETURN count(*)", "4"),
        new Pin("MATCH (a:A) CALL (a) { MATCH (t:T {id: a.id}) MERGE (a)-[l:L]->(t) SET l.n = 1 RETURN t.name AS n } RETURN n", "a", "b",
            "c"),
        new Pin("MATCH (a:A) CALL (a) { MATCH (t:T {id: a.id}) DELETE t } RETURN count(*)", "4"),
        new Pin("MATCH (a:A) WHERE a.id < 3 CALL (a) { MATCH (a)-[r:R]->() DELETE r RETURN count(*) AS c } RETURN a.id, c", "1-2", "2-1"),
        new Pin("UNWIND [1, 2] AS k CALL (k) { MATCH (t:T {id: k}) REMOVE t.name SET t:N } RETURN k", "1", "2"),
        // What a run wrote is what the next one reads: a value, a key with an index, one without, a relationship, a node gone
        new Pin("UNWIND [1, 2, 3] AS k CALL (k) { MATCH (t:T {id: 1}) SET t.x = coalesce(t.x, 0) + k RETURN t.x AS x } RETURN k, x", "1-1",
            "2-3", "3-6"),
        new Pin("UNWIND [5, 6, 7] AS k CALL (k) { MATCH (t:T {id: k}) SET t.id = k + 1 RETURN t.name AS n } RETURN k, n", "5-x", "6-x",
            "7-x"),
        new Pin("UNWIND [5, 6, 7] AS k CALL (k) { MATCH (t:T {code: k}) SET t.code = k + 1 RETURN t.name AS n } RETURN k, n", "5-x", "6-x",
            "7-x"),
        new Pin("UNWIND [1, 2] AS k CALL (k) { MATCH (a:A)-[:R]->(b) CREATE (a)-[:R]->(b) RETURN count(*) AS c } RETURN k, c", "1-5", "2-10"),
        new Pin("UNWIND [1, 2] AS k CALL (k) { MATCH (t:T {id: 1}) DELETE t RETURN count(*) AS c } RETURN k, c", "1-1", "2-0"),
        new Pin("UNWIND [1, 2, 3] AS k CALL (k) { MATCH (a:A) WHERE NOT EXISTS { MATCH (n:N) WHERE n.v = a.id } WITH a ORDER BY a.id LIMIT 1 "
            + "CREATE (:N {v: a.id}) RETURN a.id AS i } RETURN k, i", "1-1", "2-2", "3-3"),
        // A run that writes what its own MATCH reads ends, and reads it as it was
        new Pin("UNWIND [1, 2] AS k CALL (k) { MATCH (t:T) CREATE (:T {code: k}) RETURN count(*) AS c } RETURN k, c", "1-4", "2-8"),
        new Pin("UNWIND [1, 2] AS k CALL (k) { MATCH (t:T) WHERE t.id > 0 SET t.id = t.id + 10 RETURN count(*) AS c } RETURN k, c", "1-4",
            "2-4"),
        new Pin("UNWIND [1, 1] AS k CALL (k) { MATCH (u:U {k1: k}) SET u.k2 = u.k2 + 10 RETURN count(*) AS c, sum(u.k2) AS s } RETURN c, s",
            "2-23", "2-43"),
        new Pin("UNWIND [1] AS k CALL (k) { MATCH (a:A {id: k})-[:R]->(b) CREATE (a)-[:R]->(:A {id: 100 + b.id}) RETURN count(*) AS c } "
            + "RETURN c", "2"),
        // In a type the statement creates
        new Pin("UNWIND [1, 2, 3] AS k CALL (k) { MATCH (a:A {id: k}) CREATE (:Fresh {v: k}) RETURN COUNT { MATCH (n:Fresh) WHERE n.v > 0 } AS c } "
            + "RETURN k, c", "1-1", "2-2", "3-3"),
        // After a write of the body itself
        new Pin("UNWIND [1, 2] AS k CALL (k) { CREATE (:N {v: k}) WITH k MATCH (n:N) RETURN count(n) AS c } RETURN k, c", "1-1", "2-2"),
        new Pin("UNWIND [1, 2] AS k CALL (k) { MATCH (t:T {id: k}) SET t.x = 5 WITH k MATCH (u:T {x: 5}) RETURN count(u) AS c } RETURN k, c",
            "1-1", "2-2"),
        // UNION branches, one of which reads what the other wrote, and bodies in bodies
        new Pin("MATCH (a:A {id: 1}) CALL (a) { MATCH (a)-[:R]->(b) SET b.x = 1 RETURN b.id AS i "
            + "UNION ALL MATCH (a)-[:R]->(b) WHERE b.x = 1 RETURN b.id + 100 AS i } RETURN i", "2", "3", "102", "103"),
        new Pin("MATCH (a:A) CALL (a) { MATCH (a)-[:R]->(b) CALL (b) { MATCH (t:T {id: b.id}) SET t.x = coalesce(t.x, 0) + 1 RETURN t.x AS x } "
            + "RETURN count(x) AS c } RETURN a.id, c", "1-2", "2-1", "3-2", "4-0"),
        // What the row holds follows the writes of the body
        new Pin("MATCH (a:A {id: 1}) CALL (a) { MATCH (b:A {id: a.id}) SET b.x = 9 } RETURN a.x", "9"),
        new Pin("MATCH (a:A {id: 1}) CALL (a) { MATCH (b:A {id: a.id}) SET b:N } RETURN labels(a)", "[A, N]"),
        new Pin("UNWIND [null, 1, 'z'] AS k CALL (k) { MATCH (t:T {id: k}) SET t.x = 1 RETURN t.name AS n } RETURN k, n", "1-a"));
  }

  /**
   * Bodies the gate keeps on the steps: a MATCH whose rows reach a write in a body of it, and a range the
   * row gives on an indexed property.
   */
  static Stream<Pin> onTheSteps() {
    return Stream.of(//
        new Pin("UNWIND [1, 6] AS k MERGE (t:T {id: k}) ON CREATE SET t.x = COUNT { MATCH (o:T) WHERE o.id < k } "
            + "ON MATCH SET t.x = -1 RETURN k, t.x", "1--1", "6-4"),
        new Pin("UNWIND [1, 2] AS k CALL (k) { MATCH (a:A) FOREACH (i IN [1] | CREATE (:N {v: k})) RETURN count(*) AS c } RETURN k, c",
            "1-4", "2-4"));
  }

  @Override
  protected void beginTest() {
    // a CREATE collects 20,000 rows before it writes: with a batch of two it writes while the MATCH before it is read
    GlobalConfiguration.OPENCYPHER_BULK_CREATE_BATCH_SIZE.setValue(2);
    fixture(database);
  }

  @Override
  protected void endTest() {
    GlobalConfiguration.OPENCYPHER_BULK_CREATE_BATCH_SIZE.reset();
  }

  private static void fixture(final Database database) {
    for (final String type : new String[] { "A", "T" }) {
      database.command("sql", "CREATE VERTEX TYPE " + type);
      database.command("sql", "CREATE PROPERTY " + type + ".id INTEGER");
      database.command("sql", "CREATE INDEX ON " + type + " (id) UNIQUE NULL_STRATEGY SKIP");
    }
    database.command("sql", "CREATE VERTEX TYPE U");
    database.command("sql", "CREATE PROPERTY U.k1 INTEGER");
    database.command("sql", "CREATE PROPERTY U.k2 INTEGER");
    database.command("sql", "CREATE INDEX ON U (k1, k2) NOTUNIQUE");
    database.command("sql", "CREATE VERTEX TYPE N");
    database.command("sql", "CREATE EDGE TYPE R");
    database.command("sql", "CREATE EDGE TYPE L");
    database.transaction(() -> {
      final MutableVertex[] a = new MutableVertex[5];
      for (int i = 1; i <= 4; i++)
        a[i] = database.newVertex("A").set("id", i).set("code", i).save();
      database.newVertex("T").set("id", 1).set("code", 1).set("name", "a").save();
      database.newVertex("T").set("id", 2).set("code", 2).set("name", "b").save();
      database.newVertex("T").set("id", 3).set("code", 3).set("name", "c").save();
      database.newVertex("T").set("id", 5).set("code", 5).set("name", "x").save();
      database.newVertex("U").set("k1", 1).set("k2", 1).save();
      database.newVertex("U").set("k1", 1).set("k2", 2).save();
      database.newVertex("U").set("k1", 2).set("k2", 1).save();
      a[1].newEdge("R", a[2]).set("n", 1).save();
      a[2].newEdge("R", a[3]).set("n", 2).save();
      a[1].newEdge("R", a[3]).set("n", 3).save();
      a[3].newEdge("R", a[1]).set("n", 4).save();
      a[3].newEdge("R", a[3]).set("n", 5).save();
    });
  }

  @ParameterizedTest
  @MethodSource({ "bodiesThatRead", "bodiesThatWrite", "onTheSteps" })
  void answers(final Pin pin) {
    database.begin();
    try {
      assertThat(rows(pin.query())).as(pin.query()).containsExactlyInAnyOrder(pin.rows());
    } finally {
      database.rollback();
    }
    // The second run finds the plans the first one left
    database.begin();
    try {
      assertThat(rows(pin.query())).as(pin.query()).containsExactlyInAnyOrder(pin.rows());
    } finally {
      database.rollback();
    }
  }

  /** Each path on a database of its own, committed: the same rows and the same graph, and the optimizer planned a run of a body. */
  @ParameterizedTest
  @MethodSource({ "bodiesThatRead", "bodiesThatWrite" })
  void bothPathsWriteAlike(final Pin pin) {
    BothPaths.assertBothPathsWriteAlike(CypherMatchInWritingBodyTest::fixture, pin.query(), Map.of());
  }

  /** The optimizer plans a run of MATCH clauses of these bodies, whatever plans the statement around them. */
  @ParameterizedTest
  @MethodSource({ "bodiesThatRead", "bodiesThatWrite" })
  void theOptimizerPlansTheBody(final Pin pin) {
    assertThat(bodyRoutes(pin.query())).as(pin.query()).contains("OPTIMIZER");
  }

  @ParameterizedTest
  @MethodSource("onTheSteps")
  void theBodyStaysOnTheSteps(final Pin pin) {
    assertThat(bodyRoutes(pin.query())).as(pin.query()).isNotEmpty().doesNotContain("OPTIMIZER");
  }

  /**
   * More outer rows than a pull batch, with keys the runs before wrote, created and deleted: each run reads the graph as the one before
   * left it.
   */
  @ParameterizedTest
  @ValueSource(strings = {
      "UNWIND range(1, 250) AS k CALL (k) { MATCH (n:M {id: k % 100}) SET n.v = coalesce(n.v, 0) + k RETURN n.v AS v } RETURN k, v",
      "UNWIND range(1, 250) AS k CALL (k) { MATCH (n:M {code: k % 100}) SET n.v = coalesce(n.v, 0) + k RETURN n.v AS v } RETURN k, v",
      "UNWIND range(1, 250) AS k CALL (k) { MATCH (n:M {code: k}) SET n.code = k + 1 RETURN count(n) AS c } RETURN k, c",
      "UNWIND range(1, 250) AS k CALL (k) { MATCH (n:M {id: k}) CREATE (n)-[:R]->(:M {id: 1000 + k, code: k}) } RETURN count(*) AS c",
      "UNWIND range(1, 250) AS k CALL (k) { MATCH (n:M) WHERE n.code = k % 100 DETACH DELETE n RETURN count(*) AS c } RETURN k, c",
      "MATCH (n:M) CALL (n) { MATCH (n)-[:R]->(m) WHERE m.code > 3 SET m.v = n.id RETURN count(m) AS c } RETURN n.id, c",
      "MATCH (n:M) SET n.v = COUNT { MATCH (n)-[:R]->(m) WHERE m.code > 3 RETURN m } RETURN n.id, n.v",
      "MATCH (n:M) WHERE EXISTS { MATCH (m:M {code: n.code}) WHERE m.id > n.id } DETACH DELETE n RETURN count(*) AS c",
      "MATCH (n:M) CALL (n) { MATCH (n)-[:R]->(m) RETURN collect(m) AS ms } FOREACH (m IN ms | SET m.v = n.id)",
      "UNWIND range(1, 250) AS k MERGE (m:M {id: k + 100}) SET m.v = COUNT { MATCH (o:M {code: k % 7}) WHERE o.id > 0 } RETURN k, m.v",
      "UNWIND range(1, 250) AS k CALL (k) { MATCH (n:M {id: k % 100})-[:R]->(m) MERGE (m)-[r:L]->(n) ON CREATE SET r.v = k "
          + "ON MATCH SET r.w = k RETURN count(*) AS c } RETURN k, c" })
  void manyOuterRowsWriteAlike(final String query) {
    BothPaths.assertBothPathsWriteAlike(db -> {
      fixture(db);
      many(db);
    }, query, Map.of());
  }

  private static void many(final Database database) {
    database.command("sql", "CREATE VERTEX TYPE M");
    database.command("sql", "CREATE PROPERTY M.id INTEGER");
    database.command("sql", "CREATE INDEX ON M (id) UNIQUE");
    database.transaction(() -> {
      final MutableVertex[] m = new MutableVertex[151];
      for (int i = 1; i <= 150; i++)
        m[i] = database.newVertex("M").set("id", i).set("code", i % 50).save();
      for (int i = 1; i <= 150; i++)
        for (int k = 1; k <= 3; k++)
          m[i].newEdge("R", m[1 + (i * 7 + k * 31) % 150]).save();
    });
  }

  /** An error in a run of a body fails the statement as on the steps, and leaves the graph as it was, whatever the runs before wrote. */
  @ParameterizedTest
  @ValueSource(strings = {
      "UNWIND [2, 1, 0] AS k CALL (k) { MATCH (t:T) WHERE t.code > 0 SET t.x = 10 / k } RETURN k",
      "UNWIND [1, 2, 3] AS k CALL (k) { MATCH (t:T {id: k}) SET t.id = 5 } RETURN k",
      "UNWIND [1, 2] AS k CALL (k) { MATCH (a:A {id: k}) DELETE a } RETURN k",
      "MATCH (a:A) SET a.x = COUNT { MATCH (a)-[:R]->(b) WHERE 1 / (b.id - 1) >= 0 RETURN b }" })
  void anErrorInABodyLeavesTheGraphAsItWas(final String query) {
    final Outcome outcome = BothPaths.compareWrites(CypherMatchInWritingBodyTest::fixture, query, Map.of());
    assertThat(outcome.verdict()).as("%s: %s", query, outcome.detail()).isEqualTo(Verdict.BOTH_FAILED);
  }

  /**
   * CALL { } IN TRANSACTIONS commits between its batches, which the next runs of the body read, and an ON ERROR goes on after a batch
   * that was rolled back.
   */
  @Test
  void aBodyInTransactionsReadsWhatTheBatchesBeforeCommitted() {
    final String[] queries = {
        "UNWIND range(1, 7) AS k CALL (k) { MATCH (t:T {id: 1}) SET t.x = coalesce(t.x, 0) + k RETURN t.x AS x } IN TRANSACTIONS OF 2 ROWS "
            + "RETURN k, x",
        "UNWIND [5, 6, 7] AS k CALL (k) { MATCH (t:T {code: k}) SET t.code = k + 1 RETURN t.name AS n } IN TRANSACTIONS OF 1 ROW RETURN k, n",
        "UNWIND [1, 2, 0, 3] AS k CALL (k) { MATCH (a:A {id: 1})-[:R]->(b) SET b.y = coalesce(b.y, 0) + 10 / k RETURN sum(b.y) AS s } "
            + "IN TRANSACTIONS OF 1 ROW ON ERROR CONTINUE RETURN k, s",
        "UNWIND [1, 2, 3] AS k CALL (k) { WITH k, COUNT { MATCH (n:Late) WHERE n.v > 0 RETURN n } AS c CREATE (:Late {v: k}) RETURN c } "
            + "IN TRANSACTIONS OF 1 ROW RETURN k, c" };
    final String[][] expected = { { "1-1", "2-3", "3-6", "4-10", "5-15", "6-21", "7-28" }, { "5-x", "6-x", "7-x" },
        { "1-20", "2-30", "0-null", "3-36" }, { "1-0", "2-1", "3-2" } };
    for (int i = 0; i < queries.length; i++) {
      final String query = queries[i];
      final String[] rows = expected[i];
      final List<String> routes = CypherMatchInSubqueryBodyTest.bodyRoutes(
          () -> assertThat(rows(query)).as(query).containsExactlyInAnyOrder(rows));
      assertThat(routes).as(query).contains("OPTIMIZER");
    }
  }

  /**
   * A body reads a Graph Analytical View only while the view shows the graph as it is: once the statement wrote something, or a batch
   * committed, the runs that follow read what was written.
   */
  @ParameterizedTest
  @CsvSource({ "SYNCHRONOUS,''", "SYNCHRONOUS,' IN TRANSACTIONS OF 1 ROW'", "ASYNCHRONOUS,''",
      "ASYNCHRONOUS,' IN TRANSACTIONS OF 1 ROW'", "OFF,''", "OFF,' IN TRANSACTIONS OF 1 ROW'" })
  void aBodyDoesNotReadAViewPastWhatTheStatementWrote(final String updateMode, final String inTransactions) {
    view(database, updateMode);
    final String query = "UNWIND [1, 2, 3] AS k CALL (k) { MATCH (a:A {id: 1})-[:R]->(b)-[:R]->(c) WITH a, count(c) AS n "
        + "CREATE (a)-[:R]->(a) RETURN n }" + inTransactions + " RETURN k, n";
    // each loop on A1 adds the ways that start with it: the two out of A1, and one for every other loop
    assertThat(rows(query)).containsExactlyInAnyOrder("1-3", "2-5", "3-9");
    assertThat(rows("MATCH (a:A {id: 1})-[r:R]->(a) RETURN count(r)")).containsExactly("3");
  }

  /** Nor does a body nested in a batch, which the steps answered from the view as the first batch had read it. */
  @Test
  void aBodyNestedInABatchReadsWhatTheBatchesBeforeCommitted() {
    view(database);
    assertThat(rows("UNWIND [1, 2, 3] AS k CALL (k) { MATCH (a:A {id: 1}) WITH a, COLLECT { MATCH (a)-[:R]->(b) RETURN b.id } AS l "
        + "CREATE (a)-[:R]->(a) RETURN size(l) AS n } IN TRANSACTIONS OF 1 ROW RETURN k, n")).containsExactlyInAnyOrder("1-2", "2-3", "3-4");
  }

  /** Nor does a body of a clause after the batches, which runs between two of them. */
  @ParameterizedTest
  @ValueSource(strings = { "SYNCHRONOUS", "ASYNCHRONOUS", "OFF" })
  void aBodyAfterTheBatchesReadsWhatTheyCommitted(final String updateMode) {
    view(database, updateMode);
    final String loops = "UNWIND [1, 2, 3] AS k CALL (k) { MATCH (a:A {id: 1}) CREATE (a)-[:R]->(a) } IN TRANSACTIONS OF 1 ROW ";
    final String[] bodies = { "CALL (k) { MATCH (a:A {id: 1})-[:R]->(b)-[:R]->(c) RETURN count(c) AS n } RETURN k, n",
        "RETURN k, COUNT { MATCH (a:A {id: 1})-[:R]->(b)-[:R]->(c) RETURN c } AS n",
        "RETURN k, size(COLLECT { MATCH (a:A {id: 1})-[:R]->(b) RETURN b.id }) AS n",
        // the batches run in a body that writes, whose outer rows are all read first
        "RETURN k, n" };
    final String[][] expected = { { "1-5", "2-9", "3-15" }, { "1-5", "2-9", "3-15" }, { "1-3", "2-4", "3-5" }, { "1-5", "2-5", "3-5" } };
    for (int i = 0; i < bodies.length; i++) {
      final String query = i < 3 ? loops + bodies[i] : "UNWIND [1, 2, 3] AS k CALL (k) { CALL (k) { MATCH (a:A {id: 1}) "
          + "CREATE (a)-[:R]->(a) } IN TRANSACTIONS OF 1 ROW } CALL (k) { MATCH (a:A {id: 1})-[:R]->(b) RETURN count(b.id) AS n } " + bodies[i];
      assertThat(rows(query)).as(query).containsExactlyInAnyOrder(expected[i]);
      database.transaction(() -> rows("MATCH (a:A {id: 1})-[r:R]->(a) DELETE r"));
    }
  }

  /** What such a body writes is written on what the batch before it created. */
  @Test
  void aBodyAfterTheBatchesWritesOnWhatTheyCreated() {
    view(database);
    assertThat(rows("UNWIND [1, 2, 3] AS k CALL (k) { MATCH (a:A {id: 1}) CREATE (a)-[:R]->(:A {id: 100 + k})-[:R]->(:T {code: 100 + k}) } "
        + "IN TRANSACTIONS OF 1 ROW CALL (k) { MATCH (a:A {id: 1})-[:R]->(b)-[:R]->(c) WHERE c.code = 100 + k SET c.x = 1 "
        + "RETURN count(c) AS c } RETURN k, c")).containsExactlyInAnyOrder("1-1", "2-1", "3-1");
    assertThat(rows("MATCH (t:T) WHERE t.code > 100 AND t.x = 1 RETURN t.code")).containsExactlyInAnyOrder("101", "102", "103");
  }

  /** In a branch of a UNION next to one that writes no body reads a view, nor holds a node of one that shows what the other wrote. */
  @ParameterizedTest
  @ValueSource(strings = {
      "MATCH (a:A {id: 1}) CALL (a) { MATCH (a)-[:R]->(b) RETURN b AS n UNION ALL MATCH (a)-[:R]->(b) SET b.x = 7 RETURN b AS n } "
          + "RETURN n.id, n.x",
      "MATCH (a:A {id: 1}) RETURN COLLECT { MATCH (a)-[:R]->(b) RETURN b } AS l UNION ALL MATCH (a:A {id: 1})-[:R]->(b) SET b.x = 7 "
          + "RETURN [b] AS l",
      "MATCH (a:A) CALL (a) { MATCH (a)-[:R]->(b) RETURN b } SET b.x = coalesce(b.x, 0) + a.id RETURN a.id, a.x, b.id, b.x",
      "MATCH (a:A) CALL (a) { MATCH (a)-[:R]->(b)-[:R]->(c) SET c.x = coalesce(c.x, 0) + b.id RETURN b, c } RETURN a.id, b.id, c.id" })
  void aStatementWithAViewWritesAsWithoutOne(final String query) {
    BothPaths.assertBothPathsWriteAlike(db -> {
      fixture(db);
      view(db);
    }, query, Map.of());
    final Outcome outcome = BothPaths.compareWrites(db -> {
      fixture(db);
      view(db);
    }, CypherMatchInWritingBodyTest::fixture, query, Map.of());
    assertThat(outcome.verdict()).as("%s: %s", query, outcome.detail()).isEqualTo(Verdict.AGREE);
  }

  /** An index dropped while the statement runs, here by a function it calls, is not read by the runs of the body that follow. */
  @Test
  void aBodyIsPlannedAgainOnceTheSchemaChanged() {
    final AtomicBoolean dropped = new AtomicBoolean();
    CypherFunctionRegistry.registerOrReplace(new StatelessFunction() {
      @Override
      public String getName() {
        return "test.dropTheIndex";
      }

      @Override
      public Object execute(final Object[] args, final CommandContext context) {
        if (dropped.compareAndSet(false, true))
          database.getSchema().dropIndex("T[id]");
        return args[0];
      }
    });
    try {
      database.transaction(() -> assertThat(rows("UNWIND [1, 2, 3] AS k CALL (k) { MATCH (t:T {id: k}) "
          + "SET t.x = test.dropTheIndex(k) RETURN t.id AS id } RETURN k, id")).containsExactlyInAnyOrder("1-1", "2-2", "3-3"), false, 1);
    } finally {
      CypherFunctionRegistry.unregister("test.dropTheIndex");
      FunctionRegistry.unregister("test.dropTheIndex");
    }
    assertThat(dropped).isTrue();
  }

  private static void view(final Database database) {
    view(database, "SYNCHRONOUS");
  }

  private static void view(final Database database, final String updateMode) {
    database.command("sql", "CREATE GRAPH ANALYTICAL VIEW gv PROPERTIES (id) UPDATE MODE " + updateMode).close();
    assertThat(GraphAnalyticalViewRegistry.get(database, "gv").awaitReady(60, TimeUnit.SECONDS)).isTrue();
  }

  private List<String> bodyRoutes(final String query) {
    database.begin();
    try {
      return CypherMatchInSubqueryBodyTest.bodyRoutes(() -> rows(query));
    } finally {
      database.rollback();
    }
  }

  List<String> rows(final String query) {
    final List<String> rows = new ArrayList<>();
    try (final ResultSet rs = database.command("opencypher", query)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        final StringJoiner line = new StringJoiner("-");
        for (final String name : row.getPropertyNames())
          line.add(row.getProperty(name) instanceof List<?> list ? list.stream().map(String::valueOf).sorted().toList().toString() :
              String.valueOf(row.<Object>getProperty(name)));
        rows.add(line.toString());
      }
    }
    return rows;
  }
}
