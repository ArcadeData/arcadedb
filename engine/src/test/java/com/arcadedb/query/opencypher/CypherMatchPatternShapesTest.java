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
import com.arcadedb.graph.olap.GraphAnalyticalViewRegistry;
import com.arcadedb.query.opencypher.paths.BothPaths;
import com.arcadedb.query.opencypher.paths.Outcome;
import com.arcadedb.query.opencypher.paths.Verdict;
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
 * Three shapes of a MATCH pattern planned by the optimizer (#15593): patterns of several clauses that share no node, a relationship
 * named again, and a node with several labels at once. The statements are run on both execution paths and compared, some of them
 * against numbers written down here.
 * <p>
 * The graph: 8 {@code A} with id 0 to 7, 8 {@code B} with id 10 to 17, 4 {@code A:B} with id 20 to 23, 2 {@code A:B:C} with id 30 and
 * 31, 2 {@code C} with id 40 and 41, each with {@code v = id % 3}; {@code D} extends {@code B}, with ids 50 and 51. {@code R} goes from
 * each of the {@code A} 0 to 7 to the {@code B} ten above it and to an {@code A:B}, twice from 4 to 20, and {@code S} from each
 * {@code B} 10 to 13 back to the {@code A} ten below it. {@code T} joins 0 to 1, 1 to 2, 2 to 0 and 3 to itself, 20 to 30 and 30 to 40.
 */
class CypherMatchPatternShapesTest extends TestHelper {
  @Override
  protected void beginTest() {
    createGraph(database);
  }

  private static void createGraph(final Database database) {
    for (final String type : new String[] { "A", "B", "C" })
      database.command("sql", "CREATE VERTEX TYPE " + type);
    for (final String type : new String[] { "A", "B" }) {
      database.command("sql", "CREATE PROPERTY " + type + ".id INTEGER");
      database.command("sql", "CREATE INDEX ON " + type + " (id) NOTUNIQUE");
    }
    database.command("sql", "CREATE VERTEX TYPE D EXTENDS B");
    for (final String type : new String[] { "R", "S", "T" })
      database.command("sql", "CREATE EDGE TYPE " + type);
    database.transaction(() -> {
      run(database, "UNWIND range(0, 7) AS i CREATE (:A {id: i, v: i % 3})");
      run(database, "UNWIND range(10, 17) AS i CREATE (:B {id: i, v: i % 3})");
      run(database, "UNWIND range(20, 23) AS i CREATE (:A:B {id: i, v: i % 3})");
      run(database, "UNWIND range(30, 31) AS i CREATE (:A:B:C {id: i, v: i % 3})");
      run(database, "UNWIND range(40, 41) AS i CREATE (:C {id: i, v: i % 3})");
      run(database, "UNWIND range(50, 51) AS i CREATE (:D {id: i, v: i % 3})");
    });
    database.transaction(() -> {
      for (int i = 0; i < 8; i++) {
        connect(database, i, "R", 10 + i, i);
        connect(database, i, "R", 20 + i % 4, 10 + i);
      }
      connect(database, 4, "R", 20, 20);
      for (int i = 0; i < 4; i++)
        connect(database, 10 + i, "S", i, 30 + i);
      connect(database, 0, "T", 1, 40);
      connect(database, 1, "T", 2, 41);
      connect(database, 2, "T", 0, 42);
      connect(database, 3, "T", 3, 43);
      connect(database, 20, "T", 30, 44);
      connect(database, 30, "T", 40, 45);
    });
  }

  private static void connect(final Database database, final int from, final String type, final int to, final int w) {
    run(database, "MATCH (a {id: " + from + "}), (b {id: " + to + "}) CREATE (a)-[:" + type + " {w: " + w + "}]->(b)");
  }

  private static void run(final Database database, final String command) {
    try (final ResultSet rows = database.command("opencypher", command)) {
      while (rows.hasNext())
        rows.next();
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {
      // no join, a join by an index, by a value, by an inequality
      "MATCH (a:A)-[:R]->(b) MATCH (c:B)-[:S]->(d) RETURN a, b, c, d",
      "MATCH (a:A {id: 1})-[:R]->(b) MATCH (c:B {id: 11})-[:S]->(d) RETURN a, b, c, d",
      "MATCH (a:A)-[:R]->(b) WHERE a.id < 3 MATCH (c:B)-[:S]->(d) WHERE c.id = b.id RETURN a, b, c, d",
      "MATCH (a:A)-[:R]->(b) MATCH (c:B)-[:S]->(d) WHERE d.id = a.id RETURN a, b, c, d",
      "MATCH (a:A)-[:R]->(b) MATCH (c:B)-[:S]->(d) WHERE d.v = a.v AND b.id > 15 RETURN a, b, c, d",
      "MATCH (a:A)-[:R]->(b) MATCH (c:B)-[:S]->(d) WHERE d.id < a.id RETURN a, b, c, d",
      "MATCH (a:A)-[:R]->(b) MATCH (c:B {id: b.id})-[:S]->(d) RETURN a, b, c, d",
      "MATCH (a:A)-[:R]->(b) MATCH (c:B)-[:S]->(d) WHERE a.id = 2 RETURN a, b, c, d",
      // a relationship of one clause may be one of another
      "MATCH (a:A)-[r:T]->(b) MATCH (c:A)-[s:T]->(d) RETURN r, s",
      "MATCH (a)-[r:T]->(b)-[s:T]->(c) MATCH (d)-[t:T]->(e)-[u:T]->(f) RETURN r, s, t, u",
      // several patterns in a clause
      "MATCH (a:A)-[:T]->(b) MATCH (b)-[:R]->(c), (d:B)-[:S]->(e) RETURN a, b, c, d, e",
      "UNWIND [1, 2] AS x MATCH (a:A)-[:T]->(b), (d:B)-[:S]->(e) MATCH (b)-[:R]->(c) RETURN a, b, c, d, e",
      "UNWIND [1, 2] AS x MATCH (a:A)-[:T]->(b), (d:B)-[:S]->(e) MATCH (b)-[:R]->(c), (e)-[:R]->(f) RETURN a, b, c, d, e, f",
      "MATCH (a:A)-[:T]->(b), (x:C) MATCH (d:B)-[:S]->(e) RETURN a, b, x, d, e",
      // a later clause joins what the clauses before leave apart
      "MATCH (a:A)-[:T]->(b) MATCH (c:B)-[:S]->(d) MATCH (b)-[:R]->(c) RETURN a, b, c, d",
      "MATCH (a:A)-[:T]->(b) MATCH (c:B)-[:S]->(d) MATCH (b)-[:R]->(e) RETURN a, b, c, d, e",
      "MATCH (a:A)-[:T]->(b) MATCH (c:B)-[:S]->(d) MATCH (e:C) RETURN a, b, c, d, e",
      // the rest of the statement
      "MATCH (a:A)-[:R]->(b) MATCH (c:B)-[:S]->(d) RETURN count(*) AS n",
      "MATCH (a:A)-[:R]->(b) MATCH (c:B)-[:S]->(d) RETURN a.v AS v, count(d) AS n ORDER BY v",
      "MATCH (a:A)-[:R]->(b) MATCH (c:B)-[:S]->(d) RETURN a, d ORDER BY a.id, b.id, d.id LIMIT 7",
      "MATCH (a:A)-[:R]->(b) MATCH (c:B)-[:S]->(d) RETURN a, d LIMIT 5",
      "MATCH (a:A)-[:R]->(b) MATCH (c:B)-[:S]->(d) OPTIONAL MATCH (d)-[:T]->(e) RETURN a, b, c, d, e",
      "OPTIONAL MATCH (a:A)-[:R]->(b) MATCH (c:B)-[:S]->(d) RETURN a, b, c, d",
      "UNWIND [1, 2, 1] AS x MATCH (a:A {id: x})-[:R]->(b) MATCH (c:B)-[:S]->(d) WHERE d.id = x RETURN x, a, b, c, d",
      "MATCH (a:A)-[:T]->(b) WITH a, b MATCH (a)-[:R]->(c) MATCH (d:B)-[:S]->(e) RETURN a, b, c, d, e",
      "MATCH (a:A)-[:T]->(b) WITH a, b MATCH (a)-[:R]->(c) MATCH (b)-[:R]->(d) RETURN a, b, c, d",
      "MATCH p = (a:A)-[:T]->(b) MATCH (c:B)-[:S]->(d) RETURN p, c, d",
      "MATCH (a:A)-[:T]->(b) MATCH p = (c:B)-[:S]->(d) RETURN a, p",
      "MATCH (a:A)-[:T*1..2]->(b) MATCH (c:B)-[:S]->(d) RETURN a, b, c, d",
      "MATCH (a:A) WHERE EXISTS { MATCH (a)-[:R]->(b) MATCH (c:B)-[:S]->(d) WHERE d.id = a.id } RETURN a",
      "MATCH (a:A) CALL (a) { MATCH (a)-[:R]->(b) MATCH (c:B)-[:S]->(d) WHERE d.v = b.v RETURN b, d } RETURN a, b, d",
      "MATCH (a:A)-[:R]->(b) MATCH (c:C)-[:S]->(d) RETURN a, b, c, d" })
  void patternsOfTwoClausesThatShareNoNode(final String query) {
    assertPlannedAlike(query);
  }

  @ParameterizedTest
  @ValueSource(strings = {
      // each direction, each end bound or not
      "MATCH (a)-[r:T]->(b) MATCH (c)-[r]->(d) RETURN a, r, b, c, d",
      "MATCH (a)-[r:T]->(b) MATCH (c)<-[r]-(d) RETURN a, r, b, c, d",
      "MATCH (a)-[r:T]->(b) MATCH (c)-[r]-(d) RETURN a, r, b, c, d",
      "MATCH (a)-[r:T]->(b) MATCH (a)-[r]->(c) RETURN a, r, b, c",
      "MATCH (a)-[r:T]->(b) MATCH (b)-[r]->(c) RETURN a, r, b, c",
      "MATCH (a)-[r:T]->(b) MATCH (b)-[r]-(c) RETURN a, r, b, c",
      "MATCH (a)-[r:T]->(b) MATCH (a)-[r]->(b) RETURN a, r, b",
      "MATCH (a)-[r:T]->(b) MATCH (b)-[r]->(a) RETURN a, r, b",
      "MATCH (a)-[r:T]->(b) MATCH (a)-[r]-(b) RETURN a, r, b",
      "MATCH (a)-[r:T]->(b) MATCH (c)-[r]->(a) RETURN a, r, b, c",
      "MATCH (a)-[r:T]->(b) MATCH (c)-[r]-(a) RETURN a, r, b, c",
      "MATCH (a)-[r:T]->(b) MATCH (c)-[r]->(c) RETURN a, r, b, c",
      "MATCH (a)-[r:T]->(b) MATCH (c)-[r]-(c) RETURN a, r, b, c",
      "MATCH (a)-[r:T]->(b) MATCH ()-[r]->() RETURN a, r, b",
      "MATCH (a)-[r:T]->(b) MATCH ()-[r]-() RETURN a, r, b",
      "MATCH (a)-[r:T]-(b) MATCH (c)-[r]-(d) RETURN a, r, b, c, d",
      // what the second pattern asks for
      "MATCH (a)-[r]->(b) MATCH (c:B)-[r]->(d) RETURN a, r, b, c, d",
      "MATCH (a)-[r]->(b) MATCH (c)-[r]->(d:C) RETURN a, r, b, c, d",
      "MATCH (a)-[r]->(b) MATCH (c)-[r]->(d:B|C) RETURN a, r, b, c, d",
      "MATCH (a)-[r]->(b) MATCH (c)-[r]-(d:C) RETURN a, r, b, c, d",
      "MATCH (a)-[r]->(b) MATCH (c)-[r:T]->(d) RETURN a, r, b, c, d",
      "MATCH (a)-[r]->(b) MATCH (c)-[r:T|S]->(d) RETURN a, r, b, c, d",
      "MATCH (a)-[r]->(b) MATCH (c)-[r:Missing]->(d) RETURN a, r, b, c, d",
      "MATCH (a)-[r]->(b) MATCH (c)-[r {w: 41}]->(d) RETURN a, r, b, c, d",
      "MATCH (a)-[r]->(b) MATCH (c)-[r WHERE r.w > 40]->(d) RETURN a, r, b, c, d",
      "MATCH (a)-[r]->(b) MATCH (c)-[r WHERE r.w > d.id]-(d) RETURN a, r, b, c, d",
      "MATCH (a)-[r]->(b) MATCH (c {id: 1})-[r]->(d) RETURN a, r, b, c, d",
      "MATCH (a)-[r]->(b) MATCH (c)-[r]->(d) WHERE d.id = 2 AND a.v = 1 RETURN a, r, b, c, d",
      "MATCH (a)-[r]->(b) MATCH (c)-[r]->(d) WHERE r.w = 41 RETURN a, r, b, c, d",
      // more hops around it: those of the same clause are another relationship
      "MATCH (a)-[r:T]->(b) MATCH (c)-[r]->(d)-[s:T]->(e) RETURN r, c, d, s, e",
      "MATCH (a)-[r:T]->(b) MATCH (c)-[s:T]->(d)-[r]->(e) RETURN r, c, d, s, e",
      "MATCH (a)-[r:T]->(b) MATCH (c)-[:T]-(d)-[r]-(e)-[:T]-(f) RETURN r, c, d, e, f",
      "MATCH (a)-[r:T]->(b) MATCH (c)-[r]->(d), (e:B)-[:S]->(f) RETURN r, c, d, e, f",
      "MATCH (a)-[r:T]->(b) MATCH (c)-[r]->(d), (e:C) RETURN r, c, d, e",
      "MATCH (a)-[r:T]->(b) MATCH (c)-[r]->(d)-[:T*1..2]->(e) RETURN r, c, d, e",
      "MATCH (a)-[r:T]->(b) MATCH p = (c)-[r]->(d)-[:R]->(e) RETURN r, p",
      "MATCH (a)-[r:T]->(b)-[s:T]->(c) MATCH (d)-[s]->(e) MATCH (f)-[r]->(g) RETURN r, s, d, e, f, g",
      "MATCH (a)-[r:T]->(b) MATCH (c)-[s:T]->(d) MATCH (e)-[r]->(f)-[s]->(g) RETURN r, s, e, f, g",
      "MATCH (a)-[r:T]->(b) MATCH (c)-[s:T]->(d) MATCH (e)-[r]-(f), (g)-[s]-(h) RETURN r, s, e, f, g, h",
      "MATCH (a)-[r:T]->(b) MATCH (c)-[r]->(d) MATCH (e)-[r]->(f) RETURN r, c, d, e, f",
      // bound by another kind of clause, or to nothing
      "MATCH (a)-[r:T]->(b) WITH r MATCH (c)-[r]->(d) RETURN r, c, d",
      "MATCH (a)-[r:T]->(b) WITH r, a MATCH (c:A)-[r]->(d:A) WHERE d.id > a.id RETURN r, a, c, d",
      "MATCH (a)-[r:T]->(b) WITH r AS s, a MATCH (a)-[s]->(d) RETURN s, a, d",
      "MATCH (a)-[r:T]->(b) WITH collect(r) AS all UNWIND all AS s MATCH (c)-[s]->(d) RETURN s, c, d",
      "MATCH (a:A) OPTIONAL MATCH (a)-[r:T]->(b) MATCH (c)-[r]->(d) RETURN a, r, c, d",
      "MATCH (a:A) OPTIONAL MATCH (a)-[r:T]->(b) OPTIONAL MATCH (c:A)-[r]->(d) RETURN a, r, c, d",
      "MATCH (a)-[r:T]->(b) OPTIONAL MATCH (b)-[r]->(d) RETURN a, r, b, d",
      "MATCH (a)-[r:T]->(b) WITH a.id AS r MATCH (c)-[r]->(d) RETURN c, d",
      "MATCH (a)-[r:T]->(b) WHERE EXISTS { MATCH (c:A)-[r]->(d) WHERE c.id > 0 } RETURN a, r, b",
      "MATCH (a)-[r:T]->(b) CALL (r) { MATCH (c)-[r]-(d) RETURN c, d } RETURN a, r, b, c, d",
      // the rest of the statement, and one clause that names it twice
      "MATCH (a)-[r:T]->(b) MATCH (c)-[r]-(d) RETURN count(*) AS n",
      "MATCH (a)-[r:T]->(b) MATCH (c)-[r]-(d) RETURN c, d ORDER BY r.w, c.id LIMIT 4",
      "MATCH (a)-[r:T]->(b), (c)-[r]->(d) RETURN a, r, b, c, d",
      "MATCH (a:A)-[r:T]->(b), (c)-[r]-(d) RETURN count(*) AS n",
      "MATCH (a:A) MATCH (a)-[r:T]->(b), (b)<-[r]-(c) RETURN a, r, b, c",
      "MATCH (a:A) OPTIONAL MATCH (a)-[r:T]->(b), (b)<-[r]-(c) RETURN a, r, b, c" })
  void aRelationshipNamedAgain(final String query) {
    assertPlannedAlike(query);
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "MATCH (n:A:B) RETURN n",
      "MATCH (n:B:A) RETURN n",
      "MATCH (n:A&B) RETURN n",
      "MATCH (n:A:B:C) RETURN n",
      "MATCH (n:A:A) RETURN n",
      "MATCH (n:B:D) RETURN n",
      "MATCH (n:D:A) RETURN n",
      "MATCH (n:A:Missing) RETURN n",
      "MATCH (n:Missing:A) RETURN n",
      "MATCH (n:A:B {id: 21}) RETURN n",
      "MATCH (n:C:A {id: 30}) RETURN n",
      "MATCH (n:A:B) WHERE n.id > 21 RETURN n",
      "MATCH (n:A:B) WHERE n.id IN [3, 12, 20, 31] RETURN n",
      "MATCH (n:A:B) WHERE n:C RETURN n",
      "MATCH (n:A:B) RETURN n ORDER BY n.id DESC LIMIT 3",
      "MATCH (n:A:B) RETURN count(*) AS n",
      "MATCH (n:A:B) RETURN n.v AS v, count(*) AS n",
      "MATCH (:A:B) RETURN count(*) AS n",
      "MATCH p = (:A:B) RETURN p",
      "MATCH (:A:B), (c:C) RETURN c",
      "MATCH (n:A:B), (c:C:A) RETURN n, c",
      "MATCH (n:A:B), (c:C:A) WHERE n.id = c.id RETURN n, c",
      // at either end of a hop, in the middle, reached and started from
      "MATCH (n:A:B)-[:T]->(m) RETURN n, m",
      "MATCH (m)-[:R]->(n:A:B) RETURN m, n",
      "MATCH (m:A {id: 4})-[r:R]->(n:B:A) RETURN m, r, n",
      "MATCH (m)-[:R]->(n:A:B {id: 20}) RETURN m, n",
      "MATCH (m)-[:R]->(:A:B)-[:T]->(o:A:C) RETURN m, o",
      "MATCH (m)-[:R]->(:B:A {id: 20}) RETURN m",
      "MATCH (m:A)-[:R]-(n:A:B) RETURN m, n",
      "MATCH (m:A:B)-[:T*1..2]->(n:C) RETURN m, n",
      "MATCH (m:A)-[:R]->()-[:T*1..2]->(n:A:C) RETURN m, n",
      "MATCH p = (m)-[:R]->(n:A:B)-[:T]->(o) RETURN p",
      "MATCH (m)-[:R]->(n:A:B) RETURN n, count(*) AS n2",
      "MATCH (m)-[:R]->(n:A:B) RETURN count(*) AS n",
      // labels from several places
      "MATCH (a:A)-[:R]->(b), (b:A)-[:T]->(c) MATCH (b:B) RETURN a, b, c",
      "MATCH (a:A) MATCH (a:B) RETURN a",
      "MATCH (a:A|C) MATCH (a:B) RETURN a",
      "MATCH (a:A|C) MATCH (a:B|C) RETURN a",
      "MATCH (a:A|C), (a:B|C), (a:A:C) RETURN a",
      "MATCH (m)-[:R|T]->(a:A|C), (a:B)-[:T]->(c) RETURN m, a, c",
      // from the rows of another clause
      "MATCH (a) WITH a MATCH (a:A:B) RETURN a",
      "MATCH (a:A) WITH a MATCH (a:B:C)-[:T]->(b) RETURN a, b",
      "UNWIND [3, 12, 20, 31] AS x MATCH (n:A:B {id: x}) RETURN x, n",
      "UNWIND [3, 12, 20, 31] AS x MATCH (n:A:B) WHERE n.id = x RETURN x, n",
      "MATCH (a:A) WHERE a.id < 5 OPTIONAL MATCH (a)-[:R]->(n:A:B) RETURN a, n",
      "MATCH (a:A) OPTIONAL MATCH (a:B:C) RETURN a",
      "MATCH (a:A) WHERE EXISTS { (a)-[:R]->(:A:B) } RETURN a",
      "MATCH (a:A) RETURN a.id AS id, COUNT { MATCH (a)-[:R]->(n:A:B) } AS n",
      "MATCH (a:A) CALL (a) { MATCH (a)-[:R]->(n:B:A) RETURN n } RETURN a, n",
      // with the other two shapes
      "MATCH (a:A:B)-[r:T]->(b) MATCH (c)-[r]-(d:A:C) RETURN a, r, b, c, d",
      "MATCH (a:A:B)-[:T]->(b) MATCH (c:B)-[:S]->(d) RETURN a, b, c, d" })
  void aNodeWithSeveralLabelsAtOnce(final String query) {
    assertPlannedAlike(query);
  }

  /** Against numbers written down here: two paths that share a mistake agree. */
  @Test
  void theRowsAreTheOnesOfTheGraph() {
    assertThat(count("MATCH (a:A)-[:R]->(b) MATCH (c:B)-[:S]->(d)")).isEqualTo(17 * 4);
    assertThat(count("MATCH (a)-[r:T]->(b) MATCH (c)-[s:T]->(d)")).isEqualTo(6 * 6);
    assertThat(count("MATCH (a)-[r:T]->(b) MATCH (c)-[r]->(d)")).isEqualTo(6);
    assertThat(count("MATCH (a)-[r:T]->(b) MATCH (c)-[r]-(d)")).isEqualTo(5 * 2 + 1);
    assertThat(count("MATCH (a)-[r:T]->(b) MATCH (b)-[r]->(c)")).isEqualTo(1);
    assertThat(count("MATCH (a)-[r:T]->(b), (c)-[r]->(d)")).isZero();
    assertThat(count("MATCH (n:A:B)")).isEqualTo(6);
    assertThat(count("MATCH (n:C:A)")).isEqualTo(2);
    assertThat(count("MATCH (n:A:D)")).isZero();
    assertThat(count("MATCH (m)-[:R]->(n:A:B)")).isEqualTo(9);
    assertThat(count("MATCH (a:A|C) MATCH (a:B|C)")).isEqualTo(8);
  }

  /** A relationship deleted since the row got it matches nothing, as on the steps. */
  @Test
  void aRelationshipThatIsGone() {
    final String query = "WITH $r AS r MATCH (a)-[r]->(b) RETURN a.id AS a, b.id AS b";
    final Edge edge;
    try (final ResultSet rows = database.query("opencypher", "MATCH (:A {id: 0})-[r:T]->() RETURN r")) {
      edge = rows.next().getProperty("r");
    }
    final Map<String, Object> parameters = Map.of("r", edge);
    assertThat(BothPaths.compare((DatabaseInternal) database, query, parameters).verdict()).isEqualTo(Verdict.AGREE);
    assertThat(rowCount(query, parameters)).isEqualTo(1);

    database.transaction(() -> database.command("opencypher", "MATCH (:A {id: 0})-[r:T]->() DELETE r"));
    assertThat(rowCount(query, parameters)).isZero();
    assertThat(BothPaths.compare((DatabaseInternal) database, query, parameters).verdict()).isEqualTo(Verdict.AGREE);
  }

  /** A node made by a function has labels no type carries, and is matched by them. */
  @Test
  void aNodeOfNoTypeWithSeveralLabels() {
    final String query = "WITH apoc.create.vNode(['X', 'Y'], {id: 7}) AS n MATCH (n:X:Y) RETURN n.id AS id";
    final Outcome outcome = BothPaths.compare((DatabaseInternal) database, query, Map.of());
    assertThat(outcome.verdict()).as(outcome.detail()).isEqualTo(Verdict.AGREE);
    assertThat(rowCount(query, Map.of())).isEqualTo(1);
    assertThat(rowCount(query.replace(":X:Y", ":X:Z"), Map.of())).isZero();
  }

  @Test
  void aNodeIsFoundByTheTypesThatCarryItsLabels() {
    assertThat(planOf("MATCH (n:A:B) RETURN n")).contains("A~B").doesNotContain("filter");
    // the type with both labels is one of the labels as they are written: nothing is left to test either
    assertThat(planOf("MATCH (n:A:`A~B`) RETURN n")).contains("A~B").doesNotContain("filter");
    assertThat(planOf("MATCH (n:A:B {id: 20}) RETURN n")).contains("IndexSeek");
    assertThat(planOf("UNWIND [20, 21] AS x MATCH (n:A:B {id: x}) RETURN n")).contains("IndexNestedLoopJoin");
    // no type carries both: nothing is read
    assertThat(planOf("MATCH (m)-[:R]->(n:A:D) RETURN n")).contains("NoRows").doesNotContain("Scan");
  }

  /** Where few of the nodes in the index of A carry B too, the walk of the index in order may pass over all the others first. */
  @Test
  void theOrderOfAnIndexThatHoldsMostlyOtherNodes() {
    for (final String type : new String[] { "E", "F" })
      database.command("sql", "CREATE VERTEX TYPE " + type);
    // of the 364 nodes of A, 300 carry E and 50 carry F
    database.transaction(() -> {
      run(database, "UNWIND range(100, 399) AS i CREATE (:A:E {id: i})");
      run(database, "UNWIND range(400, 449) AS i CREATE (:A:F {id: i})");
    });
    for (final String order : new String[] { "MATCH (n:%s) RETURN n.id AS id ORDER BY n.id LIMIT 3",
        "MATCH (n:%s) WHERE n.id > 5 RETURN n.id AS id ORDER BY n.id LIMIT 3",
        "MATCH (n:%s) WHERE n.id IS NOT NULL RETURN n.id AS id ORDER BY n.id DESC LIMIT 3" }) {
      assertThat(planOf(order.formatted("A:E"))).as(order).doesNotContain("ORDER BY");
      assertThat(planOf(order.formatted("A:F"))).as(order).contains("ORDER BY");
      assertPlannedAlike(order.formatted("A:E"));
      assertPlannedAlike(order.formatted("A:F"));
      final boolean descending = order.contains("DESC");
      assertThat(ids(order.formatted("A:E"))).as(order).containsExactly(descending ? new Integer[] { 399, 398, 397 } : new Integer[] { 100, 101, 102 });
      assertThat(ids(order.formatted("A:F"))).as(order).containsExactly(descending ? new Integer[] { 449, 448, 447 } : new Integer[] { 400, 401, 402 });
    }
  }

  /** A lightweight relationship has no record to look for: a handle kept after it was deleted is told from the edges of its first node. */
  @Test
  void aLightweightRelationshipThatIsGone() {
    final Edge[] kept = new Edge[1];
    database.transaction(() -> {
      final MutableVertex from = database.newVertex("A").set("id", 90).save();
      final MutableVertex to = database.newVertex("A").set("id", 91).save();
      kept[0] = from.newLightEdge("R", to);
    });
    final String[] hops = { "(a)-[r]->(b)", "(b)<-[r:R]-(a)", "(a)-[r]-(b)" };
    for (final String hop : hops)
      assertThat(rowCount("WITH $r AS r MATCH " + hop + " RETURN a.id", Map.of("r", kept[0]))).as(hop).isEqualTo(hop.contains("]-(b)") ? 2 : 1);
    database.transaction(() -> run(database, "MATCH (:A {id: 90})-[r]->() DELETE r"));
    for (final String hop : hops)
      assertThat(rowCount("WITH $r AS r MATCH " + hop + " RETURN a.id", Map.of("r", kept[0]))).as(hop).isZero();
  }

  private List<Object> ids(final String query) {
    final List<Object> ids = new ArrayList<>();
    try (final ResultSet rows = database.query("opencypher", query)) {
      while (rows.hasNext())
        ids.add(rows.next().getProperty("id"));
    }
    return ids;
  }

  /** The plan holds the types that carry all the labels of a node: one created later is found by the next execution. */
  @Test
  void aTypeWithTheLabelsThatAppearsLater() {
    for (int i = 0; i < 2; i++) {
      assertThat(count("MATCH (n:A:D)")).isZero();
      assertThat(count("MATCH (n:A:B)")).isEqualTo(6);
    }
    database.transaction(() -> database.command("opencypher", "CREATE (:A:D), (:A:B:D)"));
    assertThat(count("MATCH (n:A:D)")).isEqualTo(2);
    // D extends B
    assertThat(count("MATCH (n:A:B)")).isEqualTo(8);
  }

  /** As above, for one the statement itself creates between two reads of the pattern. */
  @ParameterizedTest
  @CsvSource(delimiter = '|', value = {
      "UNWIND [1, 2, 3] AS x CALL (x) { CREATE (:A:D) } CALL (x) { MATCH (n:A:D) RETURN count(n) AS c } RETURN collect(c) AS l | [3, 3, 3]",
      "UNWIND [1, 2, 3] AS x CALL (x) { CREATE (:A:B:D) } CALL (x) { MATCH (n:A:B) RETURN count(n) AS c } RETURN collect(c) AS l | [9, 9, 9]",
      "UNWIND [1, 2, 3] AS x CALL (x) { MATCH (n:A:D) RETURN count(n) AS c } CALL (x) { CREATE (:A:D) } RETURN collect(c) AS l | [0, 0, 0]",
      "CREATE (:A:D) WITH 1 AS x MATCH (n:A:D) RETURN count(n) AS l | 1",
      "MATCH (a:A {id: 1}) CREATE (:A:D) WITH a MATCH (n:A:D) RETURN count(n) AS l | 1",
      // each row reads what the ones before it wrote
      "UNWIND [1, 2, 3] AS x CALL (x) { OPTIONAL MATCH (n:A:D) WITH count(n) AS c CREATE (:A:D) RETURN c } RETURN collect(c) AS l | [0, 1, 2]",
      "UNWIND [1, 2, 3] AS x CALL (x) { OPTIONAL MATCH (n:A:B) WITH count(n) AS c CREATE (:A:B:D) RETURN c } RETURN collect(c) AS l | [6, 7, 8]" })
  void aTypeWithTheLabelsThatTheStatementCreates(final String query, final String expected) {
    database.transaction(() -> {
      try (final ResultSet rows = database.command("opencypher", query)) {
        assertThat(rows.next().<Object>getProperty("l").toString()).as(query).isEqualTo(expected);
      }
    });
  }

  /** The branches of a UNION are planned before the first one runs, which may create the types a later one reads. */
  @ParameterizedTest
  @CsvSource(delimiter = '|', value = {
      "CREATE (:A:D {id: 60}) RETURN 0 AS id UNION ALL MATCH (n:A:D) RETURN n.id AS id | 0, 60",
      "MATCH (n:A {id: 1}) SET n:D RETURN 0 AS id UNION ALL MATCH (n:A:D) RETURN n.id AS id | 0, 1",
      "CREATE (:C:D {id: 60}) RETURN 0 AS id UNION ALL MATCH (x:C {id: 40}) MATCH (n:C) MATCH (n:B) WHERE n.id > 31 RETURN n.id AS id | 0, 60",
      "MERGE (:A:C:D {id: 60}) RETURN 0 AS id UNION ALL MATCH (n:A:C) RETURN n.id AS id | 0, 30, 31, 60",
      "CREATE (:A:D {id: 60}) RETURN 0 AS id UNION ALL RETURN 1 AS id UNION ALL UNWIND [60] AS x MATCH (n:A:D {id: x}) RETURN n.id AS id | 0, 1, 60",
      "CREATE (:A:D {id: 60}) RETURN 0 AS id UNION ALL UNWIND [1] AS x CALL (x) { MATCH (n:A:D) RETURN n.id AS id } RETURN id | 0, 60",
      "CREATE (:A:D {id: 60}) WITH 1 AS x CALL (x) { MATCH (n:A:D) RETURN n.id AS id } RETURN id | 60",
      "UNWIND [1] AS x CALL (x) { CREATE (:A:D {id: 60}) RETURN 0 AS id UNION ALL MATCH (n:A:D) RETURN n.id AS id } RETURN id | 0, 60" })
  void aTypeWithTheLabelsThatAnotherBranchCreates(final String query, final String expected) {
    final List<String> ids = new ArrayList<>();
    database.transaction(() -> {
      try (final ResultSet rows = database.command("opencypher", query)) {
        while (rows.hasNext())
          ids.add(rows.next().getProperty("id").toString());
      }
    });
    assertThat(ids).as(query).containsExactlyInAnyOrder(expected.split(", "));
  }

  /** A relationship made by a function is in no edge list, and matches no hop. */
  @Test
  void aRelationshipOfNoType() {
    for (final String hop : new String[] { "(x)-[r]->(y)", "(x)-[r:R]->(y)", "(x)-[r]-(y)" }) {
      final String query = "MATCH (a:A {id: 1}), (b:A {id: 2}) WITH apoc.create.vRelationship(a, 'R', {w: 5}, b) AS r MATCH " + hop + " RETURN x.id";
      assertPlannedAlike(query);
      assertThat(rowCount(query, Map.of())).as(query).isZero();
    }
  }

  /** A hop walked through a view holds no relationship, which a later clause that names it needs. */
  @ParameterizedTest
  @ValueSource(strings = {
      "MATCH (a:A)-[r:T]->(b) MATCH (c)-[r]->(d) RETURN a, b, c, d",
      "MATCH (a:A)-[r:T]->(b) MATCH (c)-[r]->(d)-[:T]->(e) RETURN a, b, c, d, e",
      "MATCH (a:A)-[r:T]->(b)-[:R]->(c) WITH r, b MATCH (b)-[r]-(d) RETURN b, d",
      "MATCH (a:A)-[r:T]->(b) WITH r MATCH (c)-[r]-(d)-[:R]->(e:A:B) RETURN c, d, e",
      "MATCH (a:A)-[:T]->(b)-[:T]->(c) MATCH (d:A)-[:R]->(e:A:B) RETURN a, b, c, d, e",
      "MATCH (n:A:B)-[:T]->(m)-[:T]->(o) RETURN n, m, o" })
  void withAViewOverTheRelationships(final String query) {
    database.command("sql", "CREATE GRAPH ANALYTICAL VIEW v VERTEX TYPES (A, B, C) EDGE TYPES (R, S, T)");
    assertThat(GraphAnalyticalViewRegistry.get(database, "v").awaitReady(60, TimeUnit.SECONDS)).isTrue();
    assertPlannedAlike(query);
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "MATCH (a:A {id: 1})-[:R]->(b) MATCH (c:B)-[:S]->(d) SET d.x = b.id RETURN d.id AS id",
      "MATCH (a:A)-[r:T]->(b) MATCH (c)-[r]->(d) DELETE r",
      "MATCH (a:A)-[r:T]->(b) MATCH (c)-[r]-(d) SET c.x = d.id, r.w = 0",
      "MATCH (a:A)-[r:T]->(b) MATCH (c)-[r]->(d) CREATE (c)-[:S {w: r.w}]->(d)",
      "UNWIND [1, 1] AS k MATCH (a:A {id: k})-[r:T]->(b) MATCH (c)-[r]->(d) DETACH DELETE d",
      "MATCH (n:A:B) SET n.x = 1 RETURN n.id AS id",
      "MATCH (n:A:B) REMOVE n:B",
      "MATCH (n:A:B), (m:A:C) CREATE (n)-[:S]->(m)",
      "MATCH (n:A:B) DETACH DELETE n" })
  void inAStatementThatWrites(final String query) {
    final Outcome outcome = BothPaths.compareWrites(CypherMatchPatternShapesTest::createGraph, query, Map.of());
    assertThat(outcome.verdict()).as("%s: %s", query, outcome.detail()).isEqualTo(Verdict.AGREE);
  }

  private void assertPlannedAlike(final String query) {
    final Outcome outcome = BothPaths.compare((DatabaseInternal) database, query, Map.of());
    assertThat(outcome.verdict()).as("%s: %s", query, outcome.detail()).isIn(Verdict.AGREE, Verdict.COUNT_ONLY);
  }

  private String planOf(final String query) {
    try (final ResultSet rows = database.query("opencypher", "EXPLAIN " + query)) {
      return rows.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
    }
  }

  private long rowCount(final String query, final Map<String, Object> parameters) {
    try (final ResultSet rows = database.query("opencypher", query, parameters)) {
      return rows.stream().count();
    }
  }

  private long count(final String match) {
    try (final ResultSet rows = database.query("opencypher", match + " WITH 1 AS one RETURN count(one) AS n")) {
      return rows.next().<Number>getProperty("n").longValue();
    }
  }
}
