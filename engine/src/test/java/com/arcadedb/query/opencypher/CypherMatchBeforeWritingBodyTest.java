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
import com.arcadedb.graph.olap.GraphAnalyticalViewRegistry;
import com.arcadedb.query.opencypher.paths.BothPaths;
import com.arcadedb.query.opencypher.paths.Outcome;
import com.arcadedb.query.opencypher.paths.Verdict;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A MATCH before a CALL { } or a FOREACH that writes, and a statement with several MERGE are planned by the optimizer (#15593): they
 * answer and leave the graph as the steps do. A statement that calls a user-defined function keeps the steps. The rows come from 1, 100, 101 and 250 input
 * rows, as the steps hand them on in batches of 100.
 */
class CypherMatchBeforeWritingBodyTest extends TestHelper {

  @Override
  protected void beginTest() {
    createGraph(database);
  }

  /** 250 nodes A and as many B, R from each A to two B and from every third A to an A. */
  private static void createGraph(final Database database) {
    for (final String type : new String[] { "A", "B", "C" }) {
      database.command("sql", "CREATE VERTEX TYPE " + type);
      database.command("sql", "CREATE PROPERTY " + type + ".id INTEGER");
      database.command("sql", "CREATE INDEX ON " + type + " (id) NOTUNIQUE");
    }
    database.command("sql", "CREATE PROPERTY A.x INTEGER");
    database.command("sql", "CREATE INDEX ON A (x) NOTUNIQUE");
    for (final String type : new String[] { "R", "S" })
      database.command("sql", "CREATE EDGE TYPE " + type);
    database.command("sql", "DEFINE FUNCTION my.addb \"CREATE VERTEX B SET id = :k\" PARAMETERS [k] LANGUAGE sql");
    database.command("sql", "DEFINE FUNCTION my.hide \"UPDATE A SET x = -1, code = -1 WHERE id = :k\" PARAMETERS [k] LANGUAGE sql");
    database.transaction(() -> {
      run(database, "UNWIND range(1, 250) AS i CREATE (:A {id: i, x: i, code: i}), (:B {id: i})");
      run(database, "MATCH (a:A) MATCH (b:B {id: a.id}) CREATE (a)-[:R]->(b)");
      run(database, "MATCH (a:A) MATCH (b:B {id: a.id % 7 + 1}) CREATE (a)-[:R]->(b)");
      run(database, "MATCH (a:A) WHERE a.id % 3 = 0 MATCH (b:A {id: a.id * 5 % 250 + 1}) CREATE (a)-[:R]->(b)");
    });
  }

  private static void createGraphAndView(final Database database) {
    createGraph(database);
    createView(database);
  }

  private static void createView(final Database database) {
    database.command("sql", "CREATE GRAPH ANALYTICAL VIEW v VERTEX TYPES (A, B) EDGE TYPES (R) PROPERTIES (id, x, code) UPDATE MODE OFF");
    assertThat(GraphAnalyticalViewRegistry.get(database, "v").awaitReady(60, TimeUnit.SECONDS)).isTrue();
  }

  private static void run(final Database database, final String command) {
    try (final ResultSet rows = database.command("opencypher", command)) {
      while (rows.hasNext())
        rows.next();
    }
  }

  /** Every kind of run, {@code $last} being the highest id it takes. */
  private static final List<String> RUNS = List.of(//
      "MATCH (a:A) WHERE a.id <= $last ",//
      "MATCH (a:A) WHERE a.x > 0 AND a.x <= $last ",//
      "UNWIND range(1, $last) AS i MATCH (a:A {id: i}) ",//
      "UNWIND range(1, $last) AS i MATCH (a:A {code: i}) ",//
      "MATCH (a:A)-[:R]->(b) WHERE a.id <= $last ",//
      "MATCH (a:A)-[:R]->(b)<-[:R]-(c:A {id: 2}) WHERE a.id <= $last ",//
      "MATCH (a:A) WHERE a.id <= $last MATCH (b:B) WHERE b.id = a.id ",//
      "MATCH (a:A) WHERE a.id <= $last OPTIONAL MATCH (a)-[:R]->(b:A) ",//
      "MATCH p = (a:A)-[:R*1..2]->(b) WHERE a.id <= $last ");

  /** What a CALL { } or a FOREACH writes: something the run reads or not, on the row or on the row of another node. */
  private static final List<String> WRITES = List.of(//
      "CREATE (:A {id: a.id, x: 5, code: 1})",//
      "CREATE (a)-[:R]->(:B {id: a.id + 1000})",//
      "CREATE (:C {id: a.id})",//
      "SET a.x = a.x + 1000",//
      "SET a.code = a.code + 1, a.id = a.id + 1",//
      "SET a += {code: -1, x: -1}",//
      "SET a:C",//
      "REMOVE a:A",//
      "DETACH DELETE a",//
      "MERGE (:A {id: a.id + 1})",//
      "MERGE (h:B {id: 0}) MERGE (a)-[:R]->(h)");

  private static final List<String> WRITES_ELSEWHERE = List.of(//
      "MATCH (o:A {id: a.id + 1}) SET o.x = -5, o.code = -5",//
      "MATCH (o:B {id: a.id + 1}) SET o.id = a.id + 2000",//
      "MATCH (o:A {id: a.id + 1}) REMOVE o:A",//
      "MATCH (a)-[r:R]->() DELETE r");

  static Stream<Arguments> runsAndBodies() {
    return RUNS.stream().flatMap(run -> Stream.concat(//
        WRITES.stream().flatMap(write -> Stream.of(run + "CALL (a) { " + write + " } ", run + "FOREACH (z IN [1] | " + write + ") ")),
        WRITES_ELSEWHERE.stream().map(write -> run + "CALL (a) { " + write + " } "))).map(Arguments::of);
  }

  @ParameterizedTest
  @MethodSource("runsAndBodies")
  void aRunBeforeABodyThatWrites(final String query) {
    final boolean shows = !query.contains("DETACH DELETE") && !query.contains("MATCH p");
    assertAgree(CypherMatchBeforeWritingBodyTest::createGraph, query + (shows ? "RETURN a.id AS id, a.x AS x" : "RETURN count(*) AS c"), 101);
  }

  /** As many rows as one batch of the steps holds, one more and one less, where the body writes what the run reads. */
  @ParameterizedTest
  @ValueSource(strings = {
      "MATCH (a:A) WHERE a.id <= $last CALL (a) { CREATE (:A {id: a.id}) } RETURN count(*) AS c",
      "MATCH (a:A) WHERE a.x > 0 AND a.x <= $last CALL (a) { MATCH (o:A {id: a.id + 1}) SET o.x = -5 } RETURN a.id AS id",
      "UNWIND range(1, $last) AS i MATCH (a:A {code: i}) FOREACH (z IN [a] | SET z.code = z.code + 1) RETURN i, a.id AS id",
      "MATCH (a:A)-[:R]->(b) WHERE a.id <= $last FOREACH (z IN [1] | CREATE (a)-[:R]->(b)) RETURN count(*) AS c",
      "UNWIND range(1, $last) AS i MATCH (a:A {id: i}) FOREACH (y IN [1, 2] | FOREACH (z IN [y] | CREATE (:A {id: i + z}))) RETURN count(*) AS c",
      "UNWIND range(1, $last) AS i MATCH (a:A {id: i}) CALL (a) { CALL (a) { MERGE (:A {id: a.id + 1}) } } RETURN count(*) AS c",
      "UNWIND range(1, $last) AS i MATCH (a:A {id: i}) CALL (a) { CREATE (:A {id: a.id + 1}) RETURN 1 AS k UNION MERGE (:B {id: 1}) RETURN 2 AS k } "
          + "RETURN k, count(*) AS c",
      "MATCH (a:A) WHERE a.id <= $last CALL (a) { SET a.x = -a.x } MATCH (a)-[:R]->(b) CALL (b) { SET b.x = 1 } RETURN a.x AS x, b.x AS y",
      "MATCH (a:A) WHERE a.id <= $last WITH a CALL (a) { MATCH (a)-[:R]->(b) CALL (b) { SET b.x = 1 } RETURN count(b) AS n } RETURN a.id AS id, n" })
  void aroundABatch(final String query) {
    for (final int last : new int[] { 1, 99, 100, 101, 250 })
      assertAgree(CypherMatchBeforeWritingBodyTest::createGraph, query, last);
  }

  /** The run reads the view as the statement found it, whatever the body writes for the rows before. */
  @ParameterizedTest
  @ValueSource(strings = {
      "MATCH (a:A)-[:R]->(b) CALL (a, b) { CREATE (a)-[:R]->(b) } RETURN count(*) AS c",
      "MATCH (a:A)-[:R]->(b)<-[:R]-(c:A) WHERE a.id <= $last FOREACH (z IN [1] | SET c.x = -1, b.id = b.id + 1) RETURN a.id AS a, c.id AS c",
      "MATCH (a:A)-[:R]->(b:B) WHERE a.x > 0 CALL (a) { MATCH (o:A {id: a.id + 1}) SET o.x = -5 } RETURN a.id AS a, b.id AS b",
      "MATCH (a:A)-[:R]->(b) CALL (a) { MATCH (a)-[r:R]->() DELETE r } RETURN a.id AS a, b.id AS b",
      "MATCH (a:A)-[:R]->(b:B {id: 3}) MERGE (n:C {id: a.id % 9}) MERGE (a)-[:R]->(n) RETURN a.id AS a, n.id AS n",
      "UNWIND range(1, $last) AS i MATCH (a:A {id: i})-[:R]->(b) FOREACH (z IN [a] | DETACH DELETE z) RETURN count(*) AS c" })
  void overAView(final String query) {
    assertAgree(CypherMatchBeforeWritingBodyTest::createGraphAndView, query, 250);
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "MATCH (a:A) WHERE a.id <= $last MERGE (:B {id: a.id + 200}) MERGE (:C {id: a.id % 7}) RETURN count(*) AS c",
      "MATCH (a:A) WHERE a.id <= $last MERGE (p:A {id: a.id + 1}) MERGE (q:A {id: a.id + 2}) RETURN a.id AS a, p.id AS p, q.id AS q",
      "MATCH (a:A) WHERE a.id <= $last MERGE (p:C {id: a.id % 5}) MERGE (a)-[:S]->(p) MERGE (p)-[:S]->(a) RETURN a.id AS a, p.id AS p",
      "MATCH (a:A) WHERE a.id <= $last MERGE (p:A {id: a.id + 1}) ON MATCH SET p.code = -3 ON CREATE SET p.code = 1 MERGE (q:C {id: p.id % 3}) "
          + "ON CREATE SET q.x = 1 RETURN a.id AS a, q.id AS q",
      "MATCH (a:A) WHERE a.id <= $last MERGE (p:C {id: 1}) SET p.x = a.id % 2 MERGE (q:C {id: 2, x: 0}) RETURN count(*) AS c",
      "MATCH (a:A)-[:R]->(b:B {id: 3}) WHERE a.id <= $last MERGE (n:C {id: a.id}) MERGE (a)-[:S]->(n) MERGE (n)-[:S]->(b) RETURN a.id AS a",
      "MATCH (a:A) WHERE a.id <= $last MERGE (p:C {id: a.id}) DETACH DELETE a",
      "MATCH (a:A) WHERE a.id <= $last MERGE (p:C {id: a.id}) MERGE (a)-[l:S]->(p) DELETE l RETURN count(*) AS c",
      "MATCH (a:A) WHERE a.id <= $last CREATE (k:C {id: a.id}) MERGE (p:C {id: a.id + 1}) MERGE (k)-[:S]->(p) RETURN a.id AS a, p.id AS p" })
  void severalMerge(final String query) {
    for (final int last : new int[] { 1, 101, 250 })
      assertAgree(CypherMatchBeforeWritingBodyTest::createGraph, query, last);
  }

  /** Each batch commits while the run is read: a body that moves the nodes of the row on, in the index the run reads, meets each once. */
  @ParameterizedTest
  @CsvSource(delimiter = '|', value = {
      "MATCH (a:A) WHERE a.x > 0 CALL (a) { SET a.x = a.x + 1000 } | SELECT count(*) AS c FROM A WHERE x > 1000 AND x <= 1250",
      "MATCH (a:A) WHERE a.id > 0 CALL (a) { CREATE (:C {id: a.id}) CREATE (:A {id: a.id + 250}) } | SELECT count(*) AS c FROM C",
      "MATCH (a:A)-[:R]->(b:B) WHERE b.id = a.id CALL (a, b) { CREATE (a)-[:R]->(:B {id: a.id}) CREATE (:C) } | SELECT count(*) AS c FROM C",
      "UNWIND range(1, 250) AS i MATCH (a:A {code: i}) CALL (a) { SET a.code = a.code + 1 } | SELECT count(*) AS c FROM A WHERE code = id + 1",
      "UNWIND range(1, 250) AS i MATCH (a:A {id: i}) CALL (a) { MERGE (c:C {id: a.id}) MERGE (a)-[:S]->(c) } | SELECT count(*) AS c FROM S" })
  void beforeCommittedBatches(final String query, final String count) {
    final String batches = query + " IN TRANSACTIONS OF 10 ROWS";
    assertThat(plan(batches)).contains("OPTIMIZED").doesNotContain("MATCH NODE");
    run(database, batches);
    try (final ResultSet rows = database.query("sql", count)) {
      assertThat(rows.next().<Number>getProperty("c").intValue()).as(query).isEqualTo(250);
    }
  }

  /**
   * A run of a statement that calls a function keeps the steps, wherever the call is: a plan would call it once for all the rows, or
   * read the next row before the function ran for it, or after.
   */
  @ParameterizedTest
  @ValueSource(strings = { "UNWIND range(1, $last) AS k MATCH (a:A {id: k}) SET a.y = my.addb(-1)",
      "MATCH (a:A) WHERE a.id <= $last WITH a, my.addb(-1) AS z SET a.y = 1",
      "UNWIND range(1, $last) AS k MATCH (a:A {id: k}) CALL (a) { SET a.y = my.addb(-1) }",
      "MATCH (a:A) WHERE a.id <= $last FOREACH (z IN [1] | SET a.y = my.addb(-1))",
      "UNWIND range(1, $last) AS k MATCH (a:A {id: k}) WHERE my.addb(-1) IS NOT NULL SET a.y = 1",
      "MATCH (a:A) WHERE a.id <= $last AND my.addb(-1) IS NOT NULL FOREACH (z IN [1] | SET a.y = 1)",
      "MATCH (a:A) WHERE a.id <= $last AND my.addb(-1) IS NOT NULL MERGE (c:C {id: 1}) MERGE (a)-[:S]->(c)",
      "MATCH (a:A) WHERE a.id <= $last AND my.addb(-1) IS NOT NULL CALL (a) { SET a.y = 1 }",
      "UNWIND range(1, $last) AS k WITH k, my.addb(-1) AS z MATCH (a:A {id: k}) SET a.y = 1",
      "UNWIND range(1, $last) AS k CALL (k) { RETURN my.addb(-1) AS z } MATCH (a:A {id: k}) SET a.y = 1" })
  void aRunOfAStatementWithAFunction(final String query) {
    assertThat(plan(query)).as(query).doesNotContain("OPTIMIZED").doesNotContain("EAGER");
    assertThat(added(query)).as(query).isEqualTo(250);
  }

  /** The function hides the node of the next row: planned, half of the rows found theirs hidden. */
  @ParameterizedTest
  @ValueSource(ints = { 3, 100 })
  void aFunctionThatHidesTheNodeOfTheNextRow(final int last) {
    for (final String query : new String[] {
        "UNWIND range(1, $last) AS k MATCH (a:A) WHERE a.id = k AND a.x > 0 RETURN count(my.hide(k + 1)) AS c",
        "UNWIND range(1, $last) AS k MATCH (a:A {id: k}) WHERE a.x > 0 WITH a, my.hide(k + 1) AS z RETURN count(*) AS c" })
      assertThat(count(query, last)).as(query).isEqualTo(last);
  }

  /** A value the function changed is not read from a view made before. */
  @Test
  void aRunAfterAFunctionReadsNoView() {
    createView(database);
    assertThat(count("UNWIND range(1, 250) AS k WITH my.hide(k) AS z, k MATCH (a:A {id: k}) WHERE a.x > 0 RETURN count(*) AS c")).isZero();
  }

  /** A bulk load streams: nothing holds its rows back, a function in it neither. */
  @Test
  void aBulkLoadStreams() {
    assertThat(plan("UNWIND [1] AS k MATCH (a:A {id: k}) SET a.y = my.addb(k)")).doesNotContain("EAGER");
    assertThat(plan("UNWIND [1] AS k WITH my.addb(k) AS k MATCH (a:A {id: k}) CALL (a) { SET a.y = 1 } IN TRANSACTIONS"))
        .doesNotContain("EAGER");
    assertThat(plan("UNWIND [1] AS k MATCH (a:A {id: k}) CALL (a) { CREATE (a)-[:S]->(:C) } IN TRANSACTIONS")).contains("OPTIMIZED")
        .doesNotContain("EAGER");
    assertThat(plan("UNWIND [1] AS k MATCH (a:A {id: k}) FOREACH (z IN [1] | CREATE (a)-[:S]->(:C))")).contains("OPTIMIZED")
        .doesNotContain("EAGER");
  }

  /** The run starts from its selective end, whatever writes after it. */
  @ParameterizedTest
  @ValueSource(strings = { "CALL (a) { SET a.y = 1 }", "FOREACH (z IN [a] | SET z.y = 1)", "MERGE (n:C {id: 1}) MERGE (a)-[:S]->(n)" })
  void theRunIsPlannedAsAWhole(final String write) {
    assertThat(plan("MATCH (a:A)-[:R]->(b) MATCH (c:A {id: 9})-[:R]->(b) " + write)).contains("[index=A[id], id=9");
  }

  private void assertAgree(final Consumer<Database> graph, final String query, final int last) {
    assertPlanned(query);
    final Outcome outcome = BothPaths.compareWrites(graph, query, Map.of("last", last));
    assertThat(outcome.verdict()).as("%s, %d: %s", query, last, outcome.detail()).isEqualTo(Verdict.AGREE);
  }

  /** How many nodes {@code my.addb(-1)} created: one per call. */
  private int added(final String query) {
    database.begin();
    try {
      try (final ResultSet rows = database.command("opencypher", query, Map.of("last", 250))) {
        rows.stream().count();
      }
      try (final ResultSet rows = database.query("sql", "SELECT count(*) AS c FROM B WHERE id = -1")) {
        return rows.next().<Number>getProperty("c").intValue();
      }
    } finally {
      database.rollback();
    }
  }

  private int count(final String query) {
    return count(query, 250);
  }

  private int count(final String query, final int last) {
    database.begin();
    try (final ResultSet rows = database.command("opencypher", query, Map.of("last", last))) {
      return rows.next().<Number>getProperty("c").intValue();
    } finally {
      database.rollback();
    }
  }

  private void assertPlanned(final String query) {
    assertThat(plan(query)).as(query).contains("OPTIMIZED").doesNotContain("MATCH NODE", "MATCH RELATIONSHIP", "+ OPTIONAL MATCH");
  }

  private String plan(final String query) {
    try (final ResultSet rows = database.command("opencypher", "EXPLAIN " + query, Map.of("last", 1))) {
      return rows.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
    }
  }
}
