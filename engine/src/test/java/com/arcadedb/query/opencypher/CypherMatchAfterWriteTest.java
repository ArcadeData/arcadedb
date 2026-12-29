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
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A MATCH after a write is planned by the optimizer (#15593): it reads all that the clauses before it wrote, for every row, and
 * answers and leaves the graph as the steps do. The rows come from 1, 100, 101 and 250 input rows, as the steps hand them on in
 * batches of 100.
 */
class CypherMatchAfterWriteTest extends TestHelper {

  @Override
  protected void beginTest() {
    createGraph(database);
  }

  /** 250 nodes A and as many B, R from each A to two B, T along the A. */
  private static void createGraph(final Database database) {
    for (final String type : new String[] { "A", "B", "N" }) {
      database.command("sql", "CREATE VERTEX TYPE " + type);
      database.command("sql", "CREATE PROPERTY " + type + ".id INTEGER");
      database.command("sql", "CREATE INDEX ON " + type + " (id) NOTUNIQUE");
    }
    for (final String type : new String[] { "R", "S", "T" })
      database.command("sql", "CREATE EDGE TYPE " + type);
    database.command("sql", "CREATE VERTEX TYPE SubB EXTENDS B");
    database.command("sql", "CREATE EDGE TYPE SubR EXTENDS R");
    database.transaction(() -> {
      run(database, "UNWIND range(1, 250) AS i CREATE (:A {id: i, v: i % 3}), (:B {id: i, v: i % 5})");
      run(database, "MATCH (a:A) MATCH (b:B {id: a.id}) CREATE (a)-[:R {w: a.id}]->(b)");
      run(database, "MATCH (a:A) MATCH (b:B {id: a.id % 7 + 1}) CREATE (a)-[:R {w: 1000 + a.id}]->(b)");
      run(database, "MATCH (a:A) WHERE a.id < 250 MATCH (b:A {id: a.id + 1}) CREATE (a)-[:T]->(b)");
    });
  }

  private static void createGraphAndView(final Database database) {
    createGraph(database);
    database.command("sql", "CREATE GRAPH ANALYTICAL VIEW v VERTEX TYPES (A, B) EDGE TYPES (R, T) PROPERTIES (id, v) UPDATE MODE OFF");
    assertThat(GraphAnalyticalViewRegistry.get(database, "v").awaitReady(60, TimeUnit.SECONDS)).isTrue();
  }

  private static void run(final Database database, final String command) {
    try (final ResultSet rows = database.command("opencypher", command)) {
      while (rows.hasNext())
        rows.next();
    }
  }

  /** Every write in front of every kind of run, {@code $last} being the number of rows. */
  static Stream<Arguments> writesAndRuns() {
    final String rows = "UNWIND range(1, $last) AS i MATCH (a:A {id: i}) ";
    final List<String> writes = List.of(//
        "CREATE (n:N {id: i}) ",//
        "CREATE (n:B {id: i, v: 9}) ",//
        "CREATE (a)-[n:R {w: i}]->(:B {id: i}) ",//
        "MERGE (n:N {id: i % 40}) ",//
        "MERGE (a)-[n:S]->(:B {id: i}) ",//
        "SET a.v = 7 WITH a, i, 1 AS n ",//
        "REMOVE a.v WITH a, i, 1 AS n ",//
        "FOREACH (k IN [1, 2] | CREATE (:B {id: i})) WITH a, i, 1 AS n ",//
        "CALL (i) { CREATE (m:B {id: i}) RETURN m AS n } ",//
        "CALL (a) { SET a.v = 7 } WITH a, i, 1 AS n ",//
        "CALL merge.node(['B'], {id: 300 + i}) YIELD node AS n ",//
        "OPTIONAL MATCH (a)-[t:T]->() DELETE t WITH a, i, 1 AS n ");
    final List<String> runs = List.of(//
        "MATCH (a)-[:R]->(b) RETURN i, b.id AS id",//
        "MATCH (b:B {id: i}) RETURN i, b.id AS id, b.v AS v",//
        "MATCH (b:B) RETURN count(*) AS c",//
        "MATCH (x:A {v: 7}) RETURN count(*) AS c",//
        "MATCH (a)-[:T]->(b) MATCH (b)-[:R]->(c:B {id: 3}) RETURN i, b.id AS id",//
        "OPTIONAL MATCH (a)-[:S|T]->(b) RETURN i, b.id AS id",//
        "OPTIONAL MATCH (b:N {id: i + 1}) RETURN i, b.id AS id",//
        "MATCH p = (a)-[:R]->(b)<-[:R]-(c {id: 2}) RETURN i, length(p) AS l, a.v AS v, c.v AS w",//
        "MATCH (a)-[r]->(b) WHERE b.id < 5 RETURN i, type(r) AS t, r.w AS w, b.v AS v",//
        "MATCH (a)-[:R]->(b) WITH b, count(*) AS c MATCH (b)<-[:R]-(d:A {id: 1}) SET b.c = c RETURN b.id AS id, c");
    return writes.stream().flatMap(write -> runs.stream().map(run -> Arguments.of(rows + write + run)));
  }

  @ParameterizedTest
  @MethodSource("writesAndRuns")
  void aRunAfterAWrite(final String query) {
    assertPlanned(query);
    for (final int last : new int[] { 1, 101 })
      BothPaths.assertBothPathsWriteAlike(CypherMatchAfterWriteTest::createGraph, query, Map.of("last", last));
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "UNWIND range(1, $last) AS i MERGE (n:N {id: i}) WITH n, i MATCH (b:B {id: i}) MERGE (n)-[:S]->(b)",
      "UNWIND range(1, $last) AS i CREATE (n:N {id: i}) WITH n MATCH (m:N) RETURN count(*) AS c",
      "UNWIND range(1, $last) AS i MATCH (a:A {id: i}) SET a.v = 7 WITH a MATCH (b:A {v: 7}) RETURN count(*) AS c",
      // only a later clause of the run reads what is written
      "UNWIND range(1, $last) AS i MATCH (a:A {id: i}) SET a.v = 7 WITH a MATCH (a)-[:R]->(b) MATCH (c:A {v: 7}) RETURN count(*) AS c",
      "UNWIND range(1, $last) AS i MATCH (a:A {id: i}) CREATE (:N {id: i}) WITH a MATCH (a)-[:R]->(b) MATCH (n:N) RETURN count(*) AS c",
      "UNWIND range(1, $last) AS i MATCH (a:A {id: i}), (d:B {id: i}) DETACH DELETE d WITH a MATCH (a)-[:T]->(b) MATCH (c:B) RETURN count(*) AS c",
      "UNWIND range(1, $last) AS i MATCH (a:A {id: i}) DETACH DELETE a WITH i MATCH (b:A) RETURN count(*) AS c",
      "UNWIND range(1, $last) AS i CALL (i) { MATCH (a:A {id: i}) DETACH DELETE a } MATCH (b:A) RETURN count(b) AS c",
      "UNWIND range(1, $last) AS i FOREACH (k IN [i] | CREATE (:N {id: k})) WITH i MATCH (m:N) RETURN count(*) AS c",
      "UNWIND range(1, $last) AS i MATCH (a:A {id: i}) CREATE (a)-[s:S]->(n:N) WITH a MATCH (x)-[s:S]->(y) RETURN count(*) AS c" })
  void everyRowIsWrittenBeforeTheRunReads(final String query) {
    assertPlanned(query);
    for (final int last : new int[] { 1, 99, 100, 101, 250 })
      BothPaths.assertBothPathsWriteAlike(CypherMatchAfterWriteTest::createGraph, query, Map.of("last", last));
  }

  /** A node of a subtype is one the run reads by the name of the supertype, and so is a relationship. */
  @ParameterizedTest
  @ValueSource(strings = {
      "UNWIND range(1, $last) AS i MERGE (x:SubB {w: i}) WITH i MATCH (b:B) WHERE b.w = i RETURN count(*) AS c",
      "UNWIND range(1, $last) AS i MERGE (x:N:SubB {w: i}) WITH i MATCH (b:B {w: i}) RETURN count(*) AS c",
      "UNWIND range(1, $last) AS i MERGE (x:SubB {w: i}) WITH i OPTIONAL MATCH (b:B) WHERE b.w = i RETURN count(b) AS c",
      "UNWIND range(1, $last) AS i CALL (i) { CREATE (x:SubB {w: i}) } MATCH (b:B) WHERE b.w = i RETURN count(*) AS c",
      "UNWIND range(1, $last) AS i MATCH (a:A {id: i}) MERGE (a)-[:SubR {w: 5000 + i}]->(y:N {w: i}) WITH i "
          + "MATCH (:A)-[r:R]->(z) WHERE z.w = i RETURN count(*) AS c" })
  void aWriteOfASubtype(final String query) {
    assertPlanned(query);
    for (final int last : new int[] { 1, 101, 250 }) {
      BothPaths.assertBothPathsWriteAlike(CypherMatchAfterWriteTest::createGraph, query, Map.of("last", last));
      database.begin();
      try (final ResultSet rows = database.command("opencypher", query, Map.of("last", last))) {
        assertThat(rows.next().<Number>getProperty("c").intValue()).as(query).isEqualTo(last);
      } finally {
        database.rollback();
      }
    }
  }

  /** No node has both labels when the plan is made, and one has when it runs: a relationship is still matched by one hop only. */
  @ParameterizedTest
  @ValueSource(strings = {
      "CREATE (:A:N {id: 900})-[:S]->(:B {id: 901}) WITH 1 AS x MATCH (a:A)-[r:S]->(y)<-[s:S]-(z:N) RETURN a.id AS a, z.id AS z",
      "CREATE (:A:N {id: 900})-[:S]->(:B {id: 901}) WITH 1 AS x MATCH (a:A)-[:S]->(y)<-[:S]-(z:N) RETURN a.id AS a, z.id AS z",
      "CREATE (:A:N {id: 900})-[:S]->(:B {id: 901}) WITH 1 AS x CALL () { MATCH (a:A)-[:S]->(y)<-[:S]-(z:N) RETURN a, z } RETURN a.id AS a",
      "MATCH (a:A {id: 1}) SET a:N WITH a MATCH (a)-[:T]->(y)<-[:T]-(z:N) RETURN z.id AS z" })
  void aPairOfLabelsTheStatementCreates(final String query) {
    database.transaction(() -> assertThat(rows(query)).as(query).isEmpty());
  }

  /** A node the statement deleted is on the row: a pattern that finds nothing from it answers no row, whatever its WHERE reads. */
  @ParameterizedTest
  @ValueSource(strings = {
      "MATCH (a:A {id: 1}) DETACH DELETE a WITH a MATCH (a)-[:T]->(b) WHERE a.id < 4 RETURN b.id AS b",
      "MATCH (a:A {id: 1}) DETACH DELETE a WITH a MATCH (a)-[:T]->(b)-[:T]->(c) WHERE a.id < 4 RETURN c.id AS c",
      "MATCH (a:A {id: 1}) DETACH DELETE a WITH a MATCH (a)-[:T]-(b)-[:R]->(c:B) WHERE a.id < 4 AND c.id > 0 RETURN c.id AS c" })
  void aDeletedNodeOnTheRow(final String query) {
    database.transaction(() -> assertThat(rows(query)).as(query).isEmpty());
  }

  /** The barrier stands before the run when only a later clause of it reads what is written: the clauses run in an order of their own. */
  @ParameterizedTest
  @ValueSource(strings = {
      "UNWIND range(1, $last) AS i MATCH (a:A {id: i}) SET a.v = 7 WITH a MATCH (a)-[:R]->(b) MATCH (c:A {v: 7}) RETURN count(*) AS c",
      "UNWIND range(1, $last) AS i MATCH (a:A {id: i}) CREATE (:N {id: i}) WITH a, i MATCH (a)-[:R]->(b) MATCH (n:N {id: 251 - i}) RETURN n" })
  void theBarrierIsForTheWholeRun(final String query) {
    final String plan = plan(query);
    assertThat(plan.indexOf("+ EAGER")).as(plan).isBetween(plan.indexOf("+ WITH a"), plan.indexOf("clause 4"));
    assertThat(plan.indexOf("+ EAGER")).as(plan).isEqualTo(plan.lastIndexOf("+ EAGER"));
  }

  /** The names a CREATE or a MERGE binds are on the row: the MATCH after it takes them for what they are. */
  @ParameterizedTest
  @ValueSource(strings = {
      "MATCH (a:A {id: 1}) CREATE (a)-[r:S]->(b:B {id: 900}) MATCH (x)-[r]->(y) RETURN x.id AS x, y.id AS y",
      "MATCH (a:A {id: 1}) CREATE (a)-[r:S]->(b:B {id: 900}) MATCH (b)<-[s]-(c) RETURN type(s) AS t, c.id AS c",
      "MATCH (a:A {id: 1}) CREATE p = (a)-[:S]->(b:B {id: 900}) MATCH (b)<-[s]-(c) RETURN length(p) AS l, c.id AS c",
      "MATCH (a:A {id: 1}) MERGE (a)-[r:S]->(b:B {id: 900}) MATCH (x)-[r]->(y) RETURN x.id AS x, y.id AS y",
      "MATCH (a:A) WHERE a.id < 3 MERGE (b:B {id: a.id}) MERGE (n:N {id: 1}) WITH * MATCH (c)-[:R]->(b) RETURN a.id AS a, c.id AS c",
      "CREATE (a:A {id: 900})-[r:S]->(b:B {id: 901}) WITH * MATCH (b)<-[r]-(a) RETURN a.id AS a, b.id AS b" })
  void theNamesOfACreateAndOfAMerge(final String query) {
    BothPaths.assertBothPathsWriteAlike(CypherMatchAfterWriteTest::createGraph, query, Map.of());
  }

  /** The plan is made before the write: a type it creates is not in the schema yet. */
  @ParameterizedTest
  @ValueSource(strings = {
      "CREATE (:A:D {id: 900}) WITH 1 AS x MATCH (n:A:D) RETURN n.id AS id",
      "CREATE (:New {id: 900}) WITH 1 AS x MATCH (n:New) RETURN n.id AS id",
      "CREATE (:New {id: 900}) WITH 1 AS x MATCH (n:New|N) RETURN n.id AS id",
      "MATCH (a:A {id: 1}) CREATE (a)-[:Newer]->(:B {id: 900}) WITH a MATCH (a)-[:Newer]->(b) RETURN b.id AS id",
      "MATCH (a:A {id: 1}) SET a:D WITH a MATCH (n:A:D) RETURN n.id AS id",
      "CREATE (:New {id: 900}) WITH 1 AS x OPTIONAL MATCH (n:New) RETURN n.id AS id",
      "CREATE (:New {id: 900}) WITH 900 AS x OPTIONAL MATCH (n:New {id: x}) RETURN n.id AS id",
      "CREATE (:A:D {id: 900}) WITH 1 AS x OPTIONAL MATCH (n:A:D) RETURN n.id AS id",
      "CREATE (:B {id: 900}) WITH 1 AS x OPTIONAL MATCH (n:B), (m:B {id: 900}) RETURN n.id AS n, m.id AS id",
      "FOREACH (i IN [1, 2] | CREATE (:New {id: i})) WITH 1 AS x MATCH (n:New) RETURN n.id AS id",
      "CALL { CREATE (:New {id: 900}) } MATCH (n:New) RETURN n.id AS id" })
  void aTypeTheStatementCreates(final String query) {
    BothPaths.assertBothPathsWriteAlike(CypherMatchAfterWriteTest::createGraph, query, Map.of());
    // Planned again now that the type exists, and from the cache
    for (int i = 0; i < 2; i++)
      database.transaction(() -> assertThat(rows(query)).as(query).isNotEmpty());
  }

  /** A view holds the graph from before the statement. */
  @ParameterizedTest
  @ValueSource(strings = {
      "MATCH (a:A) SET a.v = 7 WITH a MATCH (a)-[:R]->(b)<-[:R]-(c) WHERE c.id < 9 RETURN a.id AS a, c.v AS v",
      "MATCH (a:A {id: 1}) CREATE (a)-[:R]->(:B {id: 900}) WITH a MATCH (a)-[:R]->(b) RETURN b.id AS b",
      "MATCH (a:A {id: 1})-[t:T]->() DELETE t WITH a MATCH (a)-[:T]->(b) RETURN b.id AS b",
      "MATCH (a:A) WHERE a.id < 9 CALL (a) { SET a.v = 7 } MATCH (a)-[:T]->(b)-[:R]->(c) RETURN a.id AS a, b.v AS v, c.id AS c",
      "MATCH (a:A)-[:R]->(b) WHERE a.id < 9 SET b.v = 7 WITH a MATCH (a)-[:R]->(b) RETURN a.id AS a, b.v AS v" })
  void overAView(final String query) {
    BothPaths.assertBothPathsWriteAlike(CypherMatchAfterWriteTest::createGraphAndView, query, Map.of());
  }

  /** Each batch commits before the MATCH reads for its rows: that run keeps the steps, one with a WITH in between too. */
  @Test
  void aRunAfterCommittedBatchesKeepsTheSteps() {
    final String query = "UNWIND [1, 2, 3] AS i CALL (i) { MATCH (a:A {id: 1}) SET a.v = i } IN TRANSACTIONS OF 1 ROW MATCH (a:A {id: 1}) RETURN i, a.v AS v";
    assertThat(plan(query)).doesNotContain("OPTIMIZED MATCH (physical operators, clause 2)");
    assertThat(plan(query.replace(" IN TRANSACTIONS OF 1 ROW", ""))).contains("OPTIMIZED MATCH (physical operators, clause 2)");
  }

  /** The later run starts from its selective end, and a bulk load holds no rows. */
  @Test
  void theRunIsPlannedAndABulkLoadStreams() {
    assertThat(plan("MATCH (a:A {id: 1}) SET a.v = 1 WITH a MATCH (c:A)-[:R]->(b) MATCH (d:A {id: 9})-[:R]->(b) RETURN count(c)"))
        .contains("OPTIMIZED MATCH (physical operators, clause 3)").contains("[index=A[id], id=9");
    assertThat(plan("UNWIND range(1, 1000) AS i CREATE (n:N {id: i}) WITH n, i MATCH (b:B {id: i}) CREATE (n)-[:S]->(b)"))
        .contains("OPTIMIZED MATCH (physical operators, clause 3)").doesNotContain("EAGER");
    // the second clause names a node the first one binds
    for (final String write : new String[] { "CREATE", "MERGE" })
      assertThat(plan("UNWIND range(1, 1000) AS i " + write + " (n:N {id: i}) WITH n, i MATCH (b:B {id: i}) MATCH (b)<-[:R]-(a:A) "
          + write + " (n)-[:S]->(a)")).contains("OPTIMIZED MATCH (physical operators, clause 3)").doesNotContain("EAGER");
  }

  /** Every run after the write is planned. One before a body that writes keeps the steps, whatever comes after. */
  private void assertPlanned(final String query) {
    final String plan = plan(query);
    final int body = Math.max(plan.indexOf("+ FOREACH"), plan.indexOf("+ CALL SUBQUERY"));
    assertThat(plan.substring(Math.max(0, body))).as(query).contains("OPTIMIZED")
        .doesNotContain("MATCH NODE", "MATCH RELATIONSHIP", "+ OPTIONAL MATCH");
  }

  private String plan(final String query) {
    try (final ResultSet rows = database.command("opencypher", "EXPLAIN " + query, Map.of("last", 1))) {
      return rows.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
    }
  }

  private List<Object> rows(final String query) {
    final List<Object> answered = new ArrayList<>();
    try (final ResultSet rows = database.command("opencypher", query)) {
      while (rows.hasNext())
        answered.add(rows.next().toMap());
    }
    return answered;
  }
}
