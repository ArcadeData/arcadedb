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
import com.arcadedb.graph.Vertex;
import com.arcadedb.graph.olap.GraphAnalyticalViewRegistry;
import com.arcadedb.query.opencypher.paths.BothPaths;
import com.arcadedb.query.opencypher.paths.LegacySteps;
import com.arcadedb.query.opencypher.paths.Outcome;
import com.arcadedb.query.opencypher.paths.Verdict;
import com.arcadedb.query.opencypher.procedures.CypherProcedure;
import com.arcadedb.query.opencypher.procedures.CypherProcedureRegistry;
import com.arcadedb.query.sql.executor.CommandContext;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultInternal;
import com.arcadedb.query.sql.executor.ResultSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A MATCH before and after a CALL that only reads, of a procedure or of a subquery, planned by the optimizer (#15593). The statements
 * are run on both execution paths and compared.
 * <p>
 * The graph: 8 {@code A} with id 0 to 7 and 8 {@code B} with id 10 to 17, each with {@code v = id % 3}. {@code R} goes from each
 * {@code A} to the {@code B} ten above it and to {@code B} 10, twice from 0, {@code S} from each {@code B} 10 to 13 back to the
 * {@code A} ten below it, and {@code T} joins 0 to 1, 1 to 2, 2 to 0 and 3 to itself.
 */
class CypherMatchAroundCallTest extends TestHelper {
  @Override
  protected void beginTest() {
    createGraph(database);
  }

  private static void createGraph(final Database database) {
    for (final String type : new String[] { "A", "B" }) {
      database.command("sql", "CREATE VERTEX TYPE " + type);
      database.command("sql", "CREATE PROPERTY " + type + ".id INTEGER");
      database.command("sql", "CREATE INDEX ON " + type + " (id) NOTUNIQUE");
    }
    for (final String type : new String[] { "R", "S", "T" })
      database.command("sql", "CREATE EDGE TYPE " + type);
    database.transaction(() -> {
      run(database, "UNWIND range(0, 7) AS i CREATE (:A {id: i, v: i % 3})");
      run(database, "UNWIND range(10, 17) AS i CREATE (:B {id: i, v: i % 3})");
    });
    database.transaction(() -> {
      run(database, "MATCH (a:A) MATCH (b:B {id: a.id + 10}) CREATE (a)-[:R {w: a.id}]->(b)");
      run(database, "MATCH (a:A) MATCH (b:B {id: 10}) CREATE (a)-[:R {w: 100 + a.id}]->(b)");
      run(database, "MATCH (b:B) WHERE b.id < 14 MATCH (a:A {id: b.id - 10}) CREATE (b)-[:S {w: b.id}]->(a)");
      run(database, "UNWIND [[0, 1], [1, 2], [2, 0], [3, 3]] AS t MATCH (a:A {id: t[0]}), (b:A {id: t[1]}) CREATE (a)-[:T {w: t[0]}]->(b)");
    });
  }

  private static void run(final Database database, final String command) {
    try (final ResultSet rows = database.command("opencypher", command)) {
      while (rows.hasNext())
        rows.next();
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "MATCH (a:A)-[:R]->(b:B {id: 10}) CALL db.labels() YIELD label RETURN a, label",
      "MATCH (a:A)-[r:R]->(b) CALL db.labels() YIELD label WHERE label = labels(b)[0] RETURN a, r, b, label",
      "MATCH (a:A {id: 0}) CALL algo.bfs(a, 'R', 'OUT', 1) YIELD node RETURN a, node",
      "MATCH (a:A {id: 0}) CALL path.subgraphNodes(a, {relationshipFilter: 'R>', maxLevel: 1}) YIELD node AS b MATCH (b)-[:S]->(c) RETURN a, b, c",
      "MATCH (a:A) CALL path.subgraphNodes(a, {relationshipFilter: 'R>', maxLevel: 1}) YIELD node MATCH (c:A)-[:R]->(node) RETURN a, node, c",
      "MATCH (a:A) CALL algo.bfs(a, 'R', 'OUT', 1) YIELD node MATCH (c:A)-[:T]->(d) RETURN a, node, c, d",
      "MATCH (a:A) CALL algo.bfs(a, 'T', 'OUT', 1) YIELD node, depth MATCH (n:A {id: depth}) RETURN a, node, n",
      "MATCH (a:A) CALL path.subgraphNodes(a, {relationshipFilter: 'R>', maxLevel: 1}) YIELD * MATCH (node)-[:S]->(c) RETURN a, c",
      "MATCH (a:A) OPTIONAL CALL algo.bfs(a, 'S', 'OUT', 1) YIELD node MATCH (a)-[:R]->(b) RETURN a, node, b",
      "MATCH (a:A) OPTIONAL CALL path.subgraphNodes(a, {relationshipFilter: 'S>', maxLevel: 1}) YIELD node MATCH (node)-[:R]->(b) RETURN a, node, b",
      "MATCH (a:A) OPTIONAL CALL path.subgraphNodes(a, {relationshipFilter: 'S>', maxLevel: 1}) YIELD node OPTIONAL MATCH (node)-[:R]->(b) RETURN a, node, b",
      "CALL db.labels() YIELD label MATCH (n) WHERE labels(n)[0] = label RETURN label, n",
      "CALL db.labels() YIELD label MATCH (a:A)-[:R]->(b:B {id: 10}) RETURN label, a, b",
      "CALL db.labels() YIELD label WITH label ORDER BY label LIMIT 1 MATCH (n:A) RETURN label, n",
      // the procedure leaves its columns on the row without a YIELD too
      "MATCH (a:A) CALL db.labels() MATCH (a)-[:R]->(b) RETURN a, b",
      // the algo procedures yield the ID of a node, which a pattern does not take for one
      "MATCH (a:A) CALL algo.bfs(a, 'R', 'OUT', 1) YIELD node MATCH (node)-[:S]->(c) RETURN a, c",
      // a string where the pattern has a node
      "CALL db.labels() YIELD label MATCH (label)-[:R]->(b) RETURN b",
      "MATCH (a:A) CALL algo.bfs(a, 'R', 'OUT', 1) YIELD node RETURN count(*) AS n",
      "MATCH (a:A)-[:R]->(b) CALL algo.bfs(b, 'S', 'OUT', 1) YIELD node RETURN a.v AS v, count(node) AS n ORDER BY v",
      "MATCH (a:A)-[:R]->(b) CALL algo.bfs(b, 'S', 'OUT', 1) YIELD node RETURN a, node ORDER BY a.id, b.id, node.id LIMIT 3" })
  void aProcedure(final String query) {
    assertPlannedAlike(query);
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "MATCH (a:A)-[:R]->(b:B {id: 10}) CALL (a) { RETURN a.v AS v } RETURN a, b, v",
      "MATCH (a:A) CALL { WITH a MATCH (a)-[:R]->(b) RETURN b } RETURN a, b",
      "MATCH (a:A) CALL (a) { MATCH (a)-[:R]->(b) RETURN b } MATCH (b)-[:S]->(c) RETURN a, b, c",
      "MATCH (a:A) CALL (a) { MATCH (a)-[:R]->(b) RETURN count(b) AS n } MATCH (a)-[:T]->(c) RETURN a, n, c",
      "MATCH (a:A) CALL (a) { MATCH (a)-[r:R]->() RETURN r } MATCH (x)-[r]->(y) RETURN a, r, x, y",
      "MATCH (a:A) CALL (a) { MATCH p = (a)-[:T]->() RETURN p } MATCH (b:B {id: 10 + length(p)}) RETURN a, p, b",
      "MATCH (a:A) CALL (*) { RETURN a.id + 10 AS i } MATCH (b:B {id: i}) RETURN a, b",
      "MATCH (a:A) CALL (a) { RETURN a.id AS i } MATCH (b:B) WHERE b.id = i + 10 OR b.v = a.v RETURN a, b",
      "CALL { MATCH (a:A) WHERE a.id < 3 RETURN a } MATCH (a)-[:R]->(b) RETURN a, b",
      "CALL { UNWIND [1, 2, 1, null] AS i RETURN i } MATCH (a:A {id: i})-[:R]->(b) RETURN i, a, b",
      "CALL { UNWIND [1, 2, 1, null] AS i RETURN i } OPTIONAL MATCH (a:A {id: i})-[:T]->(b) RETURN i, a, b",
      "CALL { RETURN 1 AS one } MATCH (a:A)-[:R]->(b)-[:S]->(c) RETURN a, b, c",
      "CALL { RETURN 1 AS one } MATCH p = (a:A)-[:R]->(b)-[:S]->(c) RETURN p",
      // no row, and a row of nulls
      "CALL { UNWIND [] AS i RETURN i } MATCH (a:A) RETURN i, a",
      "MATCH (a:A) OPTIONAL CALL (a) { MATCH (a)-[:T]->(c) RETURN c } MATCH (a)-[:R]->(b) RETURN a, b, c",
      "MATCH (a:A) OPTIONAL CALL (a) { MATCH (a)-[:T]->(c) RETURN c } MATCH (c)-[:R]->(b) RETURN a, b, c",
      // the names a RETURN * hands out
      "MATCH (a:A) CALL (a) { MATCH (a)-[:R]->(b) RETURN * } MATCH (b)-[:S]->(c) RETURN a, b, c",
      "MATCH (a:A) CALL { WITH a MATCH (a)-[:R]->(b) WITH a, b.id AS i RETURN * } MATCH (b:B {id: i})-[:S]->(c) RETURN a, i, b, c",
      "MATCH (a:A) CALL (a) { CALL (a) { MATCH (a)-[:R]->(b) RETURN * } RETURN * } MATCH (b)-[:S]->(c) RETURN a, b, c",
      "MATCH (a:A) CALL (a) { CALL path.subgraphNodes(a, {relationshipFilter: 'R>', maxLevel: 1}) YIELD * RETURN * } MATCH (node)-[:S]->(c) RETURN a, node, c",
      "CALL { MATCH (a:A)-[r:R]->(b) RETURN * } MATCH (c)-[r:R]->(d) RETURN a, b, c, d",
      "OPTIONAL CALL { MATCH (a:A)-[r:R {w: 999}]->(b) RETURN * } MATCH (c)-[r:R]->(d) RETURN a, c, d",
      // the branches of a UNION
      "MATCH (a:A) CALL (a) { MATCH (a)-[:R]->(b) RETURN b UNION MATCH (a)-[:T]->(b) RETURN b } MATCH (b)-[:R|S]->(c) RETURN a, b, c",
      "CALL { MATCH (n:A) RETURN n UNION ALL MATCH (n:B) RETURN n } MATCH (n)-[:R|S]->(c) RETURN n, c",
      "MATCH (a:A) CALL (a) { MATCH (a)-[:R]->(b) RETURN * UNION MATCH (a)-[:T]->(b) RETURN * } MATCH (b)-[:R|S]->(c) RETURN a, b, c",
      // a name the body binds and keeps to itself is free after it
      "MATCH (a:A) CALL (a) { MATCH (a)-[:R]->(b) RETURN count(b) AS n } MATCH (b:B)-[:S]->(a) RETURN a, b, n",
      "MATCH (a:A) CALL (a) { MATCH (a)-[:R]->(b) RETURN b AS x } WITH x MATCH (b:B)-[:S]->(a) RETURN x, a, b",
      // the rest of the statement
      "MATCH (a:A) CALL (a) { RETURN a.v AS v } MATCH (a)-[:R]->(b) RETURN v, count(b) AS n ORDER BY v",
      "MATCH (a:A) CALL (a) { RETURN a.v AS v } MATCH (a)-[:R]->(b) RETURN a, b, v ORDER BY a.id, b.id LIMIT 5",
      "MATCH (a:A) CALL (a) { RETURN a.v AS v } MATCH (a)-[:R]->(b) RETURN *",
      "MATCH (a:A) CALL (a) { RETURN a.v AS v } MATCH (a)-[:R]->(b) RETURN a LIMIT 3",
      "MATCH (a:A)-[:T]->(b) MATCH (b)-[:R]->(c) CALL (c) { MATCH (c)-[:S]->(d) RETURN d } RETURN a, b, c, d",
      "UNWIND [1, 2] AS i MATCH (a:A {id: i}) CALL (a) { MATCH (a)-[:R]->(b) RETURN b } RETURN i, a, b",
      "MATCH (a:A) WHERE EXISTS { CALL { RETURN 10 AS i } MATCH (a)-[:R]->(:B {id: i}) } RETURN a",
      "MATCH (a:A) RETURN a.id AS i, COUNT { MATCH (a)-[:R]->(b) CALL (b) { RETURN b.v AS v } RETURN v } AS n",
      "MATCH (a:A) CALL (a) { RETURN 1 AS x } RETURN a UNION MATCH (a:B) CALL (a) { RETURN 1 AS x } RETURN a" })
  void aSubquery(final String query) {
    assertPlannedAlike(query);
  }

  /** The columns of a procedure called without a YIELD are on the row a RETURN * hands out, so the MATCH after it reads them. */
  @ParameterizedTest
  @ValueSource(strings = {
      "CALL { MATCH (a:A {id: 0}) %s RETURN * } MATCH (node:B) RETURN node",
      "CALL { MATCH (a:A {id: 0}) %s RETURN * } MATCH (node)-[:S]->(c) RETURN node, c",
      "CALL { MATCH (a:A {id: 0}) %s WITH * RETURN * } MATCH (node:B) RETURN node",
      "CALL { CALL { MATCH (a:A {id: 0}) %s RETURN * } RETURN * } MATCH (node:B) RETURN node",
      "CALL { MATCH (a:A {id: 0}) %s RETURN * UNION MATCH (a:A {id: 1}) %1$s RETURN * } MATCH (node:B) RETURN node" })
  void aSubqueryReturningTheColumnsOfAProcedureWithoutAYield(final String query) {
    final String statement = query.formatted("CALL path.subgraphNodes(a, {relationshipFilter: 'R>', minLevel: 1, maxLevel: 1})");
    assertPlannedAlike(statement);
    final Set<Object> reached = new HashSet<>();
    try (final ResultSet rows = database.query("opencypher", "MATCH (a:A)-[:R]->(b) WHERE a.id IN [0, 1] RETURN b.id AS id")) {
      while (rows.hasNext())
        reached.add(rows.next().getProperty("id"));
    }
    try (final ResultSet rows = database.query("opencypher", statement)) {
      assertThat(rows.hasNext()).as(statement).isTrue();
      while (rows.hasNext())
        assertThat(rows.next().<Vertex>getProperty("node").get("id")).as(statement).isIn(reached);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "MATCH (a:A) CALL (a) { MATCH (a)-[:R]->(b) RETURN b } SET b.n = a.id",
      "MATCH (a:A) CALL (a) { MATCH (a)-[:R]->(b) RETURN count(b) AS n } MATCH (a)-[:T]->(c) SET a.n = n, c.m = n",
      "MATCH (a:A) CALL (a) { RETURN a.id AS i } MATCH (a)-[:R]->(b) CREATE (b)-[:S {w: i}]->(a)",
      "MATCH (a:A) CALL (a) { MATCH (a)-[:T]->(c) RETURN c } MATCH (c)-[:R]->(b) CREATE (:A {id: 100 + b.id}) RETURN count(*) AS n",
      "MATCH (a:A) CALL (a) { RETURN 1 AS one } MATCH (a)-[t:T]->(c) DELETE t",
      "MATCH (a:A) CALL (a) { RETURN 1 AS one } MATCH (a)-[:T]->(c) DETACH DELETE c",
      "MATCH (a:A) CALL path.subgraphNodes(a, {relationshipFilter: 'T>', maxLevel: 1}) YIELD node MATCH (node)-[:R]->(b) SET b.n = a.id % 1",
      "MATCH (a:A {id: 0}) CALL path.subgraphNodes(a, {relationshipFilter: 'T>', maxLevel: 5}) YIELD node MATCH (node)-[:R]->(b) MERGE (node)-[:S]->(b)",
      "MATCH (a:A)-[:R]->(b:B {id: 10}) CALL merge.relationship(a, 'S', {}, {}, b, {}) YIELD rel RETURN count(rel) AS n",
      "CALL { MATCH (a:A) RETURN a } MATCH (a)-[:R]->(b) REMOVE b.v" })
  void aStatementThatWrites(final String query) {
    BothPaths.assertBothPathsWriteAlike(CypherMatchAroundCallTest::createGraph, query, Map.of());
  }

  /** The columns of a function CALL reaches are known when it runs, so a MATCH after its YIELD * keeps the steps. */
  @Test
  void aCallOfUnknownColumns() {
    final Outcome unknown = compare("CALL abs(-1) YIELD * MATCH (a:A)-[:R]->(b) RETURN a, b");
    assertThat(unknown.verdict()).as(unknown.detail()).isEqualTo(Verdict.NOT_OPTIMIZED);
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "MATCH (a:A)-[:R]->(b)-[:S]->(c) CALL (c) { RETURN c.v AS v } RETURN a, v",
      "MATCH (a:A)-[:R]->(b)-[:S]->(c) CALL (b) { RETURN b AS x } RETURN x, c",
      "MATCH (a:A)-[r:R]->(b)-[:S]->(c) CALL (r) { RETURN r.w AS w } RETURN w, c",
      "MATCH (a:A)-[:R]->(b)-[:S]->(c) CALL { WITH b RETURN b.id AS i } RETURN i, c",
      "MATCH (a:A)-[:R]->(b)-[:S]->(c) CALL (*) { RETURN b.id AS i } RETURN i, c",
      "MATCH (a:A)-[:R]->(b)-[:S]->(c) CALL algo.bfs(b, 'S', 'OUT', 1) YIELD node RETURN node, c",
      "MATCH (a:A)-[:R]->(b)-[:S]->(c) CALL db.labels() YIELD label WHERE label = labels(b)[0] RETURN label, c",
      "MATCH (a:A)-[:R]->(b)-[:S]->(c) CALL db.labels() YIELD label RETURN *",
      "CALL { MATCH (a:A) RETURN a } MATCH (a)-[:R]->(b)-[:S]->(c) RETURN a, c" })
  void overAView(final String query) {
    createView("A, B");
    assertPlannedAlike(query);
  }

  private void createView(final String vertexTypes) {
    database.command("sql",
        "CREATE GRAPH ANALYTICAL VIEW v VERTEX TYPES (" + vertexTypes + ") EDGE TYPES (R, S, T) PROPERTIES (id, v) UPDATE MODE OFF");
    assertThat(GraphAnalyticalViewRegistry.get(database, "v").awaitReady(60, TimeUnit.SECONDS)).isTrue();
  }

  /** The WHERE of a SEARCH reads the names of the clauses before it, which the run before has to hand on. */
  @ParameterizedTest
  @ValueSource(strings = {
      "MATCH (a:A)-[:R]->(b)-[:S]->(c) MATCH (d:Doc) SEARCH d IN (VECTOR INDEX `Doc[vector]` FOR [0.0, 1.0] WHERE d.i = b.id LIMIT 3) RETURN a, d",
      "MATCH (a:A)-[:R]->(b)-[:S]->(c) WITH * MATCH (d:Doc) SEARCH d IN (VECTOR INDEX `Doc[vector]` FOR [0.0, 1.0] WHERE d.i > b.v LIMIT 3) RETURN a, c, d",
      // a relationship nothing else reads
      "MATCH (a:A)-[r:R]->(b) MATCH (d:Doc) SEARCH d IN (VECTOR INDEX `Doc[vector]` FOR [0.0, 1.0] WHERE d.i = r.w LIMIT 3) RETURN a, d" })
  void aSearchReadsTheRow(final String query) {
    database.command("sql", "CREATE VERTEX TYPE Doc");
    database.command("sql", "CREATE PROPERTY Doc.vector ARRAY_OF_FLOATS");
    database.command("sql", "CREATE INDEX ON Doc (vector) LSM_VECTOR METADATA { \"dimensions\": 2, \"similarity\": \"EUCLIDEAN\" }");
    database.transaction(() -> {
      for (int i = 0; i < 20; i++)
        database.newVertex("Doc").set("i", i, "vector", new float[] { i, 1f }).save();
    });
    try (final ResultSet rows = database.query("opencypher", query)) {
      assertThat(rows.hasNext()).as(query).isTrue();
    }
    assertPlannedAlike(query);
    createView("A, B, Doc");
    assertPlannedAlike(query);
  }

  /** The patterns before and after the CALL start from the end an index finds. */
  @Test
  void bothSidesOfTheCallUseAnIndex() {
    try (final ResultSet rows = database.query("opencypher",
        "EXPLAIN MATCH (a:A)-[:R]->(b:B {id: 10}) CALL (a) { RETURN a.id AS i } MATCH (c)-[:R]->(d:B {id: i}) RETURN c")) {
      final String plan = rows.getExecutionPlan().orElseThrow().prettyPrint(0, 2);
      assertThat(plan).contains("OPTIMIZED MATCH (physical operators, clause 0)", "OPTIMIZED MATCH (physical operators, clause 2)");
      assertThat(plan).contains("NodeIndexSeek(b:B) [index=B[id], id=10", "IndexNestedLoopJoin(d:B) [index=B[id], id=i]");
    }
  }

  /** The branches of a UNION may leave different names on the row: a procedure called without a YIELD in one of them. */
  @ParameterizedTest
  @ValueSource(strings = {
      "CALL { MATCH (a:A {id: 0}) %s RETURN * UNION MATCH (a:A {id: 1}) RETURN * } MATCH (node:B) RETURN a, node",
      "CALL { MATCH (a:A {id: 1}) RETURN * UNION MATCH (a:A {id: 0}) %s RETURN * } MATCH (node:B) RETURN a, node",
      "CALL { MATCH (a:A {id: 1}) RETURN a UNION ALL MATCH (a:A {id: 0}) %s RETURN * } MATCH (node:B) RETURN a, node",
      "CALL { MATCH (a:A {id: 99}) %s RETURN * UNION MATCH (a:A {id: 1}) RETURN * } MATCH (node:B) RETURN a, node",
      "CALL { CALL { MATCH (a:A {id: 0}) %s RETURN * UNION MATCH (a:A {id: 1}) RETURN * } RETURN * } MATCH (node:B) RETURN a, node" })
  void aUnionWhoseBranchesLeaveDifferentNames(final String query) {
    final String statement = query.formatted("CALL path.subgraphNodes(a, {relationshipFilter: 'R>', minLevel: 1, maxLevel: 1})");
    final Outcome outcome = compare(statement);
    assertThat(outcome.verdict()).as("%s: %s", statement, outcome.detail()).isIn(Verdict.AGREE, Verdict.NOT_OPTIMIZED);
    // The row of the branch without the procedure is matched with each of the 8 nodes B
    try (final ResultSet rows = database.query("opencypher", statement)) {
      assertThat(rows.stream().filter(row -> row.<Vertex>getProperty("a").getInteger("id") == 1)).as(statement).hasSize(8);
    }
  }

  /** An OPTIONAL CALL without a row leaves the columns of its body null, and no output of a procedure called without a YIELD. */
  @ParameterizedTest
  @ValueSource(strings = {
      "CALL { OPTIONAL CALL { MATCH (a:A {id: 99}) %s RETURN * } RETURN * } MATCH (node:B) RETURN node",
      "OPTIONAL CALL { MATCH (a:A {id: 99}) %s RETURN * } MATCH (node:B) RETURN node",
      "OPTIONAL CALL { MATCH (a:A {id: 99}) %s WITH * RETURN * } MATCH (node:B) RETURN node",
      "MATCH (x:A {id: 0}) OPTIONAL CALL (x) { MATCH (a:A {id: 99}) %s RETURN * } MATCH (node:B) RETURN node" })
  void anOptionalCallWithoutARow(final String query) {
    final String statement = query.formatted("CALL path.subgraphNodes(a, {relationshipFilter: 'R>', minLevel: 1, maxLevel: 1})");
    final Outcome outcome = compare(statement);
    assertThat(outcome.verdict()).as("%s: %s", statement, outcome.detail()).isIn(Verdict.AGREE, Verdict.NOT_OPTIMIZED);
    try (final ResultSet rows = database.query("opencypher", statement)) {
      assertThat(rows.stream()).as(statement).hasSize(8);
    }
  }

  /** The same for the procedure itself, whose outputs are null then: a null matches no node. */
  @ParameterizedTest
  @ValueSource(strings = {
      "MATCH (a:A) OPTIONAL CALL path.subgraphNodes(a, {relationshipFilter: 'S>', minLevel: 1, maxLevel: 1}) MATCH (node:B) RETURN a, node",
      "MATCH (a:A) OPTIONAL CALL path.subgraphNodes(a, {relationshipFilter: 'S>', minLevel: 1, maxLevel: 1}) YIELD * MATCH (node:B) RETURN a, node" })
  void anOptionalProcedureWithoutARow(final String query) {
    final Outcome outcome = compare(query);
    assertThat(outcome.verdict()).as("%s: %s", query, outcome.detail()).isIn(Verdict.AGREE, Verdict.NOT_OPTIMIZED);
    try (final ResultSet rows = database.query("opencypher", query)) {
      assertThat(rows.stream()).as(query).isEmpty();
    }
  }

  /** A procedure may answer {@code null} for its outputs instead of an empty list: it has none, and leaves nothing on the row. */
  @ParameterizedTest
  @ValueSource(strings = {
      "CALL { UNWIND [1, 2] AS x CALL probe15593.count() RETURN * } MATCH (a:A {id: x}) RETURN x, a",
      "CALL { MATCH (a:A) CALL probe15593.count() RETURN * } MATCH (a)-[:R]->(b) RETURN a, b",
      "UNWIND [1, 2] AS x CALL probe15593.count() MATCH (a:A {id: x}) RETURN x, a" })
  void aProcedureWithoutOutputs(final String query) {
    for (final List<String> outputs : Arrays.asList(List.<String>of(), null)) {
      final CountingProcedure procedure = new CountingProcedure(outputs);
      CypherProcedureRegistry.registerOrReplace(procedure);
      try {
        final Outcome outcome = compare(query);
        assertThat(outcome.verdict()).as("%s: %s", query, outcome.detail()).isIn(Verdict.AGREE, Verdict.NOT_OPTIMIZED);
        try (final ResultSet rows = database.query("opencypher", query)) {
          assertThat(rows.stream()).as(query).isNotEmpty();
        }
        assertThat(procedure.calls).isPositive();
      } finally {
        CypherProcedureRegistry.unregister(CountingProcedure.NAME);
      }
    }
  }

  /** A LIMIT stops the CALL as early as it does on the steps: a procedure may be slow. */
  @ParameterizedTest
  @ValueSource(strings = {
      "UNWIND range(1, 20000) AS i MATCH (a:A {id: i % 8}) CALL probe15593.count() YIELD n RETURN a, n LIMIT 1",
      "UNWIND range(1, 20000) AS i MATCH (a:A {id: i % 8}) CALL probe15593.count() YIELD n MATCH (a)-[:R]->(b) RETURN b, n LIMIT 1",
      "UNWIND range(1, 20000) AS i CALL probe15593.count() YIELD n MATCH (a:A {id: i % 8})-[:R]->(b) RETURN b, n LIMIT 1",
      "UNWIND range(1, 20000) AS i CALL probe15593.count() YIELD n MATCH (a:A)-[:R]->(b:B {id: 10}) RETURN b, n LIMIT 1",
      "UNWIND range(1, 20000) AS i CALL (i) { CALL probe15593.count() YIELD n RETURN n } MATCH (a:A)-[:R]->(b) RETURN b, n LIMIT 1" })
  void aLimitStopsTheCall(final String query) {
    final CountingProcedure procedure = new CountingProcedure(List.of("n"));
    CypherProcedureRegistry.registerOrReplace(procedure);
    try {
      try (final ResultSet rows = LegacySteps.query(database, query)) {
        assertThat(rows.stream()).hasSize(1);
      }
      final int onTheSteps = procedure.calls;
      procedure.calls = 0;
      try (final ResultSet rows = database.query("opencypher", query)) {
        assertThat(rows.stream()).hasSize(1);
      }
      assertThat(onTheSteps).isPositive();
      assertThat(procedure.calls).isPositive().isLessThanOrEqualTo(onTheSteps);
    } finally {
      CypherProcedureRegistry.unregister(CountingProcedure.NAME);
    }
  }

  private Outcome compare(final String query) {
    return BothPaths.compare((DatabaseInternal) database, query, Map.of());
  }

  private void assertPlannedAlike(final String query) {
    final Outcome outcome = compare(query);
    assertThat(outcome.verdict()).as("%s: %s", query, outcome.detail()).isIn(Verdict.AGREE, Verdict.COUNT_ONLY);
  }

  /** Answers the number of its own calls. */
  private static final class CountingProcedure implements CypherProcedure {
    private static final String       NAME = "probe15593.count";
    private final        List<String> outputs;
    private              int          calls;

    private CountingProcedure(final List<String> outputs) {
      this.outputs = outputs;
    }

    @Override
    public String getName() {
      return NAME;
    }

    @Override
    public int getMinArgs() {
      return 0;
    }

    @Override
    public int getMaxArgs() {
      return 0;
    }

    @Override
    public String getDescription() {
      return "Answers the number of its own calls";
    }

    @Override
    public List<String> getYieldFields() {
      return outputs;
    }

    @Override
    public Stream<Result> execute(final Object[] args, final Result inputRow, final CommandContext context) {
      final ResultInternal row = new ResultInternal();
      row.setProperty("n", ++calls);
      return Stream.of(row);
    }
  }
}
