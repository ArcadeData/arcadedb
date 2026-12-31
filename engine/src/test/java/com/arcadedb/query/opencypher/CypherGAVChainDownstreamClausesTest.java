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

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.Document;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.graph.olap.GraphAnalyticalViewRegistry;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.VertexType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * What the clauses after a chain of two or more hops do with its rows when a Graph Analytical View covers the chain. A view is a
 * performance feature: every statement must answer the same rows and leave the same stored graph with the view as without it,
 * whichever clause reads the variables of the chain. A clause that writes must reach the records of the matched nodes.
 * <p>
 * The graph: {@code (3)-[:R]->(4)}, {@code (4)-[:S]->(5)}, {@code (4)-[:S]->(6)}, {@code (5)-[:T]->(0)}, {@code (6)-[:T]->(0)} and
 * {@code (0)-[:R]->(1)-[:R]->(2)}, every node an {@code A} with {@code v = 10 - id}. Stored state is read from the records in a
 * transaction of its own, after the commit of the statement.
 */
class CypherGAVChainDownstreamClausesTest {
  private static final String   DB_PATH = "./target/databases/cypher-gav-chain-downstream-clauses";
  /** Placeholder of the two hops most statements start with, which reach nodes 5 and 6 from node 3 through node 4. */
  private static final String   M       = "MATCH (z:A {id: 3})-[:R]->(n)-[:S]->(a)";
  private static final String[] EDGES   = { "3 R 4", "4 S 5", "4 S 6", "5 T 0", "6 T 0", "0 R 1", "1 R 2" };

  private Database database;

  /** What a run answered and what it left in the database. */
  private record Outcome(List<String> rows, List<String> stored) {
  }

  @AfterEach
  void tearDown() {
    if (database != null && database.isOpen())
      database.drop();
  }

  @ParameterizedTest
  @ValueSource(strings = {
      // SET and REMOVE, of properties and labels, of every node of the chain
      "$M SET a.v = 777",
      "$M SET a.v = a.v + 1",
      "$M SET a['v'] = 777",
      "$M SET a += {v: 777}",
      "$M SET a = {id: 100 + a.id}",
      "$M SET a:L",
      "$M SET n.v = 777",
      "$M SET z.v = 777",
      "$M SET a.v = n.v + z.v",
      "$M SET n.v = 777 SET a.v = 778",
      "$M SET z.v = 1, n.v = 2, a.v = 3",
      "$M SET (CASE WHEN a.id = 5 THEN a ELSE n END).v = 777",
      "$M REMOVE a.v",
      "$M REMOVE a:A",
      // a clause that answers the rows of the write
      "$M SET a.v = 777 RETURN count(*) AS c",
      "$M SET a.v = 777 RETURN z.id AS i",
      "$M SET a.v = 777 RETURN a.v AS v",
      "$M SET a.v = 777 RETURN *",
      "$M SET a.v = 777 RETURN a.v AS v ORDER BY a.id DESC LIMIT 1",
      "$M SET a.v = 777 WITH a RETURN a.id AS i, a.v AS v",
      "$M SET a += {v: 777} RETURN a.v AS v",
      "$M SET a:L RETURN a.id AS i",
      "$M REMOVE a.v RETURN a.id AS i, a.v AS v",
      "$M WHERE a.v > 0 SET a.v = 777",
      "$M WHERE a.v > 4 SET a.v = 777 RETURN a.v AS v",
      // DELETE
      "$M DETACH DELETE a",
      "$M DETACH DELETE a RETURN count(*) AS c",
      "$M DETACH DELETE a RETURN a",
      "$M DETACH DELETE n",
      // CREATE and MERGE, linking the matched nodes or reading them
      "$M CREATE (a)-[:X]->(:L {id: 1})",
      "$M CREATE (a)-[:X]->(:L {id: 1}) RETURN a.id AS i",
      "$M CREATE (:L {id: a.id})",
      "$M CREATE (z)-[:X]->(a)",
      "$M CREATE (z)-[:X {w: n.v}]->(a)",
      "$M CREATE (l:L {id: a.id}) SET a.v = 777",
      "$M MERGE (a)-[:X]->(z)",
      "$M MERGE (a)-[:X]->(z) RETURN a.id AS i",
      "$M MERGE (l:L {id: a.id})",
      "$M MERGE (l:L {id: 1}) ON CREATE SET l.v = a.id * 0 ON MATCH SET a.v = 777",
      // the write in a nested scope, or behind a clause that hands the rows on
      "$M FOREACH (x IN [1] | SET a.v = 777)",
      "$M FOREACH (x IN [a, n] | SET x.v = 777)",
      "$M CALL { WITH a SET a.v = 777 }",
      "$M CALL (a) { SET a.v = 777 }",
      "$M WITH a SET a.v = 777",
      "$M WITH a DETACH DELETE a",
      "$M UNWIND [1] AS q SET a.v = 777",
      "UNWIND [1] AS q $M SET a.v = 777",
      "$M WITH DISTINCT * SET a.v = 777",
      // the chain in a body that only reads, the write around it
      "CALL { $M RETURN a } SET a.v = 777",
      "UNWIND COLLECT { $M RETURN a } AS a SET a.v = 777",
      // a procedure that writes
      "$M CALL apoc.merge.relationship(a, 'X', {w: 1}, {}, z) YIELD rel RETURN rel.w AS w",
      // other spellings of the chain
      "MATCH (z:A {id: 3})-[:R]->(n) MATCH (n)-[:S]->(a) SET a.v = 777",
      "MATCH (z:A {id: 3})-[:R]->(n)-[s:S]->(a) SET a.v = 777",
      "MATCH (z:A {id: 3})-[:R]->(n)-[s:S]->(a) SET s.w = 1",
      "MATCH (z:A)-[:R]->(n:A)-[:S]->(a:A) SET a.v = 777",
      "MATCH (z:A)-[:R]->(n)-[:R]->(a) SET n.v = 777",
      "MATCH (z:A {id: 3})-[:R]->()-[:S]->(a) SET a.v = 777",
      // both directions, from either end
      "MATCH (a)<-[:S]-(n)<-[:R]-(z:A {id: 3}) SET a.v = 777",
      "MATCH (a:A {id: 5})<-[:S]-(n)<-[:R]-(z) SET z.v = 777, n.v = 778",
      "MATCH (a:A {id: 5})<-[:S]-(n)<-[:R]-(z) CREATE (z)-[:X]->(a)",
      "MATCH (z:A {id: 3})-[:R]-(n)-[:S]-(a) SET a.v = 777",
      // three hops
      "$M-[:T]->(e) SET e.v = 777",
      "$M-[:T]->(e) SET z.v = 1, n.v = 2, a.v = 3, e.v = 4",
      "$M-[:T]->(e) CREATE (e)-[:X]->(z)",
      "$M-[:T]->(e) DETACH DELETE a",
      "$M-[:T]->(e) SET a.v = 777 RETURN a.v AS v, e.id AS i" })
  void writeAfterAChainStoresTheSameWithAndWithoutAView(final String statement) {
    final Outcome records = run(false, 1, statement, Map.of());
    assertThat(records.stored()).as("the statement writes").isNotEqualTo(initialState());
    assertThat(run(true, 1, statement, Map.of())).isEqualTo(records);
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "$M SET a.v = $p",
      "$M SET a += $m RETURN a.v AS v",
      "$M WHERE a.id = $i SET a.v = a.v + $p",
      "MATCH (z:A {id: $s})-[:R]->(n)-[:S]->(a) SET a.v = a.v + $p RETURN a.v AS v",
      "MATCH (z:A {id: $s})-[:R]->(n)-[:S]->(a) CREATE (a)-[:X {w: $p}]->(z)" })
  void repeatedStatementWithParametersWritesOnEveryExecution(final String statement) {
    final Map<String, Object> parameters = Map.of("p", 100, "m", Map.of("v", 100), "i", 5, "s", 3);
    for (int executions = 1; executions <= 3; executions++) {
      final Outcome records = run(false, executions, statement, parameters);
      assertThat(records.stored()).as("the statement writes").isNotEqualTo(initialState());
      assertThat(run(true, executions, statement, parameters)).as("%d executions", executions).isEqualTo(records);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "$M LOAD CSV FROM $url AS line SET a.v = a.v + toInteger(line[0])",
      "$M LOAD CSV FROM $url AS line CREATE (a)-[:X {w: toInteger(line[0])}]->(z)",
      "$M LOAD CSV FROM $url AS line RETURN a.v + toInteger(line[0]) AS v" })
  void loadCsvAfterAChainReadsAndWritesTheSameWithAndWithoutAView(final String statement) throws IOException {
    final Path directory = Files.createDirectories(Path.of("./target/test-data/cypher-gav-chain"));
    final Path file = Files.writeString(directory.resolve("values.csv"), "100\n");
    final Map<String, Object> parameters = Map.of("url", file.toAbsolutePath().toUri().toString());
    final Outcome records = run(false, 1, statement, parameters);
    if (statement.contains("RETURN"))
      assertThat(records.rows()).containsExactly("{v=104}", "{v=105}");
    else
      assertThat(records.stored()).as("the statement writes").isNotEqualTo(initialState());
    assertThat(run(true, 1, statement, parameters)).isEqualTo(records);
  }

  @Test
  void setReachesTheRecordsOfTheEndOfTheChain() {
    setUp(true);
    execute("$M SET a.v = 777", Map.of());
    assertThat(stored()).contains("A{id=5, v=777}", "A{id=6, v=777}", "A{id=4, v=6}");
  }

  @Test
  void repeatedIncrementAddsUpOverTheExecutions() {
    setUp(true);
    for (int i = 0; i < 3; i++)
      execute("$M SET a.v = a.v + $p", Map.of("p", 100));
    assertThat(stored()).contains("A{id=5, v=305}", "A{id=6, v=304}");
  }

  /** The second execution finds the transaction holding changes the view does not have yet. */
  @Test
  void repeatedIncrementAddsUpWithinOneTransaction() {
    setUp(true);
    database.transaction(() -> {
      for (int i = 0; i < 3; i++)
        database.command("opencypher", M + " SET a.v = a.v + 100").close();
    });
    assertThat(stored()).contains("A{id=5, v=305}", "A{id=6, v=304}");
  }

  @Test
  void createLinksTheMatchedNodesAndAddsNone() {
    setUp(true);
    execute("$M CREATE (z)-[:X]->(a)", Map.of());
    assertThat(stored()).contains("A{id=3, v=7} -X{}-> A{id=5, v=5}", "A{id=3, v=7} -X{}-> A{id=6, v=4}");
    assertThat(database.countType("A", true)).isEqualTo(7);
    assertThat(database.countType("Vertex", true)).as("nodes without a label").isZero();
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "$M UNWIND [a.v] AS q RETURN q",
      "$M UNWIND range(1, a.v) AS q RETURN count(q) AS c",
      "$M UNWIND [n, a] AS q RETURN q.id AS i",
      "$M UNWIND [1, 2] AS q RETURN q, a.id AS i",
      "$M-[:T]->(e) UNWIND [a.v, e.v] AS q RETURN q",
      "$M RETURN n.id AS i ORDER BY a.v",
      "$M RETURN a.id AS i ORDER BY a.v",
      "$M RETURN a.id AS i ORDER BY a.v DESC SKIP 1 LIMIT 1",
      "$M RETURN a.id AS i ORDER BY i DESC",
      "MATCH (z:A)-[:R]->(n)-[:S|R]->(a) RETURN n.id AS i ORDER BY a.v",
      "MATCH (z:A)-[:R]->(n)-[:S|R]->(a) RETURN n.id AS i ORDER BY a.v DESC",
      "MATCH (z:A)-[:R]->(n)-[:S|R]->(a) WITH n ORDER BY a.v DESC LIMIT 1 RETURN n.id AS i",
      "$M RETURN *",
      "$M RETURN count(*) AS c",
      "$M RETURN n, count(*) AS c",
      "$M RETURN collect(a.v) AS vs, max(z.v) AS m",
      "$M RETURN a {.id, .v} AS p",
      "$M WITH * RETURN a.v AS v, z.id AS i",
      // clauses that compare or count whole rows: a node nobody names still tells two rows apart
      "$M WITH DISTINCT * RETURN count(*) AS c",
      "$M WITH DISTINCT * RETURN z.id AS i",
      "$M WITH DISTINCT * SKIP 1 RETURN count(*) AS c",
      "$M WITH DISTINCT * LIMIT 2 RETURN count(*) AS c",
      "$M WITH DISTINCT *, 1 AS one RETURN count(*) AS c",
      "$M WITH DISTINCT * WHERE z.id = 3 RETURN count(*) AS c",
      "$M WITH * WITH DISTINCT * RETURN count(*) AS c",
      "$M-[:T]->(e) WITH DISTINCT * RETURN e.id AS i",
      "MATCH (z:A)-[:R|S|T]->(n)-[:R|S|T]->(a) WITH DISTINCT * RETURN count(*) AS c",
      "UNWIND [1, 1, 2] AS u $M WITH DISTINCT * RETURN count(*) AS c",
      "$M WITH DISTINCT * MATCH (z)-[:R]->(m) RETURN count(*) AS c",
      "$M WITH DISTINCT z RETURN count(*) AS c",
      "$M WITH DISTINCT z, a RETURN count(*) AS c",
      "$M WITH *, count(*) AS c RETURN c",
      "$M WITH *, count(*) AS c RETURN z.id AS i, c",
      "$M WITH * RETURN count(*) AS c",
      "$M WITH * RETURN z.id AS i, count(*) AS c",
      "$M RETURN DISTINCT *",
      "$M RETURN DISTINCT z.id AS i",
      "$M RETURN *, count(*) AS c",
      "$M RETURN count(DISTINCT a) AS c, count(DISTINCT z) AS d",
      "$M RETURN size(collect(DISTINCT a.v)) AS c, size(collect(DISTINCT z)) AS d, count(*) AS e",
      "$M WITH collect(DISTINCT z.id) AS zs, count(*) AS c RETURN zs, c",
      "$M RETURN * UNION $M RETURN *",
      "$M RETURN z.id AS i UNION $M RETURN z.id AS i",
      "CALL { $M RETURN z, a UNION $M RETURN z, a } RETURN count(*) AS c",
      "CALL { $M RETURN DISTINCT * } RETURN count(*) AS c",
      "CALL { $M WITH DISTINCT * RETURN z.id AS i } RETURN count(*) AS c",
      "$M WITH a, n.v AS w WHERE w > a.v RETURN w",
      "$M RETURN [x IN [a.v] WHERE x > n.v - 100 | x + z.v] AS l",
      "$M RETURN [(a)-[:T]->(b) | b.v] AS l",
      "$M RETURN EXISTS { MATCH (a)-[:T]->(b) WHERE b.v > n.v } AS e",
      "$M RETURN COUNT { MATCH (a)-[:T]->(b) } AS e",
      "$M RETURN COLLECT { MATCH (a)-[:T]->(b) RETURN b.v + n.v } AS e",
      "$M WHERE EXISTS { MATCH (a)-[:T]->(b) WHERE b.v > n.v } RETURN z.id AS i",
      "$M WHERE (a)-[:T]->() RETURN z.id AS i",
      "$M WHERE EXISTS { CALL { WITH a MATCH (a)-[:T]->(b) RETURN b } RETURN b } RETURN z.id AS i",
      "$M WHERE COUNT { MATCH (a) CALL { WITH a MATCH (a)-[:T]->(b) RETURN b } RETURN b } = 1 RETURN z.id AS i",
      "MATCH (z:A {id: 3})-[:R]->(n)-[:S]->(a {id: COUNT { UNWIND [1, 2, 3, 4, 5] AS q CALL { WITH n RETURN n AS m } RETURN q }}) "
          + "RETURN z.id AS i",
      "$M CALL { WITH a RETURN a.v AS q } RETURN q",
      "$M CALL (a) { RETURN a.v AS q } RETURN q",
      "$M CALL (*) { RETURN a.v AS q } RETURN q",
      "$M MATCH (a)-[:T]->(e) RETURN a.v AS v, e.v AS w",
      "$M OPTIONAL MATCH (a)-[:R]->(e) RETURN a.v AS v, e.v AS w",
      "MATCH p = (z:A {id: 3})-[:R]->(n)-[:S]->(a) RETURN [x IN nodes(p) | x.v] AS vs",
      "$M RETURN a.v AS v UNION ALL $M RETURN n.v AS v ",
      "$M UNWIND [a.v] AS v RETURN v UNION $M RETURN z.v AS v",
      // names only a parser tells apart from the rest of the text
      "MATCH (`the z`:A {id: 3})-[:R]->(n)-[:S]->(`the a`) RETURN `the a`.v AS v",
      "MATCH (z:A {id: 3})-[:R]->(n)-[:S]->(\u00e4) RETURN \u00e4.v AS v",
      "MATCH (z:A {id: 3})-[:R]->(n)-[:S]->(a) RETURN any(x IN [1] WHERE x < a.v) AS v",
      "$M RETURN CASE WHEN a.v > 4 THEN n.v ELSE z.v END AS v" })
  void readAfterAChainAnswersTheSameWithAndWithoutAView(final String statement) {
    final Outcome records = run(false, 1, statement, Map.of());
    assertThat(records.rows()).isNotEmpty();
    assertThat(run(true, 1, statement, Map.of())).isEqualTo(records);
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "$M RETURN a.v AS v",
      "$M RETURN count(*) AS c",
      "$M RETURN a.v AS v ORDER BY n.v",
      "$M WHERE a.v > 4 RETURN z.id AS i",
      "$M UNWIND [a.v] AS q RETURN q",
      "$M WITH a, count(*) AS c RETURN a.id AS i, c",
      "$M-[:T]->(e) RETURN e.id AS i, count(*) AS c",
      "MATCH (a)<-[:S]-(n)<-[:R]-(z:A {id: 3}) RETURN a.v AS v" })
  void readOnlyStatementKeepsItsFusedChain(final String statement) {
    setUp(true);
    assertThat(plan(statement)).contains("GAVFusedChain");
  }

  /** The fused chain hands out rows no clause can update: a statement that writes walks the view hop by hop. */
  @Test
  void writingStatementWalksTheViewHopByHop() {
    setUp(true);
    assertThat(plan("$M SET a.v = 777")).contains("GAVExpandAll").doesNotContain("GAVFusedChain");
  }

  /** The chain of a read materializes only the nodes something reads: the star marks the others. */
  @Test
  void readOnlyStatementLeavesTheNodesNobodyReadsUnmaterialized() {
    setUp(true);
    assertThat(plan("$M RETURN a.v AS v")).contains("(n*)").contains("->(a)");
    assertThat(plan("$M RETURN n.v AS v ORDER BY a.v")).contains("->(n)").contains("->(a)");
    assertThat(plan("$M RETURN count(*) AS c")).contains("(n*)").contains("(a*)");
  }

  private Outcome run(final boolean withView, final int executions, final String statement, final Map<String, Object> parameters) {
    setUp(withView);
    List<String> rows = List.of();
    for (int i = 0; i < executions; i++)
      rows = execute(statement, parameters);
    if (!statement.contains("ORDER BY")) {
      rows = new ArrayList<>(rows);
      Collections.sort(rows);
    }
    return new Outcome(rows, stored());
  }

  private List<String> execute(final String statement, final Map<String, Object> parameters) {
    final List<String> rows = new ArrayList<>();
    database.transaction(() -> {
      rows.clear();
      try (final ResultSet rs = database.command("opencypher", statement.replace("$M", M), parameters)) {
        while (rs.hasNext()) {
          final Result row = rs.next();
          final Map<String, String> values = new TreeMap<>();
          for (final String name : row.getPropertyNames())
            values.put(name, render(row.getProperty(name)));
          rows.add(values.toString());
        }
      }
    }, false, 1);
    return rows;
  }

  private String plan(final String statement) {
    try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + statement.replace("$M", M))) {
      return rs.getExecutionPlan().get().prettyPrint(0, 2);
    }
  }

  private List<String> initialState() {
    setUp(false);
    return stored();
  }

  /** Every node and relationship the database holds, read from the records in a new transaction. */
  private List<String> stored() {
    final List<String> all = new ArrayList<>();
    database.transaction(() -> {
      for (final DocumentType type : database.getSchema().getTypes())
        database.iterateType(type.getName(), false).forEachRemaining(record -> {
          if (type instanceof EdgeType) {
            final Edge edge = record.asEdge();
            all.add(render(edge.getOutVertex()) + " -" + render(edge) + "-> " + render(edge.getInVertex()));
          } else
            all.add(render(record.asVertex()));
        });
      for (final DocumentType type : database.getSchema().getTypes())
        if (type instanceof VertexType)
          database.iterateType(type.getName(), false).forEachRemaining(record -> {
            final Vertex vertex = record.asVertex();
            all.add(render(vertex) + " degree " + vertex.countEdges(Vertex.DIRECTION.OUT) + "/" + vertex.countEdges(
                Vertex.DIRECTION.IN));
          });
    });
    Collections.sort(all);
    return all;
  }

  private static String render(final Object value) {
    if (value instanceof Document document)
      return document.getTypeName() + new TreeMap<>(document.propertiesAsMap());
    return String.valueOf(value);
  }

  private void setUp(final boolean withView) {
    tearDown();
    final DatabaseFactory factory = new DatabaseFactory(DB_PATH);
    if (factory.exists())
      factory.open().drop();
    database = factory.create();

    final Schema schema = database.getSchema();
    final VertexType a = schema.createVertexType("A");
    a.createProperty("id", Integer.class);
    a.createProperty("v", Integer.class);
    a.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "id");
    schema.createVertexType("L");
    schema.createVertexType("Vertex");
    for (final String type : new String[] { "R", "S", "T", "X" })
      schema.createEdgeType(type);

    database.transaction(() -> {
      final MutableVertex[] nodes = new MutableVertex[7];
      for (int i = 0; i < nodes.length; i++)
        nodes[i] = database.newVertex("A").set("id", i).set("v", 10 - i).save();
      for (final String edge : EDGES) {
        final String[] parts = edge.split(" ");
        nodes[Integer.parseInt(parts[0])].newEdge(parts[1], nodes[Integer.parseInt(parts[2])]).save();
      }
    });

    if (withView) {
      database.command("sql", "CREATE GRAPH ANALYTICAL VIEW gv VERTEX TYPES (A) EDGE TYPES (R, S, T) PROPERTIES (id, v) "
          + "UPDATE MODE SYNCHRONOUS").close();
      assertThat(GraphAnalyticalViewRegistry.get(database, "gv").awaitReady(60, TimeUnit.SECONDS)).isTrue();
    }
  }
}
