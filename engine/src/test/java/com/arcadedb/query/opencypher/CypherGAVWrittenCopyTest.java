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

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A node bound through a Graph Analytical View reads what the statement wrote through another row, as a node bound from its
 * record does (issue #15816). Every statement must answer the same rows and leave the same stored graph with and without the view.
 * <p>
 * The graph: {@code (0)-[:R]->(1)-[:R]->(2)-[:R]->(3)}, every node an {@code A} with {@code v = 10 - id} and {@code x = id}. The view
 * holds {@code id} and {@code v}, not {@code x}. Stored state is read from the records in a transaction of its own, after the commit.
 *
 * @author robfrank (ro.franchini@gmail.com)
 */
class CypherGAVWrittenCopyTest {
  private static final String DB_PATH = "./target/databases/cypher-gav-written-copy";
  /** Placeholder of the hop most statements start with: node 1 is the source of one row and the target of another. */
  private static final String M       = "MATCH (a:A)-[:R]->(n)";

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
      // the statements of the issue
      "$M SET a.v = 777 RETURN n.id AS i, n.v AS v",
      "$M SET a.v = 777 SET a.w = n.v",
      "$M SET a.v = 777 WITH a, n SET a.w = n.v",
      "$M SET a.v = 777 WITH n CREATE (:L {v: n.v})",
      // the other ways to write a node
      "$M SET a.v = 777, a.w = n.v",
      "$M SET a.v = a.v + n.v RETURN n.id AS i, n.v AS v",
      "$M SET n.v = 777 RETURN a.id AS i, a.v AS v",
      "$M SET a.v = null RETURN n.id AS i, n.v AS v",
      "$M SET a += {v: 777} RETURN n.id AS i, n.v AS v",
      "$M SET a = {id: a.id, w: 1} RETURN n.id AS i, n.v AS v, n.w AS w",
      "$M SET a:L RETURN n.id AS i, labels(n) AS l",
      "$M REMOVE a.v RETURN n.id AS i, n.v AS v",
      "$M REMOVE a.v SET a.w = coalesce(n.v, -1)",
      "$M MERGE (m:A {id: a.id}) ON MATCH SET m.v = 777 RETURN n.id AS i, n.v AS v",
      "$M MERGE (m:A {id: a.id}) ON MATCH SET m.v = 777 SET a.w = n.v",
      "$M FOREACH (q IN [1] | SET a.v = 777) RETURN n.id AS i, n.v AS v",
      "$M FOREACH (q IN [a] | SET q.v = 777) SET a.w = n.v",
      "$M CALL { WITH a SET a.v = 777 } RETURN n.id AS i, n.v AS v",
      "$M CALL (a) { SET a.v = 777 } WITH a, n ORDER BY a.id SET a.w = n.v",
      "$M CALL (a, n) { SET a.v = a.v + n.v RETURN a.v AS q } RETURN q, n.id AS i",
      // what reads the node
      "$M SET a.v = 777 RETURN n",
      "$M SET a.v = 777 RETURN properties(n) AS p",
      "$M SET a.v = 777 RETURN n {.id, .v} AS p",
      "$M SET a.v = 777 WITH n WHERE n.v = 777 RETURN n.id AS i",
      "$M SET a.v = 777 RETURN n.id AS i, n.v AS v ORDER BY n.v DESC, n.id",
      "$M SET a.v = 777 WITH n ORDER BY n.v DESC, n.id LIMIT 1 RETURN n.id AS i",
      "$M SET a.v = 777 RETURN sum(n.v) AS s, max(n.v) AS m",
      "$M SET a.v = 777 RETURN n.v AS v, count(*) AS c",
      "$M SET a.v = 777 WITH n, count(*) AS c RETURN n.v AS v, c",
      "$M SET a.v = 777 WITH DISTINCT n RETURN n.v AS v",
      "$M SET a.v = 777 CREATE (:L {id: n.id, v: n.v})",
      "$M SET a.v = 777 MERGE (:L {v: n.v})",
      "$M SET a.v = 777 WITH a, n CREATE (a)-[:X {w: n.v}]->(n)",
      "$M SET a.v = 777 WITH a, n CALL { WITH n RETURN n.v AS q } RETURN n.id AS i, q",
      // nodes held in a list, a map or a path
      "$M WITH collect(n) AS ns MATCH (b:A) SET b.v = 777 RETURN [m IN ns | m.v] AS vs",
      "$M WITH collect(n) AS ns UNWIND ns AS m SET m.v = m.v + 1 WITH ns LIMIT 1 RETURN [m IN ns | m.v] AS vs",
      "$M SET a.v = 777 RETURN [m IN collect(n) | m.v] AS vs",
      "$M SET a.v = 777 WITH collect(n) AS ns UNWIND ns AS m RETURN m.v AS v",
      "$M WITH a, [n] AS ns SET a.v = 777 RETURN head(ns).v AS v",
      "$M WITH a, [n, [n]] AS ns SET a.v = 777 RETURN head(ns).v AS v, head(last(ns)).v AS w",
      "$M WITH a, {k: n} AS h SET a.v = 777 RETURN h.k.v AS v",
      "$M WITH a, {k: n} AS h REMOVE a.v SET a.w = coalesce(h.k.v, -1)",
      "MATCH p = (a:A)-[:R]->(n) SET a.v = 777 RETURN [m IN nodes(p) | m.v] AS vs",
      "MATCH p = (a:A)-[:R]->(n) SET a.v = 777 SET a.w = last(nodes(p)).v",
      // a property the view does not hold, read before the write as well
      "$M SET a.x = 777 RETURN n.id AS i, n.x AS x",
      "$M WHERE n.x >= 0 SET a.x = 777 SET a.w = n.x",
      // a leading clause, other directions, more hops
      "UNWIND [1, 2] AS q $M SET a.v = a.v + q RETURN q, n.id AS i, n.v AS v",
      "MATCH (a:A)<-[:R]-(n) SET a.v = 777 RETURN n.id AS i, n.v AS v",
      "MATCH (a:A)<-[:R]-(n) SET a.v = 777 SET a.w = n.v",
      "MATCH (a:A)-[:R]-(n) SET a.v = 777 RETURN n.id AS i, n.v AS v",
      "MATCH (a:A)-[:R]->(b)-[:R]->(n) SET a.v = 777 SET b.w = n.v RETURN b.v AS v, n.v AS w",
      "MATCH (a:A)<-[:R]-(b)<-[:R]-(n) SET a.v = 777 RETURN b.v AS v, n.v AS w",
      "MATCH (a:A)-[:R]->(b)-[:R]->(n) REMOVE a.v RETURN b.v AS v, n.v AS w",
      "MATCH (a:A)-[:R*1..2]->(n) SET a.v = 777 RETURN n.id AS i, n.v AS v",
      "MATCH (a:A) OPTIONAL MATCH (a)-[:R]->(n) SET a.v = 777 RETURN n.id AS i, n.v AS v",
      // the written node is the source of a later expansion, and a later expansion reads a written node
      "$M SET a.v = 777 WITH n MATCH (n)-[:R]->(m) RETURN n.v AS v, m.id AS i",
      "$M SET a.v = 777 WITH a MATCH (a)-[:R]->(m) RETURN a.id AS i, m.v AS v",
      "$M SET a.v = 777 WITH a MATCH (a)-[:R]->(m) SET a.w = m.v",
      "$M SET a.v = 777 WITH a MATCH (a)-[:R]->(m) WHERE m.v = 777 RETURN m.id AS i",
      "$M SET a.v = 777 WITH a MATCH (a)-[:R]->(m)-[:R]->(k) RETURN m.v AS v, k.v AS w",
      "$M SET a.v = 777 WITH a RETURN [(a)-[:R]->(m) | m.v] AS vs",
      "$M SET a.v = 777 WITH a, n WHERE EXISTS { (n)-[:R]->(m) WHERE m.v = 777 } RETURN n.id AS i",
      "$M SET a.v = 777 WITH a, n MATCH (a)-[:R]->(n) RETURN n.id AS i, n.v AS v",
      // relationships the statement created or deleted, counted from a node of the view
      "$M CREATE (a)-[:R]->(:L) RETURN n.id AS i, COUNT { (n)-[:R]->() } AS c",
      "$M CREATE (a)-[:R]->(:L) RETURN n.id AS i, COUNT { (n)-[:R]->(:L) } AS c",
      "$M CREATE (a)-[:R]->(:L) RETURN n.id AS i, EXISTS { (n)-[:R]->(:L) } AS e",
      "$M CREATE (n)-[:R]->(a) RETURN n.id AS i, EXISTS { (n)-[:R]->(a) } AS e",
      "$M CREATE (n)-[:R]->(a) WITH a, n WHERE (n)-[:R]->(a) RETURN n.id AS i",
      "$M WHERE n.x >= 0 CREATE (n)-[:R]->(:L) RETURN n.id AS i, COUNT { (n)-[:R]->() } AS c",
      "$M CREATE (a)-[:R]->(:L) WITH n MATCH (n)-[:R]->(m) RETURN n.id AS i, count(m) AS c",
      "$M SET a.v = 777 CREATE (a)-[:R]->(:L) RETURN n.id AS i, COUNT { (n)-[:R]->() } AS c",
      "MATCH (a:A)-[r:R]->(n) DELETE r RETURN n.id AS i, COUNT { (n)-[:R]->() } AS c",
      "$M MATCH (a)-[r:R]->(n) DELETE r RETURN n.id AS i, COUNT { (n)-[:R]->() } AS c",
      "$M MATCH (a)-[r:R]->(n) DELETE r WITH a, n DELETE a",
      "$M MATCH (a)-[r:R]->(n) DELETE r, a, n",
      "$M DETACH DELETE a RETURN COUNT { (n)-[:R]->() } AS c",
      "$M DETACH DELETE a WITH n WHERE EXISTS { (n)-[:R]->() } RETURN count(*) AS c",
      "$M DETACH DELETE n RETURN COUNT { (a)-[:R]->() } AS c",
      // a later clause that matches again
      "$M SET a.v = 777 WITH count(*) AS c MATCH (q:A)-[:R]->(m)-[:R]->(k) RETURN q.v AS v, m.v AS w, k.v AS z",
      "$M SET a.v = 777 WITH count(*) AS c MATCH (q:A) WHERE q.v = 777 RETURN q.id AS i",
      // a write through the same row
      "$M SET n.v = 777 RETURN n.id AS i, n.v AS v" })
  void aNodeOfTheViewReadsWhatAnotherRowWrote(final String statement) {
    final Outcome records = run(false, statement);
    assertThat(records.stored()).as("the statement writes").isNotEqualTo(initialState());
    assertThat(run(true, statement)).isEqualTo(records);
  }

  @Test
  void setIsReadAndStoredThroughTheViewByTheFollowingClauses() {
    setUp(true);
    assertThat(execute("$M SET a.v = 777 SET a.w = n.v RETURN n.id AS i, n.v AS v ORDER BY i"))
        .containsExactly("{i=1, v=777}", "{i=2, v=777}", "{i=3, v=7}");
    assertThat(stored()).contains("A{id=0, v=777, w=777, x=0}", "A{id=1, v=777, w=777, x=1}", "A{id=2, v=777, w=7, x=2}");
  }

  @Test
  void removeIsReadThroughTheView() {
    setUp(true);
    assertThat(execute("$M REMOVE a.v RETURN n.id AS i, n.v AS v ORDER BY i"))
        .containsExactly("{i=1, v=null}", "{i=2, v=null}", "{i=3, v=7}");
  }

  /** A write of an earlier statement of the same transaction. */
  @ParameterizedTest
  @ValueSource(booleans = { false, true })
  void aSecondStatementOfTheTransactionReadsTheWrite(final boolean withView) {
    setUp(withView);
    database.transaction(() -> {
      database.command("opencypher", M + " SET a.v = 777").close();
      assertThat(rowsOf("$M RETURN n.id AS i, n.v AS v ORDER BY i"))
          .containsExactly("{i=1, v=777}", "{i=2, v=777}", "{i=3, v=7}");
    });
  }

  /** Guards the other tests: without this the statements above would not bind a node through the view at all. */
  @Test
  void aWritingStatementWalksTheView() {
    setUp(true);
    try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + M + " SET a.v = 777 RETURN n.v AS v")) {
      assertThat(rs.getExecutionPlan().get().prettyPrint(0, 2)).contains("GAV");
    }
  }

  private Outcome run(final boolean withView, final String statement) {
    setUp(withView);
    final List<String> rows = execute(statement);
    if (!statement.contains("ORDER BY"))
      Collections.sort(rows);
    return new Outcome(rows, stored());
  }

  private List<String> execute(final String statement) {
    final List<String> rows = new ArrayList<>();
    database.transaction(() -> rows.addAll(rowsOf(statement)), false, 1);
    return rows;
  }

  private List<String> rowsOf(final String statement) {
    final List<String> rows = new ArrayList<>();
    try (final ResultSet rs = database.command("opencypher", statement.replace("$M", M))) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        final Map<String, String> values = new TreeMap<>();
        for (final String name : row.getPropertyNames())
          values.put(name, render(row.getProperty(name)));
        rows.add(values.toString());
      }
    }
    return rows;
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
    });
    Collections.sort(all);
    return all;
  }

  private static String render(final Object value) {
    if (value instanceof Document document)
      return document.getTypeName() + new TreeMap<>(document.propertiesAsMap());
    if (value instanceof Map<?, ?> map)
      return new TreeMap<>(map).toString();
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
    for (final String property : new String[] { "id", "v", "x" })
      a.createProperty(property, Integer.class);
    a.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "id");
    schema.createVertexType("L");
    schema.createEdgeType("R");
    schema.createEdgeType("X");

    database.transaction(() -> {
      final MutableVertex[] nodes = new MutableVertex[4];
      for (int i = 0; i < nodes.length; i++)
        nodes[i] = database.newVertex("A").set("id", i).set("v", 10 - i).set("x", i).save();
      for (int i = 1; i < nodes.length; i++)
        nodes[i - 1].newEdge("R", nodes[i]).save();
    });

    if (withView) {
      database.command("sql", "CREATE GRAPH ANALYTICAL VIEW gv VERTEX TYPES (A) EDGE TYPES (R) PROPERTIES (id, v) "
          + "UPDATE MODE SYNCHRONOUS").close();
      assertThat(GraphAnalyticalViewRegistry.get(database, "gv").awaitReady(60, TimeUnit.SECONDS)).isTrue();
    }
  }
}
