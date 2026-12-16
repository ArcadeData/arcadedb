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
package com.arcadedb.security;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.VertexType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A graph algorithm builds its adjacency from the pointers stored in the vertices, which name an edge without reading it: an edge a
 * read rule hides must not connect what the algorithm computes over, as it does not connect what a traversal walks. Each test is a
 * differential one: the answer of a restricted user over a graph that holds hidden edges is the answer over the graph without them.
 * <p>
 * Graph: {@code a -E-> b}, {@code b -E-> c}, {@code x -K-> b} and {@code c -K-> y}, the K edges hidden by a rule on their own property
 * {@code hid} when it is true; {@code p -K-> q} stays readable.
 */
class FineGrainedGraphAlgorithmTest {
  private static final String   PATH        = "target/databases/FineGrainedGraphAlgorithmTest";
  private static final String[] ALL         = { "createRecord", "readRecord", "updateRecord", "deleteRecord" };
  private static final String   DENY_SECRET_NODE =
      "{\"effect\":\"deny\",\"action\":\"readRecord\",\"where\":{\"property\":\"secret\",\"operator\":\"=\",\"value\":true}}";
  private static final String   DENY_HIDDEN =
      "{\"effect\":\"deny\",\"action\":\"readRecord\",\"where\":{\"property\":\"hid\",\"operator\":\"=\",\"value\":true}}";

  private DatabaseFactory factory;
  private Database        database;

  @BeforeEach
  void setUp() {
    factory = new DatabaseFactory(PATH).setSecurity(db -> {
    });
    if (factory.exists())
      factory.open().drop();
    database = factory.create();

    final VertexType node = database.getSchema().createVertexType("Node");
    node.createProperty("name", Type.STRING);
    node.createProperty("secret", Type.BOOLEAN);
    database.getSchema().createEdgeType("E");
    database.getSchema().createEdgeType("K").createProperty("hid", Type.BOOLEAN);

    database.transaction(() -> {
      final MutableVertex a = node("a");
      final MutableVertex b = node("b");
      final MutableVertex c = node("c");
      final MutableVertex x = node("x");
      final MutableVertex y = node("y");
      final MutableVertex p = node("p");
      final MutableVertex q = node("q");
      a.newEdge("E", b);
      b.newEdge("E", c);
      x.newEdge("K", b, "hid", true);
      c.newEdge("K", y, "hid", true);
      p.newEdge("K", q, "hid", false);
    });
  }

  private MutableVertex node(final String name) {
    return database.newVertex("Node").set("name", name).set("secret", false).save();
  }

  @AfterEach
  void tearDown() {
    if (database == null)
      return;
    PolicyTestUser.unbind(database);
    if (database.isTransactionActive())
      database.rollback();
    database.drop();
    factory.close();
  }

  private void restrict() {
    PolicyTestUser.forDatabase(database).type("K", ALL, DENY_HIDDEN).bind();
  }

  /** The hidden edges, deleted by root: the graph the restricted user can see. */
  private void deleteHiddenEdges() {
    PolicyTestUser.unbind(database);
    database.transaction(() -> database.command("sql", "DELETE FROM K WHERE hid = true").close());
  }

  private Map<String, Object> byName(final String cypher, final String valueColumn) {
    final Map<String, Object> out = new TreeMap<>();
    try (final ResultSet rs = database.query("opencypher", cypher)) {
      while (rs.hasNext()) {
        final Result row = rs.next();
        out.put(row.getProperty("name"), row.getProperty(valueColumn));
      }
    }
    return out;
  }

  /** The members of each component, as a set of sets: component ids are arbitrary. */
  private Map<String, Integer> componentSizes() {
    final Map<String, Integer> out = new TreeMap<>();
    final Map<Object, Integer> sizes = new HashMap<>();
    final Map<String, Object> ids = byName("CALL algo.wcc() YIELD node, componentId RETURN node.name AS name, componentId AS g", "g");
    for (final Object id : ids.values())
      sizes.merge(id, 1, Integer::sum);
    for (final Map.Entry<String, Object> entry : ids.entrySet())
      out.put(entry.getKey(), sizes.get(entry.getValue()));
    return out;
  }

  @Test
  void aHiddenEdgeDoesNotConnectWhatWeaklyConnectedComponentsGroup() {
    restrict();
    final Map<String, Integer> restricted = componentSizes();

    deleteHiddenEdges();
    restrict();
    assertThat(componentSizes()).isEqualTo(restricted);
    // x and y are single, a-b-c are one, p-q are one
    assertThat(restricted).containsEntry("x", 1).containsEntry("y", 1).containsEntry("a", 3).containsEntry("p", 2);
  }

  @Test
  void aHiddenEdgeAddsNoDegree() {
    restrict();
    final String query = "CALL algo.degree(null, 'BOTH') YIELD node, degree RETURN node.name AS name, degree AS d";
    final Map<String, Object> restricted = byName(query, "d");

    deleteHiddenEdges();
    restrict();
    assertThat(byName(query, "d")).isEqualTo(restricted);
    assertThat(((Number) restricted.get("x")).intValue()).isZero();
    assertThat(((Number) restricted.get("b")).intValue()).isEqualTo(2);
  }

  @Test
  void aHiddenEdgeIsNotABridge() {
    restrict();
    final String query = "CALL algo.bridges() YIELD source, target RETURN source.name AS name, target.name AS other";
    final Map<String, Object> restricted = byName(query, "other");

    deleteHiddenEdges();
    restrict();
    assertThat(byName(query, "other")).isEqualTo(restricted);
    assertThat(restricted).doesNotContainKeys("x", "y");
  }

  @Test
  void aHiddenVertexOnTheFarEndOfAnEdgeOfAnUnruledTypeConnectsNothing() {
    // the E edges carry no rule: it is the vertex rule alone that hides the far end, which only the node mapping can drop
    database.transaction(() -> {
      final MutableVertex hidden = node("hidden");
      hidden.set("secret", true).save();
      database.lookupByRID(database.query("sql", "SELECT FROM Node WHERE name = 'a'").next().getIdentity().get(), true).asVertex().modify()
          .newEdge("E", hidden);
      hidden.newEdge("E", database.lookupByRID(database.query("sql", "SELECT FROM Node WHERE name = 'q'").next().getIdentity().get(), true));
    });
    PolicyTestUser.forDatabase(database).type("K", ALL, DENY_HIDDEN).type("Node", ALL, DENY_SECRET_NODE).bind();
    final Map<String, Integer> restricted = componentSizes();

    PolicyTestUser.unbind(database);
    database.transaction(() -> database.command("sql", "DELETE VERTEX FROM Node WHERE name = 'hidden'").close());
    PolicyTestUser.forDatabase(database).type("K", ALL, DENY_HIDDEN).type("Node", ALL, DENY_SECRET_NODE).bind();
    assertThat(componentSizes()).isEqualTo(restricted);
    // a-b-c is one component and p-q another: the hidden vertex does not join them
    assertThat(restricted).containsEntry("a", 3).containsEntry("p", 2).doesNotContainKey("hidden");
  }

  @Test
  void aPropertyMaskAloneChangesNoAlgorithmAnswer() {
    PolicyTestUser.unbind(database);
    final Map<String, Integer> everything = componentSizes();
    final String degree = "CALL algo.degree(null, 'BOTH') YIELD node, degree RETURN node.name AS name, degree AS d";
    final Map<String, Object> degrees = byName(degree, "d");

    PolicyTestUser.forDatabase(database).type("Node", ALL, "{\"effect\":\"deny\",\"action\":\"readProperty\",\"properties\":[\"secret\"]}")
        .type("K", ALL, "{\"effect\":\"deny\",\"action\":\"readProperty\",\"properties\":[\"hid\"]}").bind();

    // a mask hides no vertex and no edge: the algorithms run on the whole graph, the hidden-looking K edges included
    assertThat(componentSizes()).isEqualTo(everything);
    assertThat(byName(degree, "d")).isEqualTo(degrees);
  }

  @Test
  void anUnrestrictedUserStillSeesEveryEdge() {
    PolicyTestUser.unbind(database);
    final Map<String, Integer> sizes = componentSizes();
    assertThat(sizes).containsEntry("x", 5).containsEntry("a", 5);
  }
}
