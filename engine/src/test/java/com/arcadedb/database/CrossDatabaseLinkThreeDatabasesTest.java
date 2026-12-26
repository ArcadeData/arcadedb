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
package com.arcadedb.database;

import com.arcadedb.exception.AlreadyExistsException;
import com.arcadedb.exception.DatabaseLinkException;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.util.List;

import static com.arcadedb.database.CrossDatabaseLinkEquivalenceTest.answer;
import static com.arcadedb.database.CrossDatabaseLinkEquivalenceTest.assertSameAnswers;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A graph split over three databases (issue #15819), each linked to the other two under numbers of its own, answers as the same graph in one.
 * <p>
 * orders: o1 -Contains-> bike, car; o2 -Contains-> car; o2 -ShipsTo-> acme | products: bike, car -MadeBy-> acme; bike -Has-> wheel;
 * wheel -MadeBy-> bolts | makers: acme -Owns-> bolts; bolts -Supplies-> wheel; bolts -Bought-> o2
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class CrossDatabaseLinkThreeDatabasesTest {
  private static final String   ROOT   = "target/databases/CrossDatabaseLinkThreeDatabasesTest";
  private static final String[] CYPHER = {
      "MATCH (o:Order)-[:Contains]->(p)-[:MadeBy]->(m) RETURN o.name, p.name, m.name",
      "MATCH (o:Order)-[:Contains]->(p)-[:MadeBy]->(m:Maker) RETURN o.name, p.name, m.name",
      "MATCH (m:Maker)<-[:MadeBy]-(p:Product)<-[:Contains]-(o:Order) RETURN o.name, p.name, m.name",
      "MATCH (o:Order)-[:Contains]->(p)-[:MadeBy]->(m:Maker {name: 'acme'}) RETURN o.name, p.name",
      "MATCH (o:Order)-[:Contains]->(p)-[:MadeBy]->(m)-[:Owns]->(n) RETURN o.name, p.name, n.name",
      "MATCH (o:Order)-[:Contains]->(p)-[:MadeBy]->(m)-[:Owns]->(n)-[:Supplies]->(w) RETURN o.name, w.name",
      "MATCH (o:Order)-[:Contains]->(p)-[:MadeBy]->(m)-[:Owns]->(n)-[:Bought]->(x:Order) RETURN o.name, x.name",
      "MATCH (o:Order)-[:Contains]->(p)-[:MadeBy]->()-[:Owns]->()-[:Bought]->(x)-[:Contains]->(q) RETURN o.name, x.name, q.name",
      // one maker, reached directly and through the products
      "MATCH (o:Order)-[:ShipsTo]->(m), (o)-[:Contains]->(p)-[:MadeBy]->(m) RETURN o.name, p.name, m.name",
      "MATCH (o:Order)-[:ShipsTo]->(m) WITH m MATCH (x:Order)-[:Contains]->(p)-[:MadeBy]->(m) RETURN x.name, p.name",
      "MATCH (o:Order)-[*1..2]->(m:Maker) RETURN DISTINCT o.name, m.name",
      "MATCH (o:Order)-[*1..5]->(x) RETURN count(DISTINCT x)",
      // the incoming side, stored in each of the other two databases
      "MATCH (o:Order)-[:ShipsTo]->(m)<-[:MadeBy]-(p) RETURN o.name, p.name",
      "MATCH (o:Order)-[:ShipsTo]->(m)<--(x) RETURN o.name, x.name",
      "MATCH (o:Order)-[:ShipsTo]->(m)--(x) RETURN o.name, x.name",
      "MATCH (o:Order)-[:Contains]->(p)-[:MadeBy]->(m)<-[:MadeBy]-(q) RETURN o.name, p.name, q.name",
      "MATCH (o:Order)-[:Contains]->(p)-[:Has]->(w)<-[:Supplies]-(m) RETURN p.name, m.name",
      "MATCH (o:Order)-[:Contains]->(p)-[:Has]->(w)<-[r]-(x) RETURN type(r), x.name",
      "MATCH (o:Order)-[:Contains]->(p)-[:MadeBy]->(m) RETURN o.name, p.name, count { (m)<-[:MadeBy]-() }, count { (m)--() }",
      "MATCH (o:Order)-[:ShipsTo]->(m)<-[r:MadeBy]-(p) RETURN startNode(r).name, endNode(r).name, r.weight",
      "MATCH (o:Order)-[:ShipsTo]->(m)<-[r:MadeBy]-(p) WITH r MATCH (a)-[r]->(b) RETURN a.name, b.name",
      "MATCH (o:Order)-[:Contains]->(p), (x:Order)-[:ShipsTo]->(m) WHERE (p)-[:MadeBy]->(m) RETURN o.name, p.name, m.name",
      "MATCH (o:Order)-[:Contains]->(p), (x:Order)-[:ShipsTo]->(m) WHERE (m)<-[:MadeBy]-(p) RETURN o.name, p.name, m.name",
      "MATCH (o:Order)-[:Contains]->(p), (x:Order)-[:ShipsTo]->(m) WHERE (m)--(p) RETURN o.name, p.name, m.name",
      "MATCH (o:Order) WHERE exists { (o)-[:Contains]->()-[:MadeBy]->(:Maker {name: 'acme'}) } RETURN o.name",
      "MATCH path = shortestPath((o:Order {name: 'o1'})-[*]->(x:Order {name: 'o2'})) RETURN [n IN nodes(path) | n.name]",
      "MATCH (a:Order {name: 'o1'}), (b:Order {name: 'o2'}) MATCH path = shortestPath((a)-[*]->(b)) RETURN length(path), [n IN nodes(path) | n.name], [r IN relationships(path) | type(r)]",
      "MATCH (a:Order {name: 'o1'}), (b:Order {name: 'o2'}) MATCH path = shortestPath((b)<-[*]-(a)) RETURN length(path), [n IN nodes(path) | n.name], [r IN relationships(path) | type(r)]",
      "MATCH (a:Order {name: 'o1'}), (b:Order {name: 'o2'}) MATCH path = shortestPath((a)-[*]->(b)) WHERE none(n IN nodes(path) WHERE n.name = 'bike') RETURN length(path), [n IN nodes(path) | n.name], [r IN relationships(path) | type(r)]",
      "MATCH (a:Order {name: 'o1'}), (b:Order {name: 'o2'}) MATCH path = shortestPath((b)<-[*]-(a)) WHERE none(n IN nodes(path) WHERE n.name = 'bike') RETURN length(path), [n IN nodes(path) | n.name], [r IN relationships(path) | type(r)]",
      "MATCH (a:Order {name: 'o1'}), (b:Order {name: 'o2'}) MATCH path = shortestPath((a)-[* {weight: 1}]->(b)) RETURN length(path), [n IN nodes(path) | n.name], [r IN relationships(path) | type(r)]",
      "MATCH (a:Order {name: 'o1'}), (b:Order {name: 'o2'}) MATCH path = shortestPath((a)-[:Contains|MadeBy|Owns|Bought*]-(b)) RETURN length(path), [n IN nodes(path) | n.name], [r IN relationships(path) | type(r)]",
      "MATCH (a:Order {name: 'o1'}), (b:Order {name: 'o2'}) MATCH path = allShortestPaths((a)-[*]->(b)) RETURN length(path), [n IN nodes(path) | n.name], [r IN relationships(path) | type(r)]",
      "MATCH (a:Order {name: 'o1'}), (b:Order {name: 'o2'}) MATCH path = allShortestPaths((b)<-[*]-(a)) RETURN length(path), [n IN nodes(path) | n.name], [r IN relationships(path) | type(r)]",
      "MATCH (a:Order {name: 'o1'}), (b:Order {name: 'o2'}) MATCH path = allShortestPaths((a)-[*]->(b)) WHERE none(n IN nodes(path) WHERE n.name = 'bike') RETURN length(path), [n IN nodes(path) | n.name], [r IN relationships(path) | type(r)]",
      "MATCH (a:Order {name: 'o1'}), (b:Order {name: 'o2'}) MATCH path = allShortestPaths((b)<-[*]-(a)) WHERE none(n IN nodes(path) WHERE n.name = 'bike') RETURN length(path), [n IN nodes(path) | n.name], [r IN relationships(path) | type(r)]",
      "MATCH (a:Order {name: 'o1'}), (b:Order {name: 'o2'}) MATCH path = allShortestPaths((a)-[* {weight: 1}]->(b)) RETURN length(path), [n IN nodes(path) | n.name], [r IN relationships(path) | type(r)]",
      "MATCH (a:Order {name: 'o1'}), (b:Order {name: 'o2'}) MATCH path = allShortestPaths((a)-[:Contains|MadeBy|Owns|Bought*]-(b)) RETURN length(path), [n IN nodes(path) | n.name], [r IN relationships(path) | type(r)]",
      "MATCH (a:Order {name: 'o1'}), (b:Order {name: 'o2'}) MATCH (a)-[*1..5]->(b) RETURN a.name, b.name",
      "MATCH (o:Order {name: 'o1'})-[:Contains]->(p {name: 'bike'})-[:Has]->(w)-[:MadeBy]->(n), path = shortestPath((o)-[*]-(n)) RETURN length(path)",
      "MATCH (o:Order)-[:Contains]->(p)-[:MadeBy]->(m) RETURN m.name, count(*)",
      "MATCH (o:Order) CALL path.subgraphNodes(o, {relationshipFilter: 'Contains>|MadeBy>|Owns>', maxLevel: 4}) YIELD node RETURN o.name, node.name", };
  private static final String[] SQL    = {
      "SELECT name, out('Contains').out('MadeBy').name AS a FROM Order",
      "SELECT name, out('Contains').out('MadeBy').out('Owns').out('Supplies').name AS a FROM Order",
      "SELECT name, out('Contains').maker.name AS a FROM Order",
      "SELECT name FROM (TRAVERSE out() FROM (SELECT FROM Order WHERE name = 'o1'))",
      "MATCH {type: Order, as: o}-Contains->{as: p}-MadeBy->{as: m}-Owns->{as: n} RETURN o.name AS a, p.name AS b, n.name AS c",
      "MATCH {type: Order, as: o}-ShipsTo->{as: m}<-MadeBy-{as: p} RETURN o.name AS a, p.name AS b",
      "MATCH {type: Order, as: o}.out('ShipsTo'){as: m}.inE('MadeBy'){as: e}.outV(){as: p} RETURN o.name AS a, p.name AS b", };

  private Database one;
  private Database orders;
  private Database products;
  private Database makers;
  private RID[]    vertices;

  @BeforeEach
  void setUp() {
    FileUtils.deleteRecursively(new File(ROOT));
    one = new DatabaseFactory(ROOT + "/one").create();
    orders = new DatabaseFactory(ROOT + "/orders").create();
    products = new DatabaseFactory(ROOT + "/products").create();
    makers = new DatabaseFactory(ROOT + "/makers").create();
    for (final Database database : new Database[] { one, orders })
      types(database, "Order", "Contains", "ShipsTo");
    for (final Database database : new Database[] { one, products }) {
      types(database, "Product", "MadeBy");
      database.getSchema().createEdgeType("Has");
    }
    for (final Database database : new Database[] { one, makers }) {
      types(database, "Maker", "Supplies", "Bought");
      database.getSchema().createEdgeType("Owns");
    }
    // The numbers differ on purpose: products is 2 in orders and 1 in makers, makers is 1 in orders and 2 in products
    DatabaseLinks.createUnidirectional(orders, "makers");
    DatabaseLinks.create(orders, "products");
    DatabaseLinks.createUnidirectional(products, "makers");
    DatabaseLinks.createUnidirectional(makers, "products");
    DatabaseLinks.createUnidirectional(makers, "orders");

    final RID[] single = vertices(one, one, one);
    edges(one, one, one, single, single, single);
    edges(orders, products, makers, seenFrom(orders), seenFrom(products), seenFrom(makers));
  }

  @AfterEach
  void tearDown() {
    for (final Database database : new Database[] { one, orders, products, makers })
      if (database != null && database.isOpen())
        database.drop();
    FileUtils.deleteRecursively(new File(ROOT));
  }

  @Test
  void cypherAnswersAsOverOneDatabase() {
    assertSameAnswers(one, orders, "opencypher", CYPHER);
  }

  @Test
  void sqlAnswersAsOverOneDatabase() {
    assertSameAnswers(one, orders, "sql", SQL);
  }

  /** The graph can be entered from any of the databases, with the patterns that start there. */
  @Test
  void theGraphCanBeEnteredFromEveryDatabase() {
    assertSameAnswers(one, products, "opencypher", new String[] {
        "MATCH (p:Product)-[:MadeBy]->(m)-[:Owns]->(n)-[:Bought]->(o)-[:Contains]->(q) RETURN p.name, o.name, q.name",
        "MATCH (p:Product)-[:MadeBy]->(m)<-[:ShipsTo]-(o) RETURN p.name, o.name" });
    assertSameAnswers(one, makers, "opencypher", new String[] {
        "MATCH (n:Maker)-[:Bought]->(o)-[:Contains]->(p)-[:MadeBy]->(m) RETURN n.name, p.name, m.name",
        "MATCH (n:Maker)-[:Supplies]->(w)<-[:Has]-(p)<-[:Contains]-(o) RETURN n.name, p.name, o.name" });
  }

  @Test
  void aRecordHasOneRidWhateverWayItIsReached() {
    orders.transaction(() -> {
      final Vertex o2 = orders.query("sql", "SELECT FROM Order WHERE name = 'o2'").next().getVertex().get();
      final Vertex direct = o2.getVertices(Vertex.DIRECTION.OUT, "ShipsTo").iterator().next();
      final Vertex viaProduct = o2.getVertices(Vertex.DIRECTION.OUT, "Contains").iterator().next().getVertices(Vertex.DIRECTION.OUT, "MadeBy")
          .iterator().next();
      assertThat(viaProduct.getIdentity()).isEqualTo(direct.getIdentity());
      assertThat(RID.linkOf(direct.getIdentity().getBucketId())).isEqualTo(1);
      final Vertex back = direct.getVertices(Vertex.DIRECTION.OUT, "Owns").iterator().next().getVertices(Vertex.DIRECTION.OUT, "Bought").iterator()
          .next();
      assertThat(back.getIdentity()).isEqualTo(o2.getIdentity());
    });
  }

  @Test
  void aSecondLinkToTheSameDatabaseIsRefused() {
    assertThatThrownBy(() -> DatabaseLinks.createUnidirectional(orders, "products")).isInstanceOf(AlreadyExistsException.class)
        .hasMessageContaining("'products'");
  }

  @Test
  void aThirdDatabaseWithNoLinkOfItsOwnIsAnError() {
    DatabaseLinks.drop(orders, "makers");
    assertThatThrownBy(() -> orders.transaction(
        () -> orders.query("opencypher", "MATCH (o:Order)-[:Contains]->(p)-[:MadeBy]->(m) RETURN m.name").stream().toList())).isInstanceOf(
        DatabaseLinkException.class).hasMessageContaining("makers").hasMessageContaining("create one");
    // What does not reach it still works
    assertThat(answer(orders, "opencypher", "MATCH (o:Order {name: 'o1'})-[:Contains]->(p)-[:Has]->(w) RETURN w.name")).containsExactly("wheel | ");
  }

  /** The incoming side is searched in every linked database: one that is closed would leave edges out of the answer. */
  @Test
  void aClosedDatabaseThatMayHoldEdgesIsAnError() {
    makers.close();
    assertThat(answer(orders, "opencypher", "MATCH (o:Order)-[:Contains]->(p)-[:Has]->(w) RETURN w.name")).containsExactly("wheel | ");
    assertThat(answer(orders, "opencypher", "MATCH (o:Order)-[:Contains]->(p)-[:Has]->(w)<--(x) RETURN x.name").toString()).contains("makers")
        .contains("not available");
    // A pattern that stays in the database of the query does not depend on the linked ones
    assertThat(answer(orders, "opencypher", "MATCH (o:Order)<-[:Bought]-(x) RETURN x.name")).isEmpty();
  }

  /** Neither the vertices nor the edges of a third database are read for a caller that has no access to it. */
  @Test
  void theThirdDatabaseIsReadWithTheGrantsTheCallerHasThere() {
    final SecurityDatabaseUser[] user = new SecurityDatabaseUser[1];
    user[0] = new CrossDatabaseLinkTest.StubUser() {
      @Override
      public SecurityDatabaseUser onDatabase(final Database database) {
        return database.getName().equals("makers") ? null : user[0];
      }
    };
    orders.transaction(() -> {
      final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(orders.getDatabasePath());
      context.setCurrentUser(user[0]);
      try {
        assertThat(names("MATCH (o:Order)-[:Contains]->(p)-[:Has]->(w) MATCH (w)<--(x) RETURN x.name AS name")).containsExactly("bike");
        assertThatThrownBy(() -> names("MATCH (o:Order)-[:Contains]->(p)-[:MadeBy]->(m) RETURN m.name AS name")).isInstanceOf(
            SecurityException.class).hasMessageContaining("makers");
      } finally {
        context.setCurrentUser(null);
      }
      assertThat(names("MATCH (o:Order)-[:Contains]->(p)-[:Has]->(w) MATCH (w)<--(x) RETURN x.name AS name")).containsExactlyInAnyOrder("bike", "bolts");
    });
  }

  private List<String> names(final String query) {
    return orders.query("opencypher", query).stream().map(row -> row.<String>getProperty("name")).toList();
  }

  private static void types(final Database database, final String vertexType, final String... unidirectional) {
    database.getSchema().createVertexType(vertexType);
    for (final String name : unidirectional)
      database.getSchema().buildEdgeType().withName(name).withBidirectional(false).create();
  }

  /** o1, o2, bike, car, wheel, acme, bolts, each in its database. */
  private static RID[] vertices(final Database orders, final Database products, final Database makers) {
    final RID[] result = new RID[7];
    orders.transaction(() -> create(orders, "Order", result, 0, "o1", "o2"));
    products.transaction(() -> create(products, "Product", result, 2, "bike", "car", "wheel"));
    makers.transaction(() -> create(makers, "Maker", result, 5, "acme", "bolts"));
    return result;
  }

  private static void create(final Database database, final String type, final RID[] into, final int from, final String... names) {
    for (int i = 0; i < names.length; i++)
      into[from + i] = database.newVertex(type).set("name", names[i]).save().getIdentity();
  }

  private RID[] seenFrom(final Database database) {
    if (vertices == null)
      vertices = vertices(orders, products, makers);
    final RID[] result = new RID[vertices.length];
    for (int i = 0; i < result.length; i++) {
      final Database owner = i < 2 ? orders : i < 5 ? products : makers;
      result[i] = owner == database ? vertices[i] : DatabaseLinks.newRID(database, i < 2 ? "orders" : i < 5 ? "products" : "makers", vertices[i]);
    }
    return result;
  }

  private static void edges(final Database orders, final Database products, final Database makers, final RID[] o, final RID[] p, final RID[] m) {
    orders.transaction(() -> {
      edge(o[0], "Contains", o[2]);
      edge(o[0], "Contains", o[3]);
      edge(o[1], "Contains", o[3]);
      edge(o[1], "ShipsTo", o[5]);
    });
    products.transaction(() -> {
      edge(p[2], "MadeBy", p[5]);
      edge(p[3], "MadeBy", p[5]);
      edge(p[2], "Has", p[4]);
      edge(p[4], "MadeBy", p[6]);
      for (final int product : new int[] { 2, 3 })
        p[product].asVertex().modify().set("maker", p[5]).save();
    });
    makers.transaction(() -> {
      edge(m[5], "Owns", m[6]);
      edge(m[6], "Supplies", m[4]);
      edge(m[6], "Bought", m[1]);
    });
  }

  private static void edge(final RID from, final String type, final RID to) {
    final MutableVertex vertex = from.asVertex().modify();
    vertex.newEdge(type, to, "weight", 1);
  }
}
