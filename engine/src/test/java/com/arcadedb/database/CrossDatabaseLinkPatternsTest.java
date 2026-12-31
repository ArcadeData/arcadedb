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

import com.arcadedb.graph.Edge;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.opencypher.LinkedPatterns;
import com.arcadedb.query.opencypher.TargetLabels;
import com.arcadedb.query.sql.executor.BasicCommandContext;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The labels of the end of a hop are tested before a linked vertex is loaded (issue #15819). The source holds
 * shop -Owns-> order, shop -Holds-> order, order -Holds-> bike, order -Holds-> prototype and order -Holds-> order; the bike, a Bike, and
 * the prototype, a SecretBike, are in the target.
 */
class CrossDatabaseLinkPatternsTest {
  private static final String ROOT = "target/databases/CrossDatabaseLinkPatternsTest";

  private Database orders;
  private Database products;
  private RID      order;
  private RID      bike;
  private RID      prototype;

  @BeforeEach
  void setUp() {
    FileUtils.deleteRecursively(new File(ROOT));
    orders = new DatabaseFactory(ROOT + "/orders").setSecurity(db -> {
    }).create();
    products = new DatabaseFactory(ROOT + "/products").setSecurity(db -> {
    }).create();

    products.getSchema().createVertexType("Product");
    products.getSchema().buildVertexType().withName("Bike").withSuperType("Product").create();
    products.getSchema().createVertexType("SecretBike");
    orders.getSchema().createVertexType("Order");
    orders.getSchema().createVertexType("Shop");
    orders.getSchema().createEdgeType("Holds");
    orders.getSchema().createEdgeType("Owns");
    DatabaseLinks.create(orders, "products");

    products.transaction(() -> {
      bike = DatabaseLinks.newRID(orders, "products", products.newVertex("Bike").set("name", "bike").save().getIdentity());
      prototype = DatabaseLinks.newRID(orders, "products", products.newVertex("SecretBike").set("name", "prototype").save().getIdentity());
    });
    orders.transaction(() -> {
      final MutableVertex o = orders.newVertex("Order").set("name", "order").save();
      o.newEdge("Holds", bike);
      o.newEdge("Holds", prototype);
      o.newEdge("Holds", o);
      order = o.getIdentity();
      final MutableVertex shop = orders.newVertex("Shop").set("name", "shop").save();
      shop.newEdge("Owns", o);
      shop.newEdge("Holds", o);
    });
  }

  @AfterEach
  void tearDown() {
    for (final Database db : new Database[] { orders, products })
      if (db != null && db.isOpen())
        db.drop();
    FileUtils.deleteRecursively(new File(ROOT));
  }

  @Test
  void aLinkedVertexCarriesTheLabelsOfItsTypeInItsDatabase() {
    orders.transaction(() -> {
      assertThat(LinkedPatterns.canCarry(orders, bike, List.of("Bike"), false)).isTrue();
      assertThat(LinkedPatterns.canCarry(orders, bike, List.of("Product"), false)).as("a supertype").isTrue();
      assertThat(LinkedPatterns.canCarry(orders, prototype, List.of("Product"), false)).isFalse();
      assertThat(LinkedPatterns.canCarry(orders, bike, List.of("NoSuchType"), false)).isFalse();
      assertThat(LinkedPatterns.canCarry(orders, bike, List.of("NoSuchType", "Bike"), true)).isTrue();
      assertThat(LinkedPatterns.canCarry(orders, bike, List.of("NoSuchType", "Bike"), false)).isFalse();
      assertThat(LinkedPatterns.canCarry(orders, bike, TargetLabels.of(List.of("SecretBike", "Product")))).isTrue();
      for (final RID node : new RID[] { bike, order }) {
        assertThat(LinkedPatterns.canCarry(orders, node, null, false)).isTrue();
        assertThat(LinkedPatterns.canCarry(orders, node, List.of(), false)).isTrue();
        assertThat(LinkedPatterns.canCarry(orders, node, null)).isTrue();
      }
      assertThat(LinkedPatterns.canCarry(orders, order, List.of("Shop"), false)).as("a vertex of this database is tested later").isTrue();
    });
  }

  @Test
  void theFarEndOfAnEdgeIsTheOneTested() {
    orders.transaction(() -> {
      final Vertex source = order.asVertex();
      final Vertex linkedBike = bike.asVertex();
      final TargetLabels bikes = TargetLabels.of(List.of("Bike"));
      final TargetLabels secrets = TargetLabels.of(List.of("SecretBike"));
      int tested = 0;
      for (final Edge edge : source.getEdges(Vertex.DIRECTION.OUT, "Holds"))
        if (edge.getIn().equals(bike)) {
          ++tested;
          for (final Vertex.DIRECTION direction : new Vertex.DIRECTION[] { Vertex.DIRECTION.OUT, Vertex.DIRECTION.BOTH }) {
            assertThat(LinkedPatterns.canReach(orders, edge, source, direction, bikes)).as(direction.name()).isTrue();
            assertThat(LinkedPatterns.canReach(orders, edge, source, direction, secrets)).as(direction.name()).isFalse();
          }
          // FROM THE BIKE THE FAR END IS THE ORDER, WHICH IS IN THIS DATABASE
          for (final Vertex.DIRECTION direction : new Vertex.DIRECTION[] { Vertex.DIRECTION.IN, Vertex.DIRECTION.BOTH })
            assertThat(LinkedPatterns.canReach(orders, edge, linkedBike, direction, secrets)).as(direction.name()).isTrue();
          assertThat(LinkedPatterns.canReach(orders, edge, source, Vertex.DIRECTION.OUT, null)).isTrue();
        }
      assertThat(tested).isEqualTo(1);
    });
  }

  @Test
  void theNeighboursAreTheOnesTheLabelsLeave() {
    orders.transaction(() -> {
      assertThat(neighbours(Vertex.DIRECTION.OUT, "Holds", "Product")).containsExactlyInAnyOrder("bike", "order");
      assertThat(neighbours(Vertex.DIRECTION.OUT, "Holds", "SecretBike")).containsExactlyInAnyOrder("prototype", "order");
      assertThat(neighbours(Vertex.DIRECTION.OUT, null, "Bike")).containsExactlyInAnyOrder("bike", "order");
      assertThat(neighbours(Vertex.DIRECTION.IN, "Holds", "Bike")).containsExactlyInAnyOrder("order", "shop");
      // THE SELF-LOOP COMES ONCE PER SIDE, AS FROM THE VERTEX API
      assertThat(neighbours(Vertex.DIRECTION.BOTH, "Holds", "Bike")).containsExactlyInAnyOrder("bike", "order", "order", "shop");
      final List<String> fromTheVertex = new ArrayList<>();
      for (final Vertex vertex : order.asVertex().getVertices(Vertex.DIRECTION.BOTH, "Holds"))
        fromTheVertex.add(vertex.getString("name"));
      assertThat(neighbours(Vertex.DIRECTION.BOTH, "Holds")).containsExactlyInAnyOrderElementsOf(fromTheVertex);
    });
  }

  /** A caller that may not read SecretBike is answered on the vertices next to one, and refused when it asks for that label. */
  @Test
  void aLabelIsTestedBeforeTheVertexIsLoaded() {
    orders.transaction(() -> as(withoutSecretBikes(), () -> {
      assertThat(neighbours(Vertex.DIRECTION.OUT, "Holds", "Bike")).containsExactlyInAnyOrder("bike", "order");
      assertThat(LinkedPatterns.canCarry(orders, prototype, List.of("Bike"), false)).isFalse();
      // WHATEVER THE VERTEX IS
      for (final RID node : new RID[] { bike, prototype })
        assertThatThrownBy(() -> LinkedPatterns.canCarry(orders, node, List.of("SecretBike"), false)).isInstanceOf(SecurityException.class);
      assertThatThrownBy(() -> neighbours(Vertex.DIRECTION.OUT, "Holds", "SecretBike")).isInstanceOf(SecurityException.class);
    }));
    orders.transaction(() -> as(new CrossDatabaseLinkTest.StubUser() {
    }, () -> assertThatThrownBy(() -> LinkedPatterns.canCarry(orders, bike, List.of("NoSuchType"), false)).as("no access to the target")
        .isInstanceOf(SecurityException.class)));
  }

  /** The walk that keeps only the distinct ends reads vertices when no two hops can take one edge, and edges when they can. */
  @Test
  void theDistinctEndsOfAChainAreTestedBeforeTheyAreLoaded() {
    for (final String first : new String[] { "Owns", "Holds" }) {
      final String query = "MATCH (s:Shop)-[:" + first + "]->()-[:Holds]->(b:%s) RETURN count(DISTINCT b) AS c";
      orders.transaction(() -> {
        try (final ResultSet plan = orders.query("opencypher", "EXPLAIN " + query.formatted("Bike"))) {
          assertThat(plan.getExecutionPlan().orElseThrow().prettyPrint(0, 2)).contains("ExpandToDistinctEnds");
        }
        assertThat(count(query.formatted("SecretBike"))).isEqualTo(1);
        as(withoutSecretBikes(), () -> {
          assertThat(count(query.formatted("Bike"))).as(first).isEqualTo(1);
          assertThatThrownBy(() -> count(query.formatted("SecretBike"))).as(first).isInstanceOf(SecurityException.class);
        });
      });
    }
  }

  /** Issue #16237: both databases have the edge type, so the edges into a vertex of this one can be stored in either. */
  @Test
  void theEdgesOfATypeBothDatabasesHaveAreMatchedFromEitherEnd() {
    shareTheOrder(true);

    final List<String> wrong = new ArrayList<>();
    for (final String query : new String[] { //
        "MATCH (o:Order)<-[:Shares]-(x) RETURN x.name AS n", //
        "MATCH (x)-[:Shares]->(o:Order) RETURN x.name AS n", //
        "MATCH (x)-[r:Shares]->(o:Order) RETURN x.name AS n", //
        "MATCH (x)-[:Shares]->(o:Order {name: 'order'}) RETURN x.name AS n", //
        "MATCH (x)-[:Shares]->(o:Order) WHERE o.name = 'order' RETURN x.name AS n", //
        "MATCH (x)-[:Shares|Owns]->(o:Order) WHERE x.name <> 'owner' RETURN DISTINCT x.name AS n", //
        "MATCH (o:Order)-[:Shares]-(x) RETURN x.name AS n", //
        "MATCH (x)-[:Shares]-(o:Order) RETURN x.name AS n", //
        "MATCH p = (x)-[:Shares]->(o:Order) RETURN nodes(p)[0].name AS n", //
        "MATCH (x)-[:Shares*1..1]->(o:Order) RETURN x.name AS n", //
        "MATCH (x)-[:Shares]->(o:Order)-[:Holds]->(b:Bike) RETURN x.name AS n", //
        "MATCH (x)-[:Shares]->(o:Order)<-[:Owns]-(s:Shop) RETURN x.name AS n", //
        "UNWIND [1] AS i MATCH (x)-[:Shares]->(o:Order) RETURN x.name AS n", //
        "MATCH (s:Shop) OPTIONAL MATCH (x)-[:Shares]->(o:Order) RETURN x.name AS n", //
        "MATCH (s:Shop) RETURN [(x)-[:Shares]->(o:Order) | x.name] AS n", //
        "MATCH (s:Shop) WITH s MATCH (x)-[:Shares]->(o:Order) RETURN x.name AS n" }) {
      final List<String> names = names(query);
      if (!names.equals(List.of("bike", "shop")))
        wrong.add(query + " -> " + names);
    }
    assertThat(wrong).isEmpty();
    assertThat(count("MATCH (x)-[:Shares]->(o:Order) RETURN count(*) AS c")).isEqualTo(2);
    assertThat(count("MATCH (x)-[:Shares]->(o:Order) RETURN count(DISTINCT x) AS c")).isEqualTo(2);
    assertThat(names("MATCH (x)-[:Shares]->(o:Order) WHERE id(x) = '" + bike + "' RETURN x.name AS n")).containsExactly("bike");
    assertThat(names("MATCH (x:Shop)-[:Shares]->(o:Order) RETURN x.name AS n")).containsExactly("shop");
    assertThat(names("MATCH (x)<-[:Holds]-(o:Order) RETURN x.name AS n")).containsExactly("bike", "order", "prototype");
  }

  /** A unidirectional type leaves no trace on the vertex its edges end in: the ones stored here are still found from there (issue #16237). */
  @Test
  void theEdgesOfAUnidirectionalTypeOfThisDatabaseAreStillMatched() {
    shareTheOrder(false);

    assertThat(names("MATCH (x)-[:Shares]->(o:Order) RETURN x.name AS n")).containsExactly("bike", "shop");
    assertThat(names("MATCH (o:Order)<-[:Shares]-(x) RETURN x.name AS n")).containsExactly("bike", "shop");
  }

  /**
   * The bike the order holds is in the linked database whether or not this one has a type Bike too, so a chain that ends in it is walked from
   * the order.
   */
  @Test
  void aChainThatCanEndInTheLinkedDatabaseIsWalkedFromItsMiddle() {
    shareTheOrder(true);

    final List<String> wrong = new ArrayList<>();
    for (final boolean bikesHereToo : new boolean[] { false, true }) {
      if (bikesHereToo)
        orders.getSchema().createVertexType("Bike");
      for (final String query : new String[] { //
          "MATCH (x)-[:Shares]->(o:Order)-[:Holds]->(b:Bike) RETURN x.name AS n", //
          "MATCH (x)-[r:Shares]->(o:Order)-[h:Holds]->(b:Bike) RETURN x.name AS n", //
          "MATCH (x)-[:Shares]->(:Order)-[:Holds]->(b:Bike) RETURN x.name AS n", //
          "MATCH (x)-[:Shares]->(o:Order)-[:Holds]->(b:Bike) WHERE b.name = 'bike' RETURN x.name AS n", //
          "MATCH (x)-[:Shares]->(o:Order)-[:Holds]->(b {name: 'bike'}) RETURN x.name AS n", //
          "MATCH (x)-[:Shares]->(o:Order)-[:Holds*1..1]->(b:Bike) RETURN x.name AS n", //
          "MATCH (x)-[:Shares]->(o:Order)-[:Holds]-(b:Bike) RETURN x.name AS n", //
          "MATCH (x)-->(o:Order)-[:Holds]->(b:Bike) WHERE x.name <> 'order' RETURN DISTINCT x.name AS n", //
          "UNWIND [1] AS i MATCH (x)-[:Shares]->(o:Order)-[:Holds]->(b:Bike) RETURN x.name AS n", //
          "MATCH (s:Shop) OPTIONAL MATCH (x)-[:Shares]->(o:Order)-[:Holds]->(b:Bike) RETURN x.name AS n" })
        check(query, List.of("bike", "shop"), bikesHereToo, wrong);
      check("MATCH p = (x)-[:Shares]->(o:Order)-[:Holds]->(b:Bike) RETURN nodes(p)[0].name AS n", List.of("bike", "shop"), bikesHereToo, wrong);
      // A LABEL ONLY THE LINKED DATABASE HAS
      check("MATCH (x:Product)-[:Shares]->(o:Order)-[:Holds]->(b:Bike) RETURN x.name AS n", List.of("bike"), bikesHereToo, wrong);
    }
    assertThat(wrong).isEmpty();
  }

  /** Issue #16285: neither end of the chain is known to be here, so a comprehension is walked from the order too. */
  @Test
  void aComprehensionOverAChainIsWalkedFromItsMiddle() {
    shareTheOrder(true);

    final List<String> wrong = new ArrayList<>();
    for (final boolean bikesHereToo : new boolean[] { false, true }) {
      if (bikesHereToo)
        orders.getSchema().createVertexType("Bike");
      for (final String comprehension : new String[] { //
          "[(x)-[:Shares]->(o:Order)-[:Holds]->(b:Bike) | x.name]", //
          "[(x)-[:Shares]->(:Order)-[:Holds]->(:Bike) | x.name]", //
          "[(x)-->(o:Order)-[:Holds]->(b:Bike) WHERE NOT x:Order | x.name]", //
          "[(x)-[r:Shares]->(o:Order {name: 'order'})-[h:Holds]->(b:Bike) WHERE b.name = 'bike' | startNode(r).name]", //
          "[(x)-[:Shares]->(o:Order WHERE o.name = 'order')-[:Holds]->(b:Bike) | x.name]", //
          "[(x)-[:Shares]->(o:Order)-[:Holds]-(b:Bike) | x.name]", //
          "[(x)-[:Shares]->(o:Order)-[:Holds]->(y:Order)-[:Holds]->(b:Bike) | x.name]", //
          // A CHECK THAT READS A VARIABLE THE WALK FROM THE ORDER BINDS LATER
          "[(x)-[:Shares]->(o:Order)-[:Holds]->(b:Bike WHERE x.name <> 'order') | x.name]", //
          "[(x)-[:Shares]->(o:Order WHERE x.name <> b.name OR b.name = 'bike')-[:Holds]->(b:Bike) | x.name]" })
        // 'SHOP -OWNS-> ORDER' AND 'SHOP -HOLDS-> ORDER' MATCH THE UNTYPED HOP TOO
        check("MATCH (s:Shop) UNWIND " + comprehension + " AS n RETURN DISTINCT n", List.of("bike", "shop"), bikesHereToo, wrong);

      // THE PATH AND THE LISTS OF RELATIONSHIPS ARE IN THE ORDER WRITTEN
      for (final String comprehension : new String[] { //
          "[p = (x)-[:Shares]->(o:Order)-[:Holds]->(b:Bike) | reduce(s = '', n IN nodes(p) | s + n.name + ' ')]", //
          "[p = (x)-[:Shares*1..1]->(o:Order)-[:Holds*1..1]->(b:Bike) | reduce(s = '', n IN nodes(p) | s + n.name + ' ')]" })
        check("MATCH (s:Shop) RETURN " + comprehension + " AS n", List.of("bike order bike ", "shop order bike "), bikesHereToo, wrong);
      check("MATCH (s:Shop) RETURN [p = (x)-[:Shares]->(o:Order)-[:Holds]->(b:Bike) | type(relationships(p)[0]) + type(relationships(p)[1])] AS n",
          List.of("SharesHolds", "SharesHolds"), bikesHereToo, wrong);
      // THE ORDER HOLDS ITSELF: THE LISTS OF TWO HOPS OF EACH SIDE
      check("MATCH (s:Shop) RETURN [(x)-[r:Shares|Holds*2..2]->(o:Order)-[:Holds]->(b:Bike) | "
          + "startNode(r[0]).name + ' ' + endNode(r[1]).name] AS n", List.of("bike order", "shop order", "shop order"), bikesHereToo, wrong);
      check("MATCH (s:Shop) RETURN [(x)-[:Shares]->(o:Order)-[h:Holds*2..2]->(b:Bike) | x.name + ' ' + endNode(h[0]).name + ' ' + endNode(h[1]).name] AS n",
          List.of("bike order bike", "shop order bike"), bikesHereToo, wrong);

      // A NODE BETWEEN THE ENDS THE ROW HOLDS, WHATEVER THE PATTERN SAYS OF IT
      for (final String comprehension : new String[] { //
          "[(x)-[:Shares]->(o)-[:Holds]->(b:Bike) | x.name]", //
          "[(x)-[:Shares]->(o)-[:Holds]->({name: 'bike'}) | x.name]", //
          "[(x)-[:Shares]->(o:Order)-[:Holds]->(b:Bike) | x.name]" })
        check("MATCH (o:Order) RETURN " + comprehension + " AS n", List.of("bike", "shop"), bikesHereToo, wrong);
      check("MATCH (o:Shop) RETURN [(x)-[:Shares]->(o)-[:Holds]->(b) | x.name] AS n", List.of(), bikesHereToo, wrong);
      check("OPTIONAL MATCH (o:Order {name: 'none'}) RETURN [(x)-[:Shares]->(o)-[:Holds]->(b:Bike) | x.name] AS n", List.of(), bikesHereToo, wrong);
      // THE LAST NODE THE ROW HOLDS IS A LINKED ONE
      check("MATCH (:Order)-[:Holds]->(b {name: 'bike'}) RETURN [(x)-[:Shares]->(o:Order)-[:Holds]->(b) | x.name] AS n", List.of("bike", "shop"),
          bikesHereToo, wrong);
      if (!bikesHereToo)
        check("MATCH (s:Shop) RETURN [(x:Bike)-[:Shares]->(o:Order)-[:Holds]->(b:Bike) | x.name] AS n", List.of("bike"), false, wrong);
      check("MATCH (s:Shop) RETURN [(x:Product)-[:Shares]->(o:Order)-[:Holds]->(b:Bike) | x.name] AS n", List.of("bike"), bikesHereToo, wrong);
    }
    assertThat(wrong).isEmpty();
  }

  private void check(final String query, final List<String> expected, final boolean bikesHereToo, final List<String> wrong) {
    final List<String> names = names(query);
    if (!names.equals(expected))
      wrong.add(query + " -> " + names + ", a type Bike here: " + bikesHereToo);
  }

  /** Two edges of a type both databases have into the order: one from the shop, here, and one the other database stores, from the bike. */
  private void shareTheOrder(final boolean bidirectionalHere) {
    orders.getSchema().buildEdgeType().withName("Shares").withBidirectional(bidirectionalHere).create();
    products.getSchema().createEdgeType("Shares");
    orders.transaction(() -> orders.query("sql", "SELECT FROM Shop").next().getVertex().orElseThrow().newEdge("Shares", order));
    products.transaction(() -> products.query("sql", "SELECT FROM Bike").next().getVertex().orElseThrow()
        .newEdge("Shares", DatabaseLinks.newRID(products, "orders", order)));
  }

  /** The names in the column {@code n}, a list of them included, sorted. */
  private List<String> names(final String query) {
    final List<String> names = new ArrayList<>();
    orders.transaction(() -> {
      names.clear();
      try (final ResultSet result = orders.query("opencypher", query)) {
        while (result.hasNext()) {
          final Object value = result.next().getProperty("n");
          if (value instanceof Collection<?> list)
            list.forEach(name -> names.add((String) name));
          else
            names.add((String) value);
        }
      }
    });
    names.sort(Comparator.nullsFirst(Comparator.naturalOrder()));
    return names;
  }

  private long count(final String query) {
    try (final ResultSet result = orders.query("opencypher", query)) {
      return result.next().<Number>getProperty("c").longValue();
    }
  }

  private List<String> neighbours(final Vertex.DIRECTION direction, final String edgeType, final String... labels) {
    final BasicCommandContext context = new BasicCommandContext();
    context.setDatabase((DatabaseInternal) orders);
    final List<String> names = new ArrayList<>();
    LinkedPatterns.neighbours(context, order.asVertex(), direction, edgeType == null ? null : new String[] { edgeType }, List.of(labels), true)
        .forEachRemaining(vertex -> names.add(vertex.getString("name")));
    return names;
  }

  private void as(final SecurityDatabaseUser user, final Runnable callback) {
    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(orders.getDatabasePath());
    context.setCurrentUser(user);
    try {
      callback.run();
    } finally {
      context.setCurrentUser(null);
    }
  }

  /** Every grant on the source, and on the target all but the one to read SecretBike. */
  private SecurityDatabaseUser withoutSecretBikes() {
    final List<Integer> secret = products.getSchema().getType("SecretBike").getBucketIds(false);
    final SecurityDatabaseUser onProducts = new CrossDatabaseLinkTest.StubUser() {
      @Override
      public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
        return !secret.contains(fileId);
      }
    };
    return new CrossDatabaseLinkTest.StubUser() {
      @Override
      public SecurityDatabaseUser onDatabase(final Database database) {
        return onProducts;
      }
    };
  }
}
