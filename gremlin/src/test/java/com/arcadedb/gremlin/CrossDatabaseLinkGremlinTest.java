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
package com.arcadedb.gremlin;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.DatabaseLinks;
import com.arcadedb.database.RID;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.olap.GraphAnalyticalViewRegistry;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.utility.FileUtils;
import org.apache.tinkerpop.gremlin.process.traversal.P;
import org.apache.tinkerpop.gremlin.process.traversal.Path;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.GraphTraversalSource;
import org.apache.tinkerpop.gremlin.process.traversal.dsl.graph.__;
import org.apache.tinkerpop.gremlin.structure.T;
import org.apache.tinkerpop.gremlin.structure.Vertex;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Gremlin traversals over the edges between two linked databases (issue #15819).
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class CrossDatabaseLinkGremlinTest {
  private static final String ROOT = "./target/databases/issue15819-gremlin/";

  private Database   orders;
  private Database   products;
  private ArcadeGraph ordersGraph;
  private ArcadeGraph productsGraph;
  // AS THE DATABASE OF THE PRODUCTS KNOWS THEM
  private RID        bike;
  private RID        wheel;
  private RID        order;
  private RID        other;

  @BeforeEach
  void setup() {
    FileUtils.deleteRecursively(new File(ROOT));
    products = new DatabaseFactory(ROOT + "products").create();
    orders = new DatabaseFactory(ROOT + "orders").create();
    products.command("sql", "CREATE VERTEX TYPE Product");
    products.command("sql", "CREATE PROPERTY Product.name STRING");
    products.command("sql", "CREATE INDEX ON Product (name) UNIQUE");
    products.command("sql", "CREATE EDGE TYPE Has");
    orders.command("sql", "CREATE VERTEX TYPE Order");
    orders.command("sql", "CREATE EDGE TYPE Contains");
    orders.command("sql", "CREATE EDGE TYPE Follows");
    orders.command("sql", "CREATE DATABASE LINK TO products");
    products.transaction(() -> {
      final MutableVertex b = products.newVertex("Product").set("name", "bike").save();
      final MutableVertex w = products.newVertex("Product").set("name", "wheel").save();
      b.newEdge("Has", w, "quantity", 2);
      bike = b.getIdentity();
      wheel = w.getIdentity();
    });
    orders.transaction(() -> {
      final MutableVertex o1 = orders.newVertex("Order").set("name", "o1").save();
      final MutableVertex o2 = orders.newVertex("Order").set("name", "o2").save();
      o1.newEdge("Contains", linked(bike), "price", 10);
      o2.newEdge("Contains", linked(bike), "price", 20);
      o2.newEdge("Contains", linked(wheel), "price", 5);
      o1.newEdge("Follows", o2);
      order = o1.getIdentity();
      other = o2.getIdentity();
    });
    ordersGraph = ArcadeGraph.open(orders);
    productsGraph = ArcadeGraph.open(products);
  }

  @AfterEach
  void teardown() {
    for (final Database database : new Database[] { orders, products }) {
      if (database.isTransactionActive())
        database.rollback();
      database.drop();
    }
    FileUtils.deleteRecursively(new File(ROOT));
  }

  private RID linked(final RID product) {
    return DatabaseLinks.newRID(orders, "products", product);
  }

  private GraphTraversalSource g() {
    return ordersGraph.traversal();
  }

  @Test
  void theEdgesAreFollowedIntoTheLinkedDatabase() {
    assertThat(g().V().hasLabel("Order").has("name", "o1").out("Contains").values("name").toList()).containsExactly("bike");
    assertThat(g().V().hasLabel("Order").out("Contains").values("name").toList()).containsExactlyInAnyOrder("bike", "bike", "wheel");
    assertThat(g().V().hasLabel("Order").outE("Contains").inV().values("name").toList()).containsExactlyInAnyOrder("bike", "bike", "wheel");
    assertThat(g().V().has("Order", "name", "o1").out().values("name").toList()).containsExactlyInAnyOrder("bike", "o2");
    assertThat(g().V().has("Order", "name", "o1").out("Contains").out("Has").values("name").toList()).containsExactly("wheel");
    assertThat(g().V().has("Order", "name", "o1").out("Contains").outE("Has").values("quantity").toList()).containsExactly(2);
    assertThat(g().V().has("Order", "name", "o1").repeat(__.out()).emit().values("name").toList())
        .containsExactlyInAnyOrder("bike", "o2", "wheel", "bike", "wheel", "wheel");
  }

  @Test
  void theEdgesAreFollowedBack() {
    assertThat(g().V().has("Order", "name", "o1").out("Contains").in("Contains").values("name").toList()).containsExactlyInAnyOrder("o1", "o2");
    assertThat(g().V().has("Order", "name", "o1").out("Contains").inE("Contains").values("price").toList()).containsExactlyInAnyOrder(10, 20);
    assertThat(g().V().has("Order", "name", "o1").out("Contains").both().values("name").toList()).containsExactlyInAnyOrder("o1", "o2", "wheel");
    assertThat(g().V().has("Order", "name", "o1").out("Contains").inE("Contains").outV().dedup().count().next()).isEqualTo(2L);

    // FROM THE TARGET, WHERE THE EDGES ARE KNOWN TOO
    final GraphTraversalSource p = productsGraph.traversal();
    assertThat(p.V().has("Product", "name", "bike").in("Contains").values("name").toList()).containsExactlyInAnyOrder("o1", "o2");
    assertThat(p.V().has("Product", "name", "wheel").in("Contains").values("name").toList()).containsExactly("o2");
    assertThat(p.V().has("Product", "name", "bike").inE("Contains").values("price").toList()).containsExactlyInAnyOrder(10, 20);
    assertThat(p.V().has("Product", "name", "bike").inE("Contains").outV().out("Follows").values("name").toList()).containsExactly("o2");
  }

  @Test
  void theFiltersApplyToTheLinkedElements() {
    assertThat(g().V().hasLabel("Order").out("Contains").has("name", "wheel").count().next()).isEqualTo(1L);
    assertThat(g().V().hasLabel("Order").out("Contains").hasLabel("Product").count().next()).isEqualTo(3L);
    assertThat(g().V().hasLabel("Order").out().hasLabel("Order").count().next()).isEqualTo(1L);
    assertThat(g().V().hasLabel("Order").outE("Contains").has("price", P.gt(5)).inV().dedup().values("name").toList()).containsExactly("bike");
    assertThat(g().V().hasLabel("Order").where(__.out("Contains").has("name", "wheel")).values("name").toList()).containsExactly("o2");
    assertThat(g().V().hasLabel("Order").where(__.outE("Contains").count().is(P.gt(1))).values("name").toList()).containsExactly("o2");
    assertThat(g().V().hasLabel("Order").out("Contains").hasId(linked(wheel).toString()).count().next()).isEqualTo(1L);
    assertThat(g().V(order).out("Contains").where(__.inE("Contains").count().is(2L)).values("name").toList()).containsExactly("bike");
  }

  @Test
  void theCountsHoldTheLinkedElements() {
    assertThat(g().V().hasLabel("Order").out("Contains").count().next()).isEqualTo(3L);
    assertThat(g().V().hasLabel("Order").outE("Contains").count().next()).isEqualTo(3L);
    assertThat(g().V().count().next()).as("the vertices of this database").isEqualTo(2L);
    assertThat(g().E().hasLabel("Contains").count().next()).isEqualTo(3L);
    assertThat(g().E().hasLabel("Contains").inV().dedup().values("name").toList()).containsExactlyInAnyOrder("bike", "wheel");
    assertThat(g().E().count().next()).isEqualTo(4L);
    assertThat(g().V().hasLabel("Order").out("Contains").groupCount().by("name").next()).isEqualTo(Map.of("bike", 2L, "wheel", 1L));
    assertThat(productsGraph.traversal().V().hasLabel("Product").in("Contains").count().next()).isEqualTo(3L);
  }

  @Test
  void theIdsAreTheOnesOfTheStartingDatabase() {
    final Vertex vertex = g().V(order).out("Contains").next();
    assertThat(vertex.id()).hasToString(linked(bike).toString());
    assertThat(vertex.label()).isEqualTo("Product");
    assertThat(g().V(vertex.id()).values("name").toList()).containsExactly("bike");
    assertThat(g().V(vertex.id().toString()).out("Has").values("name").toList()).containsExactly("wheel");
    assertThat(g().V(vertex).in("Contains").count().next()).isEqualTo(2L);

    final Object edge = g().V(order).out("Contains").outE("Has").id().next();
    assertThat(g().E(edge).inV().id().next()).hasToString(linked(wheel).toString());

    final Map<Object, Object> map = g().V(order).out("Contains").elementMap().next();
    assertThat(map).containsEntry("name", "bike").containsEntry(T.label, "Product");
    assertThat(map.get(T.id)).hasToString(linked(bike).toString());

    final Path path = g().V(order).out("Contains").out("Has").path().by("name").next();
    assertThat(path.objects()).isEqualTo(List.of("o1", "bike", "wheel"));
  }

  @Test
  void theQueryEngineReturnsTheLinkedRecords() {
    final List<String> rids = new ArrayList<>();
    try (final ResultSet rs = orders.query("gremlin", "g.V().has('Order','name','o1').out('Contains')")) {
      while (rs.hasNext()) {
        final Result result = rs.next();
        rids.add(result.getIdentity().get().toString());
        assertThat(result.<String>getProperty("name")).isEqualTo("bike");
      }
    }
    assertThat(rids).containsExactly(linked(bike).toString());
    try (final ResultSet rs = orders.query("gremlin", "g.V('" + linked(bike) + "').out('Has').values('name')")) {
      assertThat(rs.next().<String>getProperty("result")).isEqualTo("wheel");
    }
  }

  @Test
  void aLinkPropertyLeadsToTheLinkedRecord() {
    orders.transaction(() -> order.asVertex().modify().set("favorite", linked(bike)).save());
    final Object favorite = g().V(order).values("favorite").next();
    assertThat(favorite).hasToString(linked(bike).toString());
    assertThat(g().V(favorite).values("name").next()).isEqualTo("bike");
  }

  @Test
  void theEdgesAreCreatedAndDeletedOnBothSides() {
    g().V(order).addE("Contains").to(__.V(linked(wheel))).property("price", 7).iterate();
    ordersGraph.tx().commit();
    assertThat(productsGraph.traversal().V(wheel).in("Contains").values("name").toList()).containsExactlyInAnyOrder("o1", "o2");
    productsGraph.tx().rollback();

    g().V(order).outE("Contains").has("price", 7).drop().iterate();
    ordersGraph.tx().commit();
    assertThat(productsGraph.traversal().V(wheel).in("Contains").values("name").toList()).containsExactly("o2");
    productsGraph.tx().rollback();

    g().V(other).drop().iterate();
    ordersGraph.tx().commit();
    assertThat(productsGraph.traversal().V(wheel).in("Contains").toList()).isEmpty();
    assertThat(productsGraph.traversal().V(bike).in("Contains").values("name").toList()).containsExactly("o1");
    productsGraph.tx().rollback();
  }

  @Test
  void theLinkedElementsCannotBeChanged() {
    assertThatThrownBy(() -> g().V(order).out("Contains").property("name", "car").iterate()).hasStackTraceContaining("through a database link");
    ordersGraph.tx().rollback();
    assertThatThrownBy(() -> g().V(order).out("Contains").drop().iterate()).hasStackTraceContaining("through a database link");
    ordersGraph.tx().rollback();
    assertThatThrownBy(() -> g().V(linked(bike)).addE("Contains").to(__.V(order)).iterate()).hasStackTraceContaining("through a database link");
    ordersGraph.tx().rollback();
    assertThat(productsGraph.traversal().V(bike).values("name").next()).isEqualTo("bike");
  }

  @Test
  void aGraphAnalyticalViewDoesNotHideTheLinkedVertices() {
    orders.command("sql", "CREATE GRAPH ANALYTICAL VIEW v VERTEX TYPES (Order) EDGE TYPES (Contains, Follows)").close();
    // UNTIL IT IS BUILT THE TRAVERSALS WOULD NOT USE IT WHATEVER IT HOLDS
    assertThat(GraphAnalyticalViewRegistry.get(orders, "v").awaitReady(1, TimeUnit.MINUTES)).isTrue();
    assertThat(g().V().hasLabel("Order").out("Contains").values("name").toList()).containsExactlyInAnyOrder("bike", "bike", "wheel");
    assertThat(g().V(order).out().out().values("name").toList()).containsExactlyInAnyOrder("wheel", "bike", "wheel");
    assertThat(g().V().hasLabel("Order").where(__.outE("Contains").count().is(P.gt(1))).values("name").toList()).containsExactly("o2");
  }

  @Test
  void aTargetThatIsNotOpenFailsTheTraversal() {
    productsGraph.tx().rollback();
    products.close();
    try {
      assertThatThrownBy(() -> g().V(order).out("Contains").values("name").toList()).hasStackTraceContaining("products");
      ordersGraph.tx().rollback();
    } finally {
      products = new DatabaseFactory(ROOT + "products").open();
    }
  }
}
