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

import com.arcadedb.event.BeforeRecordCreateListener;
import com.arcadedb.event.BeforeRecordDeleteListener;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.DatabaseLinkException;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.event.AfterRecordReadListener;
import com.arcadedb.event.BeforeRecordUpdateListener;
import com.arcadedb.exception.LinkedCommitIncompleteException;
import com.arcadedb.exception.NeedRetryException;
import com.arcadedb.exception.RecordVetoedException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.EdgeSegment;
import com.arcadedb.graph.GhostEdgeReporter;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.graph.VertexInternal;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.LocalSchema;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.utility.FailPoints;
import com.arcadedb.utility.FileUtils;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Edges of a bidirectional type between two databases (issue #15819): the edge is stored in the database of its source, the vertex of the
 * other database holds a pointer to it, and one commit writes both.
 */
class CrossDatabaseTwoSidedEdgesTest {
  private static final String ROOT = "target/databases/CrossDatabaseTwoSidedEdgesTest";

  private Database orders;
  private Database products;
  private RID      order;
  private RID      bike;

  @BeforeEach
  void setUp() {
    FileUtils.deleteRecursively(new File(ROOT));
    orders = new DatabaseFactory(ROOT + "/live/orders").create();
    products = new DatabaseFactory(ROOT + "/live/products").create();
    products.getSchema().createVertexType("Product");
    products.getSchema().createEdgeType("Has");
    orders.getSchema().createVertexType("Order");
    orders.getSchema().createEdgeType("Contains");
    DatabaseLinks.create(orders, "products");
    products.transaction(() -> bike = products.newVertex("Product").set("name", "bike").save().getIdentity());
    orders.transaction(() -> order = orders.newVertex("Order").set("name", "order").save().getIdentity());
  }

  @AfterEach
  void tearDown() {
    FailPoints.disarmAll();
    for (final Database db : new Database[] { orders, products })
      if (db != null && db.isOpen()) {
        while (db.isTransactionActive())
          db.rollback();
        db.drop();
      }
    FileUtils.deleteRecursively(new File(ROOT));
  }

  // ------------------------------------------------------------------------------------------------------------------------------
  // ONE COMMIT, TWO DATABASES
  // ------------------------------------------------------------------------------------------------------------------------------

  /** The edge of the other database is a part of the delete, so a caller that handles its failure cannot commit that part (#16051). */
  @Test
  void aDeleteOfTheVertexThatFailsHalfWayDoesNotDeleteTheEdgeOfTheOtherDatabase() {
    products.transaction(() -> products.newVertex("Product").set("name", "other").save().newEdge("Has", bike));
    final RID edge = connect("quantity", 3);
    final BeforeRecordDeleteListener failing = record -> {
      throw new IllegalStateException("not now");
    };
    products.getSchema().getType("Has").getEvents().registerListener(failing);
    try {
      products.begin();
      assertThatThrownBy(() -> bike.asVertex().delete()).hasStackTraceContaining("not now");
      assertThatThrownBy(products::commit).isInstanceOf(RuntimeException.class);
    } finally {
      products.getSchema().getType("Has").getEvents().unregisterListener(failing);
    }
    orders.transaction(() -> assertThat(edge.asEdge(true).getInVertex().getString("name")).isEqualTo("bike"));
    products.transaction(() -> assertThat(bike.asVertex().countEdges(Vertex.DIRECTION.IN, "Contains")).isEqualTo(1));
  }

  @Test
  void theEdgeIsReadFromBothDatabases() {
    final RID edge = connect("quantity", 3);
    assertConnected(orders, products, edge);

    products.transaction(() -> {
      final Vertex p = bike.asVertex();
      final Edge in = p.getEdges(Vertex.DIRECTION.IN).iterator().next();
      assertThat(in.getTypeName()).isEqualTo("Contains");
      assertThat(in.getInteger("quantity")).isEqualTo(3);
      assertThat(in.getIn()).isEqualTo(bike);
      assertThat(in.getOut()).isEqualTo(DatabaseLinks.newRID(products, "orders", order));
      assertThat(in.getOutVertex().getString("name")).isEqualTo("order");
      assertThat(p.getEdges(Vertex.DIRECTION.IN, "Contains")).hasSize(1);
      assertThat(p.getEdges(Vertex.DIRECTION.IN, "Has")).isEmpty();
      assertThat(p.getEdges(Vertex.DIRECTION.IN, "Has", "Contains")).hasSize(1);
      assertThat(p.getVertices(Vertex.DIRECTION.IN, "Contains")).hasSize(1);
      assertThat(p.countEdges(Vertex.DIRECTION.IN, "Contains")).isEqualTo(1);
      assertThat(p.countEdges(Vertex.DIRECTION.IN)).isEqualTo(1);
      assertThat(p.countEdges(Vertex.DIRECTION.OUT, "Contains")).isZero();

      // WHATEVER THE WAY IT IS WRITTEN, A PATTERN STARTS FROM THE END THIS DATABASE HAS
      final List<String> wrong = new ArrayList<>();
      for (final String pattern : new String[] { "(p:Product)<-[:Contains]-(o)", "(p:Product)<-[c:Contains]-(o)", "(o)-[c:Contains]->(p:Product)",
          "(o:Order)-[c:Contains]->(p:Product)", "(p:Product)<-[c:Contains]-(o:Order)", "(o)-[c:Contains]->(p)", "(p)<-[:Contains]-(o)",
          "(o:Order)-[:Contains]->(p)", "(p:Product)<--(o)", "(o)-->(p:Product)", "(p:Product)--(o)", "(o)--(p:Product)", "(p:Product)-[:Contains]-(o)",
          "(o)-[:Contains]-(p:Product)", "(p:Product)<-[:Contains*1..2]-(o)", "(o)-[:Contains*1..2]->(p:Product)", "(p:Product)<-[*1..2]-(o)",
          "(p:Product {name: 'bike'})<-[:Contains]-(o {name: 'order'})" })
        for (final String query : new String[] { "MATCH " + pattern + " RETURN o.name AS v", "MATCH (p:Product) MATCH " + pattern + " RETURN o.name AS v",
            "MATCH (p:Product) OPTIONAL MATCH " + pattern + " RETURN o.name AS v", "MATCH " + pattern + " WITH o, count(*) AS c RETURN o.name AS v",
            "MATCH x = " + pattern + " RETURN o.name AS v",
            "MATCH x = " + pattern + " RETURN [n IN nodes(x) WHERE n.name <> 'bike' | n.name][0] AS v" })
          if (!List.of("order").equals(values(products, "cypher", query)))
            wrong.add(query + " " + values(products, "cypher", query));
      assertThat(wrong).as(String.join("\n", wrong)).isEmpty();
      assertThat(values(products, "cypher", "MATCH x = (o)-[:Contains]->(p:Product) RETURN [n IN nodes(x) | n.name] AS v"))
          .as("the path is in the written order").containsExactly(List.of("order", "bike"));
      assertThat(values(products, "cypher", "MATCH x = (p:Product)<-[:Contains]-(o) RETURN [n IN nodes(x) | n.name] AS v"))
          .containsExactly(List.of("bike", "order"));
      assertThat(values(products, "cypher", "MATCH (p:Product)<-[c:Contains]-(o) RETURN c.quantity AS v")).containsExactly(3);
      assertThat(values(products, "cypher", "MATCH (p:Product)<-[c:Contains]-() RETURN count(c) AS v")).containsExactly(1L);
      assertThat(values(products, "sql", "SELECT in('Contains')[0].name AS v FROM Product")).containsExactly("order");
      assertThat(values(products, "sql", "SELECT inE('Contains').size() AS v FROM Product")).containsExactly(1);
    });

    // THE ONE EDGE IS NOT GIVEN TWICE, AND IT IS THE LOCAL ONE
    orders.transaction(() -> {
      final Vertex p = linkedBike().asVertex();
      assertThat(p.getEdges(Vertex.DIRECTION.IN).toList()).extracting(Edge::getIdentity).containsExactly(edge);
      assertThat(p.getVertices(Vertex.DIRECTION.IN).toList()).extracting(Vertex::getIdentity).containsExactly(order);
      assertThat(p.countEdges(Vertex.DIRECTION.IN, "Contains")).isEqualTo(1);
      assertThat(values(orders, "cypher", "MATCH (o:Order)-[:Contains]->(p)<-[c]-(x) RETURN x.name AS v")).isEmpty();
      assertThat(values(orders, "cypher", "MATCH (o:Order)-[:Contains]->(p) MATCH (p)<-[c:Contains]-(x) RETURN x.name AS v")).containsExactly("order");
      assertThat(values(orders, "cypher", "MATCH (o:Order)-[:Contains]->(p) MATCH (p)--(x) RETURN x.name AS v")).containsExactly("order");
    });
  }

  @Test
  void queriesCreateAndDeleteTheEdge() {
    for (final String[] statements : new String[][] {
        { "sql", "CREATE EDGE Contains FROM " + order + " TO " + linkedBike(), "sql", "DELETE FROM Contains" },
        { "sql", "CREATE EDGE Contains FROM " + order + " TO " + linkedBike() + " SET quantity = 1", "cypher", "MATCH ()-[c:Contains]->() DELETE c" },
        { "cypher", "MATCH (o:Order) MATCH (p) WHERE elementId(p) = '" + linkedBike() + "' CREATE (o)-[:Contains]->(p)", "cypher",
            "MATCH (o:Order)-[c:Contains]->() DELETE c" } }) {
      orders.transaction(() -> orders.command(statements[0], statements[1]).close());
      assertThat(pointers(products)).as(statements[1]).hasSize(1);
      orders.transaction(() -> orders.command(statements[2], statements[3]).close());
      assertThat(pointers(products)).as(statements[3]).isEmpty();
      assertThat(orders.countType("Contains", true)).as(statements[3]).isZero();
    }
  }

  /** A label write deletes the vertex and creates it again with its edges, under other RIDs: the edge is the source's, which does it. */
  @Test
  void aLabelWriteOnTheSourceKeepsTheEdgeOnBothSides() {
    connect("quantity", 3);
    orders.transaction(() -> orders.command("cypher", "MATCH (n:Order) SET n:Special").close());
    orders.transaction(() -> {
      assertThat(values(orders, "cypher", "MATCH (o:Special)-[c:Contains]->(p) RETURN [o.name, c.quantity, p.name] AS v"))
          .containsExactly(List.of("order", 3, "bike"));
      assertThat(orders.countType("Contains", true)).isEqualTo(1);
    });
    products.transaction(() -> assertThat(values(products, "cypher", "MATCH (o)-[c:Contains]->(p:Product) RETURN [o.name, c.quantity, p.name] AS v"))
        .containsExactly(List.of("order", 3, "bike")));
    assertThat(pointers(products)).hasSize(1);
  }

  /** The target cannot create the edge again in the source: refused with nothing written, even for a caller that commits all the same. */
  @Test
  void aLabelWriteOnTheTargetIsRefusedBeforeItWrites() {
    final RID edge = connect("quantity", 3);
    products.transaction(() -> assertThatThrownBy(() -> products.command("cypher", "MATCH (n:Product) SET n:Special").close())
        .hasStackTraceContaining("is stored in a linked database"));
    assertConnected(orders, products, edge);
    products.transaction(() -> assertThat(values(products, "cypher", "MATCH (n:Product) RETURN n.name AS v")).containsExactly("bike"));
  }

  /** The async executor writes the two sides of an edge in two tasks, one per vertex: over a link it is one, and both are there at the end. */
  @Test
  void edgesCreatedAsynchronouslyAreOnBothSides() {
    final AtomicInteger errors = new AtomicInteger();
    orders.async().setParallelLevel(4);
    orders.async().setCommitEvery(7);
    orders.async().onError(e -> errors.incrementAndGet());
    orders.transaction(() -> {
      final Vertex source = orders.lookupByRID(order, true).asVertex();
      for (int i = 0; i < 100; i++)
        orders.async().newEdge(source, "Contains", linkedBike(), false, null);
    });
    orders.async().waitCompletion();
    assertThat(errors.get()).isZero();
    assertThat(orders.countType("Contains", true)).isEqualTo(100);
    assertThat(pointers(products)).hasSize(100).doesNotHaveDuplicates();
  }

  /** One transaction that writes edges into two linked databases commits in the three of them, or in none. */
  @Test
  void oneCommitWritesTwoLinkedDatabases() {
    final Database makers = new DatabaseFactory(ROOT + "/live/makers").create();
    try {
      makers.getSchema().createVertexType("Maker");
      DatabaseLinks.createUnidirectional(orders, "makers");
      DatabaseLinks.createUnidirectional(makers, "orders");
      final RID[] maker = new RID[1];
      makers.transaction(() -> maker[0] = makers.newVertex("Maker").set("name", "maker").save().getIdentity());
      final RID linkedMaker = DatabaseLinks.newRID(orders, "makers", maker[0]);

      // THE VERTEX OF THE THIRD DATABASE GOES WHILE THE TRANSACTION RUNS: THE COMMIT FAILS THERE, AND LEAVES NOTHING IN THE OTHER TWO
      orders.begin();
      orders.lookupByRID(order, true).asVertex().modify().newEdge("Contains", linkedBike());
      orders.lookupByRID(order, true).asVertex().modify().newEdge("Contains", linkedMaker);
      makers.transaction(() -> makers.lookupByRID(maker[0], true).delete());
      assertThatThrownBy(() -> orders.commit()).isInstanceOf(ConcurrentModificationException.class);
      assertThat(orders.countType("Contains", true)).isZero();
      assertThat(pointers(products)).isEmpty();

      makers.transaction(() -> maker[0] = makers.newVertex("Maker").set("name", "maker").save().getIdentity());
      orders.transaction(() -> {
        orders.lookupByRID(order, true).asVertex().modify().newEdge("Contains", linkedBike());
        orders.lookupByRID(order, true).asVertex().modify().newEdge("Contains", DatabaseLinks.newRID(orders, "makers", maker[0]));
      });
      assertThat(pointers(products)).hasSize(1);
      makers.transaction(() -> assertThat(values(makers, "cypher", "MATCH (m:Maker)<-[:Contains]-(o) RETURN o.name AS v")).containsExactly("order"));
      orders.transaction(() -> assertThat(values(orders, "cypher", "MATCH (o:Order)-[:Contains]->(x) RETURN x.name AS v"))
          .containsExactlyInAnyOrder("bike", "maker"));
    } finally {
      makers.drop();
    }
  }

  @Test
  void theTransactionReadsItsOwnPendingPointers() {
    final RID first = connect();
    orders.transaction(() -> {
      final Vertex p = linkedBike().asVertex();
      final MutableVertex other = orders.newVertex("Order").set("name", "other").save();
      final RID second = other.newEdge("Contains", linkedBike()).getIdentity();
      assertThat(p.getEdges(Vertex.DIRECTION.IN).toList()).extracting(Edge::getIdentity).containsExactlyInAnyOrder(first, second);
      assertThat(p.getVertices(Vertex.DIRECTION.IN, "Contains").toList()).extracting(Vertex::getIdentity)
          .containsExactlyInAnyOrder(order, other.getIdentity());
      assertThat(p.countEdges(Vertex.DIRECTION.IN)).isEqualTo(2);
      assertThat(p.countEdges(Vertex.DIRECTION.OUT)).isZero();

      first.asEdge().delete();
      assertThat(p.getEdges(Vertex.DIRECTION.IN).toList()).extracting(Edge::getIdentity).containsExactly(second);
      second.asEdge().delete();
      assertThat(p.getEdges(Vertex.DIRECTION.IN).toList()).isEmpty();
      assertThat(p.countEdges(Vertex.DIRECTION.BOTH)).isZero();
    });
    assertThat(pointers(products)).isEmpty();
  }

  @Test
  void aRollbackWritesNothing() {
    orders.begin();
    order.asVertex().newEdge("Contains", linkedBike());
    orders.rollback();
    assertThat(pointers(products)).isEmpty();

    final RID edge = connect();
    orders.begin();
    edge.asEdge().delete();
    orders.rollback();
    assertConnected(orders, products, edge);
  }

  @Test
  void aFailedStatementTakesItsPointersBack() {
    orders.getSchema().getType("Contains").createProperty("quantity", Integer.class).setMax("10");
    orders.transaction(() -> {
      orders.command("sql", "CREATE EDGE Contains FROM " + order + " TO " + linkedBike() + " SET quantity = 1").close();
      assertThatThrownBy(() -> orders.command("sqlscript",
          "CREATE EDGE Contains FROM " + order + " TO " + linkedBike() + " SET quantity = 2; "
              + "CREATE EDGE Contains FROM " + order + " TO " + linkedBike() + " SET quantity = 99;").close())
          .isInstanceOf(Exception.class);
    });
    assertThat(pointers(products)).hasSize((int) orders.countType("Contains", true));
  }

  @Test
  void theCallersTransactionOnTheOtherDatabaseIsLeftAlone() {
    products.begin();
    products.newVertex("Product").set("name", "pending").save();
    final RID edge = connect();
    assertThat(products.isTransactionActive()).isTrue();
    products.rollback();
    assertThat(products.countType("Product", true)).isEqualTo(1);
    assertConnected(orders, products, edge);
  }

  @Test
  void aConflictInTheLinkedDatabaseRollsBothBack() throws Exception {
    orders.begin();
    order.asVertex().newEdge("Contains", linkedBike());
    final Thread other = new Thread(() -> products.transaction(() -> bike.asVertex().delete()));
    other.start();
    other.join();
    assertThatThrownBy(() -> orders.commit()).isInstanceOf(ConcurrentModificationException.class);
    assertThat(orders.isTransactionActive()).isFalse();
    assertThat(orders.countType("Contains", true)).isZero();
    assertThat(pendingNotes(orders)).isZero();
  }

  @Test
  void aConflictInTheSourceDatabaseRollsBothBack() throws Exception {
    orders.begin();
    final MutableVertex o = order.asVertex().modify();
    o.set("name", "mine").save();
    o.newEdge("Contains", linkedBike());
    final Thread other = new Thread(() -> orders.transaction(() -> order.asVertex().modify().set("name", "theirs").save()));
    other.start();
    other.join();
    assertThatThrownBy(() -> orders.commit()).isInstanceOf(ConcurrentModificationException.class);
    assertThat(pointers(products)).isEmpty();
    assertThat(products.isTransactionActive()).isFalse();
  }

  @Test
  void concurrentWritersOnBothSidesLeaveTheTwoDatabasesInAgreement() throws Exception {
    final int perThread = 40;
    final List<Throwable> errors = new ArrayList<>();
    final List<Thread> threads = new ArrayList<>();
    final RID linkedOrder = DatabaseLinks.newRID(products, "orders", order);
    for (int t = 0; t < 4; t++) {
      final boolean fromOrders = t % 2 == 0;
      final Thread thread = new Thread(() -> {
        try {
          for (int i = 0; i < perThread; i++) {
            if (fromOrders)
              orders.transaction(() -> order.asVertex().newEdge("Contains", linkedBike()), false, 200);
            else
              products.transaction(() -> bike.asVertex().newEdge("Has", linkedOrder), false, 200);
          }
        } catch (final Throwable e) {
          synchronized (errors) {
            errors.add(e);
          }
        }
      });
      threads.add(thread);
      thread.start();
    }
    for (final Thread thread : threads)
      thread.join();

    assertThat(errors).isEmpty();
    assertThat(pointers(products)).hasSize(2 * perThread).doesNotHaveDuplicates();
    orders.transaction(() -> assertThat(order.asVertex().countEdges(Vertex.DIRECTION.IN, "Has")).isEqualTo(2 * perThread));
    // A COMMIT DELETES THE NOTES OF THE ONES BEFORE IT
    assertThat(pendingNotes(orders) + pendingNotes(products)).isLessThan(20);
  }

  // ------------------------------------------------------------------------------------------------------------------------------
  // DELETES
  // ------------------------------------------------------------------------------------------------------------------------------

  @Test
  void deletingTheSourceVertexRemovesThePointer() {
    connect();
    orders.transaction(() -> order.asVertex().delete());
    assertThat(pointers(products)).isEmpty();
    assertThat(orders.countType("Contains", true)).isZero();
  }

  @Test
  void deletingTheLinkedVertexInItsDatabaseDeletesTheEdge() {
    connect();
    products.transaction(() -> bike.asVertex().delete());
    assertThat(orders.countType("Contains", true)).isZero();
    orders.transaction(() -> assertThat(order.asVertex().countEdges(Vertex.DIRECTION.OUT)).isZero());
    assertThat(products.countType("Product", true)).isZero();
  }

  @Test
  void deletingAVertexWithTheOtherDatabaseClosedIsRefused() {
    connect();
    orders.close();
    assertThatThrownBy(() -> products.transaction(() -> bike.asVertex().delete())).isInstanceOf(DatabaseLinkException.class);
    assertThat(products.countType("Product", true)).isEqualTo(1);
    orders = new DatabaseFactory(ROOT + "/live/orders").open();
    products.transaction(() -> bike.asVertex().delete());
    assertThat(orders.countType("Contains", true)).isZero();
  }

  @Test
  void movingTheSourceVertexMovesThePointer() {
    orders.getSchema().createVertexType("Archived");
    connect("quantity", 5);
    orders.transaction(() -> order = order.asVertex().moveToType("Archived"));
    products.transaction(() -> {
      final Edge in = bike.asVertex().getEdges(Vertex.DIRECTION.IN).iterator().next();
      assertThat(in.getOut()).isEqualTo(DatabaseLinks.newRID(products, "orders", order));
      assertThat(in.getInteger("quantity")).isEqualTo(5);
    });
    assertThat(pointers(products)).hasSize(1);
  }

  @Test
  void movingTheLinkedVertexIsRefusedBeforeAnythingIsWritten() {
    final RID edge = connect();
    products.getSchema().createVertexType("Retired");
    products.begin();
    assertThatThrownBy(() -> bike.asVertex().moveToType("Retired")).isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContaining("linked database");
    products.commit();
    assertConnected(orders, products, edge);
  }

  // ------------------------------------------------------------------------------------------------------------------------------
  // REFUSALS
  // ------------------------------------------------------------------------------------------------------------------------------

  @Test
  void aLinkBackIsNeeded() {
    DatabaseLinks.drop(products, "orders");
    orders.begin();
    assertThatThrownBy(() -> order.asVertex().newEdge("Contains", linkedBike())).isInstanceOf(DatabaseLinkException.class)
        .hasMessageContaining("'products' has no link to 'orders'").hasMessageContaining("UNIDIRECTIONAL");
    orders.commit();
    assertThat(orders.countType("Contains", true)).as("nothing was stored before the refusal").isZero();
  }

  /** Dropping a link must not leave a database with vertices and edges it cannot delete, nor half an edge in the other one. */
  @Test
  void anEdgeIsDeletedOnBothSidesAfterALinkIsDropped() {
    for (final boolean linkBack : new boolean[] { true, false })
      for (final String[] delete : new String[][] { { "orders", "DELETE FROM Contains" }, { "orders", "DELETE FROM Order WHERE name = 'x'" },
          { "products", "DELETE FROM Product WHERE name = 'y'" } }) {
        final String as = delete[1] + (linkBack ? " without the link back" : " without the link");
        final RID[] y = new RID[1];
        products.transaction(() -> y[0] = products.newVertex("Product").set("name", "y").save().getIdentity());
        orders.transaction(() -> orders.newVertex("Order").set("name", "x").save().newEdge("Contains", DatabaseLinks.newRID(orders, "products", y[0])));
        DatabaseLinks.drop(linkBack ? products : orders, linkBack ? "orders" : "products");

        final Database db = delete[0].equals("orders") ? orders : products;
        db.transaction(() -> db.command("sql", delete[1]).close());
        assertThat(orders.countType("Contains", true)).as(as).isZero();

        DatabaseLinks.createUnidirectional(linkBack ? products : orders, linkBack ? "orders" : "products");
        if (db == orders)
          products.transaction(() -> assertThat(y[0].asVertex().countEdges(Vertex.DIRECTION.IN)).as(as).isZero());
        else
          orders.transaction(() -> assertThat(values(orders, "sql", "SELECT out('Contains').size() AS v FROM Order WHERE name = 'x'")).as(as).containsExactly(0));
        orders.transaction(() -> orders.command("sql", "DELETE FROM Order WHERE name = 'x'").close());
        products.transaction(() -> products.command("sql", "DELETE FROM Product WHERE name = 'y'").close());
      }
  }

  /** The other database is gone for good: what is left here can be deleted once the link is dropped. */
  @Test
  void theLocalSideIsDeletedWhenTheOtherDatabaseIsGone() {
    final RID edge = connect();
    products.transaction(() -> products.newVertex("Product").save().newEdge("Has", DatabaseLinks.newRID(products, "orders", order)));
    products.drop();
    orders.begin();
    assertThatThrownBy(() -> orders.lookupByRID(edge, true).delete()).isInstanceOf(DatabaseLinkException.class).hasMessageContaining("not available");
    orders.rollback();

    DatabaseLinks.drop(orders, "products");
    orders.transaction(() -> orders.lookupByRID(edge, true).delete());
    orders.transaction(() -> orders.lookupByRID(order, true).delete());
    assertThat(orders.countType("Order", true) + orders.countType("Contains", true)).isZero();
  }

  @Test
  void aTransactionWithExplicitLocksChangesAnEdge() {
    for (int i = 0; i < 2; i++) {
      orders.begin();
      orders.acquireLock().type("Order").type("Contains").lock();
      final RID edge = order.asVertex().newEdge("Contains", linkedBike()).getIdentity();
      orders.commit();
      assertConnected(orders, products, edge);
      orders.begin();
      orders.acquireLock().type("Order").type("Contains").lock();
      edge.asEdge().delete();
      orders.commit();
      assertThat(pointers(products)).isEmpty();
    }
  }

  /** With the probe on, and in a one-hop count, the bucket of the edge is asked whether it holds the edge: it is one of the other database. */
  @Test
  void anEdgeOfTheOtherDatabaseIsNotTakenForAGhost() {
    final RID pointer = DatabaseLinks.newRID(products, "orders", connect());
    products.transaction(() -> {
      assertThat(GhostEdgeReporter.edgeRecordExists(products, pointer)).isTrue();
      assertThat(GhostEdgeReporter.edgeRecordExists(products, new RID(pointer.getBucketId(), pointer.getPosition() + 1))).isFalse();
    });
    for (final boolean probe : new boolean[] { false, true }) {
      products.getConfiguration().setValue(GlobalConfiguration.GRAPH_GHOST_EDGE_PROBE, probe);
      products.transaction(() -> {
        assertThat(values(products, "cypher", "MATCH (p:Product)<-[:Contains*1..3]-(o) RETURN o.name AS v")).containsExactly("order");
        for (final String type : new String[] { ":Contains", "" }) {
          assertThat(values(products, "cypher", "MATCH (p:Product) RETURN COUNT { (p)<-[" + type + "]-() } AS v")).containsExactly(1L);
          assertThat(values(products, "cypher", "MATCH (p:Product) RETURN COUNT { (p)<-[" + type + "]-(:Order) } AS v")).containsExactly(1L);
          assertThat(values(products, "cypher", "MATCH (p:Product) WHERE EXISTS { (p)<-[" + type + "]-(:Order) } RETURN p.name AS v")).containsExactly("bike");
          assertThat(values(products, "cypher", "MATCH (p:Product) WHERE (p)<-[" + type + "]-() RETURN p.name AS v")).containsExactly("bike");
        }
      });
    }
  }

  @Test
  void aVertexWithManyLinkedEdgesBecomesASuperNode() {
    products.getConfiguration().setValue(GlobalConfiguration.GRAPH_SUPERNODE_THRESHOLD, 200);
    final AtomicInteger total = new AtomicInteger();
    Awaitility.await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(1)).until(() -> {
      orders.transaction(() -> {
        for (int i = 0; i < 200; i++)
          order.asVertex().newEdge("Contains", linkedBike());
      });
      total.addAndGet(200);
      return products.getSchema().getBuckets().stream().anyMatch(bucket -> bucket.getName().contains("_sn_stripe_"));
    });
    products.transaction(() -> assertThat(bike.asVertex().countEdges(Vertex.DIRECTION.IN)).isEqualTo(total.get()));
  }

  @Test
  void lightweightTypesHaveToBeUnidirectional() {
    orders.getSchema().buildEdgeType().withName("Likes").withLightweight(true).create();
    orders.begin();
    assertThatThrownBy(() -> order.asVertex().newEdge("Likes", linkedBike())).isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContaining("LIGHTWEIGHT");
    assertThat(order.asVertex().countEdges(Vertex.DIRECTION.OUT)).isZero();
    orders.rollback();
  }

  @Test
  void aMissingDestinationIsRefusedAtOnce() {
    final RID missing = DatabaseLinks.newRID(orders, "products", new RID(bike.getBucketId(), 999_999));
    orders.begin();
    assertThatThrownBy(() -> order.asVertex().newEdge("Contains", missing)).isInstanceOf(RuntimeException.class);
    orders.commit();
    assertThat(orders.countType("Contains", true)).isZero();
  }

  @Test
  void aUserWithoutTheOtherDatabaseDoesNotSeeItsEdges() {
    connect();
    products.transaction(() -> bike.asVertex().newEdge("Has", products.newVertex("Product").set("name", "wheel").save()));
    final DatabaseContext.DatabaseContextTL onProducts = DatabaseContext.INSTANCE.getContext(products.getDatabasePath());
    onProducts.setCurrentUser(new OwnDatabaseOnly());
    try {
      products.begin();
      final Vertex p = bike.asVertex();
      assertThat(p.getEdges(Vertex.DIRECTION.IN).toList()).isEmpty();
      assertThat(p.getVertices(Vertex.DIRECTION.IN).toList()).isEmpty();
      assertThat(p.getEdges(Vertex.DIRECTION.IN, "Contains").toList()).isEmpty();
      assertThat(p.countEdges(Vertex.DIRECTION.IN)).isZero();
      assertThat(p.countEdges(Vertex.DIRECTION.BOTH)).isEqualTo(1);
      products.rollback();
    } finally {
      onProducts.setCurrentUser(null);
    }
  }

  /** The engine acts on the notes with its own rights, in both databases: no user writes them, whatever its grants. */
  @Test
  void aUserCannotTouchTheNotes() {
    final RID edge = connect();
    final DatabaseContext.DatabaseContextTL onOrders = DatabaseContext.INSTANCE.getContext(orders.getDatabasePath());
    onOrders.setCurrentUser(new OwnDatabaseOnly());
    try {
      orders.command("sql", "CREATE DOCUMENT TYPE Notes").close();
      for (final String sql : new String[] { "ALTER TYPE `DatabaseLinkPending` NAME Mine", "ALTER TYPE `DatabaseLinkPending` ALIASES Mine",
          "DROP TYPE `DatabaseLinkPending` UNSAFE" })
        assertThatThrownBy(() -> orders.command("sql", sql).close(), sql).hasStackTraceContaining("is reserved");
      orders.command("sql", "CREATE BUCKET forged").close();
      assertThatThrownBy(() -> orders.command("sql", "ALTER TYPE `DatabaseLinkPending` BUCKET +forged").close()).hasStackTraceContaining("is reserved");

      onOrders.setCurrentUser(null);
      orders.command("sql", "DROP TYPE `DatabaseLinkPending` UNSAFE").close();
      onOrders.setCurrentUser(new OwnDatabaseOnly());
      for (final String sql : new String[] { "CREATE DOCUMENT TYPE `DatabaseLinkPending`", "ALTER TYPE Notes ALIASES `DatabaseLinkPending`",
          "ALTER TYPE Notes NAME `DatabaseLinkPending`" })
        assertThatThrownBy(() -> orders.command("sql", sql).close(), sql).hasStackTraceContaining("is reserved");
    } finally {
      onOrders.setCurrentUser(null);
    }
    assertThat(orders.lookupByRID(edge, true)).isNotNull();
  }

  /** Nor through the bucket of the type, or the creation of the type that exists. */
  @Test
  void aUserCannotChangeTheTypeOfTheNotes() {
    connect();
    orders.command("sql", "CREATE DOCUMENT TYPE Notes").close();
    final String bucket = orders.getSchema().getType(LinkedCommit.PENDING_TYPE).getBuckets(false).getFirst().getName();
    final int buckets = orders.getSchema().getType(LinkedCommit.PENDING_TYPE).getBuckets(false).size();
    final DatabaseContext.DatabaseContextTL onOrders = DatabaseContext.INSTANCE.getContext(orders.getDatabasePath());
    onOrders.setCurrentUser(new OwnDatabaseOnly());
    try {
      for (final String sql : new String[] { "ALTER TYPE `DatabaseLinkPending` BUCKET -`" + bucket + "`",
          "CREATE DOCUMENT TYPE `DatabaseLinkPending` IF NOT EXISTS EXTENDS Notes",
          "CREATE DOCUMENT TYPE `DatabaseLinkPending` IF NOT EXISTS BUCKETS " + (buckets + 3) })
        try {
          orders.command("sql", sql).close();
        } catch (final Exception e) {
          assertThat(e).as(sql).hasStackTraceContaining("is reserved");
        }
    } finally {
      onOrders.setCurrentUser(null);
    }
    final var type = orders.getSchema().getType(LinkedCommit.PENDING_TYPE);
    assertThat(type.getBuckets(false)).hasSize(buckets).extracting(b -> b.getName()).contains(bucket);
    assertThat(type.getSuperTypes()).isEmpty();
  }

  /** The number of a link is taken under the lock of the schema, also when the database takes no lock for its other operations. */
  @Test
  void concurrentLinksTakeDifferentNumbers() throws Exception {
    final int threads = 8;
    final Database[] targets = new Database[threads];
    GlobalConfiguration.BACKUP_ENABLED.setValue(false);
    try {
      for (int i = 0; i < threads; i++)
        targets[i] = new DatabaseFactory(ROOT + "/live/target" + i).create();
      try (final Database source = new DatabaseFactory(ROOT + "/live/unlocked").create()) {
        final CyclicBarrier start = new CyclicBarrier(threads);
        final List<Throwable> failures = Collections.synchronizedList(new ArrayList<>());
        final Thread[] workers = new Thread[threads];
        for (int i = 0; i < threads; i++) {
          final int index = i;
          workers[i] = new Thread(() -> {
            try {
              start.await();
              DatabaseLinks.create(source, "target" + index);
            } catch (final Throwable e) {
              failures.add(e);
            }
          });
          workers[i].start();
        }
        for (final Thread worker : workers)
          worker.join();
        assertThat(failures).isEmpty();
        assertThat(DatabaseLinks.list(source)).hasSize(threads).extracting(link -> link.id()).doesNotHaveDuplicates();
      }
    } finally {
      GlobalConfiguration.BACKUP_ENABLED.reset();
      for (final Database target : targets)
        if (target != null && target.isOpen())
          target.close();
    }
  }

  /** The links are changed with the permission to do so, not through what the schema answers. */
  @Test
  void theLinksOfTheSchemaCannotBeChangedByWhoReadsThem() {
    assertThatThrownBy(() -> DatabaseLinks.list(orders).clear()).isInstanceOf(UnsupportedOperationException.class);
    final LocalSchema schema = ((DatabaseInternal) orders).getSchema().getEmbedded();
    schema.getExtension(DatabaseLinkTable.EXTENSION).put(DatabaseLinkTable.LINKS, new JSONObject());
    assertThat(DatabaseLinks.list(orders)).hasSize(1);
    assertThat(schema.getDatabaseLinks()).as("read once").isSameAs(schema.getDatabaseLinks());

    // NOR BY WHO WROTE THEM, OR READS THE WHOLE SCHEMA
    final JSONObject written = schema.getExtension(DatabaseLinkTable.EXTENSION);
    schema.setExtension(DatabaseLinkTable.EXTENSION, written);
    written.put(DatabaseLinkTable.LINKS, new JSONObject());
    schema.toJSON().getJSONObject("extensions").getJSONObject(DatabaseLinkTable.EXTENSION).put(DatabaseLinkTable.LINKS, new JSONObject());
    assertThat(DatabaseLinks.list(orders)).hasSize(1);
    assertThat(schema.getExtension(DatabaseLinkTable.EXTENSION).getJSONObject(DatabaseLinkTable.LINKS).length()).isEqualTo(1);
  }

  /** The vertices and the rights of the caller were the ones of the copy that was open when the statement ran. */
  @Test
  void aDatabaseReopenedBeforeTheCommitAsksForARetry() {
    orders.begin();
    order.asVertex().newEdge("Contains", linkedBike());
    products.close();
    products = new DatabaseFactory(ROOT + "/live/products").open();
    assertThatThrownBy(() -> orders.commit()).isInstanceOf(ConcurrentModificationException.class).hasMessageContaining("opened again");
    if (orders.isTransactionActive())
      orders.rollback();
    assertThat(orders.countType("Contains", true)).isZero();
    assertThat(pointers(products)).isEmpty();
    assertConnected(orders, products, connect());
  }

  /** What the transaction of the linked database owes after its commit is not part of the one the caller has open there. */
  @Test
  void aCallbackDoesNotJoinTheTransactionOfTheCaller() {
    products.getSchema().createDocumentType("Refreshed");
    final AtomicInteger runs = new AtomicInteger();
    owedAfterTheCommitOf(new Database[] { products }, () -> {
      products.transaction(() -> products.newDocument("Refreshed").save());
      runs.incrementAndGet();
    });
    products.begin();
    connect();
    FailPoints.disarmAll();
    assertThat(products.isTransactionActive()).isTrue();
    products.rollback();
    assertThat(runs.get()).isEqualTo(1);
    assertThat(products.countType("Refreshed", false)).isEqualTo(1);
  }

  /** An inline property is compared the same way whether its value is known before the pattern or only once the linked vertex is read. */
  @Test
  void anInlinePropertyOfTheOtherEndIsComparedAsOverOneDatabase() {
    products.transaction(() -> bike.asVertex().modify().set("code", "1").set("size", 2L).save());
    orders.transaction(() -> order.asVertex().modify().set("code", 1).set("size", 2).save());
    connect();
    try (final Database one = new DatabaseFactory(ROOT + "/live/one").create()) {
      one.getSchema().createVertexType("Product");
      one.getSchema().createVertexType("Order");
      one.getSchema().createEdgeType("Contains");
      one.transaction(() -> one.newVertex("Order").set("name", "order", "code", 1, "size", 2).save()
          .newEdge("Contains", one.newVertex("Product").set("name", "bike", "code", "1", "size", 2L).save()));
      for (final String property : new String[] { "code", "size" }) {
        final String query = "MATCH (p:Product) RETURN [(o:Order)-[:Contains]->(p {" + property + ": o." + property + "}) | o.name] AS v";
        assertThat(values(products, "cypher", query)).as(property).isEqualTo(values(one, "cypher", query));
      }
    }
  }

  /** A type made a subtype of the notes is not one of them. */
  @Test
  void aSubtypeOfTheNotesIsNotRead() {
    final RID edge = connect();
    orders.command("sql", "CREATE DOCUMENT TYPE Forged EXTENDS `DatabaseLinkPending`").close();
    orders.transaction(() -> orders.newDocument("Forged").set("database", "products", "time", 0L, "changes", "nonsense").save());
    orders.close();
    products.close();
    orders = new DatabaseFactory(ROOT + "/live/orders").open();
    products = new DatabaseFactory(ROOT + "/live/products").open();
    assertConnected(orders, products, edge);
    assertThat(orders.countType("Forged", false)).isEqualTo(1);
  }

  @Test
  void aListenerThatRefusesTheNoteRefusesTheCommit() {
    registerPropertyNames();
    final BeforeRecordCreateListener refuses = record -> !LinkedCommit.PENDING_TYPE.equals(record.asDocument().getTypeName());
    orders.getEvents().registerListener(refuses);
    try {
      assertThatThrownBy(this::connect).isInstanceOf(RecordVetoedException.class);
    } finally {
      orders.getEvents().unregisterListener(refuses);
    }
    assertThat(orders.countType("Contains", true)).isZero();
    assertThat(pointers(products)).isEmpty();
  }

  @Test
  void aListenerThatKeepsTheEdgeKeepsTheLinkedVertex() {
    final RID edge = connect();
    final BeforeRecordDeleteListener refuses = record -> !(record instanceof Edge);
    orders.getEvents().registerListener(refuses);
    try {
      assertThatThrownBy(() -> products.transaction(() -> bike.asVertex().delete())).isInstanceOf(RecordVetoedException.class);
    } finally {
      orders.getEvents().unregisterListener(refuses);
    }
    assertThat(products.countType("Product", true)).isEqualTo(1);
    assertConnected(orders, products, edge);
  }

  /**
   * The engine writes the notes, and the edges of the other database, with no user bound: a trigger these writes fire runs as the one who
   * commits all the same. Anyone who can change the schema can define one.
   */
  @Test
  void theTriggersRunAsTheCaller() {
    connect();
    orders.command("sql", "CREATE DOCUMENT TYPE Fired").close();
    orders.command("sql", "CREATE TRIGGER onContains AFTER DELETE ON TYPE Contains EXECUTE SQL 'INSERT INTO Fired SET a = 1'").close();
    assertThatThrownBy(() -> asUser(orders, new AnyDatabase(), () -> orders.command("sql",
        "CREATE TRIGGER onNote AFTER CREATE ON TYPE `DatabaseLinkPending` EXECUTE SQL 'INSERT INTO Fired SET a = 1'").close()))
        .hasStackTraceContaining("is reserved");
    // AS ONE THAT WAS THERE BEFORE THE NAME WAS RESERVED
    orders.command("sql", "CREATE TRIGGER onNote AFTER CREATE ON TYPE `DatabaseLinkPending` EXECUTE SQL 'INSERT INTO Fired SET a = 1'").close();

    final List<String> users = new ArrayList<>();
    final BeforeRecordCreateListener listener = record -> {
      if (record instanceof Document document && "Fired".equals(document.getTypeName())) {
        final SecurityDatabaseUser user = DatabaseContext.INSTANCE.getContext(orders.getDatabasePath()).getCurrentUser();
        users.add(user != null ? user.getName() : null);
      }
      return true;
    };
    orders.getEvents().registerListener(listener);
    try {
      asUser(orders, new AnyDatabase(), this::connect);
      assertThat(users).containsExactly("stub");
      // THE DELETE OF THE LINKED VERTEX DELETES ITS EDGES IN THE DATABASE THAT STORES THEM
      asUser(products, new AnyDatabase(), () -> products.transaction(() -> bike.asVertex().delete(), false, 1));
      assertThat(users).containsExactly("stub", "stub", "stub");
      products.transaction(() -> bike = products.newVertex("Product").set("name", "bike").save().getIdentity());
      connect();
      assertThat(users).as("with no user").containsExactly("stub", "stub", "stub", null);
    } finally {
      orders.getEvents().unregisterListener(listener);
    }
    assertThat(DatabaseContext.INSTANCE.getContext(orders.getDatabasePath()).getCurrentUser()).isNull();
  }

  /** The engine does not know who made the commit it completes: no trigger runs with its rights. */
  @Test
  void completingACommitRunsNoTrigger() {
    connect();
    products.transaction(() -> products.newDocument(LinkedCommit.PENDING_TYPE).set("database", "", "time", 0L, "changes", "").save());
    orders.command("sql", "CREATE DOCUMENT TYPE Fired").close();
    orders.transaction(() -> orders.newDocument("Fired").set("a", 0).save());
    orders.command("sql", "CREATE TRIGGER onContains AFTER DELETE ON TYPE Contains EXECUTE SQL 'INSERT INTO Fired SET a = 1'").close();
    failAt(FailPoints.COMMIT_BEFORE_WAL, 2);
    assertThatThrownBy(() -> products.transaction(() -> bike.asVertex().delete(), false, 1)).isInstanceOf(LinkedCommitIncompleteException.class);
    FailPoints.disarmAll();
    assertThat(orders.countType("Contains", true)).as("not completed yet").isEqualTo(1);
    products.transaction(() -> assertThat(DatabaseLinks.newRID(products, "orders", order).asVertex()).isNotNull());
    assertThat(orders.countType("Contains", true)).isZero();
    assertThat(orders.countType("Fired", false)).isEqualTo(1);
  }

  private static void asUser(final Database database, final SecurityDatabaseUser user, final Runnable task) {
    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContext(database.getDatabasePath());
    context.setCurrentUser(user);
    try {
      task.run();
    } finally {
      context.setCurrentUser(null);
    }
  }

  private static class AnyDatabase extends CrossDatabaseLinkTest.StubUser {
    @Override
    public SecurityDatabaseUser onDatabase(final Database target) {
      return this;
    }
  }

  /** An error of a callback of one database leaves none of the others half way. */
  @Test
  void anErrorOfACallbackStopsNoOtherDatabase() {
    withMakers((makers, maker) -> {
      final AtomicInteger runs = new AtomicInteger();
      owedAfterTheCommitOf(new Database[] { products, makers }, () -> {
        runs.incrementAndGet();
        throw new AssertionError("callback");
      });
      assertThatThrownBy(() -> connectBoth(maker)).isInstanceOf(AssertionError.class).hasMessage("callback");
      FailPoints.disarmAll();
      assertThat(runs.get()).isEqualTo(2);
      assertThat(orders.countType("Contains", true)).isEqualTo(2);
      assertThat(pendingNotes(orders)).as("nothing is left to complete").isLessThanOrEqualTo(2);
      products.transaction(() -> assertThat(bike.asVertex().countEdges(Vertex.DIRECTION.IN)).isEqualTo(1));
      makers.transaction(() -> assertThat(maker.asVertex().countEdges(Vertex.DIRECTION.IN)).isEqualTo(1));
    });
  }

  /** The callbacks run once the locks of the commit are released, or a change of schema is refused to the thread that holds them. */
  @Test
  void aCallbackOfTheCommitCanChangeTheSchemaOfBothDatabases() {
    final AtomicReference<Throwable> failure = new AtomicReference<>();
    final AtomicInteger runs = new AtomicInteger();
    orders.begin();
    ((DatabaseInternal) orders).getTransaction().addAfterCommitCallback(() -> {
      runs.incrementAndGet();
      try {
        for (final Database database : new Database[] { orders, products }) {
          database.getSchema().createDocumentType("Refreshed");
          database.transaction(() -> database.newDocument("Refreshed").save());
        }
      } catch (final Throwable e) {
        failure.set(e);
      }
    });
    order.asVertex().newEdge("Contains", linkedBike());
    orders.commit();
    assertThat(runs.get()).isEqualTo(1);
    assertThat(failure.get()).isNull();
    assertThat(orders.isTransactionActive()).isFalse();
    for (final Database database : new Database[] { orders, products })
      assertThat(database.countType("Refreshed", false)).isEqualTo(1);
    assertThat(orders.countType("Contains", false)).isEqualTo(1);
  }

  /** A nested transaction gives the enclosing one back, still open, once its callbacks have run. */
  @Test
  void theCommitOfANestedTransactionLeavesTheEnclosingOneOpen() {
    orders.begin();
    final TransactionContext enclosing = ((DatabaseInternal) orders).getTransaction();
    orders.begin();
    ((DatabaseInternal) orders).getTransaction().addAfterCommitCallback(() -> orders.transaction(() -> orders.newVertex("Order").save()));
    order.asVertex().newEdge("Contains", linkedBike());
    orders.commit();
    assertThat(((DatabaseInternal) orders).getTransaction()).isSameAs(enclosing);
    assertThat(orders.isTransactionActive()).isTrue();
    orders.rollback();
    assertThat(orders.countType("Order", false)).as("the callback has a transaction of its own").isEqualTo(2);
    assertThat(orders.countType("Contains", false)).isEqualTo(1);
  }

  /** An error in the commit of one database releases the locks the commit took in the ones after it, which are completed at their next use. */
  @Test
  void anErrorInOneDatabaseReleasesTheOthers() {
    withMakers((makers, maker) -> {
      registerPropertyNames();
      connectBoth(maker);
      final AtomicInteger reached = new AtomicInteger();
      FailPoints.arm(FailPoints.COMMIT_BEFORE_WAL, name -> {
        if (reached.incrementAndGet() == 2)
          throw new AssertionError("commit");
      });
      assertThatThrownBy(() -> connectBoth(maker)).hasRootCauseInstanceOf(AssertionError.class).hasRootCauseMessage("commit");
      FailPoints.disarmAll();
      while (orders.isTransactionActive())
        orders.rollback();
      assertThat(products.isTransactionActive()).isFalse();
      assertThat(makers.isTransactionActive()).isFalse();

      final AtomicReference<Throwable> failed = new AtomicReference<>();
      final Thread other = new Thread(() -> {
        try {
          products.transaction(() -> bike.asVertex().modify().set("seen", true).save(), false, 1);
          makers.transaction(() -> maker.asVertex().modify().set("seen", true).save(), false, 1);
        } catch (final Throwable e) {
          failed.set(e);
        }
      });
      other.start();
      other.join();
      assertThat(failed.get()).as("the locks were released").isNull();

      orders.transaction(() -> {
        linkedBike().asVertex();
        DatabaseLinks.newRID(orders, "makers", maker).asVertex();
      });
      assertThat(orders.countType("Contains", true)).isEqualTo(4);
      products.transaction(() -> assertThat(bike.asVertex().countEdges(Vertex.DIRECTION.IN)).isEqualTo(2));
      makers.transaction(() -> assertThat(maker.asVertex().countEdges(Vertex.DIRECTION.IN)).isEqualTo(2));
    });
  }

  /** The rollback of one database fails while the commit gives up: all of them are released, and the caller is told why the commit failed. */
  @ParameterizedTest
  @CsvSource({ "makers, false", "products, false", "orders, false", "makers, true", "products, true" })
  void aRollbackThatFailsKeepsNoDatabaseLocked(final String failsIn, final boolean committed) {
    withMakers((makers, maker) -> {
      registerPropertyNames();
      final Database failing = failsIn.equals("orders") ? orders : failsIn.equals("makers") ? makers : products;
      final AtomicInteger reloaded = new AtomicInteger();
      final AfterRecordReadListener listener = record -> {
        reloaded.incrementAndGet();
        throw new AssertionError("rollback");
      };
      final Database parts = new DatabaseFactory(ROOT + "/live/aparts").create();
      try {
        parts.getSchema().createVertexType("Part");
        DatabaseLinks.createUnidirectional(orders, "aparts");
        DatabaseLinks.createUnidirectional(parts, "orders");
        final RID[] part = new RID[1];
        parts.transaction(() -> part[0] = parts.newVertex("Part").save().getIdentity());
        // WITH NO EDGE YET: THE FIRST ONE CHANGES THE RECORD OF THE VERTEX TOO, WHICH THE ROLLBACK READS AGAIN
        products.transaction(() -> bike = products.newVertex("Product").save().getIdentity());
        orders.transaction(() -> order = orders.newVertex("Order").save().getIdentity());

        // THE COMMITS REACH THE POINT ONE DATABASE AFTER THE OTHER, THE SOURCE FIRST. ITS OWN ROLLBACK IS LEFT TO THE LINKED COMMIT WHEN A
        // TARGET FAILS BEFORE THAT, AS ITS CHANGES ARE WRITTEN
        final AtomicInteger reached = new AtomicInteger();
        FailPoints.arm(failing == orders ? FailPoints.BUCKET_UPDATE_RECORD : FailPoints.COMMIT_BEFORE_WAL, name -> {
          if (reached.incrementAndGet() == (committed ? 2 : 1)) {
            failing.getEvents().registerListener(listener);
            throw new AssertionError("commit");
          }
        });
        orders.begin();
        order.asVertex().newEdge("Contains", DatabaseLinks.newRID(orders, "aparts", part[0]));
        order.asVertex().newEdge("Contains", linkedBike());
        order.asVertex().newEdge("Contains", DatabaseLinks.newRID(orders, "makers", maker));
        assertThatThrownBy(() -> orders.commit()).hasRootCauseInstanceOf(AssertionError.class).hasRootCauseMessage("commit");
        FailPoints.disarmAll();
        failing.getEvents().unregisterListener(listener);
        assertThat(reloaded.get()).as("the rollback failed").isPositive();
        while (orders.isTransactionActive())
          orders.rollback();
        for (final Database database : new Database[] { parts, products, makers })
          assertThat(database.isTransactionActive()).as(database.getName()).isFalse();

        final AtomicReference<Throwable> failed = new AtomicReference<>();
        final Thread other = new Thread(() -> {
          try {
            orders.transaction(() -> order.asVertex().modify().set("seen", true).save(), false, 1);
            parts.transaction(() -> part[0].asVertex().modify().set("seen", true).save(), false, 1);
            products.transaction(() -> bike.asVertex().modify().set("seen", true).save(), false, 1);
            makers.transaction(() -> maker.asVertex().modify().set("seen", true).save(), false, 1);
          } catch (final Throwable e) {
            failed.set(e);
          }
        });
        other.start();
        other.join();
        assertThat(failed.get()).as("the locks were released").isNull();
      } finally {
        FailPoints.disarmAll();
        failing.getEvents().unregisterListener(listener);
        parts.drop();
      }
    });
  }

  /** Has the transactions a linked commit opens on {@code databases} owe {@code task}: registered as they store the list of the first edge of a vertex. */
  private static void owedAfterTheCommitOf(final Database[] databases, final Runnable task) {
    FailPoints.arm(FailPoints.BUCKET_CREATE_RECORD, name -> {
      for (final Database database : databases)
        if (((DatabaseInternal) database).getTransactionIfExists() instanceof TransactionContext tx && tx.isActive() && tx.isApplyingLinkedChanges())
          tx.addAfterCommitCallbackIfAbsent("issue15819", task);
    });
  }

  private interface MakersTest {
    void run(Database makers, RID maker) throws Exception;
  }

  private void withMakers(final MakersTest test) {
    final Database makers = new DatabaseFactory(ROOT + "/live/makers").create();
    try {
      makers.getSchema().createVertexType("Maker");
      DatabaseLinks.createUnidirectional(orders, "makers");
      DatabaseLinks.createUnidirectional(makers, "orders");
      final RID[] maker = new RID[1];
      makers.transaction(() -> maker[0] = makers.newVertex("Maker").set("name", "maker").save().getIdentity());
      test.run(makers, maker[0]);
    } catch (final Exception e) {
      throw new IllegalStateException(e);
    } finally {
      FailPoints.disarmAll();
      while (makers.isTransactionActive())
        makers.rollback();
      makers.drop();
    }
  }

  private void connectBoth(final RID maker) {
    orders.begin();
    order.asVertex().newEdge("Contains", linkedBike());
    order.asVertex().newEdge("Contains", DatabaseLinks.newRID(orders, "makers", maker));
    orders.commit();
  }

  /** The incoming edges of a linked vertex are read as they are asked for, also when the transaction deleted some. */
  @Test
  void aDeletedEdgeDoesNotReadTheWholeList() {
    final RID first = connect();
    for (int i = 0; i < 20; i++)
      connect();
    final AtomicInteger read = new AtomicInteger();
    orders.begin();
    first.asEdge().delete();
    final AfterRecordReadListener listener = record -> {
      if (record instanceof Edge)
        read.incrementAndGet();
      return record;
    };
    orders.getEvents().registerListener(listener);
    try {
      final Iterator<Edge> edges = linkedBike().asVertex().getEdges(Vertex.DIRECTION.IN).iterator();
      assertThat(edges.next().getIdentity()).isNotEqualTo(first);
      assertThat(read.get()).isLessThan(5);
      int others = 1;
      for (; edges.hasNext(); edges.next())
        ++others;
      assertThat(others).isEqualTo(20);
    } finally {
      orders.getEvents().unregisterListener(listener);
      orders.rollback();
    }
  }

  /** So are its neighbours. */
  @ParameterizedTest
  @EnumSource(value = Vertex.DIRECTION.class, names = { "IN", "BOTH" })
  void aPendingEdgeDoesNotReadAllTheNeighbours(final Vertex.DIRECTION direction) {
    final RID first = connect();
    for (int i = 0; i < 20; i++)
      connect();
    final AtomicInteger read = new AtomicInteger();
    orders.begin();
    first.asEdge().delete();
    final AfterRecordReadListener listener = record -> {
      if (record instanceof Edge)
        read.incrementAndGet();
      return record;
    };
    orders.getEvents().registerListener(listener);
    try {
      final Iterator<Vertex> neighbours = linkedBike().asVertex().getVertices(direction).iterator();
      assertThat(neighbours.next().getIdentity()).isEqualTo(order);
      assertThat(read.get()).isLessThan(5);
      int others = 1;
      for (; neighbours.hasNext(); neighbours.next())
        ++others;
      assertThat(others).isEqualTo(20);
    } finally {
      orders.getEvents().unregisterListener(listener);
      orders.rollback();
    }
  }

  /** The count and the neighbours follow the entries of the list, also one whose edge is gone. A change of the transaction does not turn that off. */
  @ParameterizedTest
  @CsvSource({ "false", "true" })
  void aPendingEdgeDoesNotHideTheEntryOfALostOne(final boolean deletes) {
    final RID lost = connect();
    final RID kept = connect();
    orders.getSchema().createEdgeType("Also");
    orders.transaction(() -> orders.getSchema().getBucketById(lost.getBucketId()).deleteRecord(lost));
    orders.begin();
    try {
      final Vertex linkedBike = linkedBike().asVertex();
      assertThat(linkedBike.countEdges(Vertex.DIRECTION.IN)).isEqualTo(2);
      assertThat(linkedBike.getConnectedVertexRIDs(Vertex.DIRECTION.IN)).containsExactly(order, order);
      if (deletes)
        kept.asEdge().delete();
      else
        // OF ANOTHER TYPE: ONE OF THE SAME WOULD TAKE THE RID OF THE LOST EDGE
        order.asVertex().newEdge("Also", linkedBike());
      final int entries = deletes ? 1 : 3;
      for (final String[] types : new String[][] { {}, { "Contains", "Also" } }) {
        assertThat(linkedBike.countEdges(Vertex.DIRECTION.IN, types)).isEqualTo(entries);
        assertThat(linkedBike.getConnectedVertexRIDs(Vertex.DIRECTION.IN, types)).hasSize(entries).containsOnly(order);
      }
      assertThat(linkedBike.countEdges(Vertex.DIRECTION.IN, "Has")).isZero();
      assertThat(linkedBike.getConnectedVertexRIDs(Vertex.DIRECTION.IN, "Has")).isEmpty();
    } finally {
      orders.rollback();
    }
  }

  /** A callback runs once the way of the commit is chosen: the first linked change of the transaction cannot come from it. */
  @Test
  void aCallbackBeforeTheCommitCannotAddTheFirstLinkedChange() {
    orders.begin();
    orders.newVertex("Order").save();
    ((DatabaseInternal) orders).getTransaction().addBeforeCommitCallbackIfAbsent("test",
        () -> order.asVertex().newEdge("Contains", linkedBike()));
    assertThatThrownBy(() -> orders.commit()).isInstanceOf(RuntimeException.class);
    if (orders.isTransactionActive())
      orders.rollback();
    assertThat(orders.countType("Contains", true)).isEqualTo(pointers(products).size()).isZero();
  }

  /** {@code @in} of an edge of a bidirectional type moves to a linked vertex through its property. */
  @Test
  void theDestinationOfAnEdgeCanBecomeALinkedVertex() {
    final RID[] edge = new RID[1];
    orders.transaction(() -> edge[0] = order.asVertex().newEdge("Contains", orders.newVertex("Order").save()).getIdentity());
    orders.transaction(() -> orders.command("sql", "UPDATE Contains SET `@in` = " + linkedBike()).close());
    orders.transaction(() -> assertThat(values(orders, "sql", "SELECT out('Contains').name[0] AS v FROM Order WHERE name = 'order'")).containsExactly("bike"));
    assertThat(pointers(products)).hasSize(1);
    assertThat(orders.countType("Contains", true)).isEqualTo(1);
  }

  /** The incoming list is rebuilt from the edges of this database, which do not include the ones a linked database stores. */
  @ParameterizedTest
  @CsvSource({ "false", "true" })
  void theRebuildOfAnIncomingListKeepsTheLinkedEdges(final boolean onePagePerBatch) {
    if (onePagePerBatch)
      ((DatabaseInternal) products).getConfiguration().setValue(GlobalConfiguration.CHECK_DATABASE_REPAIR_BATCH_PAGES, 1);
    products.transaction(() -> {
      final MutableVertex other = products.newVertex("Product").set("name", "other").save();
      for (int i = 0; i < 500; i++)
        other.newEdge("Has", bike);
    });
    final RID edge = connect();
    final RID[] oldest = new RID[1];
    products.transaction(() -> {
      EdgeSegment chunk = (EdgeSegment) products.lookupByRID(((VertexInternal) bike.asVertex()).getInEdgesHeadChunk(), true);
      while (chunk.getPrevious() != null)
        chunk = chunk.getPrevious();
      oldest[0] = chunk.getIdentity();
    });
    products.transaction(() -> products.getSchema().getBucketById(oldest[0].getBucketId()).deleteRecord(oldest[0]));

    try (final ResultSet result = products.command("sql", "CHECK DATABASE FIX")) {
      assertThat(result.next().toJSON().toString()).contains("linked databases");
    }
    assertThat(pointers(products)).contains(DatabaseLinks.newRID(products, "orders", edge)).hasSize(501);
    products.transaction(() -> assertThat(values(products, "cypher", "MATCH (p:Product {name: 'bike'})<-[:Contains]-(o) RETURN o.name AS v"))
        .containsExactly("order"));
  }

  /** An edge of a linked database is in no other place of this one: when it cannot be carried over, the damaged list is left as it is. */
  @ParameterizedTest
  @CsvSource({ "false", "true" })
  void aRebuildThatCannotKeepTheLinkedEdgesLeavesTheList(final boolean headCannotBeGivenBack) {
    products.transaction(() -> {
      final MutableVertex other = products.newVertex("Product").set("name", "other").save();
      for (int i = 0; i < 500; i++)
        other.newEdge("Has", bike);
    });
    final RID edge = connect();
    final RID[] oldest = new RID[1];
    products.transaction(() -> {
      EdgeSegment chunk = (EdgeSegment) products.lookupByRID(((VertexInternal) bike.asVertex()).getInEdgesHeadChunk(), true);
      while (chunk.getPrevious() != null)
        chunk = chunk.getPrevious();
      oldest[0] = chunk.getIdentity();
    });
    products.transaction(() -> products.getSchema().getBucketById(oldest[0].getBucketId()).deleteRecord(oldest[0]));

    failAt(FailPoints.BUCKET_CREATE_RECORD, 1);
    if (headCannotBeGivenBack) {
      final BeforeRecordUpdateListener listener = record -> {
        if (record.getIdentity().equals(bike) && ((VertexInternal) record).getInEdgesHeadChunk() != null)
          throw new IllegalStateException("head");
        return true;
      };
      products.getEvents().registerListener(listener);
      try {
        assertThatThrownBy(() -> products.command("sql", "CHECK DATABASE FIX").close()).hasStackTraceContaining("head");
      } finally {
        products.getEvents().unregisterListener(listener);
      }
    } else
      try (final ResultSet result = products.command("sql", "CHECK DATABASE FIX")) {
        assertThat(result.next().toJSON().toString()).contains("is not rebuilt");
      }
    FailPoints.disarmAll();
    assertThat(products.isTransactionActive()).isFalse();
    products.transaction(() -> assertThat(((VertexInternal) bike.asVertex()).getInEdgesHeadChunk()).as("the head is back").isNotNull());

    products.command("sql", "CHECK DATABASE FIX").close();
    assertThat(pointers(products)).contains(DatabaseLinks.newRID(products, "orders", edge)).hasSize(501);
  }

  // ------------------------------------------------------------------------------------------------------------------------------
  // CHECK, REOPEN, CRASH
  // ------------------------------------------------------------------------------------------------------------------------------

  @Test
  void checkDatabaseKeepsTheEdges() {
    final RID edge = connect();
    for (final Database db : new Database[] { orders, products })
      try (final ResultSet result = db.command("sql", "CHECK DATABASE FIX")) {
        final Result row = result.next();
        assertThat((Number) row.getProperty("totalErrors")).as(row.toJSON().toString()).isEqualTo(0L);
        assertThat(((Number) row.getProperty("invalidLinks")).longValue()).isZero();
      }
    assertConnected(orders, products, edge);
  }

  @Test
  void theNotesOfFinishedCommitsAreGoneOnceBothDatabasesAreOpenAgain() {
    final RID edge = connect();
    assertThat(pendingNotes(orders)).as("deleted by the next commit").isEqualTo(1);
    orders.close();
    products.close();
    orders = new DatabaseFactory(ROOT + "/live/orders").open();
    products = new DatabaseFactory(ROOT + "/live/products").open();
    assertConnected(orders, products, edge);
    assertThat(pendingNotes(orders)).isZero();
    assertConnected(orders, products, edge);
  }

  /**
   * A copy of the two directories is taken at a step of the commit, as a crash there leaves them, and opened. The points are reached
   * once per database, the one the transaction runs in first.
   */
  @ParameterizedTest
  @CsvSource({ //
      "commit.beforeWal,1,false", "commit.afterWal,1,true", "commit.afterPublish,1,true", //
      "commit.beforeWal,2,true", "commit.afterWal,2,true", "commit.afterPublish,2,true" })
  void aCrashLeavesTheEdgeInBothDatabasesOrInNone(final String point, final int occurrence, final boolean committed) throws Exception {
    registerPropertyNames();

    // CREATE
    crashAt(point, occurrence, () -> connect("quantity", 7));
    try (final Reopened copy = new Reopened("orders")) {
      assertThat(copy.orders.countType("Contains", true)).isEqualTo(committed ? 1 : 0);
      assertThat(pointers(copy.products)).hasSize(committed ? 1 : 0);
      assertThat(pendingNotes(copy.orders)).isZero();
    }
    try (final Reopened copy = new Reopened("products")) {
      assertThat(pointers(copy.products)).as("whichever is opened first").hasSize(committed ? 1 : 0);
    }

    // DELETE OF THE EDGE
    final RID edge = orders.iterateType("Contains", true).next().getIdentity();
    crashAt(point, occurrence, () -> orders.transaction(() -> edge.asEdge().delete()));
    try (final Reopened copy = new Reopened("orders")) {
      assertThat(copy.orders.countType("Contains", true)).isEqualTo(committed ? 0 : 1);
      assertThat(pointers(copy.products)).hasSize(committed ? 0 : 1);
    }

    // DELETE OF THE VERTEX, IN THE OTHER DATABASE
    connect();
    crashAt(point, occurrence, () -> products.transaction(() -> bike.asVertex().delete()));
    try (final Reopened copy = new Reopened("orders")) {
      assertThat(copy.products.countType("Product", true)).isEqualTo(committed ? 0 : 1);
      assertThat(copy.orders.countType("Contains", true)).isEqualTo(committed ? 0 : 1);
      assertThat(pendingNotes(copy.products)).isZero();
    }
  }

  /**
   * The edge is created and its vertex deleted within one millisecond, so the note of each commit has the same time: the deletion is still
   * the last word, whichever of the two databases is opened first.
   */
  @ParameterizedTest
  @ValueSource(strings = { "orders", "products" })
  void aVertexDeletedInTheMillisecondItsEdgeWasCreatedTakesTheEdgeWithIt(final String first) throws Exception {
    registerPropertyNames();
    connect();
    crashAt(FailPoints.COMMIT_AFTER_WAL, 1, () -> products.transaction(() -> bike.asVertex().delete()));
    for (final String name : new String[] { "orders", "products" })
      try (final Database database = new DatabaseFactory(ROOT + "/crash/" + name).open()) {
        assertThat(pendingNotes(database)).as(name).isEqualTo(1);
        database.transaction(() -> database.command("sql", "UPDATE " + LinkedCommit.PENDING_TYPE + " SET time = 1000").close());
      }

    // THE SECOND DATABASE THAT IS OPENED SETTLES THE NOTES
    try (final Reopened copy = new Reopened(first)) {
      assertThat(copy.products.countType("Product", true)).isZero();
      assertThat(copy.orders.countType("Contains", true)).isZero();
      assertThat(pendingNotes(copy.orders)).isZero();
      assertThat(pendingNotes(copy.products)).isZero();
    }
  }

  /** The opposite order in the same millisecond: the vertex is there, with a record id used again, so the edge created last stays. */
  @ParameterizedTest
  @ValueSource(strings = { "orders", "products" })
  void anEdgeCreatedInTheMillisecondOfADeletionStays(final String first) throws Exception {
    registerPropertyNames();
    crashAt(FailPoints.COMMIT_AFTER_WAL, 1, this::connect);
    final String created;
    try (final Database database = new DatabaseFactory(ROOT + "/crash/orders").open()) {
      database.transaction(() -> database.command("sql", "UPDATE " + LinkedCommit.PENDING_TYPE + " SET time = 1000").close());
      created = (String) values(database, "sql", "SELECT changes AS v FROM " + LinkedCommit.PENDING_TYPE).getFirst();
    }
    try (final Database database = new DatabaseFactory(ROOT + "/crash/products").open()) {
      database.transaction(() -> database.newDocument(LinkedCommit.PENDING_TYPE).set("database", "orders").set("time", 1000L).set("changes", deletionOf(created)).save());
    }

    try (final Reopened copy = new Reopened(first)) {
      assertThat(copy.orders.countType("Contains", true)).isEqualTo(1);
      assertThat(pointers(copy.products)).hasSize(1);
      assertThat(pendingNotes(copy.orders)).isZero();
      assertThat(pendingNotes(copy.products)).isZero();
    }
  }

  /** Of two commits in the same millisecond, the vertex tells which was the last: while a listener hides it, the edge and the notes stay. */
  @Test
  void anEdgeOfTwoTiedCommitsStaysWhileItsVertexIsHidden() {
    registerPropertyNames();
    failAt(FailPoints.COMMIT_BEFORE_WAL, 2);
    connectIncomplete();
    FailPoints.disarmAll();
    orders.transaction(() -> orders.command("sql", "UPDATE " + LinkedCommit.PENDING_TYPE + " SET time = 1000").close());
    final String created = (String) values(orders, "sql", "SELECT changes AS v FROM " + LinkedCommit.PENDING_TYPE).getFirst();
    products.transaction(() -> products.newDocument(LinkedCommit.PENDING_TYPE).set("database", "orders").set("time", 1000L)
        .set("changes", deletionOf(created)).save());

    final AtomicInteger reads = new AtomicInteger();
    final AfterRecordReadListener hidesItOnce = record -> record.getIdentity().equals(bike.getIdentity()) && reads.incrementAndGet() == 1 ? null : record;
    products.getEvents().registerListener(hidesItOnce);
    try {
      orders.transaction(() -> linkedBike().asVertex());
    } finally {
      products.getEvents().unregisterListener(hidesItOnce);
    }
    assertThat(reads.get()).as("the vertex was hidden, then read").isGreaterThan(1);
    assertThat(orders.countType("Contains", true)).isEqualTo(1);
    assertThat(pendingNotes(orders)).isEqualTo(1);
    assertThat(pendingNotes(products)).isEqualTo(1);
  }

  /** The source is committed when the write of the other database fails: the commit is done, and the next use of the link completes it. */
  @Test
  void aFailureAfterTheSourceIsCommittedIsRepairedAtTheNextUse() {
    registerPropertyNames();
    failAt(FailPoints.COMMIT_BEFORE_WAL, 2);
    final RID edge = connectIncomplete();
    FailPoints.disarmAll();
    assertThat(orders.isTransactionActive()).isFalse();
    assertThat(orders.countType("Contains", true)).isEqualTo(1);
    orders.transaction(() -> linkedBike().asVertex());
    assertConnected(orders, products, edge);
    assertThat(pendingNotes(orders)).isZero();
  }

  /** What a commit left cannot be completed now: the records are read all the same, and the edge is completed when the database is opened again. */
  @Test
  void aFailureWhileCompletingDoesNotStopTheReads() {
    registerPropertyNames();
    failAt(FailPoints.COMMIT_BEFORE_WAL, 2);
    final RID edge = connectIncomplete();
    FailPoints.arm(FailPoints.COMMIT_BEFORE_WAL, FailPoints.THROW);
    try {
      assertThat(linkedBike().asVertex().getString("name")).isEqualTo("bike");
    } finally {
      FailPoints.disarmAll();
    }
    assertThat(pointers(products)).isEmpty();
    assertThat(pendingNotes(orders)).isEqualTo(1);

    products.close();
    products = new DatabaseFactory(ROOT + "/live/products").open();
    assertConnected(orders, products, edge);
    assertThat(pendingNotes(orders)).isZero();
  }

  /** Another database took the name of the linked one: nothing can be completed there, and the note waits for the one the edge is into (#16109). */
  @ParameterizedTest
  @CsvSource({ "false", "true" })
  void theNoteWaitsForTheDatabaseItIsAbout(final boolean replacementIsLinked) {
    registerPropertyNames();
    failAt(FailPoints.COMMIT_BEFORE_WAL, 2);
    final RID edge = connectIncomplete();
    FailPoints.disarmAll();
    products.close();
    assertThat(new File(ROOT + "/live/products").renameTo(new File(ROOT + "/aside"))).isTrue();

    products = new DatabaseFactory(ROOT + "/live/products").create();
    products.getSchema().createVertexType("Other");
    if (replacementIsLinked)
      DatabaseLinks.createUnidirectional(products, "orders");
    orders.close();
    orders = new DatabaseFactory(ROOT + "/live/orders").open();
    assertThat(pendingNotes(orders)).isEqualTo(1);
    assertThat(orders.countType("Contains", true)).as("an edge is not deleted for a vertex another copy does not have").isEqualTo(1);
    products.drop();

    assertThat(new File(ROOT + "/aside").renameTo(new File(ROOT + "/live/products"))).isTrue();
    products = new DatabaseFactory(ROOT + "/live/products").open();
    assertConnected(orders, products, edge);
    assertThat(pendingNotes(orders)).isZero();
  }

  /** The database in the place of the linked one gets its link after the note was read: the commit is completed then, not at the next open. */
  @Test
  void aNewLinkBackCompletesTheCommitThatWaitedForIt() {
    registerPropertyNames();
    failAt(FailPoints.COMMIT_BEFORE_WAL, 2);
    final RID edge = connectIncomplete();
    FailPoints.disarmAll();
    final JSONObject links = products.getSchema().getExtension(DatabaseLinkTable.EXTENSION);
    products.getSchema().setExtension(DatabaseLinkTable.EXTENSION, null);
    assertThat(linkedBike().asVertex().getString("name")).isEqualTo("bike");
    assertThat(pointers(products)).isEmpty();
    assertThat(pendingNotes(orders)).isEqualTo(1);

    DatabaseLinks.createUnidirectional(products, "orders");
    assertThat(products.getSchema().getExtension(DatabaseLinkTable.EXTENSION).toString()).isEqualTo(links.toString());
    linkedBike().asVertex();
    assertConnected(orders, products, edge);
    assertThat(pendingNotes(orders)).isZero();
  }

  /** The note of a commit that went through is still there, and the linked database comes back from a copy older than the vertex (#16109). */
  @Test
  void anOlderCopyOfTheLinkedDatabaseDeletesNoEdge() throws Exception {
    products.close();
    FileUtils.copyDirectory(new File(ROOT + "/live/products"), new File(ROOT + "/older"));
    products = new DatabaseFactory(ROOT + "/live/products").open();
    products.transaction(() -> bike = products.newVertex("Product").set("name", "newer").save().getIdentity());
    final RID edge = connect();
    assertThat(pendingNotes(orders)).isEqualTo(1);

    products.close();
    FileUtils.deleteRecursively(new File(ROOT + "/live/products"));
    FileUtils.copyDirectory(new File(ROOT + "/older"), new File(ROOT + "/live/products"));
    products = new DatabaseFactory(ROOT + "/live/products").open();
    assertThat(orders.countType("Contains", true)).isEqualTo(1);
    orders.transaction(() -> assertThat(orders.lookupByRID(edge, true).asEdge().getIn()).isEqualTo(linkedBike()));

    // WHOEVER KNOWS THAT THE VERTEX IS NOT COMING BACK ASKS FOR IT
    orders.command("sql", "CHECK DATABASE FIX").close();
    assertThat(orders.countType("Contains", true)).isZero();
    orders.close();
    orders = new DatabaseFactory(ROOT + "/live/orders").open();
    assertThat(pendingNotes(orders)).isZero();
  }

  /** The edges of a dropped link can still be deleted, by a commit over the two databases that a crash can interrupt too (#16109). */
  @ParameterizedTest
  @CsvSource({ "orders", "products" })
  void aDeleteThroughDroppedLinksIsCompletedWhenTheDatabasesAreOpened(final String first) throws Exception {
    registerPropertyNames();
    final RID edge = connect();
    DatabaseLinks.drop(orders, "products");
    DatabaseLinks.drop(products, "orders");
    crashAt("commit.afterWal", 1, () -> orders.transaction(() -> edge.asEdge().delete()));
    try (final Reopened copy = new Reopened(first)) {
      assertThat(copy.orders.countType("Contains", true)).isZero();
      assertThat(pointers(copy.products)).isEmpty();
      assertThat(pendingNotes(copy.orders)).isZero();
    }
  }

  /** The records of a type of the user would be read as notes, with the rights of the engine (#16109). */
  @Test
  void aTypeOfTheUserWithTheNameOfTheNotesRefusesTheLink() {
    final Database makers = new DatabaseFactory(ROOT + "/live/makers").create();
    try {
      final String name = LinkedCommit.PENDING_TYPE;
      for (final String[] taken : new String[][] { //
          { "CREATE DOCUMENT TYPE " + name, "INSERT INTO " + name + " SET database = 'products', time = 1, changes = '>1:0>1:0>'" }, //
          { "CREATE VERTEX TYPE " + name }, //
          { "CREATE DOCUMENT TYPE " + name, "CREATE PROPERTY " + name + ".changes INTEGER" }, //
          { "CREATE DOCUMENT TYPE Parent", "CREATE DOCUMENT TYPE " + name + " EXTENDS Parent" }, //
          { "CREATE DOCUMENT TYPE Mine", "ALTER TYPE Mine ALIASES " + name } }) {
        for (final String sql : taken)
          makers.transaction(() -> makers.command("sql", sql).close());
        for (final Database[] ends : new Database[][] { { makers, orders }, { orders, makers } })
          assertThatThrownBy(() -> DatabaseLinks.create(ends[0], ends[1].getName())).as(String.join("; ", taken)).isInstanceOf(SchemaException.class)
              .hasMessageContaining(name).hasMessageContaining("makers");
        assertThat(DatabaseLinks.hasLinks(makers)).isFalse();
        assertThat(DatabaseLinks.list(orders)).as("nothing was created on the other side").hasSize(1);

        // A USER GETS OUT OF IT WITH NO HELP
        final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContext(makers.getDatabasePath());
        context.setCurrentUser(new OwnDatabaseOnly());
        try {
          makers.command("sql", "DROP TYPE " + (makers.getSchema().getType(name).getName()) + " UNSAFE").close();
        } finally {
          context.setCurrentUser(null);
        }
        if (makers.getSchema().existsType("Parent"))
          makers.getSchema().dropType("Parent");
      }
      // AN EMPTY PLAIN ONE IS WHAT THE ENGINE CREATES
      makers.getSchema().createDocumentType(name);
      assertThat(DatabaseLinks.create(makers, "orders").id()).isEqualTo(1);
    } finally {
      makers.drop();
    }
  }

  /** The same error thrown by the callbacks of two databases keeps none of the others from running (#16109). */
  @Test
  void theSameErrorOfTwoCallbacksStopsNoOther() {
    final AssertionError same = new AssertionError("callback");
    final AtomicInteger runs = new AtomicInteger();
    final Runnable failing = () -> {
      runs.incrementAndGet();
      throw same;
    };
    assertThatThrownBy(() -> LinkedCommit.runOwed((DatabaseInternal) orders, List.of(failing, failing, runs::incrementAndGet))).isSameAs(same);
    assertThat(runs.get()).isEqualTo(3);
  }

  @Test
  void aLinkBackDroppedBeforeTheCommitRefusesTheEdge() throws Exception {
    orders.begin();
    order.asVertex().newEdge("Contains", linkedBike());
    final Thread other = new Thread(() -> products.command("sql", "DROP DATABASE LINK TO orders").close());
    other.start();
    other.join();
    assertThatThrownBy(() -> orders.commit()).isInstanceOf(DatabaseLinkException.class).hasMessageContaining("has no link to 'orders'");
    assertThat(orders.countType("Contains", true)).isZero();
    assertThat(pointers(products)).isEmpty();
    assertThat(pendingNotes(orders)).isZero();
  }

  @Test
  void aDatabaseClosedBeforeTheCommitRefusesTheEdge() {
    orders.begin();
    order.asVertex().newEdge("Contains", linkedBike());
    products.close();
    assertThatThrownBy(() -> orders.commit()).isInstanceOf(DatabaseLinkException.class).hasMessageContaining("is not available");
    if (orders.isTransactionActive())
      orders.rollback();
    assertThat(orders.countType("Contains", true)).isZero();
    products = new DatabaseFactory(ROOT + "/live/products").open();
    assertThat(pointers(products)).isEmpty();
  }

  @Test
  void aFailureInTheSourceRollsTheOtherDatabaseBack() {
    registerPropertyNames();
    failAt(FailPoints.COMMIT_BEFORE_WAL, 1);
    assertThatThrownBy(() -> {
      orders.begin();
      order.asVertex().newEdge("Contains", linkedBike());
      orders.commit();
    }).isInstanceOf(RuntimeException.class);
    FailPoints.disarmAll();
    assertThat(orders.countType("Contains", true)).isZero();
    assertThat(pointers(products)).isEmpty();
    connect();
    assertThat(pointers(products)).as("the locks were released").hasSize(1);
  }

  // ------------------------------------------------------------------------------------------------------------------------------

  private RID connect(final Object... properties) {
    final RID[] edge = new RID[1];
    orders.transaction(() -> edge[0] = order.asVertex().newEdge("Contains", linkedBike(), properties).getIdentity(), false, 1);
    return edge[0];
  }

  /** The commit of the edge fails in the other database: the caller is told that it is committed, so it does not write the edge again. */
  private RID connectIncomplete() {
    final RID[] edge = new RID[1];
    assertThatThrownBy(() -> orders.transaction(() -> edge[0] = order.asVertex().newEdge("Contains", linkedBike()).getIdentity()))
        .isInstanceOf(LinkedCommitIncompleteException.class).isNotInstanceOf(NeedRetryException.class).hasMessageContaining("products");
    return edge[0];
  }

  /** The first use of a property name, the ones of the notes included, is a commit of its own, that would reach the fail points too. */
  private void registerPropertyNames() {
    final RID first = connect("quantity", 1);
    orders.transaction(() -> first.asEdge().delete());
    products.transaction(() -> products.deleteRecord(products.newDocument(LinkedCommit.PENDING_TYPE).set("database", "", "time", 0L, "changes", "").save()));
  }

  private RID linkedBike() {
    return DatabaseLinks.newRID(orders, "products", bike);
  }

  /** The edges the stored incoming list of the bike names, read without any lookup. */
  private List<RID> pointers(final Database database) {
    final List<RID> result = new ArrayList<>();
    database.transaction(() -> {
      final Vertex p = new DatabaseRID((DatabaseInternal) database, bike.getBucketId(), bike.getPosition()).asVertex();
      final var list = ((DatabaseInternal) database).getGraphEngine()
          .getEdgeHeadChunk((VertexInternal) p, Vertex.DIRECTION.IN);
      if (list != null)
        list.entryIterator().forEachRemaining(entry -> result.add(entry.getFirst()));
    });
    return result;
  }

  private void assertConnected(final Database orders, final Database products, final RID edge) {
    assertThat(pointers(products)).containsExactly(DatabaseLinks.newRID(products, "orders", edge));
    orders.transaction(() -> assertThat(orders.lookupByRID(edge, true).asEdge().getIn()).isEqualTo(linkedBike()));
  }

  /** The note of the deletion of the vertex, {@code <edge>vertex>}, from the one of the creation of the edge, {@code >edge>vertex>source}. */
  private static String deletionOf(final String created) {
    return "<" + created.substring(1, created.lastIndexOf('>') + 1);
  }

  private static long pendingNotes(final Database database) {
    return database.countType(LinkedCommit.PENDING_TYPE, true);
  }

  private static List<Object> values(final Database database, final String language, final String query) {
    final List<Object> result = new ArrayList<>();
    try (final ResultSet rs = database.query(language, query)) {
      while (rs.hasNext())
        result.add(rs.next().getProperty("v"));
    }
    return result;
  }

  private static void failAt(final String point, final int occurrence) {
    final AtomicInteger reached = new AtomicInteger();
    FailPoints.arm(point, name -> {
      if (reached.incrementAndGet() == occurrence)
        FailPoints.THROW.run(name);
    });
  }

  private void crashAt(final String point, final int occurrence, final Runnable commit) {
    FileUtils.deleteRecursively(new File(ROOT + "/crash"));
    final AtomicInteger reached = new AtomicInteger();
    FailPoints.arm(point, name -> {
      if (reached.incrementAndGet() == occurrence)
        try {
          FileUtils.copyDirectory(new File(ROOT + "/live"), new File(ROOT + "/crash"));
        } catch (final IOException e) {
          throw new IllegalStateException(e);
        }
    });
    commit.run();
    FailPoints.disarmAll();
    assertThat(new File(ROOT + "/crash")).as("the point was reached").exists();
  }

  /** The databases as the crash left them. */
  private static final class Reopened implements AutoCloseable {
    private final Database orders;
    private final Database products;

    private Reopened(final String first) throws IOException {
      FileUtils.deleteRecursively(new File(ROOT + "/copy"));
      FileUtils.copyDirectory(new File(ROOT + "/crash"), new File(ROOT + "/copy"));
      if (first.equals("orders")) {
        orders = new DatabaseFactory(ROOT + "/copy/orders").open();
        products = new DatabaseFactory(ROOT + "/copy/products").open();
      } else {
        products = new DatabaseFactory(ROOT + "/copy/products").open();
        orders = new DatabaseFactory(ROOT + "/copy/orders").open();
      }
    }

    @Override
    public void close() {
      orders.close();
      products.close();
    }
  }

  /** May do everything in its own database, and is not known to the other one. */
  private static class OwnDatabaseOnly extends CrossDatabaseLinkTest.StubUser {
    @Override
    public SecurityDatabaseUser onDatabase(final Database database) {
      return null;
    }
  }
}
