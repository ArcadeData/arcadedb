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

import com.arcadedb.engine.WALFile;
import com.arcadedb.event.BeforeRecordCreateListener;
import com.arcadedb.exception.DatabaseLinkException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.GraphBatch;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** A bulk load with edges into a linked database (issue #15819). */
class CrossDatabaseLinkBatchTest {
  private static final String ROOT     = "target/databases/CrossDatabaseLinkBatchTest";
  private static final int    PRODUCTS = 20;

  private Database orders;
  private Database products;
  private RID[]    product;

  @BeforeEach
  void setUp() {
    FileUtils.deleteRecursively(new File(ROOT));
    orders = new DatabaseFactory(ROOT + "/orders").create();
    products = new DatabaseFactory(ROOT + "/products").create();
    products.getSchema().createVertexType("Product");
    orders.getSchema().createVertexType("Order");
    orders.getSchema().createEdgeType("Contains");
    orders.getSchema().createEdgeType("Follows");
    orders.getSchema().buildEdgeType().withName("Likes").withBidirectional(false).create();
    DatabaseLinks.create(orders, "products");
    product = new RID[PRODUCTS];
    products.transaction(() -> {
      for (int i = 0; i < PRODUCTS; i++)
        product[i] = products.newVertex("Product").set("name", "p" + i).save().getIdentity();
    });
  }

  @AfterEach
  void tearDown() {
    for (final Database db : new Database[] { orders, products })
      if (db != null && db.isOpen()) {
        while (db.isTransactionActive())
          db.rollback();
        db.drop();
      }
    FileUtils.deleteRecursively(new File(ROOT));
  }

  /** The small batch size writes the linked edges several times along the way, between bulk edges of the same vertices. */
  @ParameterizedTest
  @CsvSource({ "100000, true, 0", "100000, false, 7", "10, false, 0", "10, true, 3", "3, false, 0" })
  void theLinkedEdgesAreWrittenAmongTheOthers(final int batchSize, final boolean parallel, final int commitEvery) {
    final int count = 60;
    final RID[] order;
    try (final GraphBatch batch = orders.batch().withBatchSize(batchSize).withParallelFlush(parallel).withCommitEvery(commitEvery).build()) {
      order = batch.createVertices("Order", count);
      for (int i = 0; i < count; i++) {
        // THE HINTS ARE TRUE AT THE FIRST EDGE, AND GO ON BEING GIVEN FOR THE NEXT ONES
        batch.newEdgeWithHints(order[i], "Follows", order[(i + 1) % count], GraphBatch.SOURCE_HAS_NO_OUT_EDGES | GraphBatch.DESTINATION_HAS_NO_IN_EDGES);
        batch.newEdge(order[i], "Contains", linked(i), "quantity", i);
        batch.newEdge(order[i], "Likes", linked(i + 1));
        batch.newEdge(order[i], "Contains", linked(i + 2), Map.of("quantity", -i));
        batch.newEdgeWithHints(order[i], "Follows", order[(i + 2) % count], GraphBatch.SOURCE_HAS_NO_OUT_EDGES | GraphBatch.DESTINATION_HAS_NO_IN_EDGES);
      }
      batch.close();
      assertThat(batch.getTotalEdgesCreated()).isEqualTo(count * 5);
    }

    orders.transaction(() -> {
      for (int i = 0; i < count; i++) {
        final Vertex v = order[i].asVertex();
        assertThat(v.getVertices(Vertex.DIRECTION.OUT, "Follows").toList()).extracting(Vertex::getIdentity)
            .containsExactlyInAnyOrder(order[(i + 1) % count], order[(i + 2) % count]);
        assertThat(v.countEdges(Vertex.DIRECTION.IN, "Follows")).isEqualTo(2);
        assertThat(v.getVertices(Vertex.DIRECTION.OUT, "Contains").toList()).extracting(Vertex::getIdentity)
            .containsExactlyInAnyOrder(linked(i), linked(i + 2));
        assertThat(v.getEdges(Vertex.DIRECTION.OUT, "Contains").toList()).extracting((Edge e) -> e.getInteger("quantity"))
            .containsExactlyInAnyOrder(i, -i);
        assertThat(v.getVertices(Vertex.DIRECTION.OUT, "Likes").toList()).extracting(Vertex::getIdentity).containsExactly(linked(i + 1));
      }
    });
    products.transaction(() -> {
      for (final RID p : product)
        assertThat(p.asVertex().countEdges(Vertex.DIRECTION.IN, "Contains")).isEqualTo(count * 2 / PRODUCTS);
    });
    for (final Database db : new Database[] { orders, products })
      try (final ResultSet result = db.command("sql", "CHECK DATABASE")) {
        final Result row = result.next();
        assertThat(row.<Long>getProperty("brokenLinkedEdges")).as(row.toJSON().toString()).isZero();
        assertThat(row.<Long>getProperty("unreachableEdgeRecords")).as(row.toJSON().toString()).isZero();
        assertThat(row.<Long>getProperty("edgesMissingOutReference")).as(row.toJSON().toString()).isZero();
        assertThat(row.<Long>getProperty("edgesMissingInReference")).as(row.toJSON().toString()).isZero();
        assertThat(row.<Long>getProperty("linkedEdgesChecked")).isEqualTo(db == orders ? count * 3 : count * 2);
      }
  }

  @Test
  void whatCannotBeWrittenIsRefusedAtOnce() {
    orders.command("sql", "CREATE EDGE TYPE Saw UNIDIRECTIONAL LIGHTWEIGHT").close();
    orders.command("sql", "CREATE EDGE TYPE Met LIGHTWEIGHT").close();
    try (final GraphBatch batch = orders.batch().build()) {
      final RID order = batch.createVertices("Order", 1)[0];
      batch.newEdge(order, "Saw", linked(0));
      assertThatThrownBy(() -> batch.newEdge(order, "Saw", linked(0), "a", 1)).isInstanceOf(IllegalArgumentException.class);
      assertThatThrownBy(() -> batch.newEdge(order, "Met", linked(0))).hasMessageContaining("UNIDIRECTIONAL");
      assertThatThrownBy(() -> batch.requireVertex(new RID("#1:" + product[0].getBucketId() + ":999"))).hasMessageContaining("does not exist");
      batch.requireVertex(linked(0));
      DatabaseLinks.drop(products, "orders");
      assertThatThrownBy(() -> batch.newEdge(order, "Contains", linked(0))).hasMessageContaining("has no link to 'orders'");
    }
    assertThat(orders.countType("Contains", false)).isZero();
    orders.transaction(() -> assertThat(orders.iterateType("Order", false).next().asVertex().countEdges(Vertex.DIRECTION.OUT, null)).isEqualTo(1));
  }

  /** The vertex is lost between the call and the end of the load: the rest of the load is there, and the error is told. */
  @Test
  void aDestinationDeletedMeanwhileFailsTheLoadOfTheLinkedEdgesOnly() {
    final GraphBatch batch = orders.batch().withCommitRetries(1).withCommitRetryDelay(1).build();
    final RID[] order = batch.createVertices("Order", 2);
    batch.newEdge(order[0], "Follows", order[1]);
    batch.newEdge(order[0], "Contains", linked(0));
    products.transaction(() -> product[0].asVertex().delete());
    assertThatThrownBy(batch::close).isInstanceOf(RuntimeException.class);
    assertThat(orders.isTransactionActive()).isFalse();
    assertThat(orders.countType("Contains", false)).isZero();
    orders.transaction(() -> assertThat(order[1].asVertex().countEdges(Vertex.DIRECTION.IN, "Follows")).isEqualTo(1));
    orders.batch().build().close();
  }

  /** What the batch remembers of the edge lists is no longer true once one of the commits went through, whatever the next one does. */
  @Test
  void theEdgesAfterALinkedLoadThatFailedHalfWayExtendTheSameLists() {
    final GraphBatch batch = orders.batch().withBatchSize(3).withCommitEvery(1).withCommitRetries(1).withCommitRetryDelay(1).build();
    final RID[] order = batch.createVertices("Order", 2);
    batch.newEdge(order[0], "Contains", linked(0));
    batch.newEdge(order[0], "Contains", linked(1));
    products.transaction(() -> product[1].asVertex().delete());
    assertThatThrownBy(() -> batch.newEdge(order[0], "Contains", linked(2))).isInstanceOf(RuntimeException.class);
    batch.newEdge(order[0], "Follows", order[1]);
    assertThatThrownBy(batch::close).isInstanceOf(RuntimeException.class);
    orders.transaction(() -> {
      assertThat(order[0].asVertex().getVertices(Vertex.DIRECTION.OUT, "Contains").toList()).extracting(Vertex::getIdentity).containsExactly(linked(0));
      assertThat(order[0].asVertex().countEdges(Vertex.DIRECTION.OUT, "Follows")).isEqualTo(1);
      assertThat(order[1].asVertex().countEdges(Vertex.DIRECTION.IN, "Follows")).isEqualTo(1);
    });
  }

  /** A callback fails after the edges are committed: they are not written again when the batch is closed. */
  @Test
  void anErrorAfterTheCommitWritesNoEdgeTwice() {
    final AtomicInteger runs = new AtomicInteger();
    orders.getSchema().getType("Contains").getEvents().registerListener((BeforeRecordCreateListener) record -> {
      ((DatabaseInternal) orders).getTransaction().addAfterCommitCallbackIfAbsent("issue15819", () -> {
        if (runs.incrementAndGet() == 1)
          throw new AssertionError("callback");
      });
      return true;
    });
    final GraphBatch batch = orders.batch().withBatchSize(2).build();
    final RID order = batch.createVertices("Order", 1)[0];
    batch.newEdge(order, "Contains", linked(0));
    assertThatThrownBy(() -> batch.newEdge(order, "Contains", linked(1))).hasStackTraceContaining("callback");
    batch.newEdge(order, "Contains", linked(2));
    batch.close();
    assertThat(runs.get()).isEqualTo(2);
    assertThat(batch.getTotalEdgesCreated()).isEqualTo(3);
    orders.transaction(() -> assertThat(order.asVertex().getVertices(Vertex.DIRECTION.OUT, "Contains").toList()).extracting(Vertex::getIdentity)
        .containsExactlyInAnyOrder(linked(0), linked(1), linked(2)));
  }

  /** A buffer full of linked edges writes the pending local ones first, with the durability of the batch: the caller gets its own back at once. */
  @Test
  void aFullBufferGivesTheCallerItsWalFlushBack() {
    try (final GraphBatch batch = orders.batch().withBatchSize(2).withWALFlush(WALFile.FlushType.NO).build()) {
      final RID[] order = batch.createVertices("Order", 2);
      final TransactionContext tx = ((DatabaseInternal) orders).getTransaction();
      tx.setWALFlush(WALFile.FlushType.YES_FULL);
      batch.newEdge(order[0], "Follows", order[1]);
      batch.newEdge(order[0], "Contains", linked(0));
      batch.newEdge(order[0], "Contains", linked(1));
      assertThat(orders.countType("Contains", false)).isEqualTo(2);
      assertThat(((DatabaseInternal) orders).getTransaction().getThreadWALFlush()).isEqualTo(WALFile.FlushType.YES_FULL);
      tx.setWALFlush(null);
    }
  }

  /** Asked by the caller, everything that is buffered is written while the batch stays open, and the later edges extend the same lists. */
  @Test
  void flushAllWritesTheLinkedEdgesToo() {
    try (final GraphBatch batch = orders.batch().build()) {
      final RID[] order = batch.createVertices("Order", 2);
      batch.newEdge(order[0], "Follows", order[1]);
      batch.newEdge(order[0], "Contains", linked(0));
      batch.flushAll();
      assertThat(batch.getBufferedEdgeCount()).isZero();
      assertThat(orders.countType("Follows", false)).isEqualTo(1);
      assertThat(orders.countType("Contains", false)).isEqualTo(1);
      batch.newEdge(order[0], "Follows", order[1]);
      batch.newEdge(order[0], "Contains", linked(1));
      batch.close();
      orders.transaction(() -> {
        assertThat(order[0].asVertex().countEdges(Vertex.DIRECTION.OUT, "Follows")).isEqualTo(2);
        assertThat(order[1].asVertex().countEdges(Vertex.DIRECTION.IN, "Follows")).isEqualTo(2);
        assertThat(order[0].asVertex().countEdges(Vertex.DIRECTION.OUT, "Contains")).isEqualTo(2);
      });
    }
  }

  /** The vertex was looked at in a database that is not the one open now: another one can have its RID (#16109). */
  @ParameterizedTest
  @ValueSource(strings = { "Contains", "Likes" })
  void aLinkedDatabaseReplacedMeanwhileRefusesTheBufferedEdges(final String type) {
    final GraphBatch batch = orders.batch().build();
    final RID[] order = batch.createVertices("Order", 2);
    batch.newEdge(order[0], "Follows", order[1]);
    batch.newEdge(order[0], type, linked(0));
    products.drop();
    products = new DatabaseFactory(ROOT + "/products").create();
    products.getSchema().createVertexType("Product");
    DatabaseLinks.createUnidirectional(products, "orders");
    products.transaction(() -> assertThat(products.newVertex("Product").set("name", "stranger").save().getIdentity()).isEqualTo(product[0]));
    assertThatThrownBy(batch::close).isInstanceOf(DatabaseLinkException.class).hasMessageContaining("'products'").hasMessageContaining("opened again");
    assertThat(orders.countType(type, false)).isZero();
    final RID stranger = new RID(product[0].getBucketId(), product[0].getPosition());
    products.transaction(() -> assertThat(products.lookupByRID(stranger, true).asVertex().countEdges(Vertex.DIRECTION.IN, null)).isZero());
    orders.transaction(() -> assertThat(order[1].asVertex().countEdges(Vertex.DIRECTION.IN, "Follows")).isEqualTo(1));
  }

  @Test
  void anAbandonedLoadWritesNoLinkedEdge() {
    final GraphBatch batch = orders.batch().build();
    final RID order = batch.createVertices("Order", 1)[0];
    batch.newEdge(order, "Contains", linked(0));
    batch.abandon();
    assertThat(orders.countType("Contains", false)).isZero();
    assertThat(orders.isReadYourWrites()).isTrue();
  }

  /** The end of the load would be committed with the transaction of the caller. */
  @Test
  void aTransactionOfTheCallerKeepsTheBatchOpen() {
    final GraphBatch batch = orders.batch().build();
    final RID order = batch.createVertices("Order", 1)[0];
    batch.newEdge(order, "Contains", linked(0));
    orders.begin();
    assertThatThrownBy(batch::close).isInstanceOf(IllegalStateException.class);
    orders.rollback();
    batch.close();
    assertThat(orders.countType("Contains", false)).isEqualTo(1);
  }

  private RID linked(final int i) {
    return DatabaseLinks.newRID(orders, "products", product[i % PRODUCTS]);
  }
}
