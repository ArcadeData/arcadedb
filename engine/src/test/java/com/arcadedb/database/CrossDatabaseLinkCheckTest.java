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

import com.arcadedb.event.BeforeRecordReadListener;
import com.arcadedb.graph.EdgeSegment;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.graph.VertexInternal;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** {@code CHECK DATABASE} on the edges between linked databases (issue #15819), and what happens to the copy of a linked database. */
class CrossDatabaseLinkCheckTest {
  private static final String ROOT = "target/databases/CrossDatabaseLinkCheckTest";

  private Database orders;
  private Database products;
  private RID      order;
  private RID      bike;

  @BeforeEach
  void setUp() {
    FileUtils.deleteRecursively(new File(ROOT));
    orders = new DatabaseFactory(ROOT + "/orders").create();
    products = new DatabaseFactory(ROOT + "/products").create();
    products.getSchema().createVertexType("Product");
    products.getSchema().createEdgeType("Has");
    orders.getSchema().createVertexType("Order");
    orders.getSchema().createEdgeType("Contains");
    orders.getSchema().buildEdgeType().withName("Likes").withBidirectional(false).create();
    orders.command("sql", "CREATE EDGE TYPE Saw UNIDIRECTIONAL LIGHTWEIGHT").close();
    DatabaseLinks.create(orders, "products");
    products.transaction(() -> bike = products.newVertex("Product").set("name", "bike").save().getIdentity());
    orders.transaction(() -> order = orders.newVertex("Order").set("name", "order").save().getIdentity());
  }

  @AfterEach
  void tearDown() {
    for (final Database db : new Database[] { orders, products })
      if (db != null && db.isOpen())
        db.drop();
    FileUtils.deleteRecursively(new File(ROOT));
  }

  @Test
  void soundEdgesAreCheckedFromBothSides() {
    connect("Contains");
    connect("Likes");
    connect("Saw");
    assertCheck(orders, true, 3, 0, 0, 0);
    assertCheck(products, true, 1, 0, 0, 0);
    assertThat(incoming()).isEqualTo(1);
  }

  @Test
  void aDatabaseWithNoLinkSaysNothing() {
    try (final Database alone = new DatabaseFactory(ROOT + "/alone").create()) {
      assertCheck(alone, true, 0, 0, 0, 0);
    }
  }

  @Test
  void aMissingPointerIsReportedAndPutBack() {
    connect("Contains");
    products.transaction(() -> {
      final MutableVertex vertex = bike.asVertex().modify();
      vertex.setInEdgesHeadChunk(null);
      vertex.save();
    });
    assertThat(incoming()).isZero();

    assertThat(assertCheck(orders, false, 1, 0, 1, 0)).contains("is missing from the incoming edges of the vertex " + bike);
    assertThat(incoming()).as("a check that does not fix writes nothing").isZero();

    assertCheck(orders, true, 1, 0, 1, 1);
    assertThat(incoming()).isEqualTo(1);
    assertCheck(orders, false, 1, 0, 0, 0);
    assertCheck(products, false, 1, 0, 0, 0);
  }

  @Test
  void aPointerToALostEdgeIsReportedAndRemoved() {
    final RID edge = connect("Contains");
    orders.transaction(() -> orders.getSchema().getBucketById(edge.getBucketId()).deleteRecord(edge));

    assertThat(assertCheck(products, false, 1, 0, 1, 0)).contains("lists the edge " + edge);
    assertThat(incoming()).isEqualTo(1);
    assertCheck(products, true, 1, 0, 1, 1);
    assertThat(incoming()).isZero();
    assertCheck(products, false, 0, 0, 0, 0);
  }

  @ParameterizedTest
  @ValueSource(strings = { "Contains", "Likes", "Saw" })
  void anEdgeIntoALostVertexIsReportedAndDeleted(final String type) {
    connect(type);
    products.transaction(() -> products.getSchema().getBucketById(bike.getBucketId()).deleteRecord(bike));

    assertCheck(orders, false, 1, 0, 1, 0);
    assertThat(outgoing()).isEqualTo(1);
    assertCheck(orders, true, 1, 0, 1, 1);
    assertThat(outgoing()).isZero();
    assertThat(orders.countType(type, false)).isZero();
    assertCheck(orders, false, 0, 0, 0, 0);
  }

  @Test
  void theEdgesOfADatabaseThatIsNotOpenAreLeftAlone() {
    connect("Contains");
    connect("Likes");
    connect("Saw");
    products.close();
    assertThat(assertCheck(orders, true, 0, 3, 0, 0)).contains("3 edges through the database link 1 were not checked: the database 'products' is not open");

    products = new DatabaseFactory(ROOT + "/products").open();
    orders.close();
    assertCheck(products, true, 0, 1, 0, 0);
    orders = new DatabaseFactory(ROOT + "/orders").open();
    assertCheck(orders, true, 3, 0, 0, 0);
    assertCheck(products, true, 1, 0, 0, 0);
  }

  /** A record of the other database that cannot be read is a problem of that database: nothing is deleted here for it. */
  @ParameterizedTest
  @CsvSource({ "Contains, false", "Likes, false", "Saw, false", "Contains, true", "Likes, true", "Saw, true" })
  void anUnreadableRecordOfTheOtherDatabaseDeletesNothingHere(final String type, final boolean hidden) {
    connect(type);
    final BeforeRecordReadListener failing = event -> {
      if (hidden)
        // THE READ ANSWERS THAT THE RECORD DOES NOT EXIST
        return false;
      throw new IllegalStateException("unreadable");
    };
    products.getSchema().getType("Product").getEvents().registerListener(failing);
    try {
      assertCheck(orders, true, 0, 1, 0, 0);
    } finally {
      products.getSchema().getType("Product").getEvents().unregisterListener(failing);
    }
    assertThat(outgoing()).isEqualTo(1);
    assertCheck(orders, true, 1, 0, 0, 0);

    if (type.equals("Contains")) {
      orders.getSchema().getType(type).getEvents().registerListener(failing);
      try {
        assertCheck(products, true, 0, 1, 0, 0);
      } finally {
        orders.getSchema().getType(type).getEvents().unregisterListener(failing);
      }
      assertThat(incoming()).isEqualTo(1);
    }
  }

  @Test
  void theEdgesOfADroppedLinkAreCheckedToo() {
    connect("Contains");
    DatabaseLinks.drop(products, "orders");
    assertCheck(orders, true, 1, 0, 0, 0);
    assertCheck(products, true, 1, 0, 0, 0);
    DatabaseLinks.drop(orders, "products");
    assertCheck(orders, true, 1, 0, 0, 0);
    assertThat(incoming()).isEqualTo(1);
  }

  @Test
  void oneRecordCanBeChecked() {
    final RID edge = connect("Contains");
    products.transaction(() -> {
      final MutableVertex vertex = bike.asVertex().modify();
      vertex.setInEdgesHeadChunk(null);
      vertex.save();
    });
    final Result row = check(orders, "CHECK DATABASE RECORD " + edge + " FIX");
    assertThat(row.<Long>getProperty("repairedLinkedEdges")).as(row.toJSON().toString()).isEqualTo(1L);
    assertThat(incoming()).isEqualTo(1);
  }

  /** The pointers that were in the lost part of a list are found in the database that stores the edges. */
  @Test
  void aRebuiltListGetsBackTheLinkedEdgesItsLostPartHad() {
    connect("Contains");
    connect("Contains");
    products.transaction(() -> {
      final MutableVertex other = products.newVertex("Product").set("name", "other").save();
      for (int i = 0; i < 500; i++)
        other.newEdge("Has", bike);
    });
    connect("Contains");
    final RID[] oldest = new RID[1];
    products.transaction(() -> {
      EdgeSegment chunk = (EdgeSegment) products.lookupByRID(((VertexInternal) bike.asVertex()).getInEdgesHeadChunk(), true);
      while (chunk.getPrevious() != null)
        chunk = chunk.getPrevious();
      oldest[0] = chunk.getIdentity();
    });
    products.transaction(() -> products.getSchema().getBucketById(oldest[0].getBucketId()).deleteRecord(oldest[0]));

    final Result row = check(products, "CHECK DATABASE FIX");
    assertThat(row.<Long>getProperty("repairedLinkedEdges")).as(row.toJSON().toString()).isEqualTo(2L);
    products.transaction(() -> {
      assertThat(bike.asVertex().getEdges(Vertex.DIRECTION.IN, "Contains")).hasSize(3);
      assertThat(bike.asVertex().getEdges(Vertex.DIRECTION.IN, "Has")).hasSize(500);
    });
    assertCheck(orders, false, 3, 0, 0, 0);
  }

  @Test
  void aUserWithoutTheOtherDatabaseRepairsNothingThere() {
    connect("Contains");
    products.transaction(() -> {
      final MutableVertex vertex = bike.asVertex().modify();
      vertex.setInEdgesHeadChunk(null);
      vertex.save();
    });
    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.init((DatabaseInternal) orders);
    context.setCurrentUser(new CrossDatabaseLinkTest.StubUser() {
      @Override
      public SecurityDatabaseUser onDatabase(final Database database) {
        return null;
      }
    });
    try {
      assertThat(assertCheck(orders, true, 0, 1, 0, 0)).contains("the user may not access its database");
    } finally {
      context.setCurrentUser(null);
    }
    assertThat(incoming()).isZero();
  }

  /**
   * What is missing is looked at again under the lock of the repair, and can be something else by then: the grant asked is the one of the
   * database that gets written, whatever was found before (#16109).
   */
  @Test
  void theGrantIsAskedForTheRepairThatIsMade() {
    final RID edge = connect("Contains");
    products.transaction(() -> {
      final MutableVertex vertex = bike.asVertex().modify();
      vertex.setInEdgesHeadChunk(null);
      vertex.save();
    });
    final LinkedCommit.CrossEdge broken = new LinkedCommit.CrossEdge((DatabaseInternal) orders, (DatabaseInternal) products,
        new RID(edge.getBucketId(), edge.getPosition()), new RID(bike.getBucketId(), bike.getPosition()), true);
    final List<DatabaseInternal> asked = new ArrayList<>();
    assertThatThrownBy(() -> LinkedCommit.repair(broken, written -> {
      asked.add(written);
      throw new SecurityException("not granted");
    })).isInstanceOf(SecurityException.class);
    assertThat(asked).containsExactly((DatabaseInternal) products);
    assertThat(incoming()).isZero();

    asked.clear();
    assertThat(LinkedCommit.repair(broken, asked::add)).isTrue();
    assertThat(incoming()).isEqualTo(1);
    assertThat(LinkedCommit.repair(broken, asked::add)).as("nothing to write, nothing to ask").isTrue();
    assertThat(asked).hasSize(1);

    products.transaction(() -> products.getSchema().getBucketById(bike.getBucketId()).deleteRecord(bike));
    asked.clear();
    assertThat(LinkedCommit.repair(broken, asked::add)).isTrue();
    assertThat(asked).containsExactly((DatabaseInternal) orders);
  }

  /** Whether a record of a bucket the user may not read exists, or lists an edge, is not told. */
  @Test
  void aUserWhoMayNotReadTheRecordsOfTheOtherDatabaseIsToldNothingOfThem() {
    final RID edge = connect("Contains");
    products.transaction(() -> {
      final MutableVertex vertex = bike.asVertex().modify();
      vertex.setInEdgesHeadChunk(null);
      vertex.save();
    });
    assertCheck(orders, false, 1, 0, 1, 0);
    assertCheckAsOneWhoReadsNothingThere(orders);

    assertThat(assertCheck(orders, true, 1, 0, 1, 1)).contains("repaired");
    orders.transaction(() -> orders.getSchema().getBucketById(edge.getBucketId()).deleteRecord(edge));
    assertCheck(products, false, 1, 0, 1, 0);
    assertCheckAsOneWhoReadsNothingThere(products);
  }

  private static void assertCheckAsOneWhoReadsNothingThere(final Database database) {
    final SecurityDatabaseUser there = new CrossDatabaseLinkTest.StubUser() {
      @Override
      public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
        return access != ACCESS.READ_RECORD;
      }
    };
    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.init((DatabaseInternal) database);
    context.setCurrentUser(new CrossDatabaseLinkTest.StubUser() {
      @Override
      public SecurityDatabaseUser onDatabase(final Database other) {
        return there;
      }
    });
    try {
      assertThat(assertCheck(database, true, 0, 1, 0, 0)).contains("cannot be read, by the user").doesNotContain("does not exist")
          .doesNotContain("is missing from");
    } finally {
      context.setCurrentUser(null);
    }
  }

  // ------------------------------------------------------------------------------------------------------------------------------
  // COPIES: THE LINKS ARE BY NAME, SO THE COPY OF A DATABASE HAS THE LINKS OF THE ORIGINAL, AND NOBODY LINKS TO IT
  // ------------------------------------------------------------------------------------------------------------------------------

  @Test
  void theCopyOfTheSourceLeavesTheEdgesOfTheOriginalAlone() throws Exception {
    final RID edge = connect("Contains");
    orders.close();
    FileUtils.copyDirectory(new File(ROOT + "/orders"), new File(ROOT + "/copy"));
    orders = new DatabaseFactory(ROOT + "/orders").open();
    try (final Database copy = new DatabaseFactory(ROOT + "/copy").open()) {
      copy.transaction(() -> assertThat(copy.lookupByRID(edge, true).asEdge().getInVertex().getString("name")).isEqualTo("bike"));
      assertCheck(copy, true, 0, 1, 0, 0);
      copy.transaction(() -> copy.lookupByRID(edge, true).delete());
      assertThat(copy.countType("Contains", false)).isZero();
    }
    assertThat(incoming()).isEqualTo(1);
    assertCheck(orders, true, 1, 0, 0, 0);
    assertCheck(products, true, 1, 0, 0, 0);
  }

  @Test
  void theCopyOfTheTargetLeavesTheEdgesOfTheOriginalAlone() throws Exception {
    final RID edge = connect("Contains");
    products.close();
    FileUtils.copyDirectory(new File(ROOT + "/products"), new File(ROOT + "/copy"));
    products = new DatabaseFactory(ROOT + "/products").open();
    try (final Database copy = new DatabaseFactory(ROOT + "/copy").open()) {
      assertCheck(copy, true, 0, 1, 0, 0);
      copy.transaction(() -> copy.lookupByRID(new RID(bike.getBucketId(), bike.getPosition()), true).delete());
      assertThat(copy.countType("Product", false)).isZero();
    }
    orders.transaction(() -> assertThat(orders.lookupByRID(edge, true).asEdge().getInVertex().getString("name")).isEqualTo("bike"));
    assertCheck(orders, true, 1, 0, 0, 0);
    assertCheck(products, true, 1, 0, 0, 0);
  }

  // ------------------------------------------------------------------------------------------------------------------------------

  private RID connect(final String type) {
    final RID[] edge = new RID[1];
    orders.transaction(() -> edge[0] = order.asVertex().newEdge(type, DatabaseLinks.newRID(orders, "products", bike)).getIdentity());
    return edge[0];
  }

  private long incoming() {
    final long[] count = new long[1];
    products.transaction(() -> count[0] = products.lookupByRID(new RID(bike.getBucketId(), bike.getPosition()), true).asVertex()
        .countEdges(Vertex.DIRECTION.IN, null));
    return count[0];
  }

  private long outgoing() {
    final long[] count = new long[1];
    orders.transaction(() -> count[0] = order.asVertex().countEdges(Vertex.DIRECTION.OUT, null));
    return count[0];
  }

  private static Result check(final Database database, final String command) {
    try (final ResultSet result = database.command("sql", command)) {
      return result.next();
    }
  }

  /** @return the warnings */
  private static String assertCheck(final Database database, final boolean fix, final long checked, final long notChecked, final long broken,
      final long repaired) {
    final Result row = check(database, "CHECK DATABASE" + (fix ? " FIX" : ""));
    final String text = row.toJSON().toString(2);
    assertThat(row.<Long>getProperty("linkedEdgesChecked")).as(text).isEqualTo(checked);
    assertThat(row.<Long>getProperty("linkedEdgesNotChecked")).as(text).isEqualTo(notChecked);
    assertThat(row.<Long>getProperty("brokenLinkedEdges")).as(text).isEqualTo(broken);
    assertThat(row.<Long>getProperty("repairedLinkedEdges")).as(text).isEqualTo(repaired);
    return row.getProperty("warnings").toString();
  }
}
