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

import com.arcadedb.function.graph.IdFunction;
import com.arcadedb.exception.AlreadyExistsException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.GraphBatch;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.fail;

class CrossDatabaseLinkTest {
  private static final String ROOT = "target/databases/CrossDatabaseLinkTest";

  private Database orders;
  private Database products;
  private RID      order;
  private RID      bike;
  private RID      wheel;

  @BeforeEach
  void setUp() {
    FileUtils.deleteRecursively(new File(ROOT));
    orders = new DatabaseFactory(ROOT + "/orders").create();
    products = new DatabaseFactory(ROOT + "/products").create();
    populate();
  }

  private void populate() {
    products.getSchema().createVertexType("Product");
    products.getSchema().createEdgeType("Has");
    products.transaction(() -> {
      final MutableVertex b = products.newVertex("Product").set("name", "bike").save();
      final MutableVertex w = products.newVertex("Product").set("name", "wheel").save();
      b.newEdge("Has", w);
      bike = b.getIdentity();
      wheel = w.getIdentity();
    });

    orders.getSchema().createVertexType("Order");
    orders.getSchema().buildEdgeType().withName("Contains").withBidirectional(false).create();
    DatabaseLinks.createUnidirectional(orders, "products");
    orders.transaction(() -> {
      final MutableVertex o = orders.newVertex("Order").save();
      o.newEdge("Contains", DatabaseLinks.newRID(orders, "products", bike));
      order = o.getIdentity();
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
  void traversalCrossesTheLinkAndContinuesInTheTarget() {
    orders.transaction(() -> {
      final Vertex product = order.asVertex().getVertices(Vertex.DIRECTION.OUT, "Contains").iterator().next();
      assertThat(product.getString("name")).isEqualTo("bike");
      assertThat(product.getIdentity().toString()).isEqualTo("#1:" + bike.getBucketId() + ":" + bike.getPosition());

      final Vertex part = product.getVertices(Vertex.DIRECTION.OUT, "Has").iterator().next();
      assertThat(part.getString("name")).isEqualTo("wheel");
      assertThat(RID.linkOf(part.getIdentity().getBucketId())).isEqualTo(1);
      assertThat(part.getIdentity().asVertex().getString("name")).isEqualTo("wheel");
    });
  }

  @Test
  void linkAndEdgesSurviveReopen() {
    orders.close();
    orders = new DatabaseFactory(ROOT + "/orders").open();
    // "order" is bound to the closed instance
    orders.transaction(() -> assertThat(names(orders.newRID(order.getBucketId(), order.getPosition()).asVertex())).containsExactly("bike"));
  }

  @Test
  void sqlAndCypherCrossTheLink() {
    orders.transaction(() -> {
      assertThat((String) orders.query("sql", "SELECT out('Contains').out('Has').name[0] AS n FROM Order").next().getProperty("n"))
          .isEqualTo("wheel");
      assertThat((String) orders.query("opencypher", "MATCH (o:Order)-[:Contains]->(p) RETURN p.name AS n").next().getProperty("n"))
          .isEqualTo("bike");
    });
  }

  @Test
  void deletedTargetIsSkipped() {
    products.transaction(() -> bike.asVertex().delete());
    orders.transaction(() -> assertThat(names(order.asVertex())).isEmpty());
  }

  @Test
  void unavailableTargetDatabaseIsAnError() {
    products.close();
    orders.transaction(() -> assertThatThrownBy(() -> names(order.asVertex())).hasMessageContaining("products"));
  }

  @Test
  void aTakenOrUnknownLinkNameIsASchemaError() {
    assertThatThrownBy(() -> DatabaseLinks.createUnidirectional(orders, "products")).isInstanceOf(AlreadyExistsException.class);
    assertThatThrownBy(() -> DatabaseLinks.newRID(orders, "nope", bike)).isInstanceOf(SchemaException.class).hasMessageContaining("nope");
  }

  @Test
  void missingTargetIsRefusedOnCreate() {
    orders.transaction(() -> assertThatThrownBy(
        () -> order.asVertex().modify().newEdge("Contains", DatabaseLinks.newRID(orders, "products", new RID(bike.getBucketId(), 999))))
        .isInstanceOf(RuntimeException.class));
  }

  @Test
  void checkDatabaseDoesNotTouchCrossDatabaseEdges() {
    assertThat((Long) orders.command("sql", "CHECK DATABASE FIX").next().getProperty("totalWarnings")).isZero();
    orders.transaction(() -> assertThat(names(order.asVertex())).containsExactly("bike"));
  }

  @Test
  void sourceVertexCanBeDeleted() {
    orders.transaction(() -> order.asVertex().delete());
    orders.transaction(() -> assertThat(orders.countType("Contains", false)).isZero());
  }

  @Test
  void userThatCannotBeMappedToTheTargetIsRefused() {
    orders.transaction(() -> {
      context(orders).setCurrentUser(user(null));
      try {
        assertThatThrownBy(() -> names(order.asVertex())).isInstanceOf(SecurityException.class)
            .hasMessageContaining("products");
      } finally {
        context(orders).setCurrentUser(null);
      }
    });
  }

  @Test
  void userIsMappedToTheTargetOnlyWhileItIsRead() {
    final SecurityDatabaseUser onProducts = user(null);
    final SecurityDatabaseUser onOrders = user(onProducts);
    final SecurityDatabaseUser before = user(null);

    orders.transaction(() -> {
      // makes sure this thread has a context on the target
      names(order.asVertex());
      context(products).setCurrentUser(before);
      context(orders).setCurrentUser(onOrders);
      try {
        final Vertex product = order.asVertex().getVertices(Vertex.DIRECTION.OUT, "Contains").iterator().next();
        assertThat(product.getVertices(Vertex.DIRECTION.OUT, "Has").iterator().next().getString("name")).isEqualTo("wheel");
        assertThat(context(products).getCurrentUser()).isSameAs(before);
      } finally {
        context(orders).setCurrentUser(null);
        context(products).setCurrentUser(null);
      }
    });
  }

  @Test
  void linkPropertiesOfALinkedRecordPointIntoTheLinkedDatabase() {
    products.getSchema().createDocumentType("Spec");
    products.transaction(() -> {
      final MutableVertex b = bike.asVertex().modify();
      b.set("link", wheel);
      b.set("list", List.of(wheel));
      b.set("map", Map.of("w", wheel, "nested", List.of(wheel)));
      b.newEmbeddedDocument("Spec", "spec").set("link", wheel).set("list", List.of(wheel));
      b.save();
    });

    orders.transaction(() -> {
      final Vertex product = linkedBike();
      final RID expected = DatabaseLinks.newRID(orders, "products", wheel);

      assertThat(product.get("link")).isEqualTo(expected);
      assertThat(((Identifiable) product.get("link")).asVertex().getString("name")).isEqualTo("wheel");
      assertThat(product.getList("list")).containsExactly(expected);
      assertThat(product.getMap("map").get("w")).isEqualTo(expected);
      assertThat(product.getMap("map").get("nested")).isEqualTo(List.of(expected));
      assertThat(product.getEmbedded("spec").get("link")).isEqualTo(expected);
      assertThat(product.getEmbedded("spec").getList("list")).containsExactly(expected);

      assertThat(product.propertiesAsMap().get("link")).isEqualTo(expected);
      assertThat(((ImmutableDocument) product).propertiesAsMap("link").get("link")).isEqualTo(expected);
      assertThat(product.toMap().get("link")).isEqualTo(expected);
      assertThat(product.toJSON().getString("link")).isEqualTo(expected.toString());
      assertThat(product.toJSON().getJSONObject("spec").getString("link")).isEqualTo(expected.toString());
      assertThat(product.detach().get("link")).isEqualTo(expected);

      assertThat((String) orders.query("sql", "SELECT out('Contains').link.name[0] AS n FROM Order").next().getProperty("n"))
          .isEqualTo("wheel");
      assertThat(orders.query("opencypher", "MATCH (o:Order)-[:Contains]->(p) RETURN p.link AS l").next().<Object>getProperty("l"))
          .hasToString(expected.toString());
    });
  }

  @Test
  void externalLinkPropertiesOfALinkedRecordPointIntoTheLinkedDatabase() {
    products.getSchema().getType("Product").createProperty("external", Type.LIST).setExternal(true);
    products.transaction(() -> bike.asVertex().modify().set("external", List.of(wheel)).save());

    orders.transaction(() -> assertThat(linkedBike().getList("external"))
        .containsExactly(DatabaseLinks.newRID(orders, "products", wheel)));
  }

  @Test
  void encryptedLinkPropertiesOfALinkedRecordPointIntoTheLinkedDatabase() throws Exception {
    products.setDataEncryption(DefaultDataEncryption.useDefaults(
        DefaultDataEncryption.getSecretKeyFromPasswordUsingDefaults("password", "salt")));
    // only records written from here on are encrypted
    final RID[] sealed = new RID[1];
    products.transaction(() -> sealed[0] = products.newVertex("Product").set("list", List.of(wheel)).save().getIdentity());
    orders.transaction(
        () -> order.asVertex().modify().newEdge("Contains", DatabaseLinks.newRID(orders, "products", sealed[0])));

    orders.transaction(() -> {
      for (final Vertex product : order.asVertex().getVertices(Vertex.DIRECTION.OUT, "Contains"))
        if (product.getIdentity().equals(DatabaseLinks.newRID(orders, "products", sealed[0]))) {
          assertThat(product.getList("list")).containsExactly(DatabaseLinks.newRID(orders, "products", wheel));
          return;
        }
      fail("the encrypted vertex was not reached");
    });
  }

  @Test
  void linkBackToTheSourceIsTheLocalRecord() {
    DatabaseLinks.createUnidirectional(products, "orders");
    products.getSchema().buildEdgeType().withName("SoldIn").withBidirectional(false).create();
    products.transaction(() -> {
      final MutableVertex b = bike.asVertex().modify().set("soldIn", DatabaseLinks.newRID(products, "orders", order)).save();
      b.newEdge("SoldIn", DatabaseLinks.newRID(products, "orders", order));
    });

    orders.transaction(() -> {
      final Vertex product = linkedBike();
      assertThat(product.get("soldIn")).isEqualTo(order);
      assertThat(product.getVertices(Vertex.DIRECTION.OUT, "SoldIn").iterator().next().getIdentity()).isEqualTo(order);
    });
  }

  @Test
  void linkToAThirdDatabaseIsAnError() {
    final Database suppliers = new DatabaseFactory(ROOT + "/suppliers").create();
    try {
      suppliers.getSchema().createVertexType("Supplier");
      final RID[] supplier = new RID[1];
      suppliers.transaction(() -> supplier[0] = suppliers.newVertex("Supplier").save().getIdentity());
      DatabaseLinks.createUnidirectional(products, "suppliers");
      products.transaction(
          () -> bike.asVertex().modify().set("supplier", DatabaseLinks.newRID(products, "suppliers", supplier[0])).save());

      orders.transaction(() -> {
        final Vertex product = linkedBike();
        assertThatThrownBy(() -> product.get("supplier")).hasMessageContaining("suppliers");
        assertThatThrownBy(product::toMap).hasMessageContaining("suppliers");
        assertThatThrownBy(product::toJSON).hasMessageContaining("suppliers");
      });
    } finally {
      suppliers.drop();
    }
  }

  @Test
  void linkedDocumentIsReachedThroughALinkProperty() {
    final RID[] ids = manualOfTheBike();
    final RID manual = DatabaseLinks.newRID(orders, "products", ids[0]);

    orders.transaction(() -> {
      final Document document = ((Identifiable) linkedBike().get("manual")).asDocument();
      assertThat(document).isNotInstanceOf(Vertex.class);
      assertThat(document.getIdentity()).isEqualTo(manual);
      assertThat(document.getTypeName()).isEqualTo("Manual");
      assertThat(document.getString("title")).isEqualTo("how to ride");
      // its own links are translated too, and lead on
      assertThat(document.get("next")).isEqualTo(DatabaseLinks.newRID(orders, "products", ids[1]));
      assertThat(((Identifiable) document.get("next")).asDocument().getString("title")).isEqualTo("how to fall");
      assertThat(document.toJSON().getString("@rid")).isEqualTo(manual.toString());

      assertThat(orders.query("sql", "SELECT out('Contains').manual.next.title AS t FROM Order").next().<Object>getProperty("t"))
          .isEqualTo(List.of("how to fall"));
    });
  }

  @Test
  void linkedDocumentIsReadOnly() {
    final RID[] ids = manualOfTheBike();
    final RID manual = DatabaseLinks.newRID(orders, "products", ids[0]);
    orders.transaction(() -> {
      final Document document = manual.asDocument();
      assertThatThrownBy(document::modify).isInstanceOf(UnsupportedOperationException.class);
      assertThatThrownBy(document::delete).isInstanceOf(UnsupportedOperationException.class);
      assertThatThrownBy(() -> orders.deleteRecord(document)).isInstanceOf(RuntimeException.class);
      assertThatThrownBy(() -> orders.deleteRecord(linkedBike())).isInstanceOf(RuntimeException.class);
    });
    products.transaction(() -> {
      assertThat(ids[0].asDocument().getString("title")).isEqualTo("how to ride");
      assertThat(bike.asVertex().getString("name")).isEqualTo("bike");
    });
  }

  @Test
  void edgeToALinkedDocumentIsRefused() {
    final RID manual = DatabaseLinks.newRID(orders, "products", manualOfTheBike()[0]);
    assertThatThrownBy(() -> orders.transaction(() -> order.asVertex().modify().newEdge("Contains", manual)))
        .hasMessageContaining("not a vertex");
    orders.transaction(() -> assertThat(names(order.asVertex())).containsExactly("bike"));
  }

  @Test
  void linkedEdgeRecordIsReachedThroughALinkProperty() {
    products.transaction(() -> {
      final RID edge = bike.asVertex().getEdges(Vertex.DIRECTION.OUT, "Has").iterator().next().getIdentity();
      bike.asVertex().modify().set("edge", edge).save();
    });
    orders.transaction(() -> assertThat(((Identifiable) linkedBike().get("edge")).asEdge().getInVertex().getString("name"))
        .isEqualTo("wheel"));
  }

  @Test
  void linkPropertyIsFollowedWithTheGrantsOfTheCaller() {
    final RID manual = DatabaseLinks.newRID(orders, "products", manualOfTheBike()[0]);
    orders.transaction(() -> {
      context(orders).setCurrentUser(user(null));
      try {
        assertThatThrownBy(manual::asDocument).isInstanceOf(SecurityException.class);
      } finally {
        context(orders).setCurrentUser(null);
      }
    });
  }

  @Test
  void changesOfTheOpenTransactionOnTheTargetAreRead() {
    final RID[] ids = manualOfTheBike();
    products.transaction(() -> {
      bike.asVertex().modify().set("name", "e-bike").save();
      ids[0].asDocument().modify().set("title", "second edition").save();
      final RID created = products.newVertex("Product").set("name", "new").save().getIdentity();

      orders.transaction(() -> {
        assertThat(linkedBike().getString("name")).isEqualTo("e-bike");
        assertThat(linkedBike().getVertices(Vertex.DIRECTION.OUT, "Has").iterator().next().getString("name")).isEqualTo("wheel");
        assertThat(DatabaseLinks.newRID(orders, "products", ids[0]).asDocument().getString("title")).isEqualTo("second edition");
        assertThat(DatabaseLinks.newRID(orders, "products", created).asVertex().getString("name")).isEqualTo("new");
      });
    });
  }

  @Test
  void linkedRidIsASqlLiteral() {
    final RID linked = DatabaseLinks.newRID(orders, "products", bike);
    orders.transaction(() -> {
      assertThat((String) orders.query("sql", "SELECT FROM " + linked).next().getProperty("name")).isEqualTo("bike");
      assertThat((String) orders.query("sql", "SELECT FROM [" + linked + "]").next().getProperty("name")).isEqualTo("bike");
      assertThat((String) orders.query("sql", "SELECT FROM ?", linked.toString()).next().getProperty("name")).isEqualTo("bike");
      assertThat(orders.query("sql", "SELECT FROM Contains WHERE @in = " + linked).hasNext()).isTrue();
      assertThat(orders.query("sql", "SELECT FROM {\"@rid\": '" + linked + "'}").next().<String>getProperty("name")).isEqualTo("bike");
    });
    orders.transaction(() -> orders.command("sql", "CREATE EDGE Contains FROM " + order + " TO " + linked));
    orders.transaction(() -> assertThat(names(order.asVertex())).containsExactly("bike", "bike"));
  }

  @Test
  void existsRecordFollowsTheLink() {
    orders.transaction(() -> {
      assertThat(orders.existsRecord(DatabaseLinks.newRID(orders, "products", bike))).isTrue();
      assertThat(orders.existsRecord(DatabaseLinks.newRID(orders, "products", new RID(bike.getBucketId(), 999)))).isFalse();
    });
    products.close();
    orders.transaction(() -> assertThatThrownBy(() -> orders.existsRecord(new RID(RID.linkedBucketId(1, bike.getBucketId()), 0)))
        .hasMessageContaining("products"));
  }

  @Test
  void linkedRidIsRecognizedInJson() {
    assertThat(DatabaseLinks.containsLinkedRID("{\"@in\":\"#1:12:0\"}")).isTrue();
    assertThat(DatabaseLinks.containsLinkedRID("[\"#12:0\",\"#x\",\"#255:8388607:99999999999\"]")).isTrue();
    assertThat(DatabaseLinks.containsLinkedRID("{\"@rid\":\"#1:12:-1\"}")).as("a lightweight edge").isTrue();
    for (final String json : List.of("{}", "\"#", "\"#1:2:", "\"#1:2:-\"", "\"#1:-2:3\"", "\"#1:2:3", "{\"@rid\":\"#12:0\"}", "{\"a\":\"see #1:12:0\"}", "{\"a\":\"#1:12:0 \"}",
        "{\"a\":\"#1:2:3:4\"}", "{\"a\":\"#1::3\"}", "{\"a\":\"#-1:-1\"}", "{\"a\":\"\\\"#1:2:3\\\"\"}"))
      assertThat(DatabaseLinks.containsLinkedRID(json)).as(json).isFalse();
  }

  @Test
  void cypherIdOfALinkedRecordIsANegativeNumberThatNamesIt() {
    final RID linked = DatabaseLinks.newRID(orders, "products", bike);
    orders.transaction(() -> {
      final long id = cypher("MATCH (o:Order)-[:Contains]->(p) RETURN id(p) AS v").getFirst().<Long>getProperty("v");
      assertThat(id).isNegative().isEqualTo(IdFunction.encodeRidAsLong(linked));
      assertThat(cypher("MATCH (o:Order) RETURN id(o) AS v").getFirst().<Long>getProperty("v")).isNotNegative();
      assertThat(orders.query("sql", "SELECT @in.asCypherRID() AS v FROM Contains").next().<Long>getProperty("v")).isEqualTo(id);
      assertThat(orders.query("sql", "SELECT FROM cypherRID(?)", id).next().<String>getProperty("name")).isEqualTo("bike");
    });
  }

  @Test
  void cypherMatchByIdReachesALinkedNode() {
    final RID linked = DatabaseLinks.newRID(orders, "products", bike);
    final long id = IdFunction.encodeRidAsLong(linked);
    final Map<String, Object> params = Map.of("id", id, "rid", linked.toString(), "ids", List.of(id));
    orders.transaction(() -> {
      for (final String where : new String[] { "id(p) = $id", "id(p) IN $ids", "id(p) = $rid", "elementId(p) = $rid" }) {
        for (final String match : new String[] { "MATCH (p)", "MATCH (p:Product)", "MATCH (o:Order) MATCH (p)",
            "MATCH (o:Order)-[:Contains]->(p)", "MATCH (o:Order)-[r:Contains]->(p)", "MATCH (o:Order)-->(p)", "MATCH (o:Order)-[r]->(p)",
            "MATCH (o:Order)-[:Contains]->(p:Product)" })
          assertThat(cypher(match + " WHERE " + where + " RETURN p.name AS v", params)).as(match + " WHERE " + where).singleElement()
              .satisfies(row -> assertThat(row.<String>getProperty("v")).isEqualTo("bike"));
        assertThat(cypher("MATCH (p:Order) WHERE " + where + " RETURN p", params)).as(where).isEmpty();
      }
      assertThat(cypher("UNWIND $ids AS i MATCH (p) WHERE id(p) = i RETURN p.name AS v", params)).hasSize(1);
      assertThat(cypher("UNWIND $ids AS i MATCH (p:Order) WHERE id(p) = i RETURN p.name AS v", params)).isEmpty();
    });
  }

  @Test
  void cypherConnectsALocalNodeToALinkedOne() {
    final Map<String, Object> params = Map.of("id", IdFunction.encodeRidAsLong(DatabaseLinks.newRID(orders, "products", wheel)));
    orders.transaction(() -> orders.command("opencypher",
        "MATCH (o:Order) MATCH (p) WHERE id(p) = $id CREATE (o)-[:Contains]->(p)", params).close());
    orders.transaction(() -> assertThat(names(order.asVertex())).containsExactlyInAnyOrder("bike", "wheel"));
  }

  @Test
  void aNegativeIdThatNamesNoLinkedRecordMatchesNothing() {
    final long ofAnUnknownLink = IdFunction.encodeRidAsLong(new RID(RID.linkedBucketId(9, bike.getBucketId()), 0));
    final long missing = IdFunction.encodeRidAsLong(new RID(RID.linkedBucketId(1, bike.getBucketId()), 999));
    orders.transaction(() -> {
      for (final long id : new long[] { -1, Long.MIN_VALUE, ofAnUnknownLink, missing }) {
        final Map<String, Object> params = Map.of("id", id, "ids", List.of(id));
        assertThat(cypher("MATCH (p) WHERE id(p) = $id RETURN p", params)).as("" + id).isEmpty();
        assertThat(cypher("UNWIND $ids AS i MATCH (p) WHERE id(p) = i RETURN p", params)).as("" + id).isEmpty();
      }
      for (final long id : new long[] { -1, Long.MIN_VALUE, ofAnUnknownLink })
        assertThatThrownBy(() -> orders.query("sql", "SELECT cypherRID(?) AS r", id).next()).as("" + id)
            .hasMessageContaining("negative");
    });
  }

  @Test
  void cypherMatchByIdFailsWhenTheTargetIsNotAvailable() {
    final long id = IdFunction.encodeRidAsLong(DatabaseLinks.newRID(orders, "products", bike));
    products.close();
    orders.transaction(() -> {
      assertThatThrownBy(() -> cypher("MATCH (p) WHERE id(p) = $id RETURN p", Map.of("id", id))).hasMessageContaining("products");
      assertThatThrownBy(() -> cypher("UNWIND $ids AS i MATCH (p) WHERE id(p) = i RETURN p", Map.of("ids", List.of(id))))
          .hasMessageContaining("products");
    });
  }

  @Test
  void graphBatchRefusesALinkedSource() {
    final RID linked = DatabaseLinks.newRID(orders, "products", bike);
    try (final GraphBatch batch = orders.batch().withBidirectional(false).build()) {
      assertThatThrownBy(() -> batch.newEdge(linked, "Contains", order)).isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining(linked.toString());
    }
  }

  @Test
  void reloadReadsTheLinkedRecordAgain() {
    final RID[] manual = manualOfTheBike();
    orders.transaction(() -> {
      final Vertex vertex = linkedBike();
      final Document document = ((Identifiable) vertex.get("manual")).asDocument();
      final Edge edge = vertex.getEdges(Vertex.DIRECTION.OUT, "Has").iterator().next();
      assertThat(vertex.getString("name")).isEqualTo("bike");
      assertThat(document.getString("title")).isEqualTo("how to ride");

      final Thread other = new Thread(() -> products.transaction(() -> {
        final MutableVertex b = bike.asVertex().modify();
        b.set("name", "tandem").save();
        b.newEdge("Has", products.newVertex("Product").set("name", "bell").save());
        manual[0].asDocument().modify().set("title", "second edition").save();
        products.command("sql", "UPDATE Has SET since = 2020").close();
      }));
      other.start();
      try {
        other.join();
      } catch (final InterruptedException e) {
        throw new IllegalStateException(e);
      }

      vertex.reload();
      document.reload();
      edge.reload();
      assertThat(vertex.getString("name")).isEqualTo("tandem");
      assertThat(vertex.countEdges(Vertex.DIRECTION.OUT, "Has")).isEqualTo(2);
      assertThat(document.getString("title")).isEqualTo("second edition");
      assertThat(edge.getInteger("since")).isEqualTo(2020);
    });
  }

  /** The value of an EXTERNAL property is in a bucket of its own, read when it is asked: with the user of the target, as the record is. */
  @Test
  void externalPropertiesAreReadWithTheGrantsOfTheCaller() {
    // WITH NO SECURITY MANAGER NOTHING ASKS THE USER FOR A GRANT
    products.drop();
    orders.drop();
    orders = new DatabaseFactory(ROOT + "/orders").create();
    products = new DatabaseFactory(ROOT + "/products").setSecurity(database -> {
    }).create();
    populate();

    products.getSchema().getType("Product").createProperty("external", Type.LIST).setExternal(true);
    products.transaction(() -> bike.asVertex().modify().set("external", List.of(wheel)).save());
    final List<SecurityDatabaseUser> readers = new ArrayList<>();
    final SecurityDatabaseUser recording = new StubUser() {
      @Override
      public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
        readers.add(context(products).getCurrentUser());
        return true;
      }
    };
    orders.transaction(() -> {
      context(orders).setCurrentUser(user(recording));
      try {
        final Vertex vertex = linkedBike();
        assertThat(vertex.getList("external")).hasSize(1);
        assertThat(readers).isNotEmpty().allMatch(reader -> reader == recording);
      } finally {
        context(orders).setCurrentUser(null);
      }
    });
  }

  @Test
  void onlyAWholeJsonStringIsALinkedRid() {
    for (final String json : new String[] { "{\"a\":\"#1:2:3\"}", "[\"x\",\"#1:2:-1\"]", "{\"a\":\"back\\\\\",\"b\":\"#1:2:3\"}" })
      assertThat(DatabaseLinks.containsLinkedRID(json)).as(json).isTrue();
    for (final String json : new String[] { "{\"note\":\"see \\\"#1:2:3\"}", "{\"note\":\"\\\"#1:2:3\\\"\"}", "{\"a\":\"#1:2\"}", "{\"a\":\"#1:2:3 \"}" })
      assertThat(DatabaseLinks.containsLinkedRID(json)).as(json).isFalse();
  }

  @Test
  void procedureTypesAreTheOnesOfAnyDatabase() {
    assertThat(cypher("MATCH (o:Order)-[:Contains]->(p) CALL path.expand(p, 'Has>', '+Product', 1, 2) YIELD path RETURN length(path) AS n")).hasSize(1);
    assertThat(cypher("MATCH (o:Order)-[:Contains]->(p) CALL algo.bfs(p, 'Has', 'OUT', 2) YIELD node RETURN node.name AS n")).hasSize(1);
    for (final String call : new String[] { "CALL algo.wcc('Haz') YIELD node RETURN node",
        "MATCH (o:Order) CALL path.expand(o, 'Haz>', '', 1, 2) YIELD path RETURN path",
        "MATCH (o:Order) CALL path.expand(o, '', '+Prodcut', 1, 2) YIELD path RETURN path" })
      assertThatThrownBy(() -> cypher(call)).as(call).hasStackTraceContaining("does not exist");
  }

  @Test
  void bellmanFordOverNoVerticesTellsAboutTheLinkedOne() {
    final String linked = DatabaseLinks.newRID(orders, "products", bike).toString();
    orders.transaction(() -> orders.command("sql", "DELETE FROM Order").close());
    orders.transaction(() -> assertThatThrownBy(
        () -> orders.query("sql", "SELECT bellmanFord(" + linked + ", " + linked + ", 'weight') AS p").stream().toList())
        .hasStackTraceContaining("Graph algorithms work on the vertices of one database"));
  }

  private List<Result> cypher(final String query) {
    return cypher(query, Map.of());
  }

  private List<Result> cypher(final String query, final Map<String, Object> params) {
    try (final ResultSet resultSet = orders.query("opencypher", query, params)) {
      return resultSet.stream().toList();
    }
  }

  /** Two chained documents, the first one linked by the bike. */
  private RID[] manualOfTheBike() {
    products.getSchema().createDocumentType("Manual");
    final RID[] ids = new RID[2];
    products.transaction(() -> {
      ids[1] = products.newDocument("Manual").set("title", "how to fall").save().getIdentity();
      ids[0] = products.newDocument("Manual").set("title", "how to ride").set("next", ids[1]).save().getIdentity();
      bike.asVertex().modify().set("manual", ids[0]).save();
    });
    return ids;
  }

  private Vertex linkedBike() {
    return order.asVertex().getVertices(Vertex.DIRECTION.OUT, "Contains").iterator().next();
  }

  private static DatabaseContext.DatabaseContextTL context(final Database database) {
    return DatabaseContext.INSTANCE.getContextIfExists(database.getDatabasePath());
  }

  private static SecurityDatabaseUser user(final SecurityDatabaseUser onOtherDatabase) {
    return new StubUser() {
      @Override
      public SecurityDatabaseUser onDatabase(final Database database) {
        return onOtherDatabase;
      }
    };
  }

  /** The databases are opened with their bare names, relative to the folder the process runs in. */
  @Test
  void aDatabaseOpenedWithItsBareNameIsLinked() {
    try (final Database source = new DatabaseFactory("CrossDatabaseLinkTestBareSource").create();
        final Database target = new DatabaseFactory("CrossDatabaseLinkTestBareTarget").create()) {
      DatabaseLinks.create(source, "CrossDatabaseLinkTestBareTarget");
      assertThat(DatabaseLinks.list(source)).hasSize(1);
      assertThat(DatabaseLinks.isLinked(target)).isTrue();
      target.drop();
      source.drop();
    } finally {
      FileUtils.deleteRecursively(new File("CrossDatabaseLinkTestBareSource"));
      FileUtils.deleteRecursively(new File("CrossDatabaseLinkTestBareTarget"));
    }
  }

  /** Every grant on whatever database. */
  abstract static class StubUser implements SecurityDatabaseUser {
    @Override
    public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
      return true;
    }

    @Override
    public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
      return true;
    }

    @Override
    public String getName() {
      return "stub";
    }

    @Override
    public long getResultSetLimit() {
      return -1L;
    }

    @Override
    public long getReadTimeout() {
      return -1L;
    }
  }

  private static List<String> names(final Vertex vertex) {
    final List<String> names = new ArrayList<>();
    for (final Vertex v : vertex.getVertices(Vertex.DIRECTION.OUT, "Contains"))
      names.add(v.getString("name"));
    return names;
  }
}
