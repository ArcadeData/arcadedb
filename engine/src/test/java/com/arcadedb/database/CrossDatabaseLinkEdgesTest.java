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

import com.arcadedb.exception.DatabaseIsClosedException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.query.sql.executor.Result;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The edges of a linked vertex (issue #15819). The source holds order -Contains-> bike, the target
 * bike -Has{since:2020}-> wheel -Has{since:2021}-> spoke.
 */
class CrossDatabaseLinkEdgesTest {
  private static final String ROOT = "target/databases/CrossDatabaseLinkEdgesTest";

  private Database orders;
  private Database products;
  private RID      order;
  private RID      bike;
  private RID      wheel;
  private RID      spoke;

  @BeforeEach
  void setUp() {
    FileUtils.deleteRecursively(new File(ROOT));
    orders = new DatabaseFactory(ROOT + "/orders").create();
    products = new DatabaseFactory(ROOT + "/products").create();

    products.getSchema().createVertexType("Product");
    products.getSchema().createEdgeType("Has");
    products.transaction(() -> {
      final MutableVertex b = products.newVertex("Product").set("name", "bike").save();
      final MutableVertex w = products.newVertex("Product").set("name", "wheel").save();
      final MutableVertex s = products.newVertex("Product").set("name", "spoke").save();
      b.newEdge("Has", w, "since", 2020);
      w.newEdge("Has", s, "since", 2021);
      bike = b.getIdentity();
      wheel = w.getIdentity();
      spoke = s.getIdentity();
    });

    orders.getSchema().createVertexType("Order");
    orders.getSchema().buildEdgeType().withName("Contains").withBidirectional(false).create();
    DatabaseLinks.createUnidirectional(orders, "products");
    orders.transaction(() -> {
      final MutableVertex o = orders.newVertex("Order").set("name", "order").save();
      o.newEdge("Contains", linked(bike));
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
  void vertexApiReadsTheEdges() {
    orders.transaction(() -> {
      final Vertex linkedWheel = linked(wheel).asVertex();
      final Edge out = linkedWheel.getEdges(Vertex.DIRECTION.OUT, "Has").iterator().next();
      assertThat(out.getInteger("since")).isEqualTo(2021);
      assertThat(out.getTypeName()).isEqualTo("Has");
      assertThat(RID.linkOf(out.getIdentity().getBucketId())).isEqualTo(1);
      assertThat(out.getOut()).isEqualTo(linked(wheel));
      assertThat(out.getIn()).isEqualTo(linked(spoke));
      assertThat(out.getInVertex().getString("name")).isEqualTo("spoke");
      assertThat(out.getOutVertex()).isEqualTo(linkedWheel);
      assertThat(out.getVertex(Vertex.DIRECTION.IN).getString("name")).isEqualTo("spoke");
      assertThat(out.toMap(true)).containsEntry("since", 2021).containsEntry("@in", linked(spoke)).containsEntry("@cat", "e");
      assertThat(out.toJSON(true).getString("@out")).isEqualTo(linked(wheel).toString());
      assertThat(orders.lookupByRID(out.getIdentity(), true).asEdge().getInteger("since")).isEqualTo(2021);

      assertThat(linkedWheel.getEdges(Vertex.DIRECTION.IN).iterator().next().getOutVertex().getString("name")).isEqualTo("bike");
      assertThat(linkedWheel.getEdges().toList()).hasSize(2);
      assertThat(linkedWheel.getEdges(Vertex.DIRECTION.BOTH, "Has").size()).isEqualTo(2);
      assertThat(linkedWheel.getEdges(Vertex.DIRECTION.OUT, "Contains")).as("a type the target does not have").isEmpty();
      assertThat(linkedWheel.getEdges(Vertex.DIRECTION.OUT, "Contains", "Has")).hasSize(1);
      assertThat(linkedWheel.countEdges(Vertex.DIRECTION.BOTH)).isEqualTo(2);
      assertThat(linkedWheel.countEdges(Vertex.DIRECTION.BOTH, "Contains")).isZero();
      assertThat(linkedWheel.getConnectedVertexRIDs(Vertex.DIRECTION.BOTH)).containsExactlyInAnyOrder(linked(bike), linked(spoke));
      assertThat(linkedWheel.isConnectedTo(linked(spoke))).isTrue();
      assertThat(linkedWheel.isConnectedTo(linked(spoke), Vertex.DIRECTION.IN)).isFalse();
      assertThat(linkedWheel.isConnectedTo(linked(spoke), Vertex.DIRECTION.OUT, "Has")).isTrue();
      assertThat(linkedWheel.isConnectedTo(spoke)).as("the RID as the target sees it").isFalse();
      assertThat(linkedWheel.getVertices(Vertex.DIRECTION.OUT).size()).isEqualTo(1);
    });
  }

  /** The count is the length of the list, as in the database of the vertex, also when an entry has lost its edge. */
  @Test
  void theCountOfALinkedVertexIsTheOneOfItsDatabase() {
    products.transaction(() -> {
      final RID edge = wheel.asVertex().getEdges(Vertex.DIRECTION.OUT, "Has").iterator().next().getIdentity();
      products.getSchema().getBucketById(edge.getBucketId()).deleteRecord(edge);
    });
    orders.transaction(() -> products.transaction(() -> {
      for (final Vertex.DIRECTION direction : Vertex.DIRECTION.values()) {
        assertThat(linked(wheel).asVertex().countEdges(direction)).as(direction.name()).isEqualTo(wheel.asVertex().countEdges(direction));
        assertThat(linked(wheel).asVertex().countEdges(direction, "Has")).as(direction.name())
            .isEqualTo(wheel.asVertex().countEdges(direction, "Has"));
      }
      assertThat(linked(wheel).asVertex().countEdges(Vertex.DIRECTION.OUT)).isEqualTo(1);
    }));
  }

  @Test
  void aValueThatContainsItselfIsSearchedOnce() {
    final Map<String, Object> value = new HashMap<>();
    value.put("self", value);
    value.put("list", List.of(value, "#1:2:3"));
    assertThat(DatabaseLinks.holdsLinkedRID(value)).isFalse();
    value.put("rid", linked(bike));
    assertThat(DatabaseLinks.holdsLinkedRID(value)).isTrue();
  }

  /** A row is what goes into the answer: a path with its records, and no property the projection left out. */
  @Test
  void aRowIsSearchedForWhatItGivesOut() {
    products.transaction(() -> {
      for (final String query : new String[] { "MATCH p = (a)-[:Has]->(b) RETURN p", "MATCH p = (a)-[:Has]->(b) RETURN [{path: p}] AS p" })
        assertThat(rows(products, "cypher", query)).as(query).isNotEmpty().noneMatch(DatabaseLinks::holdsLinkedRID);
    });
    orders.command("sql", "CREATE DOCUMENT TYPE Line").close();
    orders.transaction(() -> {
      for (final String query : new String[] { "MATCH p = (o:Order)-[:Contains]->(b) RETURN p", "MATCH p = (o:Order)-[:Contains]->(b) RETURN [{path: p}] AS p" })
        assertThat(rows(orders, "cypher", query)).as(query).isNotEmpty().allMatch(DatabaseLinks::holdsLinkedRID);
      orders.newDocument("Line").set("name", "line", "item", linked(bike)).save();
      assertThat(rows(orders, "sql", "SELECT FROM Line")).hasSize(1).allMatch(DatabaseLinks::holdsLinkedRID);
      assertThat(rows(orders, "sql", "SELECT *, !item FROM Line")).hasSize(1).noneMatch(DatabaseLinks::holdsLinkedRID);
      assertThat(rows(orders, "sql", "SELECT name FROM Line")).hasSize(1).noneMatch(DatabaseLinks::holdsLinkedRID);
      assertThat(rows(orders, "sql", "SELECT *, !since FROM Contains")).isNotEmpty().allMatch(DatabaseLinks::holdsLinkedRID);
    });
  }

  private static List<Result> rows(final Database database, final String language, final String query) {
    try (final ResultSet result = database.query(language, query)) {
      return result.stream().toList();
    }
  }

  @Test
  void cypherPatternsContinuePastTheLink() {
    orders.transaction(() -> {
      for (final String hop : new String[] { "-[:Has]->", "-->", "-[r]->", "-[r:Has]->", "-[r:Has {since: 2020}]->", "--", "-[:Has|Contains]->" })
        assertThat(values("MATCH (o:Order)-[:Contains]->(p)" + hop + "(q) WHERE q.name <> 'order' RETURN q.name AS v")).as(hop).containsExactly("wheel");
      assertThat(values("MATCH (o:Order)-[:Contains]->(p)-[r]->(q) RETURN r.since AS v")).containsExactly(2020);
      assertThat(values("MATCH (o:Order)-[*1..3]->(q) RETURN q.name AS v")).containsExactlyInAnyOrder("bike", "wheel", "spoke");
      assertThat(values("MATCH (o:Order)-[*]->(q) RETURN q.name AS v")).containsExactlyInAnyOrder("bike", "wheel", "spoke");
      assertThat(values("MATCH (o:Order)-[:Contains]->(p)-[:Has*1..2]->(q) RETURN q.name AS v")).containsExactlyInAnyOrder("wheel", "spoke");
      assertThat(values("MATCH (o:Order)-[:Contains|Has*1..3]->(q) RETURN q.name AS v"))
          .containsExactlyInAnyOrder("bike", "wheel", "spoke");
      assertThat(values("MATCH path = (o:Order)-[*3]->(q) RETURN length(path) AS v")).containsExactly(3L);
      assertThat(values("MATCH (o:Order)-[:Contains]->(p) MATCH (p)-->(q) RETURN q.name AS v")).containsExactly("wheel");
      assertThat(values("MATCH (o:Order)-[:Contains]->(p) OPTIONAL MATCH (p)-[r]->(q) RETURN type(r) AS v")).containsExactly("Has");
      assertThat(values("MATCH (o:Order)-->(p)-->(q) RETURN count(*) AS v")).containsExactly(1L);
      assertThat(values("MATCH (o:Order)-->(p) WHERE (p)-->() RETURN p.name AS v")).containsExactly("bike");
      assertThat(values("MATCH (o:Order)-->(p) WHERE exists { (p)-[:Has]->(x) WHERE x.name = 'wheel' } RETURN p.name AS v"))
          .containsExactly("bike");
      assertThat(values("MATCH (o:Order)-->(p) RETURN COUNT { (p)-->() } AS v")).containsExactly(1L);
      assertThat(values("MATCH (o:Order)-->(p) RETURN [(p)-[r]->(q) | q.name] AS v")).containsExactly(List.of("wheel"));
      assertThat(values("MATCH (o:Order)-->(p)-[r]->(q) RETURN startNode(r).name + endNode(r).name AS v")).containsExactly("bikewheel");
    });
  }

  @Test
  void cypherFindsAPathThatCrossesTheLink() {
    final Map<String, Object> params = Map.of("spoke", linked(spoke).toString());
    orders.transaction(() -> {
      for (final String function : new String[] { "shortestPath", "allShortestPaths" })
        assertThat(values("MATCH (o:Order) MATCH (s) WHERE elementId(s) = $spoke MATCH path = " + function
            + "((o)-[*]->(s)) RETURN length(path) AS v", params)).as(function).containsExactly(3L);
    });
  }

  @Test
  void cypherRelationshipIsFoundAgainByItsId() {
    orders.transaction(() -> {
      final Result row = rows("MATCH (o:Order)-->(p)-[r]->(q) RETURN id(r) AS id, elementId(r) AS eid", Map.of()).getFirst();
      assertThat(row.<Long>getProperty("id")).isNegative();
      final Map<String, Object> params = Map.of("id", row.getProperty("id"), "eid", row.getProperty("eid"));
      for (final String where : new String[] { "id(r) = $id", "elementId(r) = $eid" })
        for (final String match : new String[] { "MATCH ()-[r]->(q)", "MATCH ()-[r:Has]->(q)", "MATCH (o:Order)-->(p)-[r]->(q)" })
          assertThat(values(match + " WHERE " + where + " RETURN q.name AS v", params)).as(match + where).containsExactly("wheel");
    });
  }

  @Test
  void patternsReachTheSourceBackFromALinkedVertex() {
    final Map<String, Object> params = Map.of("bike", linked(bike).toString());
    orders.transaction(() -> {
      for (final String hop : new String[] { "<-[:Contains]-", "<--", "<-[r]-", "<-[*1..2]-" })
        assertThat(values("MATCH (p) WHERE elementId(p) = $bike MATCH (p)" + hop + "(x) RETURN x.name AS v", params)).as(hop)
            .containsExactly("order");
      assertThat(values("MATCH (p) WHERE elementId(p) = $bike MATCH (p)--(x) RETURN x.name AS v", params))
          .containsExactlyInAnyOrder("order", "wheel");
      assertThat(values("MATCH (p) WHERE elementId(p) = $bike MATCH (p)--(x) RETURN count(x) AS v", params)).containsExactly(2L);
      assertThat(values("MATCH (p) WHERE elementId(p) = $bike MATCH (o:Order) WHERE (p)<-[:Contains]-(o) RETURN o.name AS v", params))
          .containsExactly("order");
      assertThat(values("MATCH (p) WHERE elementId(p) = $bike MATCH (o:Order) MATCH (p)<-[r:Contains]-(o) RETURN type(r) AS v", params))
          .containsExactly("Contains");
    });
  }

  @Test
  void unidirectionalTypesOfTheTargetAreReadFromTheirEnd() {
    products.getSchema().buildEdgeType().withName("Replaces").withBidirectional(false).create();
    products.transaction(() -> spoke.asVertex().modify().newEdge("Replaces", bike));
    orders.transaction(() -> {
      for (final String hop : new String[] { "<-[:Replaces]-", "<-[r:Replaces]-", "-[:Replaces]-" })
        assertThat(values("MATCH (o:Order)-[:Contains]->(p) MATCH (p)" + hop + "(x) RETURN x.name AS v")).as(hop).containsExactly("spoke");
      assertThat(values("MATCH (o:Order)-[:Contains]->(p) MATCH (p)--(x) RETURN x.name AS v"))
          .containsExactlyInAnyOrder("order", "wheel", "spoke");
    });
  }

  @Test
  void typesOfTheSameNameAreNotMixedUp() {
    // Has is unidirectional in the source and holds other edges, Contains is bidirectional in the target
    orders.getSchema().buildEdgeType().withName("Has").withBidirectional(false).create();
    products.getSchema().createEdgeType("Contains");
    products.transaction(() -> spoke.asVertex().modify().newEdge("Contains", bike));
    orders.transaction(() -> order.asVertex().modify().newEdge("Has", linked(wheel)));
    final Map<String, Object> params = Map.of("bike", linked(bike).toString(), "wheel", linked(wheel).toString());
    orders.transaction(() -> {
      assertThat(values("MATCH (w) WHERE elementId(w) = $wheel MATCH (w)<-[:Has]-(x) RETURN x.name AS v", params))
          .containsExactlyInAnyOrder("order", "bike");
      assertThat(values("MATCH (b) WHERE elementId(b) = $bike MATCH (b)<-[:Contains]-(x) RETURN x.name AS v", params))
          .containsExactlyInAnyOrder("order", "spoke");
    });
  }

  @Test
  void edgeOfTheTargetBackIntoTheSourceEndsInTheLocalVertex() {
    DatabaseLinks.createUnidirectional(products, "orders");
    products.getSchema().buildEdgeType().withName("SoldIn").withBidirectional(false).create();
    products.transaction(() -> bike.asVertex().modify().newEdge("SoldIn", DatabaseLinks.newRID(products, "orders", order)));
    orders.transaction(() -> {
      assertThat(linked(bike).asVertex().getEdges(Vertex.DIRECTION.OUT, "SoldIn").iterator().next().getIn()).isEqualTo(order);
      assertThat(values("MATCH (o:Order)-[:Contains]->(p)-[:SoldIn]->(x) RETURN x = o AS v")).containsExactly(true);
      assertThat(values("MATCH (o:Order)-[:Contains]->(p) MATCH (p)-[:SoldIn]->(o) RETURN o.name AS v")).containsExactly("order");
    });
  }

  /** The other end of a lightweight edge is probed by the check: a linked one is not among the buckets of this database. */
  @Test
  void aCheckKeepsTheLightweightEdgesIntoALinkedDatabase() {
    orders.getSchema().buildEdgeType().withName("Likes").withLightweight(true).withBidirectional(false).create();
    orders.transaction(() -> order.asVertex().modify().newEdge("Likes", linked(wheel)));
    products.close();
    final Result check = orders.command("sql", "CHECK DATABASE FIX").next();
    assertThat(check.<Long>getProperty("invalidLinks")).isZero();
    assertThat(check.<Long>getProperty("brokenLinkedEdges")).isZero();
    assertThat(check.<Long>getProperty("linkedEdgesNotChecked")).isEqualTo(orders.countType("Contains", false) + 1);
    products = new DatabaseFactory(ROOT + "/products").open();
    orders.transaction(() -> assertThat(values("MATCH (o:Order)-[:Contains|Likes]->(p) RETURN p.name AS v")).containsExactlyInAnyOrder("bike", "wheel"));
  }

  @Test
  void lightweightEdgesAndTheirTwinsAreRead() {
    products.getSchema().buildEdgeType().withName("Fits").withLightweight(true).create();
    products.transaction(() -> {
      bike.asVertex().modify().newEdge("Fits", spoke);
      bike.asVertex().modify().newEdge("Fits", spoke);
    });
    orders.transaction(() -> {
      final List<Edge> edges = linked(bike).asVertex().getEdges(Vertex.DIRECTION.OUT, "Fits").toList();
      assertThat(edges).hasSize(2);
      assertThat(edges.getFirst().getIn()).isEqualTo(linked(spoke));
      assertThat(edges.getFirst().getInVertex().getString("name")).isEqualTo("spoke");
      assertThat(DatabaseLinks.containsLinkedRID("{\"r\":\"" + edges.getFirst().getIdentity() + "\"}")).isTrue();
      assertThat(values("MATCH (o:Order)-->(p)-[r:Fits]->(q) RETURN q.name AS v")).containsExactly("spoke", "spoke");
      assertThat(values("MATCH (o:Order)-->(p)-[r:Fits]->(q) RETURN DISTINCT r AS v")).as("twins are two relationships").hasSize(2);
      assertThat(values("MATCH (o:Order)-->(p)-[r:Fits]->(q) RETURN elementId(r) AS v")).doesNotHaveDuplicates();
    });
  }

  @Test
  void sqlReadsTheEdges() {
    orders.transaction(() -> {
      assertThat(sql("SELECT expand(out('Contains').outE()) FROM Order", "since")).containsExactly(2020);
      assertThat(sql("SELECT expand(out('Contains').outE('Has').inV()) FROM Order", "name")).containsExactly("wheel");
      assertThat(sql("SELECT expand(bothE()) FROM " + linked(wheel), "since")).containsExactlyInAnyOrder(2020, 2021);
      assertThat(sql("SELECT expand(in()) FROM " + linked(wheel), "name")).containsExactly("bike");
      assertThat(sql("TRAVERSE out() FROM Order", "name")).containsExactly("order", "bike", "wheel", "spoke");
      assertThat(sql("MATCH {type: Order, as: o}.out('Contains').outE('Has'){as: e}.inV(){as: q} RETURN q.name AS name", "name"))
          .containsExactly("wheel");
      assertThat(sql("MATCH {rid: '" + linked(bike) + "', as: p}.in('Contains'){as: o} RETURN o.name AS name", "name"))
          .containsExactly("order");
      final RID edge = linked(bike).asVertex().getEdges(Vertex.DIRECTION.OUT).iterator().next().getIdentity();
      assertThat(sql("SELECT FROM " + edge, "since")).containsExactly(2020);
    });
  }

  @Test
  void writesOnALinkedElementAreRefusedAndChangeNothing() {
    final String[] sql = { "UPDATE " + linked(bike) + " SET name = 'x'", "DELETE FROM " + linked(bike),
        "DELETE VERTEX FROM " + linked(bike), "CREATE EDGE Contains FROM " + linked(bike) + " TO " + order,
        "UPDATE (SELECT expand(outE()) FROM " + linked(bike) + ") SET since = 1",
        "DELETE FROM (SELECT expand(outE()) FROM " + linked(bike) + ")" };
    final String[] cypher = { "MATCH (o:Order)-->(p) SET p.name = 'x'", "MATCH (o:Order)-->(p) DETACH DELETE p",
        "MATCH (o:Order)-->(p)-[r]->(q) DELETE r", "MATCH (o:Order)-->(p)-[r]->(q) SET r.since = 1",
        "MATCH (o:Order)-->(p) CREATE (p)-[:Contains]->(o)", "MATCH (o:Order)-->(p) MERGE (p)-[:Contains]->(o)",
        "MATCH (o:Order)-->(p) SET p:Other", "MATCH (o:Order)-->(p) REMOVE p.name" };
    for (final String command : sql)
      assertThatThrownBy(() -> orders.transaction(() -> orders.command("sql", command).stream().toList())).as(command)
          .hasStackTraceContaining("through a database link");
    for (final String command : cypher)
      assertThatThrownBy(() -> orders.transaction(() -> orders.command("opencypher", command).stream().toList())).as(command)
          .hasStackTraceContaining("through a database link");

    orders.transaction(() -> assertThat(values("MATCH (o:Order)-[*]->(q) RETURN q.name AS v"))
        .containsExactlyInAnyOrder("bike", "wheel", "spoke"));
    products.transaction(() -> {
      assertThat(products.countType("Product", false)).isEqualTo(3);
      assertThat(products.countType("Has", false)).isEqualTo(2);
      assertThat(bike.asVertex().getString("name")).isEqualTo("bike");
      assertThat(bike.asVertex().getEdges(Vertex.DIRECTION.OUT, "Has").iterator().next().getInteger("since")).isEqualTo(2020);
    });
    for (final Database database : new Database[] { orders, products })
      assertThat(database.command("sql", "CHECK DATABASE").next().<Long>getProperty("totalErrors")).isZero();
  }

  @Test
  void edgesAreReadWithTheGrantsOfTheCaller() {
    orders.transaction(() -> {
      final Vertex linkedBike = linked(bike).asVertex();
      final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContextIfExists(orders.getDatabasePath());
      context.setCurrentUser(userUnknownToTheTarget());
      try {
        assertThatThrownBy(() -> linkedBike.getEdges().iterator().hasNext()).isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> linkedBike.getVertices(Vertex.DIRECTION.OUT).iterator().hasNext()).isInstanceOf(SecurityException.class);
        assertThatThrownBy(() -> linkedBike.countEdges(Vertex.DIRECTION.OUT)).isInstanceOf(SecurityException.class);
      } finally {
        context.setCurrentUser(null);
      }
    });
  }

  /** A close of the source takes the user of the thread away: what was being read is refused, not read with no user. */
  @Test
  void aReadThatOutlivesTheSourceIsRefused() {
    final Vertex linkedBike = linked(bike).asVertex();
    final Iterator<Edge> started = linkedBike.getEdges().iterator();
    final Iterable<RID> neighbours = linkedBike.getConnectedVertexRIDs(Vertex.DIRECTION.OUT);
    DatabaseContext.INSTANCE.getContextIfExists(orders.getDatabasePath()).setCurrentUser(userUnknownToTheTarget());
    orders.close();
    assertThatThrownBy(started::hasNext).isInstanceOf(DatabaseIsClosedException.class);
    assertThatThrownBy(neighbours::iterator).isInstanceOf(DatabaseIsClosedException.class);
    assertThatThrownBy(() -> linkedBike.countEdges(Vertex.DIRECTION.OUT)).isInstanceOf(DatabaseIsClosedException.class);
    assertThatThrownBy(() -> DatabaseLinks.readAsCaller((DatabaseInternal) orders, (DatabaseInternal) products, () -> "read")).isInstanceOf(
        DatabaseIsClosedException.class);
  }

  @Test
  void edgesAddedInTheOpenTransactionOfTheTargetAreRead() {
    products.begin();
    try {
      bike.asVertex().modify().newEdge("Has", spoke, "since", 2030);
      orders.transaction(() -> assertThat(values("MATCH (o:Order)-->(p)-[r]->(q) RETURN r.since AS v")).containsExactlyInAnyOrder(2020, 2030));
    } finally {
      products.rollback();
    }
  }

  private RID linked(final RID rid) {
    return DatabaseLinks.newRID(orders, "products", rid);
  }

  private List<Object> values(final String cypher) {
    return values(cypher, Map.of());
  }

  private List<Object> values(final String cypher, final Map<String, Object> params) {
    return column(rows(cypher, params), "v");
  }

  private List<Result> rows(final String cypher, final Map<String, Object> params) {
    try (final ResultSet resultSet = orders.query("opencypher", cypher, params)) {
      return resultSet.stream().toList();
    }
  }

  private List<Object> sql(final String query, final String column) {
    try (final ResultSet resultSet = orders.query("sql", query)) {
      return column(resultSet.stream().toList(), column);
    }
  }

  private static List<Object> column(final List<Result> rows, final String name) {
    final List<Object> values = new ArrayList<>();
    for (final Result row : rows)
      values.add(row.getProperty(name));
    return values;
  }

  private static SecurityDatabaseUser userUnknownToTheTarget() {
    return new SecurityDatabaseUser() {
      @Override
      public SecurityDatabaseUser onDatabase(final Database database) {
        return null;
      }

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
    };
  }
}
