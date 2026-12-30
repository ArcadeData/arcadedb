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
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.VertexType;
import com.arcadedb.security.SecurityDatabaseUser;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * A user who may not read a type is refused by a walk of its buckets whatever the value is. A plan that reaches the type
 * through an index instead (the labelled index seeks, the optimizer anchors of a pattern with an unlabelled node, the index
 * seek of an unlabelled node, the search of a TEXT index) must refuse the same way for a key the denied type holds and for one
 * it does not, or it tells the user whether the type holds the key.
 *
 * The tests of the issues whose setup is compatible are flat in this class, each group preceded by the description of
 * its issue; a nested class keeps its own fixture.
 */
class CypherIndexSeekAclTest {
  /*
   * A user who may not read a vertex type is refused by a walk of its buckets whatever the value is. The index seeks of the traditional
   * plan (issue #12663) reach the type through an index instead: the seek of a node with a single label loads a record only when the
   * index holds the key, and the edge index seek binds the endpoint it finds from its bucket without loading it. Left to themselves
   * the first would refuse only for a key the denied type holds, and tell a user who may not read the type whether it holds a key,
   * and the second would not refuse at all and return the rows of the relationships that end in the type.
   * <p>
   * Every statement is run with a key the denied type holds and with one it does not, and must be refused the same way for both.
   */
  private static final String PATH = "target/databases/CypherIndexSeekAclTest";

  /** A statement written with {@code $v}, and a value of it that the denied type holds, and one that nothing holds. */
  private record Shape(String statement, int present, int absent) {
  }

  private static final List<Shape> SHAPES = List.of(
      // the seek of a node with a single label: an inline map, a WHERE equality, an IN list, and the prefix of a composite key
      new Shape("MATCH (p:Secret {id: $v}) RETURN id(p) AS r", 3, 100),
      new Shape("MATCH (p:Secret) WHERE p.id = $v RETURN id(p) AS r", 3, 100),
      new Shape("MATCH (p:Secret)-[:K]->(q) WHERE p.id = $v RETURN id(q) AS r", 3, 100),
      new Shape("WITH 1 AS one MATCH (p:Secret) WHERE p.id IN [$v] RETURN id(p) AS r", 3, 100),
      new Shape("MATCH (p:SecretPair {a: $v}) RETURN id(p) AS r", 3, 100),
      new Shape("MATCH (p:SecretPair {a: $v, b: $v}) RETURN id(p) AS r", 3, 100),
      // the seek re-opened once per outer row of a chained MATCH
      new Shape("UNWIND [$v] AS x MATCH (p:Secret {id: x}) RETURN id(p) AS r", 3, 100),
      new Shape("UNWIND [$v] AS x MATCH (p:Secret) WHERE p.id = x RETURN id(p) AS r", 3, 100),
      new Shape("UNWIND [$v, $v + 1] AS x MATCH (p:Secret) WHERE p.id IN [x] RETURN id(p) AS r", 3, 100),
      // the edge index seek: a labelled target and a labelled source
      new Shape("MATCH (q)-[e:K]->(p:Secret) WHERE e.w = $v RETURN id(q) AS r", 3, 100),
      new Shape("MATCH (p:Secret)-[e:K]->(q) WHERE e.w = $v RETURN id(q) AS r", 13, 100),
      new Shape("MATCH (q)<-[e:K]-(p:Secret) WHERE e.w = $v RETURN id(q) AS r", 13, 100),
      new Shape("MATCH (q:Open)-[e:K {w: $v}]->(p:Secret) RETURN id(q) AS r", 3, 100),
      // the same seek of an undirected relationship, which binds each edge in both orders of its endpoints (issue #13268)
      new Shape("MATCH (q)-[e:K]-(p:Secret) WHERE e.w = $v RETURN id(q) AS r", 3, 100),
      new Shape("MATCH (p:Secret)-[e:K]-(q) WHERE e.w = $v RETURN id(q) AS r", 13, 100),
      new Shape("MATCH (q:Open)-[e:K {w: $v}]-(p:Secret) RETURN id(q) AS r", 3, 100),
      // the range: read from the index by the optimizer's scan and, since issue #12664, by the step, behind the same permission
      new Shape("MATCH (p:Secret) WHERE p.id < $v RETURN id(p) AS r", 100, -100),
      // a label written as an expression, known when the plan is made or told by the input row (#15593)
      new Shape("MATCH (p:$('Secret') {id: $v}) RETURN id(p) AS r", 3, 100),
      new Shape("MATCH (p:$any(['Open', 'Secret']) {id: $v}) RETURN id(p) AS r", 3, 100),
      new Shape("MATCH (q:Open)-[:K]->(p:$('Secret') {id: $v}) RETURN id(q) AS r", 3, 100),
      new Shape("UNWIND [1] AS x CALL (x) { MATCH (p:$('Secret') {id: $v}) RETURN count(p) AS c } RETURN c AS r", 3, 100),
      new Shape("UNWIND ['Secret'] AS l MATCH (p:$(l) {id: $v}) RETURN id(p) AS r", 3, 100),
      new Shape("UNWIND ['Secret'] AS l MATCH (p:$(l)) WHERE p.id IN [$v] RETURN id(p) AS r", 3, 100));

  private DatabaseFactory factory;

  private Database        database;

  @BeforeEach
  void setUp() {
    factory = new DatabaseFactory(PATH).setSecurity(db -> {
    });
    if (factory.exists())
      factory.open().drop();
    database = factory.create();

    database.transaction(() -> {
      for (final String name : new String[] { "Open", "Secret" }) {
        final VertexType type = database.getSchema().createVertexType(name);
        type.createProperty("id", Integer.class);
        type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "id");
      }
      final VertexType pair = database.getSchema().createVertexType("SecretPair");
      pair.createProperty("a", Integer.class);
      pair.createProperty("b", Integer.class);
      pair.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "a", "b");

      final VertexType base = database.getSchema().createVertexType("Base");
      base.createProperty("id", Integer.class);
      base.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "id");
      database.getSchema().createVertexType("Sub").addSuperType("Base");

      final EdgeType edge = database.getSchema().createEdgeType("K");
      edge.createProperty("w", Integer.class);
      edge.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "w");
    });
    database.transaction(() -> {
      final MutableVertex open = database.newVertex("Open").set("id", 1).save();
      for (int i = 1; i <= 5; i++) {
        final MutableVertex secret = database.newVertex("Secret").set("id", i).save();
        open.newEdge("K", secret, "w", i);
        secret.newEdge("K", open, "w", i + 10);
        database.newVertex("SecretPair").set("a", i).set("b", i).save();
      }
      // the keys 1 to 5 of the index of Base are held by Base itself, 6 to 10 by its subtype
      for (int i = 1; i <= 5; i++)
        database.newVertex("Base").set("id", i).save();
      for (int i = 6; i <= 10; i++)
        database.newVertex("Sub").set("id", i).save();
    });
  }

  @AfterEach
  void tearDown() {
    DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(null);
    database.drop();
    factory.close();
  }

  // Regression: #12663
  @Test
  void aTypeTheUserMayNotReadRefusesTheStatementWhateverTheKeyIs() {
    deny("Secret", "SecretPair");

    final List<String> notRefused = new ArrayList<>();
    for (final Shape shape : SHAPES)
      for (final int value : new int[] { shape.present(), shape.absent() })
        if (!refused(shape.statement(), value))
          notRefused.add(shape.statement() + " with $v = " + value);
    assertThat(notRefused).as("a denied type refuses the statement, it does not tell whether it holds a key").isEmpty();
  }

  // Regression: #12663
  @Test
  void aSubTypeTheUserMayNotReadRefusesTheSeekOfItsSuperTypeWhateverTheKeyIs() {
    deny("Sub");

    // the index of Base holds the vertices of Sub, and the walk of Base opens the buckets of Sub: a key only Base holds is refused too
    for (final String statement : new String[] { "MATCH (p:Base {id: $v}) RETURN id(p) AS r",
        "MATCH (p:Base) WHERE p.id = $v RETURN id(p) AS r", "WITH 1 AS one MATCH (p:Base) WHERE p.id IN [$v] RETURN id(p) AS r" })
      for (final int value : new int[] { 3, 8, 100 })
        assertThat(refused(statement, value)).as(statement + " with $v = " + value).isTrue();
  }

  // Regression: #12663
  @Test
  void anEdgeTypeTheUserMayNotReadRefusesTheEdgeSeekWhateverTheKeyIs() {
    deny("K");

    for (final String statement : new String[] { "MATCH (q)-[e:K]->(p) WHERE e.w = $v RETURN id(q) AS r",
        "MATCH (q)-[e:K]-(p) WHERE e.w = $v RETURN id(q) AS r",
        "MATCH (q:Open)-[e:K]->(p:Secret) WHERE e.w = $v RETURN id(q) AS r" })
      for (final int value : new int[] { 3, 100 })
        assertThat(refused(statement, value)).as(statement + " with $v = " + value).isTrue();
  }

  // Regression: #12663
  @Test
  void aTypeTheUserMayReadIsAnsweredWhileAnotherIsDenied() {
    deny("Secret", "SecretPair");

    assertThat(drain("MATCH (p:Open {id: $v}) RETURN id(p) AS r", 1)).isEqualTo(1);
    assertThat(drain("MATCH (p:Open {id: $v}) RETURN id(p) AS r", 100)).isZero();
    assertThat(drain("MATCH (p:Open) WHERE p.id = $v RETURN id(p) AS r", 1)).isEqualTo(1);
    assertThat(drain("MATCH (p:Base {id: $v}) RETURN id(p) AS r", 3)).isEqualTo(1);
    assertThat(drain("MATCH (p:Base {id: $v}) RETURN id(p) AS r", 100)).isZero();
    assertThat(drain("MATCH (q:Open)-[e:K]->(p:Open) WHERE e.w = $v RETURN id(q) AS r", 100)).isZero();
  }

  /** A label the row tells names one type: the others are not read, nor asked for, to find the node by its key (#15593). */
  @Test
  void aLabelOfTheRowAsksForItsTypeOnly() {
    database.transaction(() -> {
      // it has no label to tell, and leads to the denied type
      database.command("opencypher", "MATCH (o:Open {id: 1}) DETACH DELETE o").close();
      final MutableVertex to = database.newVertex("Open").set("id", 200).set("lab", "Open").save();
      for (int i = 100; i < 150; i++)
        database.newVertex("Open").set("id", i).set("lab", "Open").save().newEdge("K", to, "w", 1000 + i);
    });
    deny("Secret", "SecretPair");

    for (final String statement : List.of("MATCH (a:Open)-[:K]->(n:$(a.lab) {id: $v}) RETURN n.id",
        "MATCH (a:Open) WHERE a.lab IS NOT NULL MATCH (n:$(a.lab) {id: $v}) WITH DISTINCT n, a LIMIT 50 RETURN n.id",
        "MATCH (a:Open {id: 100}) WITH a MATCH (n:$(a.lab) {id: $v}) UNWIND range(1, 50) AS x RETURN n.id",
        "UNWIND [100] AS k MATCH (a:Open)-[:K]->(n:$(a.lab) {id: $v}) RETURN n.id",
        "MATCH (b:Open {id: 100}), (n:$(a.lab) {id: $v}), (a:Open) WHERE a.lab IS NOT NULL WITH n, a LIMIT 50 RETURN n.id"))
      assertThat(drain(statement, 200)).as(statement).isEqualTo(50);
  }

  // Regression: #12663
  @Test
  void aUserWhoMayReadEveryTypeIsAnswered() {
    deny();

    assertThat(drain("MATCH (p:Secret {id: $v}) RETURN id(p) AS r", 3)).isEqualTo(1);
    assertThat(drain("MATCH (p:Secret {id: $v}) RETURN id(p) AS r", 100)).isZero();
    assertThat(drain("MATCH (p:Secret) WHERE p.id IN [$v] RETURN id(p) AS r", 3)).isEqualTo(1);
    assertThat(drain("MATCH (p:SecretPair {a: $v}) RETURN id(p) AS r", 3)).isEqualTo(1);
    assertThat(drain("UNWIND [$v, 4] AS x MATCH (p:Secret {id: x}) RETURN id(p) AS r", 3)).isEqualTo(2);
    assertThat(drain("MATCH (q)-[e:K]->(p:Secret) WHERE e.w = $v RETURN id(q) AS r", 3)).isEqualTo(1);
    assertThat(drain("MATCH (q)-[e:K]->(p:Secret) WHERE e.w = $v RETURN id(q) AS r", 100)).isZero();
    assertThat(drain("MATCH (p:Secret)-[e:K]->(q) WHERE e.w = $v RETURN id(q) AS r", 13)).isEqualTo(1);
    // undirected: the edge of the key is bound in both orders, and a labelled endpoint keeps the order that carries the label
    assertThat(drain("MATCH (q)-[e:K]-(p:Secret) WHERE e.w = $v RETURN id(q) AS r", 3)).isEqualTo(1);
    assertThat(drain("MATCH (q)-[e:K]-(p:Secret) WHERE e.w = $v RETURN id(q) AS r", 100)).isZero();
    assertThat(drain("MATCH (q)-[e:K]-(p) WHERE e.w = $v RETURN id(q) AS r", 3)).isEqualTo(2);
    assertThat(drain("MATCH (p:Base {id: $v}) RETURN id(p) AS r", 8)).isEqualTo(1);
  }

  // Regression: #15432
  @Test
  void aConstantFalseWhereStillRefusesATypeTheUserMayNotRead() {
    // the plan of a WHERE that no row satisfies reads nothing, and must refuse the user as the scan of the type did
    final String[] statements = { "MATCH (p:Secret) WHERE false RETURN id(p) AS r",
        "MATCH (p:Open) WHERE false MATCH (q:Secret) RETURN id(q) AS r",
        "MATCH (p:Secret) MATCH (q:Open) WHERE 1 = 2 RETURN id(q) AS r",
        "MATCH (p:Secret)-[:K]->(q:Open) WHERE false RETURN id(q) AS r",
        // the steps of the ordinary pipeline
        "UNWIND [1] AS x MATCH (p:Secret) WHERE false RETURN id(p) AS r", "OPTIONAL MATCH (p:Secret) WHERE false RETURN id(p) AS r" };

    deny("Secret", "SecretPair");
    final List<String> notRefused = new ArrayList<>();
    for (final String statement : statements)
      if (!refused(statement, 1))
        notRefused.add(statement);
    assertThat(notRefused).as("a denied type refuses the statement even when the WHERE cannot hold").isEmpty();

    // a type the user may read, and a statement of it alone, are answered (empty)
    assertThat(drain("MATCH (p:Open) WHERE false RETURN id(p) AS r", 1)).isZero();
  }

  // Regression: #12663
  @Test
  void aStatementWithNoBoundUserIsAnswered() {
    // an embedded call has no user bound: nothing is denied
    DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(null);

    assertThat(drain("MATCH (p:Secret {id: $v}) RETURN id(p) AS r", 3)).isEqualTo(1);
    assertThat(drain("MATCH (q)-[e:K]->(p:Secret) WHERE e.w = $v RETURN id(q) AS r", 3)).isEqualTo(1);
  }

  /*
   * A node or a relationship the WHERE clause pins by elementId() / id() is fetched by RID (issue #12134), where the plan walked the
   * label, every vertex, or the edge lists. The walk opens the buckets of the type and is refused whatever the id is; a lookup by RID
   * loads only the records the ids name, and binds the endpoints of an edge from the RIDs it carries. Left to themselves the seeks
   * would refuse only for an id of the denied type, answer for the id of another type or of a readable supertype, and return the
   * rows of the relationships that end in a type the user may not read. The plan is cached for the database, so it is built here by
   * a user who may read everything and run by one who may not.
   */

  // Regression: #12134
  @Test
  void aTypeTheUserMayNotReadRefusesTheLookupByIdWhateverTheIdIs() {
    final String secret = ridOf("Secret", 3);
    final String open = ridOf("Open", 1);
    final String absent = "#" + database.getSchema().getType("Secret").getBuckets(false).getFirst().getFileId() + ":999";
    final String[] statements = { "MATCH (p:Secret) WHERE elementId(p) = $v RETURN id(p) AS r",
        "MATCH (p:Secret) WHERE elementId(p) IN [$v] RETURN id(p) AS r", "WITH 1 AS one MATCH (p:Secret) WHERE elementId(p) = $v RETURN id(p) AS r",
        "MATCH (q)-[:K]->(p:Secret) WHERE elementId(p) = $v RETURN id(q) AS r" };

    assertDeniedWhateverTheId(statements, new String[] { secret, absent, open, "#9999:0" }, "Secret");
  }

  // Regression: #12134
  @Test
  void aRelationshipLookedUpByIdIsRefusedWhenAnEndpointTypeOrItsTypeIsNotReadable() {
    final String toSecret = ridOfEdge(3);
    final String fromSecret = ridOfEdge(13);
    final String absent = "#" + database.getSchema().getType("K").getBuckets(false).getFirst().getFileId() + ":999";
    final String[] values = { toSecret, fromSecret, absent };

    assertDeniedWhateverTheId(new String[] { "MATCH (q)-[e:K]->(p:Secret) WHERE elementId(e) = $v RETURN id(q) AS r",
        "MATCH (p:Secret)-[e:K]->(q) WHERE elementId(e) = $v RETURN id(q) AS r",
        "MATCH (q:Open)-[e:K]->(p:Secret) WHERE elementId(e) IN [$v] RETURN id(q) AS r" }, values, "Secret");
    assertDeniedWhateverTheId(new String[] { "MATCH (q)-[e:K]->(p) WHERE elementId(e) = $v RETURN id(q) AS r",
        "MATCH (q:Open)-[e:K]->(p:Secret) WHERE elementId(e) IN [$v] RETURN id(q) AS r" }, values, "K");
  }

  // Regression: #12134
  @Test
  void anUnlabelledEndpointOfATypeTheUserMayNotReadIsNeverBound() {
    // no label names the type of an endpoint, so no type is asked up front: the endpoint is asked when it is bound, as loading it
    // would ask it, for the seek by id and for the seek of an index alike
    final String toSecret = ridOfEdge(3);
    final String fromSecret = ridOfEdge(13);
    deny("Secret");

    for (final String statement : new String[] { "MATCH (q)-[e]->(p) WHERE elementId(e) = $v RETURN id(q) AS r",
        "MATCH (q)-[e:K]->(p) WHERE elementId(e) IN [$v] RETURN id(q) AS r", "MATCH (p)<-[e:K]-(q) WHERE elementId(e) = $v RETURN id(q) AS r" })
      for (final String id : new String[] { toSecret, fromSecret })
        assertThat(catchThrowable(() -> drainWith(statement, id))).as(statement + " with $v = " + id).isInstanceOf(SecurityException.class);
    for (final int key : new int[] { 3, 13 })
      assertThat(refused("MATCH (q)-[e:K]->(p) WHERE e.w = $v RETURN id(q) AS r", key)).as("e.w = " + key).isTrue();

    deny();
    assertThat(drainWith("MATCH (q)-[e]->(p) WHERE elementId(e) = $v RETURN id(q) AS r", toSecret)).isEqualTo(1);
  }

  // Regression: #12134
  @Test
  void aSubTypeTheUserMayNotReadRefusesTheLookupByIdOfItsSuperType() {
    // the walk of Base opens the buckets of Sub: an id only Base holds is refused too
    assertDeniedWhateverTheId(new String[] { "MATCH (p:Base) WHERE elementId(p) = $v RETURN id(p) AS r",
            "WITH 1 AS one MATCH (p:Base) WHERE elementId(p) IN [$v] RETURN id(p) AS r" },
        new String[] { ridOf("Base", 3), ridOf("Sub", 8) }, "Sub");
  }

  // Regression: #12134
  @Test
  void aLookupByIdOfAReadableTypeIsAnsweredWhileAnotherIsDenied() {
    final String open = ridOf("Open", 1);
    final String secret = ridOf("Secret", 3);
    deny("Secret");

    assertThat(drainWith("MATCH (p:Open) WHERE elementId(p) = $v RETURN id(p) AS r", open)).isEqualTo(1);
    // the id of a Secret names no Open: it is not loaded, as the walk of Open never meets it
    assertThat(drainWith("MATCH (p:Open) WHERE elementId(p) = $v RETURN id(p) AS r", secret)).isZero();
    assertThat(drainWith("WITH 1 AS one MATCH (p:Open) WHERE elementId(p) IN [$v] RETURN id(p) AS r", secret)).isZero();

    deny();
    assertThat(drainWith("MATCH (p:Secret) WHERE elementId(p) = $v RETURN id(p) AS r", secret)).isEqualTo(1);
    assertThat(drainWith("MATCH (q:Open)-[e:K]->(p:Secret) WHERE elementId(e) IN [$v] RETURN id(q) AS r", ridOfEdge(3))).isEqualTo(1);
  }

  /** Every statement, planned by a user who may read everything, is refused to one who may not read the types, for every id. */
  private void assertDeniedWhateverTheId(final String[] statements, final String[] ids, final String... deniedTypes) {
    final List<String> notRefused = new ArrayList<>();
    for (final String statement : statements) {
      deny();
      try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + statement, Map.of("v", ids[0]))) {
        assertThat(rs.getExecutionPlan().orElseThrow().prettyPrint(0, 2)).as(statement)
            .containsAnyOf("NodeByIdSeek", "[id: ", "BY ID", "EdgeIdSeek");
      }
      drainWith(statement, ids[0]);

      deny(deniedTypes);
      for (final String id : ids)
        if (!(catchThrowable(() -> drainWith(statement, id)) instanceof SecurityException))
          notRefused.add(statement + " with $v = " + id);
    }
    assertThat(notRefused).as("a denied type refuses the lookup by id, it does not tell whether it holds the id").isEmpty();
  }

  private String ridOf(final String type, final int id) {
    try (final ResultSet rs = database.query("sql", "SELECT @rid AS r FROM " + type + " WHERE id = ?", id)) {
      return rs.next().getProperty("r").toString();
    }
  }

  private String ridOfEdge(final int w) {
    try (final ResultSet rs = database.query("sql", "SELECT @rid AS r FROM K WHERE w = ?", w)) {
      return rs.next().getProperty("r").toString();
    }
  }

  private long drainWith(final String cypher, final Object value) {
    long rows = 0;
    try (final ResultSet rs = database.query("opencypher", cypher, Map.of("v", value))) {
      while (rs.hasNext()) {
        rs.next();
        rows++;
      }
    }
    return rows;
  }

  private boolean refused(final String statement, final int value) {
    return catchThrowable(() -> drain(statement, value)) instanceof SecurityException;
  }

  /** The number of rows of the statement. */
  private long drain(final String cypher, final int value) {
    long rows = 0;
    try (final ResultSet rs = database.query("opencypher", cypher, Map.of("v", value))) {
      while (rs.hasNext()) {
        rs.next();
        rows++;
      }
    }
    return rows;
  }

  /** Denies the read of every record of the types, and grants everything else. */
  private void deny(final String... typeNames) {
    final Set<Integer> deniedBucketIds = new HashSet<>();
    for (final String typeName : typeNames)
      deniedBucketIds.addAll(database.getSchema().getType(typeName).getBucketIds(false));

    DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(new SecurityDatabaseUser() {
      @Override
      public String getName() {
        return "restricted";
      }

      @Override
      public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
        return true;
      }

      @Override
      public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
        return !deniedBucketIds.contains(fileId);
      }

      @Override
      public boolean requestAccessOnType(final String typeName, final ACCESS access) {
        return true;
      }

      @Override
      public long getResultSetLimit() {
        return -1L;
      }

      @Override
      public long getReadTimeout() {
        return -1L;
      }
    });
  }

  /*
   * A pattern with a node that has no label is planned by the optimizer from an index on a labelled node (issue #11904), where the
   * traditional plan walked the label (a range) or every vertex type (a pattern written from the unlabelled end). A walk opens the
   * buckets of the type, and a bucket refuses a user who may not read it whatever the bounds are. An index anchor loads a record only
   * when the index holds a key in the bounds, so left to itself it would refuse only then, and the statement would tell a user who may
   * not read the type whether it holds a key in a range. The refusal must be the same for bounds the denied type has keys in and for
   * bounds it has none in.
   * <p>
   * The planning of a user who may not read the type counts it and is refused before any anchor runs, but the cache of Cypher plans
   * belongs to the database, and a plan built for a user who may read the type is run as it is by one who may not: the anchors refuse
   * for themselves.
   */
  /** What a statement written with {@code $v} is run with: a bound that keys of the denied type are below, and one none is. */
  private static final int[] BOUNDS = { 100, -100 };

  /**
   * The statements the optimizer plans from an index, each written so that {@code $v} decides what the index holds. None is a bare
   * {@code count(*)}, which the count push-down answers before any anchor runs. The last two are the same patterns fully labelled,
   * which the optimizer planned before issue #11904.
   */
  private static final String[] STATEMENTS = {
      "MATCH (p:Secret)-[:K]->(q) WHERE p.id < $v RETURN id(q) AS r",
      "MATCH (q)-[:K]->(p:Secret) WHERE p.id < $v RETURN id(q) AS r",
      "MATCH (p:Secret)-[:K]->(q) WHERE p.id >= $v AND p.id < 1000 RETURN id(q) AS r",
      "MATCH (p:Secret)-[:K]->(q) WHERE p.id = $v RETURN id(q) AS r",
      "MATCH (q)-[:K]->(p:Secret) WHERE p.id IN [$v, 1000] RETURN id(q) AS r",
      "MATCH (q)-[e:K]->(p:Secret) WHERE e.w = $v RETURN id(q) AS r",
      "MATCH (p:Secret)-[:K]->(q:Open) WHERE p.id < $v RETURN id(q) AS r",
      "MATCH (q:Open)-[:K]->(p:Secret) WHERE p.id = $v RETURN id(q) AS r" };

  // Regression: #11904
  /**
   * The cache of Cypher plans belongs to the database, and a plan built for a user who may read every type is run as it is by one
   * who may not. The refusal a walk makes up front, whatever the bounds are, is then the operator's to make.
   */
  @Test
  void aPlanCachedByAnotherUserRefusesAUserWhoMayNotReadTheTypeWhateverTheBoundsAre() {
    final List<String> notRefused = new ArrayList<>();
    for (final String statement : STATEMENTS) {
      deny();
      assertThat(explainOf(statement)).as(statement).contains("Cost-Based");
      drain(statement, 100);

      deny("Secret");
      for (final int bound : BOUNDS)
        if (!refused(statement, bound))
          notRefused.add(statement + " with $v = " + bound);
    }
    assertThat(notRefused).as("a denied type refuses the statement, it does not tell whether it holds a key").isEmpty();
  }

  // Regression: #11904
  @Test
  void aUserWhoMayReadEveryTypeIsAnsweredOptimizer() {
    deny();

    assertThat(drain("MATCH (p:Secret)-[:K]->(q) WHERE p.id < $v RETURN id(q) AS r", 100)).isEqualTo(5);
    assertThat(drain("MATCH (p:Secret)-[:K]->(q) WHERE p.id < $v RETURN id(q) AS r", -100)).isZero();
    assertThat(drain("MATCH (q)-[:K]->(p:Secret) WHERE p.id IN [$v, 3] RETURN id(q) AS r", -100)).isEqualTo(1);
    assertThat(drain("MATCH (q)-[e:K]->(p:Secret) WHERE e.w = $v RETURN id(q) AS r", 3)).isEqualTo(1);
  }

  private String explainOf(final String cypher) {
    try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + cypher, Map.of("v", 100))) {
      return rs.next().getProperty("executionPlanAsString");
    }
  }

  // Regression: #13472
  /**
   * A search of a Cypher TEXT index is refused to a user who may not read the label, as the walk of its buckets is (issue #11904),
   * whatever the pattern is: one the index narrows, one it narrows to nothing, and one too short for a trigram, which the label scan
   * answers. The database has a security manager, without which every check passes.
   */
  @Test
  void aUserWhoMayNotReadTheLabelIsRefusedWhateverThePatternIs() {
    textCommand("CREATE TEXT INDEX doc_body FOR (n:Doc) ON (n.body)");
    database.transaction(() -> {
      for (int i = 0; i < 50; i++)
        textCommand("CREATE (:Doc {id: " + i + ", body: 'hello " + i + "'})");
    });

    assertThat(explainJson("MATCH (n:Doc) WHERE n.body CONTAINS 'llo' RETURN n.id")).contains("NodeTextIndexSearch");
    assertThat(countContaining("llo")).isEqualTo(50);

    // Doc has no subtype: its own buckets are all the label holds
    deny("Doc");
    for (final String pattern : new String[] { "llo", "zzzz", "lo" })
      assertThatThrownBy(() -> countContaining(pattern)).as(pattern).isInstanceOf(SecurityException.class);
  }

  private int countContaining(final String pattern) {
    int count = 0;
    try (final ResultSet rs = database.query("opencypher", "MATCH (n:Doc) WHERE n.body CONTAINS '" + pattern + "' RETURN n.id")) {
      while (rs.hasNext()) {
        rs.next();
        ++count;
      }
    }
    return count;
  }

  private String explainJson(final String query) {
    final StringBuilder plan = new StringBuilder();
    try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query)) {
      while (rs.hasNext())
        plan.append(rs.next().toJSON());
    }
    return plan.toString();
  }

  private void textCommand(final String cypher) {
    try (final ResultSet rs = database.command("opencypher", cypher)) {
      while (rs.hasNext())
        rs.next();
    }
  }

  /**
   * An unlabelled node pattern reads every vertex type, so a user who may not read one of them is refused by the walk of its buckets
   * whatever the value is. Answering the pattern from the indexes (issue #12522) must not turn that refusal into an answer to "is
   * there a vertex with this value in the type I may not read": the statement is refused the same way for a value the denied type
   * holds, for one it does not, and for one no type holds. A list of values ({@code WHERE n.uuid IN $keys}, issue #12546) is answered
   * from the indexes by the same plan and is refused the same way.
   *
   * @author Luca Garulli (l.garulli@arcadedata.com)
   */
  @Nested
  class UnlabelledNodeIndexSeekAcl {
    private static final String PATH = "target/databases/CypherIndexSeekAclTest-UnlabelledNodeIndexSeekAcl";

    private DatabaseFactory factory;
    private Database        database;

    @BeforeEach
    void setUp() {
      factory = new DatabaseFactory(PATH).setSecurity(db -> {
      });
      if (factory.exists())
        factory.open().drop();
      database = factory.create();

      database.transaction(() -> {
        for (final String name : new String[] { "Open", "Secret" }) {
          final VertexType type = database.getSchema().createVertexType(name);
          type.createProperty("uuid", String.class);
          type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, false, "uuid");
        }
        // a type with no index, which the walk answers
        database.getSchema().createVertexType("Walked").createProperty("uuid", String.class);
      });
      database.transaction(() -> {
        database.command("opencypher", "CREATE (:Open {uuid: 'open-1'})");
        database.command("opencypher", "CREATE (:Secret {uuid: 'secret-1'})");
        database.command("opencypher", "CREATE (:Walked {uuid: 'walked-1'})");
      });
    }

    @AfterEach
    void tearDown() {
      DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(null);
      database.drop();
      factory.close();
    }

    // Regression: #12522
    @Test
    void aTypeTheUserMayNotReadRefusesTheStatementWhateverTheValueIs() {
      deny("Secret");

      for (final String value : new String[] { "open-1", "secret-1", "walked-1", "nobody" }) {
        final Throwable thrown = catchThrowable(() -> drain("MATCH (n {uuid: $u}) RETURN n.uuid AS uuid", value));
        assertThat(thrown).as("the value %s: a denied type refuses the statement, it does not tell whether it holds the value", value)
            .isInstanceOf(SecurityException.class);
      }
    }

    // Regression: #12522
    @Test
    void aTypeWithoutAnIndexTheUserMayNotReadRefusesTheStatementToo() {
      deny("Walked");

      for (final String value : new String[] { "open-1", "walked-1", "nobody" }) {
        final Throwable thrown = catchThrowable(() -> drain("MATCH (n {uuid: $u}) RETURN n.uuid AS uuid", value));
        assertThat(thrown).as("the value %s", value).isInstanceOf(SecurityException.class);
      }
    }

    // Regression: #12522
    @Test
    void aWhereFilterIsRefusedTheSameWay() {
      deny("Secret");

      for (final String value : new String[] { "open-1", "nobody" }) {
        final Throwable thrown = catchThrowable(() -> drain("MATCH (n) WHERE n.uuid = $u RETURN n.uuid AS uuid", value));
        assertThat(thrown).as("the value %s", value).isInstanceOf(SecurityException.class);
      }
    }

    // Regression: #12522
    @Test
    void aUserWhoMayReadEveryTypeIsAnswered() {
      deny();

      assertThat(drain("MATCH (n {uuid: $u}) RETURN n.uuid AS uuid", "secret-1")).isEqualTo(1);
      assertThat(drain("MATCH (n {uuid: $u}) RETURN n.uuid AS uuid", "nobody")).isZero();
    }

    // Regression: #12522
    /** The same refusal for a list of values (issue #12546): the keys the denied type holds, the ones it does not, and the ones no type holds. */
    @Test
    void aTypeTheUserMayNotReadRefusesAListWhateverTheKeysAre() {
      deny("Secret");

      for (final List<String> keys : List.of(List.of("open-1"), List.of("secret-1"), List.of("open-1", "secret-1"), List.of("walked-1"),
          List.of("nobody"), List.of("nobody", "never"))) {
        final Throwable thrown = catchThrowable(() -> drain("MATCH (n) WHERE n.uuid IN $keys RETURN n.uuid AS uuid", keys));
        assertThat(thrown).as("the keys %s: a denied type refuses the statement, it does not tell whether it holds a key", keys)
            .isInstanceOf(SecurityException.class);
      }
    }

    // Regression: #12522
    @Test
    void aTypeWithoutAnIndexTheUserMayNotReadRefusesAListToo() {
      deny("Walked");

      for (final List<String> keys : List.of(List.of("open-1"), List.of("walked-1"), List.of("nobody"))) {
        final Throwable thrown = catchThrowable(() -> drain("MATCH (n) WHERE n.uuid IN $keys RETURN n.uuid AS uuid", keys));
        assertThat(thrown).as("the keys %s", keys).isInstanceOf(SecurityException.class);
      }
    }

    // Regression: #12522
    @Test
    void aUserWhoMayReadEveryTypeIsAnsweredForAList() {
      deny();

      assertThat(drain("MATCH (n) WHERE n.uuid IN $keys RETURN n.uuid AS uuid", List.of("secret-1", "open-1", "walked-1"))).isEqualTo(3);
      assertThat(drain("MATCH (n) WHERE n.uuid IN $keys RETURN n.uuid AS uuid", List.of("nobody"))).isZero();
    }

    private int drain(final String cypher, final List<String> keys) {
      final Map<String, Object> params = new HashMap<>();
      params.put("keys", keys);
      int rows = 0;
      try (final ResultSet rs = database.query("opencypher", cypher, params)) {
        while (rs.hasNext()) {
          rs.next();
          rows++;
        }
      }
      return rows;
    }

    private int drain(final String cypher, final String value) {
      final Map<String, Object> params = new HashMap<>();
      params.put("u", value);
      int rows = 0;
      try (final ResultSet rs = database.query("opencypher", cypher, params)) {
        while (rs.hasNext()) {
          rs.next();
          rows++;
        }
      }
      return rows;
    }

    /** Denies the read of every record of the types, and grants everything else. */
    private void deny(final String... typeNames) {
      final Set<Integer> deniedBucketIds = new HashSet<>();
      for (final String typeName : typeNames)
        deniedBucketIds.addAll(database.getSchema().getType(typeName).getBucketIds(false));

      DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(new SecurityDatabaseUser() {
        @Override
        public String getName() {
          return "restricted";
        }

        @Override
        public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
          return true;
        }

        @Override
        public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
          return !deniedBucketIds.contains(fileId);
        }

        @Override
        public boolean requestAccessOnType(final String typeName, final ACCESS access) {
          return true;
        }

        @Override
        public long getResultSetLimit() {
          return -1L;
        }

        @Override
        public long getReadTimeout() {
          return -1L;
        }
      });
    }
  }
}
