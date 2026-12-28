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
import com.arcadedb.database.DatabaseLinks;
import com.arcadedb.database.RID;
import com.arcadedb.engine.Bucket;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.security.SecurityDatabaseUser;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * What a hop with a filter on its relationship reads, and what a named path is made of (#15593), is read as the user of the statement, and through the link when the
 * relationship ends in a linked database.
 * <p>
 * The fixture: {@code a1 -R{w: 1}-> a2}, {@code a1 -R{w: 3}-> b3}, {@code a1 -S{w: 1}-> a2} with an index on {@code S.w}, and
 * {@code a1 -C{w: 1}-> p1}, {@code a1 -C{w: 2}-> p2} into the linked database, which holds {@code p1 -H{w: 1}-> p2}.
 */
class CypherRelationshipFilterReadersTest {
  private static final String ROOT = "target/databases/CypherRelationshipFilterReadersTest";

  private final Set<Integer> unreadableFiles = new HashSet<>();

  private DatabaseFactory factory;
  private Database        database;
  private Database        products;

  @BeforeEach
  void setUp() {
    FileUtils.deleteRecursively(new File(ROOT));
    products = new DatabaseFactory(ROOT + "/products").create();
    // A security manager, or the database checks no permission at all
    factory = new DatabaseFactory(ROOT + "/main").setSecurity(db -> {
    });
    database = factory.create();

    products.getSchema().createVertexType("P");
    products.getSchema().createEdgeType("H");
    final RID[] p = new RID[3];
    products.transaction(() -> {
      final MutableVertex p1 = products.newVertex("P").set("id", 1).save();
      final MutableVertex p2 = products.newVertex("P").set("id", 2).save();
      p1.newEdge("H", p2).set("w", 1).save();
      p[1] = p1.getIdentity();
      p[2] = p2.getIdentity();
    });

    for (final String statement : new String[] { "VERTEX TYPE A", "VERTEX TYPE B", "EDGE TYPE R", "EDGE TYPE S", "PROPERTY S.w INTEGER",
        "INDEX ON S (w) NOTUNIQUE", "EDGE TYPE H" })
      database.command("sql", "CREATE " + statement);
    database.getSchema().buildEdgeType().withName("C").withBidirectional(false).create();
    DatabaseLinks.createUnidirectional(database, "products");
    database.transaction(() -> {
      final MutableVertex a1 = database.newVertex("A").set("id", 1).save();
      final MutableVertex a2 = database.newVertex("A").set("id", 2).save();
      final MutableVertex b3 = database.newVertex("B").set("id", 3).save();
      a1.newEdge("R", a2).set("w", 1).save();
      a1.newEdge("R", b3).set("w", 3).save();
      a1.newEdge("S", a2).set("w", 1).save();
      a1.newEdge("C", DatabaseLinks.newRID(database, "products", p[1])).set("w", 1).save();
      a1.newEdge("C", DatabaseLinks.newRID(database, "products", p[2])).set("w", 2).save();
    });
    DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(user());
  }

  @AfterEach
  void tearDown() {
    DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(null);
    database.drop();
    products.drop();
    factory.close();
    FileUtils.deleteRecursively(new File(ROOT));
  }

  @ParameterizedTest
  @ValueSource(strings = {
      "MATCH (a:A)-[r:R {w: 1}]->(b) RETURN b.id",
      "MATCH (a:A)-[:R {w: 1}]->(b) RETURN b.id",
      "MATCH (a:A)-[r:R WHERE r.w < 2]->(b) RETURN b.id",
      "MATCH (a)-[:R {w: 1}]->(b) RETURN b.id",
      "MATCH (a:A {id: 1}), (b:A {id: 2}) MATCH (a)-[r:R {w: 1}]->(b) RETURN b.id" })
  void aRelationshipTypeTheUserMayNotReadFailsTheStatement(final String query) {
    assertRefusedWithout("R", query);
  }

  @Test
  void theIndexOfARelationshipTypeTheUserMayNotReadFailsTheStatement() {
    assertRefusedWithout("S", "MATCH (a)-[:S {w: 1}]->(b) RETURN b.id");
  }

  /** The node a hop reaches is read for the WHERE of its relationship as it is for the row. */
  @Test
  void aNodeTheWhereReadsAndTheUserMayNotReadFailsTheStatement() {
    final String query = "MATCH (a:A)-[r:R WHERE r.w = b.id]->(b) RETURN count(*)";
    assertThat(values(query)).containsExactly(1L);
    assertRefusedWithout("B", query);
  }

  /** A relationship the filter drops does not load its far node, so what the user may not read there does not matter. */
  @Test
  void aNodeBehindADroppedRelationshipIsNotRead() {
    deny("B");
    assertThat(values("MATCH (a:A)-[r:R {w: 1}]->(b) RETURN b.id")).containsExactly(2);
    assertThat(values("MATCH (a:A)-[r:R WHERE r.w = 1]->(b) RETURN b.id")).containsExactly(2);
  }

  @Test
  void aFilterReadsRelationshipsIntoAndInsideALinkedDatabase() {
    final String query = "MATCH (a:A)-[r:C {w: 2}]->(b) RETURN b.id";
    assertThatThrownBy(() -> values(query)).hasStackTraceContaining("not allowed to access database 'products'");

    DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(null);
    assertOnTheOptimizer(query, 2);
    assertOnTheOptimizer("MATCH (a:A)-[r:C WHERE r.w > b.id - 1]->(b) RETURN b.id", 1, 2);
    assertOnTheOptimizer("MATCH (a:A)-[:C]->(m)-[r:H {w: 1}]->(b) RETURN b.id", 2);
    assertOnTheOptimizer("MATCH (a:A)-[:C {w: 1}]->(m)-[r:H WHERE r.w = m.id]->(b) RETURN b.id", 2);
    assertOnTheOptimizer("MATCH (a:A)-[:C]->(m)-[r:H {w: 5}]->(b) RETURN b.id");
  }

  /** A named path hands out its relationships and its nodes, so it reads them as the user of the statement. */
  @ParameterizedTest
  @ValueSource(strings = {
      "MATCH p = (a:A)-[:R]->(b:A) RETURN relationships(p)[0].w",
      "MATCH p = (a:A)-[:R]->(b:A) RETURN length(p)",
      "MATCH p = (a:A {id: 1})-[:R]->(b:A)<-[:S]-(c) RETURN length(p)",
      "MATCH (a:A {id: 2}) OPTIONAL MATCH p = (a)<-[:R]-(b) RETURN length(p)" })
  void aPathOverARelationshipTypeTheUserMayNotReadFailsTheStatement(final String query) {
    assertRefusedWithout("R", query);
  }

  @Test
  void aPathToANodeTheUserMayNotReadFailsTheStatement() {
    final String query = "MATCH p = (a:A)-[:R {w: 3}]->(b) RETURN nodes(p)[1].id";
    assertThat(values(query)).containsExactly(3);
    assertRefusedWithout("B", query);
  }

  @Test
  void aPathRunsIntoAndInsideALinkedDatabase() {
    final String query = "MATCH p = (a:A)-[:C]->(m)-[:H]->(b) RETURN [n IN nodes(p) | n.id]";
    assertThatThrownBy(() -> values(query)).hasStackTraceContaining("not allowed to access database 'products'");

    DatabaseContext.INSTANCE.getContext(database.getDatabasePath()).setCurrentUser(null);
    assertOnTheOptimizer(query, List.of(1, 1, 2));
    assertOnTheOptimizer("MATCH p = (a:A)-[:C]->(b) RETURN [n IN nodes(p) | n.id]", List.of(1, 1), List.of(1, 2));
    assertOnTheOptimizer("MATCH p = (a:A)-[:C]->(m)-[:H*0..1]->(b) RETURN length(p)", 1L, 1L, 2L);
    assertOnTheOptimizer("MATCH p = (a:A)-[:C]->(m)-[:H]->(b) RETURN [r IN relationships(p) | r.w]", List.of(1, 1));
  }

  private void assertOnTheOptimizer(final String query, final Object... expected) {
    assertThat(values(query)).as(query).containsExactlyInAnyOrder(expected);
    try (final ResultSet rs = database.query("opencypher", "EXPLAIN " + query)) {
      assertThat(rs.getExecutionPlan().get().prettyPrint(0, 2)).as(query).doesNotContain("Using Traditional Execution");
    }
  }

  private void assertRefusedWithout(final String typeName, final String query) {
    assertThat(values(query)).as(query).hasSize(1);
    deny(typeName);
    assertThatThrownBy(() -> values(query)).as(query).hasStackTraceContaining("not allowed to read records on type '" + typeName + "'");
  }

  private void deny(final String typeName) {
    for (final Bucket bucket : database.getSchema().getType(typeName).getBuckets(true))
      unreadableFiles.add(bucket.getFileId());
  }

  private List<Object> values(final String query) {
    final List<Object> values = new ArrayList<>();
    try (final ResultSet rs = database.query("opencypher", query)) {
      while (rs.hasNext())
        values.add(rs.next().toMap().values().iterator().next());
    }
    return values;
  }

  private SecurityDatabaseUser user() {
    return new SecurityDatabaseUser() {
      @Override
      public String getName() {
        return "reader";
      }

      @Override
      public boolean requestAccessOnDatabase(final DATABASE_ACCESS access) {
        return true;
      }

      @Override
      public boolean requestAccessOnFile(final int fileId, final ACCESS access) {
        return access != ACCESS.READ_RECORD || !unreadableFiles.contains(fileId);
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
