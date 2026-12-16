/*
 * Copyright © 2021-present Arcade Data Ltd (info@arcadedata.com)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * You may not use this file except in compliance with the License.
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
package com.arcadedb.security;

import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseContext;
import com.arcadedb.database.DatabaseFactory;
import com.arcadedb.database.RID;
import com.arcadedb.graph.MutableEdge;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import com.arcadedb.schema.EdgeType;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.VertexType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Moving an edge to another vertex replaces the edge record: the original is removed and a replacement created. A move the user's
 * rules refuse (a destination they cannot read, a property of the edge they may not set on a new record) must be refused before the
 * original is touched, so that a caller that handles the refusal inside its own transaction and goes on still has the edge.
 */
class FineGrainedEdgeMoveTest {
  private static final String   PATH        = "target/databases/FineGrainedEdgeMoveTest";
  private static final String[] ALL         = { "createRecord", "readRecord", "updateRecord", "deleteRecord" };
  private static final String   DENY_SECRET =
      "{\"effect\":\"deny\",\"action\":\"readRecord\",\"where\":{\"property\":\"secret\",\"operator\":\"=\",\"value\":true}}";
  private static final String   DENY_WEIGHT = "{\"effect\":\"deny\",\"action\":\"updateProperty\",\"properties\":[\"w\"]}";

  private DatabaseFactory factory;
  private Database        database;
  private RID             ridA, ridB, ridC, ridS, ridEdge;

  @BeforeEach
  void setUp() {
    factory = new DatabaseFactory(PATH).setSecurity(db -> {
    });
    if (factory.exists())
      factory.open().drop();
    database = factory.create();

    final VertexType post = database.getSchema().createVertexType("Post");
    post.createProperty("name", Type.STRING);
    post.createProperty("secret", Type.BOOLEAN);
    final EdgeType edge = database.getSchema().createEdgeType("E");
    edge.createProperty("w", Type.INTEGER);

    database.transaction(() -> {
      final MutableVertex a = post("a", false);
      final MutableVertex b = post("b", false);
      final MutableVertex c = post("c", false);
      final MutableVertex s = post("s", true);
      final MutableEdge e = a.newEdge("E", b, "w", 5);
      ridA = a.getIdentity();
      ridB = b.getIdentity();
      ridC = c.getIdentity();
      ridS = s.getIdentity();
      ridEdge = e.getIdentity();
    });
  }

  private MutableVertex post(final String name, final boolean secret) {
    return database.newVertex("Post").set("name", name).set("secret", secret).save();
  }

  @AfterEach
  void tearDown() {
    if (database == null)
      return;
    PolicyTestUser.unbind(database);
    if (database.isTransactionActive())
      database.rollback();
    database.drop();
    factory.close();
  }

  /** The edges leaving a and entering b and c, as root stores them. */
  private void assertOriginalEdgeIntact() {
    final DatabaseContext.DatabaseContextTL context = DatabaseContext.INSTANCE.getContext(database.getDatabasePath());
    final SecurityDatabaseUser bound = context.getCurrentUser();
    context.setCurrentUser(null);
    try {
      final MutableEdge edge = database.lookupByRID(ridEdge, true).asEdge().modify();
      assertThat(edge.getOut()).isEqualTo(ridA);
      assertThat(edge.getIn()).isEqualTo(ridB);
      assertThat(edge.getInteger("w")).isEqualTo(5);
      assertThat(database.lookupByRID(ridA, true).asVertex().countEdges(Vertex.DIRECTION.OUT, "E")).isEqualTo(1);
      assertThat(database.lookupByRID(ridB, true).asVertex().countEdges(Vertex.DIRECTION.IN, "E")).isEqualTo(1);
      assertThat(database.lookupByRID(ridC, true).asVertex().countEdges(Vertex.DIRECTION.IN, "E")).isZero();
    } finally {
      context.setCurrentUser(bound);
    }
  }

  @Test
  void aMoveToAVertexTheUserCannotReadIsRefusedBeforeTheEdgeIsRemoved() {
    PolicyTestUser.forDatabase(database).type("Post", ALL, DENY_SECRET).bind();

    database.begin();
    try {
      final MutableEdge edge = database.lookupByRID(ridEdge, true).asEdge().modify();
      assertThatThrownBy(() -> edge.set("@in", ridS)).isNotNull();
      // the caller handles the refusal and goes on in the same transaction
      database.commit();
    } finally {
      if (database.isTransactionActive())
        database.rollback();
    }

    assertOriginalEdgeIntact();
  }

  @Test
  void aMoveThatWouldCreateAPropertyTheUserMaySetNotIsRefusedBeforeTheEdgeIsRemoved() {
    PolicyTestUser.forDatabase(database).type("E", ALL, DENY_WEIGHT).bind();

    database.begin();
    try {
      final MutableEdge edge = database.lookupByRID(ridEdge, true).asEdge().modify();
      assertThatThrownBy(() -> edge.set("@in", ridC)).isInstanceOf(SecurityException.class).hasMessageContaining("w");
      database.commit();
    } finally {
      if (database.isTransactionActive())
        database.rollback();
    }

    assertOriginalEdgeIntact();
  }

  @Test
  void aMoveTheUserMayMakeStillMoves() {
    PolicyTestUser.forDatabase(database).type("Post", ALL, DENY_SECRET).bind();

    database.transaction(() -> database.lookupByRID(ridEdge, true).asEdge().modify().set("@in", ridC));

    PolicyTestUser.unbind(database);
    assertThat(database.lookupByRID(ridB, true).asVertex().countEdges(Vertex.DIRECTION.IN, "E")).isZero();
    assertThat(database.lookupByRID(ridC, true).asVertex().countEdges(Vertex.DIRECTION.IN, "E")).isEqualTo(1);
    assertThat(database.lookupByRID(ridA, true).asVertex().countEdges(Vertex.DIRECTION.OUT, "E")).isEqualTo(1);
    assertThat(database.lookupByRID(ridA, true).asVertex().getEdges(Vertex.DIRECTION.OUT, "E").iterator().next().getInteger("w"))
        .isEqualTo(5);
  }
}
