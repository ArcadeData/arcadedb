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
package com.arcadedb.remote;

import com.arcadedb.exception.SchemaException;
import com.arcadedb.graph.GraphEngine;
import com.arcadedb.graph.MutableEdge;
import com.arcadedb.graph.Vertex;
import com.arcadedb.server.BaseGraphServerTest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@code newEdge(type, to, bidirectional, ...)} of a vertex the remote client read: the embedded vertex answers the same call with the
 * edge, or with an IllegalArgumentException when an edge type that is bidirectional is asked for a unidirectional edge, and with a
 * SchemaException when the name is no edge type. The remote immutable vertex used to read the type through a database it does not
 * have (a NullPointerException), and the remote vertex cast any type to an edge type (a ClassCastException). Issue #15133.
 */
class RemoteNewEdgeUnidirectionalIT extends BaseGraphServerTest {
  private static final String VERTEX_TYPE         = "V15133";
  private static final String BIDIRECTIONAL_TYPE  = "Both15133";
  private static final String UNIDIRECTIONAL_TYPE = "OneWay15133";

  private RemoteDatabase database;
  private Vertex         from;
  private Vertex         to;

  @Override
  protected String getDatabaseName() {
    return "issue15133";
  }

  @BeforeEach
  void openAndPopulate() {
    database = new RemoteDatabase("127.0.0.1", getServerHttpPort(), getDatabaseName(), "root",
        BaseGraphServerTest.DEFAULT_PASSWORD_FOR_TESTS);
    database.command("sql", "CREATE VERTEX TYPE " + VERTEX_TYPE);
    database.command("sql", "CREATE EDGE TYPE " + BIDIRECTIONAL_TYPE);
    database.command("sql", "CREATE EDGE TYPE " + UNIDIRECTIONAL_TYPE + " UNIDIRECTIONAL");
    from = readVertex("from");
    to = readVertex("to");
    assertThat(from).isInstanceOf(RemoteImmutableVertex.class);
  }

  @AfterEach
  void closeDatabase() {
    if (database != null)
      database.close();
  }

  @Test
  void aUnidirectionalEdgeIsCreatedWhenTheTypeAllowsIt() {
    assertEdge(from.newEdge(UNIDIRECTIONAL_TYPE, to, false, new Object[] { "weight", 3 }), UNIDIRECTIONAL_TYPE);
    assertThat(to.countEdges(Vertex.DIRECTION.IN, UNIDIRECTIONAL_TYPE)).isZero();
  }

  @Test
  void aMutableVertexCreatesAUnidirectionalEdgeWhenTheTypeAllowsIt() {
    assertEdge(from.modify().newEdge(UNIDIRECTIONAL_TYPE, to, false, new Object[] { "weight", 3 }), UNIDIRECTIONAL_TYPE);
  }

  @Test
  void aBidirectionalEdgeIsCreated() {
    assertEdge(from.newEdge(BIDIRECTIONAL_TYPE, to, true, new Object[] { "weight", 3 }), BIDIRECTIONAL_TYPE);
    assertThat(to.countEdges(Vertex.DIRECTION.IN, BIDIRECTIONAL_TYPE)).isEqualTo(1);
  }

  @Test
  void aUnidirectionalEdgeOfABidirectionalTypeIsRefusedAsTheEmbeddedVertexRefusesIt() {
    for (final Vertex vertex : new Vertex[] { from, from.modify() })
      assertThatThrownBy(() -> vertex.newEdge(BIDIRECTIONAL_TYPE, to, false, new Object[0]))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessage(GraphEngine.unidirectionalEdgeOnBidirectionalTypeMessage(BIDIRECTIONAL_TYPE));
    assertThat(database.countType(BIDIRECTIONAL_TYPE, true)).isZero();
  }

  @Test
  void aTypeThatIsNoEdgeTypeIsASchemaExceptionNotAClassCast() {
    for (final Vertex vertex : new Vertex[] { from, from.modify() })
      assertThatThrownBy(() -> vertex.newEdge(VERTEX_TYPE, to, false, new Object[0]))
          .isInstanceOf(SchemaException.class)
          .hasMessageContaining("Type '" + VERTEX_TYPE + "' is not an edge type");
  }

  @Test
  void aLightEdgeIsRefusedAsUnsupportedWhateverTheDirection() {
    for (final boolean bidirectional : new boolean[] { false, true })
      assertThatThrownBy(() -> from.newLightEdge(UNIDIRECTIONAL_TYPE, to, bidirectional))
          .isInstanceOf(UnsupportedOperationException.class);
  }

  private Vertex readVertex(final String name) {
    database.command("sql", "CREATE VERTEX " + VERTEX_TYPE + " SET name = '" + name + "'");
    return database.query("sql", "SELECT FROM " + VERTEX_TYPE + " WHERE name = '" + name + "'").next().getVertex().get();
  }

  private void assertEdge(final MutableEdge edge, final String edgeType) {
    assertThat(edge.getTypeName()).isEqualTo(edgeType);
    assertThat(edge.getOut()).isEqualTo(from.getIdentity());
    assertThat(edge.getIn()).isEqualTo(to.getIdentity());
    assertThat(edge.getInteger("weight")).isEqualTo(3);
    assertThat(database.countType(edgeType, true)).isEqualTo(1);
    assertThat(from.countEdges(Vertex.DIRECTION.OUT, edgeType)).isEqualTo(1);
  }
}
