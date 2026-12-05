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

import com.arcadedb.database.RID;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Property;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;

import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * {@code newEdge(type, to, bidirectional, ...)} of a vertex the remote client read: the embedded vertex answers the same call with the
 * edge, or with an IllegalArgumentException when an edge type that is bidirectional is asked for a unidirectional edge, and with a
 * SchemaException when the name is no edge type. The remote immutable vertex used to read the type through a database it does not
 * have (a NullPointerException), and the remote vertex cast any type to an edge type (a ClassCastException).
 */
class RemoteNewEdgeUnidirectionalTest {
  private RemoteDatabase      database;
  private RemoteSchema        schema;
  private RemoteImmutableVertex vertex;

  @BeforeEach
  void setUp() {
    database = mock(RemoteDatabase.class);
    schema = mock(RemoteSchema.class);
    when(database.getSchema()).thenReturn(schema);
    when(database.newRID(ArgumentMatchers.anyString())).thenAnswer(inv -> new RID(inv.<String>getArgument(0)));
    final RemoteVertexType vertexType = mock(RemoteVertexType.class);
    when(vertexType.getName()).thenReturn("V");
    when(vertexType.getPolymorphicPropertyIfExists(anyString())).thenReturn(null);
    when(schema.getType("V")).thenReturn(vertexType);
    final RemoteEdgeType edgeType = mock(RemoteEdgeType.class);
    when(edgeType.isBidirectional()).thenReturn(true);
    when(schema.getType("E")).thenReturn(edgeType);
    when(database.command(anyString(), anyString(), anyMap())).thenReturn(mock(ResultSet.class));

    final Map<String, Object> attributes = new HashMap<>();
    attributes.put(Property.TYPE_PROPERTY, "V");
    attributes.put(Property.CAT_PROPERTY, "v");
    attributes.put(Property.RID_PROPERTY, "#3:0");
    vertex = new RemoteImmutableVertex(database, attributes);
  }

  @Test
  void aUnidirectionalEdgeOfABidirectionalTypeIsRefusedAsTheEmbeddedVertexRefusesIt() {
    assertThatThrownBy(() -> vertex.newEdge("E", new RID("#3:1"), false, new Object[0]))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("E");
    verify(database, never()).command(anyString(), anyString(), anyMap());
  }

  @Test
  void aTypeThatIsNoEdgeTypeIsASchemaExceptionNotAClassCast() {
    assertThatThrownBy(() -> vertex.newEdge("V", new RID("#3:1"), false, new Object[0])).isInstanceOf(SchemaException.class);
    assertThatThrownBy(() -> new RemoteVertex(vertex, database).newEdge("V", new RID("#3:1"), false, new Object[0])).isInstanceOf(SchemaException.class);
  }

  @Test
  void aLightEdgeIsRefusedAsUnsupportedWhateverTheDirection() {
    assertThatThrownBy(() -> vertex.newLightEdge("E", new RID("#3:1"), false)).isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(() -> vertex.newLightEdge("E", new RID("#3:1"), true)).isInstanceOf(UnsupportedOperationException.class);
  }
}
