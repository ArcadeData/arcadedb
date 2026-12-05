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
package com.arcadedb.event;

import com.arcadedb.TestHelper;
import com.arcadedb.database.Document;
import com.arcadedb.database.RID;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.Vertex;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The record listeners of a database are promised "documents, vertices and edges". The engine also creates, updates, reads and
 * deletes records of its own while it links an edge (the segments of the edge lists of the two vertices), and those used to be
 * handed to the database-level listeners as well: a listener that casts what it receives to a {@link Document} failed every
 * first edge of a vertex with a ClassCastException, and one that refuses what it does not recognise left the new edge connected
 * to neither of its vertices.
 */
class DatabaseListenersSkipEdgeListRecordsTest extends TestHelper {
  @Override
  public void beginTest() {
    database.getSchema().createVertexType("Person");
    database.getSchema().createEdgeType("Knows");
  }

  @Test
  void createUpdateAndDeleteListenersAreOnlyToldOfDocuments() {
    final List<Object> seen = Collections.synchronizedList(new ArrayList<>());
    final BeforeRecordCreateListener beforeCreate = record -> seen.add(record) || true;
    final AfterRecordCreateListener afterCreate = seen::add;
    final BeforeRecordUpdateListener beforeUpdate = record -> seen.add(record) || true;
    final AfterRecordUpdateListener afterUpdate = seen::add;
    final BeforeRecordDeleteListener beforeDelete = record -> seen.add(record) || true;
    final AfterRecordDeleteListener afterDelete = seen::add;
    database.getEvents().registerListener(beforeCreate).registerListener(afterCreate).registerListener(beforeUpdate)
        .registerListener(afterUpdate).registerListener(beforeDelete).registerListener(afterDelete);
    try {
      final AtomicReference<RID> from = new AtomicReference<>();
      database.transaction(() -> {
        final MutableVertex a = database.newVertex("Person").set("name", "a").save();
        final MutableVertex b = database.newVertex("Person").set("name", "b").save();
        from.set(a.getIdentity());
        a.newEdge("Knows", b, "since", 2020);
        a.newEdge("Knows", b, "since", 2021);
      });
      database.transaction(() -> database.lookupByRID(from.get(), true).asVertex().delete());

      assertThat(seen).as("the vertices and the edges are still told of").anyMatch(Vertex.class::isInstance)
          .anyMatch(Edge.class::isInstance);
      assertThat(seen).as("nothing but documents, vertices and edges is told of").allMatch(Document.class::isInstance);
    } finally {
      database.getEvents().unregisterListener(beforeCreate).unregisterListener(afterCreate).unregisterListener(beforeUpdate)
          .unregisterListener(afterUpdate).unregisterListener(beforeDelete).unregisterListener(afterDelete);
    }
  }

  @Test
  void aListenerThatRefusesWhatItDoesNotRecogniseLeavesTheEdgeConnected() {
    final BeforeRecordCreateListener onlyDocuments = record -> record instanceof Document;
    final BeforeRecordUpdateListener onlyDocumentsUpdate = record -> record instanceof Document;
    database.getEvents().registerListener(onlyDocuments).registerListener(onlyDocumentsUpdate);
    try {
      final AtomicReference<RID> from = new AtomicReference<>();
      final AtomicReference<RID> to = new AtomicReference<>();
      database.transaction(() -> {
        final MutableVertex a = database.newVertex("Person").set("name", "a").save();
        final MutableVertex b = database.newVertex("Person").set("name", "b").save();
        from.set(a.getIdentity());
        to.set(b.getIdentity());
        a.newEdge("Knows", b, "since", 2020);
      });

      database.transaction(() -> {
        assertThat(database.lookupByRID(from.get(), true).asVertex().countEdges(Vertex.DIRECTION.OUT, "Knows")).isEqualTo(1);
        assertThat(database.lookupByRID(to.get(), true).asVertex().countEdges(Vertex.DIRECTION.IN, "Knows")).isEqualTo(1);
      });
      assertThat(database.countType("Knows", true)).isEqualTo(1);
    } finally {
      database.getEvents().unregisterListener(onlyDocuments).unregisterListener(onlyDocumentsUpdate);
    }
  }

  @Test
  void readListenersAreNotToldOfTheEdgeListRecords() {
    final List<String> readBuckets = Collections.synchronizedList(new ArrayList<>());
    final List<Object> readRecords = Collections.synchronizedList(new ArrayList<>());
    final BeforeRecordReadListener beforeRead = rid -> readBuckets.add(database.getSchema().getBucketById(rid.getBucketId()).getName())
        || true;
    final AfterRecordReadListener afterRead = record -> {
      readRecords.add(record);
      return record;
    };
    final AtomicReference<RID> from = new AtomicReference<>();
    database.transaction(() -> {
      final MutableVertex a = database.newVertex("Person").set("name", "a").save();
      final MutableVertex b = database.newVertex("Person").set("name", "b").save();
      from.set(a.getIdentity());
      a.newEdge("Knows", b, "since", 2020);
    });

    database.getEvents().registerListener(beforeRead).registerListener(afterRead);
    try {
      database.transaction(() -> {
        final Vertex a = database.lookupByRID(from.get(), true).asVertex();
        assertThat(a.getVertices(Vertex.DIRECTION.OUT).iterator().next().getString("name")).isEqualTo("b");
      });

      assertThat(readBuckets).as("the vertices are still read through the listener").anyMatch(name -> name.startsWith("Person_"));
      assertThat(readBuckets).as("the buckets of the edge lists are not the application's")
          .noneMatch(name -> name.endsWith("_out_edges") || name.endsWith("_in_edges"));
      assertThat(readRecords).isNotEmpty().allMatch(Document.class::isInstance);
    } finally {
      database.getEvents().unregisterListener(beforeRead).unregisterListener(afterRead);
    }
  }
}
