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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.database.DatabaseInternal;
import com.arcadedb.database.Document;
import com.arcadedb.database.MutableDocument;
import com.arcadedb.database.RID;
import com.arcadedb.engine.Bucket;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.graph.Edge;
import com.arcadedb.graph.EdgeSegment;
import com.arcadedb.graph.MutableVertex;
import com.arcadedb.graph.StripedEdgeList;
import com.arcadedb.graph.Vertex;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Type;
import com.arcadedb.schema.VertexType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The record listeners of a database are promised "documents, vertices and edges". The engine also creates, updates, reads and
 * deletes records of its own while it links an edge (the segments of the edge lists of the two vertices), and those used to be
 * handed to the database-level listeners as well: a listener that casts what it receives to a {@link Document} failed every
 * first edge of a vertex with a ClassCastException, and one that refuses what it does not recognise left the new edge connected
 * to neither of its vertices.
 */
class DatabaseListenersSkipEdgeListRecordsTest extends TestHelper {
  private static final int EDGES_OF_THE_HUB = 400;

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

  /** A promoted super-node keeps its edge lists in the stripe pool of its type: buckets of the engine as the edge-list ones are. */
  @Test
  void listenersAreNotToldOfTheStripePoolOfAPromotedSuperNode() {
    database.getConfiguration().setValue(GlobalConfiguration.GRAPH_SUPERNODE_THRESHOLD, 16);
    database.getConfiguration().setValue(GlobalConfiguration.GRAPH_SUPERNODE_STRIPES, 4);

    final List<Object> written = Collections.synchronizedList(new ArrayList<>());
    final BeforeRecordCreateListener beforeCreate = record -> written.add(record) || true;
    final BeforeRecordUpdateListener beforeUpdate = record -> written.add(record) || true;
    final List<String> readBuckets = Collections.synchronizedList(new ArrayList<>());
    final List<Object> readRecords = Collections.synchronizedList(new ArrayList<>());
    final BeforeRecordReadListener beforeRead = rid -> readBuckets.add(database.getSchema().getBucketById(rid.getBucketId()).getName())
        || true;
    final AfterRecordReadListener afterRead = record -> {
      readRecords.add(record);
      return record;
    };
    database.getEvents().registerListener(beforeCreate).registerListener(beforeUpdate).registerListener(beforeRead)
        .registerListener(afterRead);
    try {
      final AtomicReference<RID> hub = new AtomicReference<>();
      database.transaction(() -> {
        final MutableVertex h = database.newVertex("Person").set("name", "hub").save();
        hub.set(h.getIdentity());
        for (int i = 0; i < EDGES_OF_THE_HUB; i++)
          h.newEdge("Knows", database.newVertex("Person").set("name", "n" + i).save());
      });
      assertThat(database.getSchema().existsBucket(StripedEdgeList.stripeBucketName("Person", 0))).as("the hub was promoted").isTrue();

      readBuckets.clear();
      readRecords.clear();
      database.transaction(() -> {
        final Vertex h = database.lookupByRID(hub.get(), true).asVertex();
        int neighbours = 0;
        for (final Vertex neighbour : h.getVertices(Vertex.DIRECTION.OUT)) {
          assertThat(neighbour.getString("name")).startsWith("n");
          ++neighbours;
        }
        assertThat(neighbours).isEqualTo(EDGES_OF_THE_HUB);
        assertThat(h.countEdges(Vertex.DIRECTION.OUT, "Knows")).isEqualTo(EDGES_OF_THE_HUB);
      });

      assertThat(written).isNotEmpty().allMatch(Document.class::isInstance);
      assertThat(readBuckets).as("the vertices are still read through the listener").anyMatch(name -> name.startsWith("Person_"));
      assertThat(readBuckets).as("neither the stripe pool nor the edge lists are the application's")
          .noneMatch(name -> name.contains("_sn_stripe_") || name.endsWith("_out_edges") || name.endsWith("_in_edges"));
      assertThat(readRecords).isNotEmpty().allMatch(Document.class::isInstance);
    } finally {
      database.getEvents().unregisterListener(beforeCreate).unregisterListener(beforeUpdate).unregisterListener(beforeRead)
          .unregisterListener(afterRead);
    }
  }

  /**
   * The name of a bucket does not make it the engine's: a bucket a type of the application owns holds the application's records
   * whatever it is called, and a listener that filters the reads of the database must keep being asked about them.
   */
  @Test
  void aBucketOfTheApplicationNamedLikeAnInternalOneStillFiresItsListeners() {
    final DocumentType striped = database.getSchema().createDocumentType("Hub_sn_stripe_x", 1);
    final DocumentType notes = database.getSchema().buildDocumentType().withName("Notes").withTotalBuckets(0).create();
    notes.addBucket(database.getSchema().createBucket("Notes_out_edges"));
    notes.addBucket(database.getSchema().createBucket("Notes_in_edges"));

    final List<RID> rids = new ArrayList<>();
    database.transaction(() -> {
      rids.add(database.newDocument(striped.getName()).set("name", "a").save().getIdentity());
      rids.add(database.newDocument("Notes").set("name", "b").save("Notes_out_edges").getIdentity());
      rids.add(database.newDocument("Notes").set("name", "c").save("Notes_in_edges").getIdentity());
    });

    final List<RID> asked = Collections.synchronizedList(new ArrayList<>());
    final BeforeRecordReadListener beforeRead = rid -> asked.add(rid) || true;
    final BeforeRecordReadListener refuseAll = rid -> false;
    database.getEvents().registerListener(beforeRead);
    try {
      database.transaction(() -> {
        for (final RID rid : rids)
          assertThat(database.lookupByRID(rid, true).asDocument().getString("name")).isNotNull();
      });
      assertThat(asked).containsAll(rids);

      // The listener is a read filter: its refusal hides the record of every one of those buckets
      database.getEvents().registerListener(refuseAll);
      database.transaction(() -> {
        for (final RID rid : rids)
          assertThatThrownBy(() -> database.lookupByRID(rid, true)).isInstanceOf(RecordNotFoundException.class);
      });
    } finally {
      database.getEvents().unregisterListener(beforeRead).unregisterListener(refuseAll);
    }
  }

  /** The value of an EXTERNAL property is the application's data: a listener that filters the reads is asked about it and can hide it. */
  @Test
  void aReadListenerCanHideTheValuesOfExternalProperties() {
    final DocumentType article = externalArticles();
    // The second one does not fit one page: its value is read as a chain of chunks
    final String[] bodies = { "short", "x".repeat(600_000) };
    final List<RID> rids = new ArrayList<>();
    database.transaction(() -> {
      for (final String body : bodies)
        rids.add(database.newDocument("Article").set("body", body).save().getIdentity());
    });
    final int articleBucket = article.getBuckets(false).getFirst().getFileId();

    final BeforeRecordReadListener onlyArticles = rid -> rid.getBucketId() == articleBucket;
    database.getEvents().registerListener(onlyArticles);
    try {
      database.transaction(() -> {
        for (final RID rid : rids)
          assertThat(database.lookupByRID(rid, true).asDocument().getString("body")).isNull();
      });
    } finally {
      database.getEvents().unregisterListener(onlyArticles);
    }

    database.transaction(() -> {
      for (int i = 0; i < bodies.length; i++)
        assertThat(database.lookupByRID(rids.get(i), true).asDocument().getString("body")).isEqualTo(bodies[i]);
    });
  }

  /**
   * A record another transaction committed on a page this one has written is not on this transaction's image of the page: the scan reads
   * it from the committed state (issue #15892), and asks the listeners about it once, as about any other record. In a bucket of a type,
   * and in one no type owns, whose records are asked about once their content is loaded.
   */
  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  void aScanAsksTheListenersOnceAboutARecordTheOwnImageOfThePageHides(final boolean owned) throws Exception {
    final DocumentType notes = database.getSchema().buildDocumentType().withName("Notes").withTotalBuckets(1).create();
    final Bucket bucket = notes.getBuckets(false).getFirst();
    final List<RID> stored = Collections.synchronizedList(new ArrayList<>());
    database.transaction(() -> stored.add(database.newDocument("Notes").set("name", "mine").save().getIdentity()));

    final List<RID> asked = Collections.synchronizedList(new ArrayList<>());
    final BeforeRecordReadListener refuse = rid -> {
      asked.add(rid);
      return false;
    };

    database.begin(Database.TRANSACTION_ISOLATION_LEVEL.READ_COMMITTED);
    try {
      // This transaction has its own image of the page from here on
      database.lookupByRID(stored.getFirst(), true).asDocument().modify().set("name", "MINE").save();
      ((DatabaseInternal) database).getTransaction().removeRecordFromCache(stored.getFirst());

      final AtomicReference<Throwable> failure = new AtomicReference<>();
      final Thread other = new Thread(() -> {
        try {
          database.transaction(() -> {
            stored.add(database.newDocument("Notes").set("name", "theirs").save().getIdentity());
            // Grown past one page once it has its slot, so the head of its chain of chunks stays on this page
            final MutableDocument grown = database.newDocument("Notes").set("name", "x".repeat(100)).save();
            grown.set("name", "x".repeat(600_000)).save();
            stored.add(grown.getIdentity());
          });
          if (!owned)
            notes.removeBucket(bucket);
        } catch (final Throwable e) {
          failure.set(e);
        }
      });
      other.start();
      other.join();
      assertThat(failure.get()).isNull();
      assertThat(stored).as("on the page this transaction has written").extracting(RID::getPosition).containsExactly(0L, 1L, 2L);

      database.getEvents().registerListener(refuse);
      assertThat(bucket.iterator().hasNext()).as("the listener hides every one of them").isFalse();
      assertThat(asked).as("each one once").containsExactlyElementsOf(stored);
    } finally {
      database.getEvents().unregisterListener(refuse);
      database.rollback();
    }
  }

  private DocumentType externalArticles() {
    final DocumentType article = database.getSchema().buildDocumentType().withName("Article").withTotalBuckets(1).create();
    article.createProperty("body", Type.STRING).setExternal(true);
    return article;
  }

  /** The edge lists of a vertex bucket detached from its type belong to no type any more, and are still the engine's. */
  @Test
  void readListenersAreNotToldOfTheEdgeListsOfADetachedBucket() {
    final VertexType place = database.getSchema().buildVertexType().withName("Place").withTotalBuckets(1).create();
    final Bucket detached = place.getBuckets(false).getFirst();
    database.transaction(() -> {
      final MutableVertex a = database.newVertex("Place").set("name", "a").save();
      a.newEdge("Knows", database.newVertex("Place").set("name", "b").save());
    });
    final Bucket outEdges = database.getSchema().getBucketByName(detached.getName() + "_out_edges");
    place.removeBucket(detached);
    assertThat(database.getSchema().getInvolvedTypeByBucketId(outEdges.getFileId())).isNull();

    final List<RID> asked = Collections.synchronizedList(new ArrayList<>());
    final BeforeRecordReadListener beforeRead = rid -> asked.add(rid) || true;
    database.getEvents().registerListener(beforeRead);
    try {
      database.transaction(() -> {
        assertThat(database.lookupByRID(new RID(outEdges.getFileId(), 0), true)).isInstanceOf(EdgeSegment.class);
        assertThat(outEdges.iterator().next()).isInstanceOf(EdgeSegment.class);
      });
      assertThat(asked).noneMatch(rid -> rid.getBucketId() == outEdges.getFileId());
    } finally {
      database.getEvents().unregisterListener(beforeRead);
    }
  }

  /** A bucket of the application a type adopts for its EXTERNAL values can still hold documents: a read filter keeps hiding them. */
  @Test
  void theDocumentsOfAnAdoptedBucketStillFireTheListeners() {
    final DocumentType article = database.getSchema().buildDocumentType().withName("Article").withTotalBuckets(1).create();
    final DocumentType notes = database.getSchema().buildDocumentType().withName("Notes").withTotalBuckets(0).create();
    final Bucket adopted = database.getSchema().createBucket(article.getBuckets(false).getFirst().getName() + "_ext");
    notes.addBucket(adopted);
    final List<RID> stored = new ArrayList<>();
    database.transaction(() -> {
      stored.add(database.newDocument("Notes").set("name", "secret").save().getIdentity());
      // Does not fit one page: read as a chain of chunks
      stored.add(database.newDocument("Notes").set("name", "x".repeat(600_000)).save().getIdentity());
    });
    notes.removeBucket(adopted);
    article.createProperty("body", Type.STRING).setExternal(true);
    assertThat(database.getSchema().getInvolvedTypeByBucketId(adopted.getFileId())).isEqualTo(article);

    final List<RID> asked = Collections.synchronizedList(new ArrayList<>());
    final BeforeRecordReadListener refuse = rid -> {
      asked.add(rid);
      return false;
    };
    database.getEvents().registerListener(refuse);
    try {
      database.transaction(() -> {
        for (final RID rid : stored)
          assertThatThrownBy(() -> database.lookupByRID(rid, true)).isInstanceOf(RecordNotFoundException.class);
        assertThat(adopted.iterator().hasNext()).isFalse();
      });
      assertThat(asked).as("each one once by the lookup and once by the scan")
          .containsExactly(stored.get(0), stored.get(1), stored.get(0), stored.get(1));
    } finally {
      database.getEvents().unregisterListener(refuse);
    }
  }
}
