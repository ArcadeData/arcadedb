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
package com.arcadedb.graph;

import com.arcadedb.TestHelper;
import com.arcadedb.database.Database;
import com.arcadedb.database.RID;
import com.arcadedb.database.Record;
import com.arcadedb.engine.LocalBucket;
import com.arcadedb.event.AfterRecordDeleteListener;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.exception.TransactionException;
import com.arcadedb.exception.VertexNotFoundException;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.Type;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The delete of a vertex or of an edge, and the move of an edge to another vertex, are several writes. When such a call fails after its
 * first write, a caller that handles the exception and commits must not store the half that was written: a record that its index does not
 * list, or an edge that one of its vertices does not list.
 */
class HalfAppliedGraphDeleteTest extends TestHelper {
  private RID a;
  private RID b;
  private RID c;

  @BeforeEach
  void threeVertices() {
    database.getSchema().buildVertexType().withName("V").withTotalBuckets(1).create();
    database.getSchema().buildVertexType().withName("Other").withTotalBuckets(1).create();
    database.getSchema().buildEdgeType().withName("E").withTotalBuckets(1).create().createProperty("n", Type.INTEGER);
    database.transaction(() -> {
      a = database.newVertex("V").save().getIdentity();
      b = database.newVertex("V").save().getIdentity();
      c = database.newVertex("V").save().getIdentity();
      vertex(b).newEdge("E", vertex(c), "n", 1);
    });
  }

  /**
   * An edge is taken out of the list of its first vertex, and then out of that of the second, which changed after this transaction read
   * it: a conflict. The edge would stay with no entry in the first vertex, and with no entry in its index.
   */
  @ParameterizedTest
  @ValueSource(booleans = { true, false })
  void anEdgeWhoseSecondListChanged(final boolean indexed) {
    if (indexed)
      database.command("sql", "CREATE INDEX ON E (n) NOTUNIQUE").close();
    final RID near = near();
    final RID edge = edgeWithAStaleList(near, Vertex.DIRECTION.IN);
    assertThatThrownBy(() -> database.deleteRecord(record(edge))).isInstanceOf(ConcurrentModificationException.class);
    commitIsRefused();
    isWhole(near);
  }

  /** The conflict is in the first list, so only the entry of the index was removed. */
  @Test
  void anIndexedEdgeWhoseFirstListChanged() {
    database.command("sql", "CREATE INDEX ON E (n) NOTUNIQUE").close();
    final RID edge = edgeWithAStaleList(a, Vertex.DIRECTION.OUT);
    assertThatThrownBy(() -> database.deleteRecord(record(edge))).isInstanceOf(ConcurrentModificationException.class);
    commitIsRefused();
    counts(3, 2);
    found("E", "n", 2);
  }

  /** The same in the delete of a vertex: its own entry in the index is gone, or its EXTERNAL value, or the entry of its edge. */
  @ParameterizedTest
  @CsvSource({ "Near (k), delete", "E (n), delete", "EXTERNAL, delete", "Near (k), moveToType", "E (n), moveToType", "EXTERNAL, moveToType" })
  void aVertexWhoseNeighborChanged(final String has, final String call) {
    final RID near = near();
    if (has.equals("EXTERNAL")) {
      database.getSchema().getType("Near").createProperty("text", Type.STRING).setExternal(true);
      database.transaction(() -> vertex(near).modify().set("text", "long").save());
    } else
      database.command("sql", "CREATE INDEX ON " + has + " NOTUNIQUE").close();
    edgeWithAStaleList(near, Vertex.DIRECTION.IN);
    final Vertex linked = vertex(near);
    assertThatThrownBy(() -> {
      if (call.equals("delete"))
        linked.delete();
      else
        linked.moveToType("Other");
    }).isInstanceOf(ConcurrentModificationException.class);
    commitIsRefused();
    isWhole(near);
    if (has.equals("EXTERNAL"))
      assertThat(vertex(near).getString("text")).isEqualTo("long");
  }

  /** Another end of an edge is a new edge in the place of the old one, which is deleted before the new one is refused. */
  @Test
  void anEdgeThatMovesToAVertexThatWasDeleted() {
    database.begin();
    final MutableEdge edge = vertex(b).getEdges(Vertex.DIRECTION.OUT, "E").iterator().next().modify();
    delete(a);
    assertThatThrownBy(() -> edge.set("@in", a)).isInstanceOf(VertexNotFoundException.class);
    commitIsRefused();
    counts(2, 1);
  }

  @ParameterizedTest
  @ValueSource(strings = { "delete", "moveToType" })
  void aListenerFailsOnAnEdgeOfAVertexThatGoes(final String call) {
    final AfterRecordDeleteListener failing = record -> {
      if (record instanceof Edge)
        throw new IllegalStateException("no audit");
    };
    database.getEvents().registerListener(failing);
    try {
      database.begin();
      final Vertex linked = vertex(b);
      assertThatThrownBy(() -> {
        if (call.equals("delete"))
          linked.delete();
        else
          linked.moveToType("Other");
      }).isInstanceOf(IllegalStateException.class);
      commitIsRefused();
    } finally {
      database.getEvents().unregisterListener(failing);
    }
    counts(3, 1);
  }

  /**
   * The edge is deleted and counted when its after-delete listener fails. A not-found from there does not say that the edge was gone
   * already: the delete of the vertex has to fail with it.
   */
  @ParameterizedTest
  @ValueSource(strings = { "delete", "moveToType" })
  void aListenerFindsNothingAfterAnEdgeOfAVertexThatGoesWasDeleted(final String call) {
    final AfterRecordDeleteListener failing = record -> {
      if (record instanceof Edge)
        throw new RecordNotFoundException("no audit record", record.getIdentity());
    };
    database.getEvents().registerListener(failing);
    try {
      database.begin();
      final Vertex linked = vertex(b);
      assertThatThrownBy(() -> {
        if (call.equals("delete"))
          linked.delete();
        else
          linked.moveToType("Other");
      }).isInstanceOf(RecordNotFoundException.class);
      commitIsRefused();
    } finally {
      database.getEvents().unregisterListener(failing);
    }
    counts(3, 1);
  }

  /**
   * A BM25 index has no posting for an empty list, but the delete takes the document out of its corpus counters, which the commit
   * would apply while the vertex stays.
   */
  @Test
  void onlyTheCorpusCountersChangedBeforeTheFailure() {
    final RID near = near();
    database.command("sql", "CREATE PROPERTY Near.items LIST OF STRING").close();
    database.command("sql", "CREATE INDEX ON Near (items BY ITEM) FULL_TEXT METADATA {\"similarity\": \"BM25\"}").close();
    database.transaction(() -> vertex(near).modify().set("items", List.of()).save());
    edgeWithAStaleList(near, Vertex.DIRECTION.IN);
    final Vertex linked = vertex(near);
    assertThatThrownBy(linked::delete).isInstanceOf(ConcurrentModificationException.class);
    commitIsRefused();
    isWhole(near);
  }

  /** The conflict comes before the first write, so there is no half. */
  @Test
  void theTransactionGoesOnWhenTheDeleteOfAnEdgeWroteNothing() {
    final RID edge = edgeWithAStaleList(a, Vertex.DIRECTION.OUT);
    assertThatThrownBy(() -> database.deleteRecord(record(edge))).isInstanceOf(ConcurrentModificationException.class);
    database.commit();
    counts(3, 2);
  }

  /** An index BY ITEM has no entry for an empty list, so nothing is removed before the conflict: there is no half. */
  @Test
  void theTransactionGoesOnWhenTheIndexHadNoEntryToRemove() {
    final RID near = nearWithItems(List.of());
    edgeWithAStaleList(near, Vertex.DIRECTION.IN);
    final Vertex linked = vertex(near);
    assertThatThrownBy(linked::delete).isInstanceOf(ConcurrentModificationException.class);
    database.commit();
    isWhole(near);
  }

  /**
   * The entry of the first item is removed, and the second item, which was stored without the index, is refused as a key. The delete goes
   * on without the index, as it does for a damaged record, and then fails at the edge.
   */
  @Test
  void anIndexFailsAfterItsFirstEntryWasRemoved() {
    final RID near = nearWithItems(List.of(1));
    database.transaction(() -> {
      final MutableVertex changed = vertex(near).modify().set("k", 7);
      changed.getList("items").add("x");
      ((LocalBucket) database.getSchema().getBucketById(near.getBucketId())).updateRecord(changed, true);
    });
    edgeWithAStaleList(near, Vertex.DIRECTION.IN);
    final Vertex linked = vertex(near);
    assertThatThrownBy(linked::delete).isInstanceOf(ConcurrentModificationException.class);
    commitIsRefused();
    isWhole(near);
    try (final ResultSet found = database.query("sql", "SELECT FROM Near WHERE items CONTAINS 1")) {
      assertThat(found.stream().count()).isEqualTo(1);
    }
  }

  private RID nearWithItems(final List<?> items) {
    final RID near = near();
    database.command("sql", "CREATE PROPERTY Near.items LIST OF INTEGER").close();
    database.command("sql", "CREATE INDEX ON Near (items BY ITEM) NOTUNIQUE").close();
    database.transaction(() -> vertex(near).modify().set("items", items).save());
    return near;
  }

  private void commitIsRefused() {
    assertThatThrownBy(() -> database.commit()).isInstanceOf(TransactionException.class).hasMessageContaining("after a part of it was written");
    if (database.isTransactionActive())
      database.rollback();
  }

  /**
   * An edge to {@code b} that another transaction creates after this one read one of the two vertices, which had no edge
   * in that direction then: this one does not see the edge in the list of that vertex.
   */
  private RID edgeWithAStaleList(final RID from, final Vertex.DIRECTION stale) {
    database.setTransactionIsolationLevel(Database.TRANSACTION_ISOLATION_LEVEL.REPEATABLE_READ);
    database.begin();
    assertThat(vertex(stale == Vertex.DIRECTION.OUT ? from : b).getEdges(stale)).isEmpty();
    final RID[] edge = new RID[1];
    inAnotherTransaction(() -> edge[0] = vertex(from).newEdge("E", vertex(b), "n", 2).getIdentity());
    return edge[0];
  }

  /** A vertex of a type of its own: one on the page of {@code b} would be as old as {@code b} is to a transaction that read that. */
  private RID near() {
    database.getSchema().buildVertexType().withName("Near").withTotalBuckets(1).create().createProperty("k", Type.INTEGER);
    final RID[] near = new RID[1];
    database.transaction(() -> near[0] = database.newVertex("Near").set("k", 7).save().getIdentity());
    return near[0];
  }

  /** The vertex of {@link #near()}, its edge to {@code b}, and what the lists and the indexes say of them. */
  private void isWhole(final RID near) {
    assertThat(vertex(near).countEdges(Vertex.DIRECTION.OUT)).isEqualTo(1);
    assertThat(vertex(b).countEdges(Vertex.DIRECTION.IN)).isEqualTo(1);
    found("Near", "k", 7);
    found("E", "n", 2);
    checkFindsNothing();
  }

  private Record record(final RID rid) {
    return database.lookupByRID(rid, true);
  }

  private void found(final String type, final String property, final int value) {
    try (final ResultSet found = database.query("sql", "SELECT FROM " + type + " WHERE " + property + " = " + value)) {
      assertThat(found.stream().count()).as(type + " with " + property + " = " + value).isEqualTo(1);
    }
  }

  private Vertex vertex(final RID rid) {
    return database.lookupByRID(rid, true).asVertex();
  }

  private void delete(final RID rid) {
    inAnotherTransaction(() -> database.deleteRecord(vertex(rid)));
  }

  /** By a transaction of another thread that commits. */
  private void inAnotherTransaction(final Runnable work) {
    final Thread other = new Thread(() -> database.transaction(work::run));
    other.start();
    try {
      other.join();
    } catch (final InterruptedException e) {
      throw new IllegalStateException(e);
    }
  }

  /** The vertices, and the edges as records and in the lists of both sides, and a check of the database without a warning. */
  private void counts(final int vertices, final int edges) {
    database.transaction(() -> {
      assertThat(database.countType("V", true)).isEqualTo(vertices);
      assertThat(database.countType("Other", true)).isZero();
      assertThat(database.countType("E", true)).isEqualTo(edges);
      final long[] listed = new long[2];
      database.iterateType("V", true).forEachRemaining(one -> {
        listed[0] += one.asVertex().countEdges(Vertex.DIRECTION.OUT);
        listed[1] += one.asVertex().countEdges(Vertex.DIRECTION.IN);
      });
      assertThat(listed).containsExactly(edges, edges);
    });
    checkFindsNothing();
  }

  private void checkFindsNothing() {
    try (final ResultSet check = database.command("sql", "CHECK DATABASE")) {
      assertThat((Iterable<?>) check.next().getProperty("warnings")).isEmpty();
    }
  }
}
